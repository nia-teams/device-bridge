package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
)

type ServerInfo struct {
	Name         string `json:"name"`
	Transport    string `json:"transport"`
	Status       string `json:"status"`
	Instructions string `json:"instructions,omitempty"`
	Error        string `json:"error,omitempty"`
}

type RPCErrorLike struct {
	Code      string
	Message   string
	Retryable bool
}

type Options struct {
	ConfigPath string
	// OnCatalogChanged receives ordered snapshots, with intermediate states
	// coalesced when delivery is busy. It may read the manager, but must not
	// call Reload or Close from the callback.
	OnCatalogChanged func(version int64, servers []ServerInfo)
}

type serverEntry struct {
	config serverConfig
	info   ServerInfo
	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}
	stdio  *stdioClient
	http   *httpClient
}

type catalogSnapshot struct {
	version int64
	servers []ServerInfo
}

type Manager struct {
	opts      Options
	home      string
	ctx       context.Context
	cancel    context.CancelFunc
	watchDone chan struct{}
	closeOnce sync.Once

	// Only one reload owns process replacement at a time. It must not hold
	// mu while waiting for old processes: their callbacks also use mu.
	reloadGate chan struct{}
	mu         sync.Mutex
	entries    map[string]*serverEntry
	version    int64
	configErr  error

	pendingCatalog *catalogSnapshot
	delivering     bool
}

func NewManager(opts Options) (*Manager, error) {
	home, err := os.UserHomeDir()
	if opts.ConfigPath == "" {
		if err != nil {
			return nil, err
		}
		opts.ConfigPath = filepath.Join(home, ".nia", "mcp.json")
	}
	ctx, cancel := context.WithCancel(context.Background())
	m := &Manager{opts: opts, home: home, ctx: ctx, cancel: cancel,
		watchDone: make(chan struct{}), reloadGate: make(chan struct{}, 1),
		entries: make(map[string]*serverEntry)}
	initial := stamp(opts.ConfigPath)
	m.Reload(ctx, "")
	go func() {
		defer close(m.watchDone)
		watchConfig(ctx, opts.ConfigPath, initial, func() { m.Reload(ctx, "") })
	}()
	return m, nil
}

func (m *Manager) ListServers() (int64, []ServerInfo) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.version, m.listLocked()
}

// PublishSnapshot queues the latest catalog without changing its version, for
// example when a new gateway generation has completed reconciliation.
func (m *Manager) PublishSnapshot() {
	m.mu.Lock()
	m.queueCatalogLocked()
	m.mu.Unlock()
	m.deliverCatalog()
}

func (m *Manager) listLocked() []ServerInfo {
	servers := make([]ServerInfo, 0, len(m.entries))
	for _, entry := range m.entries {
		servers = append(servers, entry.info)
	}
	slices.SortFunc(servers, func(a, b ServerInfo) int { return strings.Compare(a.Name, b.Name) })
	return servers
}

func (m *Manager) queueCatalogLocked() {
	if m.opts.OnCatalogChanged != nil && m.ctx.Err() == nil {
		m.pendingCatalog = &catalogSnapshot{version: m.version, servers: m.listLocked()}
	}
}

func (m *Manager) changedLocked() {
	m.version++
	m.queueCatalogLocked()
}

// One caller drains snapshots in version order; concurrent publishers replace
// the pending snapshot without blocking on the callback.
func (m *Manager) deliverCatalog() {
	m.mu.Lock()
	if m.delivering {
		m.mu.Unlock()
		return
	}
	m.delivering = true
	for m.pendingCatalog != nil {
		snapshot := m.pendingCatalog
		m.pendingCatalog = nil
		m.mu.Unlock()
		m.opts.OnCatalogChanged(snapshot.version, snapshot.servers)
		m.mu.Lock()
	}
	m.delivering = false
	m.mu.Unlock()
}

// ConfigError is the most recent configuration load error, if any. A bad
// configuration leaves the last successfully loaded catalog running.
func (m *Manager) ConfigError() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.configErr
}

func (m *Manager) Reload(ctx context.Context, serverName string) (int64, []ServerInfo, *RPCErrorLike) {
	snapshot := func() (int64, []ServerInfo, *RPCErrorLike) {
		version, servers := m.ListServers()
		return version, servers, nil
	}
	if serverName != "" && !serverNamePattern.MatchString(serverName) {
		return 0, nil, serverNotFound()
	}
	target := strings.ToLower(serverName)
	select {
	case <-ctx.Done():
		return snapshot()
	case <-m.ctx.Done():
		return snapshot()
	case m.reloadGate <- struct{}{}:
		defer func() { <-m.reloadGate }()
	}
	if ctx.Err() != nil || m.ctx.Err() != nil {
		return snapshot()
	}

	var configs map[string]serverConfig
	if serverName == "" {
		var err error
		configs, err = loadConfig(m.opts.ConfigPath)
		m.mu.Lock()
		previous := m.configErr
		m.configErr = err
		m.mu.Unlock()
		if err != nil {
			if previous == nil || previous.Error() != err.Error() {
				log.Printf("MCP configuration not applied: %v", err)
			}
			return snapshot()
		}
	}

	m.mu.Lock()
	var stopping, starting []*serverEntry
	if serverName != "" {
		old := m.entries[target]
		if old == nil {
			m.mu.Unlock()
			return 0, nil, serverNotFound()
		}
		configs = map[string]serverConfig{old.info.Name: old.config}
	}
	for key, old := range m.entries {
		if target != "" && key != target {
			continue
		}
		cfg, exists := configs[old.info.Name]
		if exists && serverName == "" && cfg.fingerprint == old.config.fingerprint {
			delete(configs, old.info.Name)
			continue
		}
		delete(m.entries, key)
		stopping = append(stopping, old)
	}
	for name, cfg := range configs {
		entryCtx, cancel := context.WithCancel(m.ctx)
		entry := &serverEntry{config: cfg, ctx: entryCtx, cancel: cancel, done: make(chan struct{}),
			info: ServerInfo{Name: name, Transport: cfg.Transport, Status: "starting", Instructions: cfg.Instructions}}
		m.entries[strings.ToLower(name)] = entry
		starting = append(starting, entry)
	}
	if len(stopping)+len(starting) != 0 {
		m.changedLocked()
	}
	m.mu.Unlock()
	m.deliverCatalog()

	stopEntries(stopping)
	m.mu.Lock()
	httpReady := false
	for _, entry := range starting {
		if entry.config.Transport == "http" {
			entry.http = newHTTPClient(entry.config)
			entry.info.Status = "ready"
			httpReady = true
			close(entry.done)
		} else {
			go m.startStdio(entry)
		}
	}
	if httpReady {
		m.changedLocked()
	}
	m.mu.Unlock()
	m.deliverCatalog()
	return snapshot()
}

func (m *Manager) startStdio(entry *serverEntry) {
	defer close(entry.done)
	name := entry.info.Name
	key := strings.ToLower(name)
	superviseStdio(entry.ctx, name, entry.config, m.home, func(client *stdioClient, status, message string) {
		m.mu.Lock()
		if m.entries[key] != entry || entry.ctx.Err() != nil {
			m.mu.Unlock()
			return
		}
		entry.stdio = client
		if entry.info.Status != status || entry.info.Error != message {
			entry.info.Status = status
			entry.info.Error = message
			m.changedLocked()
		}
		m.mu.Unlock()
		m.deliverCatalog()
	}, func() {
		m.mu.Lock()
		if m.entries[key] == entry && entry.ctx.Err() == nil {
			m.changedLocked()
		}
		m.mu.Unlock()
		m.deliverCatalog()
	})
}

func (m *Manager) RPC(ctx context.Context, serverName string, rawMessage json.RawMessage) (json.RawMessage, *RPCErrorLike) {
	if !serverNamePattern.MatchString(serverName) {
		return nil, serverNotFound()
	}
	var msg rpcMessage
	if len(rawMessage) > maxMessageBytes || json.Unmarshal(rawMessage, &msg) != nil || msg.Version != "2.0" || (msg.Method == "" && !msg.isResponse()) {
		return nil, &RPCErrorLike{Code: "invalid_request", Message: "message must be a JSON-RPC 2.0 object"}
	}
	var key string
	if len(msg.ID) != 0 {
		var ok bool
		if key, ok = idKey(msg.ID); !ok {
			return nil, &RPCErrorLike{Code: "invalid_request", Message: "invalid JSON-RPC id"}
		}
	}
	if msg.Method == "initialize" && key == "" {
		return nil, &RPCErrorLike{Code: "invalid_request", Message: "initialize requires a JSON-RPC id"}
	}
	if msg.isResponse() { // A client response to a server request expects no reply.
		key = ""
	}

	m.mu.Lock()
	entry := m.entries[strings.ToLower(serverName)]
	if entry == nil {
		m.mu.Unlock()
		return nil, serverNotFound()
	}
	stdio, http, status := entry.stdio, entry.http, entry.info.Status
	m.mu.Unlock()
	if status != "ready" || entry.ctx.Err() != nil {
		return nil, &RPCErrorLike{Code: "invalid_state", Message: "MCP server is not ready", Retryable: true}
	}
	// The gateway normally supplies explicit deadlines. Direct callers still
	// get the protocol defaults, so a hung server cannot retain a call forever.
	if _, ok := ctx.Deadline(); !ok {
		timeout := 10 * time.Minute
		switch msg.Method {
		case "initialize", "tools/list", "resources/list":
			timeout = 5 * time.Second
		}
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	callCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	unsubscribe := context.AfterFunc(entry.ctx, cancel)
	defer unsubscribe()

	var result json.RawMessage
	var err error
	switch {
	case callCtx.Err() != nil:
		err = callCtx.Err()
	case stdio != nil:
		result, err = stdio.rpc(callCtx, key, msg, rawMessage)
	case http != nil:
		result, err = http.rpc(callCtx, key, msg, rawMessage)
	default:
		return nil, &RPCErrorLike{Code: "internal_error", Message: "MCP server has no transport"}
	}
	if err == nil {
		return result, nil
	}
	if errors.Is(callCtx.Err(), context.DeadlineExceeded) {
		return nil, &RPCErrorLike{Code: "deadline_exceeded", Message: "MCP request deadline exceeded", Retryable: true}
	}
	return nil, &RPCErrorLike{Code: "invalid_state", Message: err.Error(), Retryable: true}
}

func serverNotFound() *RPCErrorLike {
	return &RPCErrorLike{Code: "not_found", Message: "MCP server not found"}
}

func stopEntries(entries []*serverEntry) {
	for _, entry := range entries {
		entry.cancel()
	}
	for _, entry := range entries {
		<-entry.done
		if entry.http != nil {
			entry.http.client.CloseIdleConnections()
		}
	}
}

func (m *Manager) Close() {
	m.closeOnce.Do(func() {
		m.cancel()
		<-m.watchDone
		m.reloadGate <- struct{}{}
		defer func() { <-m.reloadGate }()
		m.mu.Lock()
		entries := make([]*serverEntry, 0, len(m.entries))
		for _, entry := range m.entries {
			entries = append(entries, entry)
		}
		clear(m.entries)
		m.mu.Unlock()
		stopEntries(entries)
	})
}
