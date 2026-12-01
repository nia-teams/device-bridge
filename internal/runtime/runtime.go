package runtime

import (
	"archive/zip"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/nia-teams/device-bridge/internal/mcp"
)

const (
	MaxRPCResultBytes = 16 * 1024 * 1024
	logLimitBytes     = int64(256 << 20)
	// Reserve ample room for the RPC envelope beneath the 512 KiB gateway limit.
	processLogReadResultBudget = 128 << 10
	operationRetention         = 24 * time.Hour
)

type Event struct {
	ID          string         `json:"eventId"`
	Sequence    int64          `json:"eventSequence"`
	Name        string         `json:"name"`
	OperationID string         `json:"operationId,omitempty"`
	Data        map[string]any `json:"data"`
}

type StreamSink interface {
	OpenDownload(streamID, path string, offset, length int64) error
	OpenUpload(streamID, operationID string, offset int64) error
}

type Runtime struct {
	root              string
	instanceID        string
	mu                sync.Mutex
	operations        map[string]*Operation
	uploads           map[string]*Upload
	events            []Event
	nextEventSequence int64
	eventNotify       chan struct{}
	mcp               *mcp.Manager
}

type Operation struct {
	mu       sync.Mutex
	Manifest Manifest
	done     chan struct{}
}

type Manifest struct {
	OperationID       string     `json:"operationId"`
	WorkspaceID       string     `json:"workspaceId"`
	Digest            string     `json:"digest"`
	Kind              string     `json:"kind"`
	State             string     `json:"state"`
	Command           string     `json:"-"`
	Name              string     `json:"name,omitempty"`
	PTY               bool       `json:"pty"`
	PID               int        `json:"pid,omitempty"`
	WorkerPID         int        `json:"workerPid,omitempty"`
	PGID              int        `json:"pgid,omitempty"`
	ExitCode          *int       `json:"exitCode,omitempty"`
	Signal            string     `json:"signal,omitempty"`
	StdoutEndOffset   int64      `json:"stdoutEndOffset"`
	StderrEndOffset   int64      `json:"stderrEndOffset"`
	LogTruncated      bool       `json:"logTruncated,omitempty"`
	OriginSessionID   string     `json:"originSessionId,omitempty"`
	OriginTeamID      string     `json:"originTeamId,omitempty"`
	OriginToolCallID  string     `json:"originToolCallId,omitempty"`
	NotifyOnExit      bool       `json:"notifyOnExit"`
	CreatedAt         time.Time  `json:"createdAt"`
	UpdatedAt         time.Time  `json:"updatedAt"`
	FinishedAt        *time.Time `json:"finishedAt,omitempty"`
	DurationMS        int64      `json:"durationMs,omitempty"`
	InputSequence     int64      `json:"inputSequence,omitempty"`
	CompletionEventID string     `json:"completionEventId,omitempty"`
}

type Upload struct {
	mu             sync.Mutex
	OperationID    string      `json:"operationId"`
	WorkspaceID    string      `json:"workspaceId"`
	Path           string      `json:"path"`
	StagingPath    string      `json:"stagingPath"`
	Size           int64       `json:"size"`
	SHA256         string      `json:"sha256"`
	Mode           os.FileMode `json:"mode"`
	Replace        bool        `json:"replace"`
	AcceptedOffset int64       `json:"acceptedOffset"`
	State          string      `json:"state"`
	UpdatedAt      time.Time   `json:"updatedAt"`
	file           *os.File
}

type StartParams struct {
	WorkspaceID      string            `json:"workspaceId"`
	Command          string            `json:"command"`
	Cwd              string            `json:"cwd"`
	Env              map[string]string `json:"env"`
	StdinBase64      string            `json:"stdinBase64"`
	PTY              bool              `json:"pty"`
	Foreground       bool              `json:"foreground"`
	Name             string            `json:"name"`
	NotifyOnExit     bool              `json:"notifyOnExit"`
	OriginSessionID  string            `json:"originSessionId"`
	OriginTeamID     string            `json:"originTeamId"`
	OriginToolCallID string            `json:"originToolCallId"`
}

type Option func(*mcp.Options)

// WithMCPConfigPath overrides the default ~/.nia/mcp.json path.
func WithMCPConfigPath(path string) Option {
	return func(opts *mcp.Options) { opts.ConfigPath = path }
}

func New(root string, options ...Option) (*Runtime, error) {
	if root == "" {
		return nil, errors.New("runtime root is required")
	}
	if err := os.MkdirAll(filepath.Join(root, "operations"), 0o700); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Join(root, "uploads"), 0o700); err != nil {
		return nil, err
	}
	r := &Runtime{root: root, instanceID: newID("rt"), operations: map[string]*Operation{}, uploads: map[string]*Upload{}, eventNotify: make(chan struct{}, 1)}
	_ = r.reconcileDisk()
	opts := mcp.Options{OnCatalogChanged: func(version int64, servers []mcp.ServerInfo) {
		r.emit(mcpCatalogEvent, "", mcpCatalog(version, servers))
	}}
	for _, option := range options {
		option(&opts)
	}
	manager, err := mcp.NewManager(opts)
	if err != nil {
		return nil, fmt.Errorf("start local MCP manager: %w", err)
	}
	r.mcp = manager
	return r, nil
}

func (r *Runtime) InstanceID() string                       { return r.instanceID }
func (r *Runtime) EventNotify() <-chan struct{}             { return r.eventNotify }
func (r *Runtime) Logs(operationID string) (string, string) { return r.readLogs(operationID) }
func (r *Runtime) EventsAfter(sequence int64) []Event {
	r.mu.Lock()
	defer r.mu.Unlock()
	result := make([]Event, 0)
	for _, event := range r.events {
		if event.Sequence > sequence {
			result = append(result, event)
		}
	}
	return result
}
func (r *Runtime) AckEvents(sequence int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	kept := r.events[:0]
	for _, event := range r.events {
		if event.Sequence > sequence {
			kept = append(kept, event)
		}
	}
	r.events = kept
	_ = r.persistEventsLocked()
}

func (r *Runtime) Handle(ctx context.Context, method, operationID string, raw json.RawMessage, streams StreamSink) (any, *RPCError) {
	if operationID != "" && !validOperationID(operationID) {
		return nil, rpcError("invalid_request", "operationId must be 1-128 ASCII letters, digits, underscores or hyphens", false)
	}
	switch method {
	case "mcp.listServers", "mcp.rpc", "mcp.reload":
		return r.handleMCP(ctx, method, raw)
	case "runtime.health":
		return map[string]any{"runtimeInstanceId": r.instanceID, "status": "ok"}, nil
	case "runtime.reconcile":
		return r.reconcileResult(), nil
	case "runtime.cleanup":
		return r.cleanup(), nil
	case "process.start":
		return r.processStart(ctx, operationID, raw)
	case "process.inspect":
		return r.processInspect(operationID)
	case "process.list":
		return r.processList(raw)
	case "process.wait":
		return r.processWait(ctx, operationID, raw)
	case "process.log.read":
		return r.processLogRead(operationID, raw)
	case "process.input.write":
		return r.processInput(operationID, raw)
	case "process.stdin.close":
		return r.processStdinClose(operationID)
	case "process.pty.resize":
		return r.processResize(operationID, raw)
	case "process.signal":
		return r.processSignal(operationID, raw)
	case "process.cancel":
		return r.processCancel(operationID, raw)
	case "process.destroy":
		return r.processDestroy(operationID, raw)
	case "file.stat":
		return fileStat(raw)
	case "file.list":
		return fileList(raw)
	case "file.mkdir":
		return fileMkdir(raw)
	case "file.remove":
		return fileRemove(raw)
	case "file.readLines":
		return readLines(ctx, raw)
	case "file.grep":
		return fileGrep(ctx, raw)
	case "file.upload.begin":
		return r.uploadBegin(operationID, raw, streams)
	case "file.upload.status":
		return r.uploadStatus(operationID)
	case "file.upload.commit":
		return r.uploadCommit(operationID)
	case "file.upload.abort":
		return r.uploadAbort(operationID)
	case "file.download.open":
		return r.downloadOpen(raw, streams)
	case "bundle.install":
		return r.bundleInstall(operationID, raw)
	case "credential.project":
		return credentialProject(raw)
	case "credential.clear":
		return credentialClear(raw)
	default:
		return nil, rpcError("invalid_request", "unknown method", false)
	}
}

type RPCError struct {
	Code      string         `json:"code"`
	Message   string         `json:"message"`
	Retryable bool           `json:"retryable"`
	Details   map[string]any `json:"details,omitempty"`
}

func rpcError(code, message string, retryable bool) *RPCError {
	return &RPCError{Code: code, Message: message, Retryable: retryable}
}

func validOperationID(value string) bool {
	if value == "" || len(value) > 128 {
		return false
	}
	for _, r := range value {
		if r > unicode.MaxASCII || !(unicode.IsLetter(r) || unicode.IsDigit(r) || r == '_' || r == '-') {
			return false
		}
	}
	return true
}

func (r *Runtime) processStart(ctx context.Context, operationID string, raw json.RawMessage) (any, *RPCError) {
	if operationID == "" {
		return nil, rpcError("invalid_request", "operationId is required", false)
	}
	var params StartParams
	if err := json.Unmarshal(raw, &params); err != nil || params.Command == "" || params.WorkspaceID == "" {
		return nil, rpcError("invalid_request", "workspaceId and command are required", false)
	}
	digest := digestJSON(raw)
	r.mu.Lock()
	if existing := r.operations[operationID]; existing != nil {
		r.mu.Unlock()
		if err := r.refreshOperation(existing); err != nil {
			return nil, rpcError("io_error", err.Error(), true)
		}
		existing.mu.Lock()
		defer existing.mu.Unlock()
		if existing.Manifest.Digest != digest {
			return nil, rpcError("operation_conflict", "operationId already exists with a different request digest", false)
		}
		return existing.resultLocked(), nil
	}
	operation := &Operation{Manifest: Manifest{
		OperationID: operationID, WorkspaceID: params.WorkspaceID, Digest: digest,
		Kind: "process", State: "accepted", Command: params.Command, Name: params.Name,
		PTY: params.PTY, OriginSessionID: params.OriginSessionID, OriginTeamID: params.OriginTeamID,
		OriginToolCallID: params.OriginToolCallID, NotifyOnExit: params.NotifyOnExit,
		CreatedAt: time.Now(), UpdatedAt: time.Now(),
	}, done: make(chan struct{})}
	r.operations[operationID] = operation
	r.mu.Unlock()
	if err := r.persistOperation(operation); err != nil {
		return nil, rpcError("io_error", err.Error(), false)
	}
	if err := writeWorkerRequest(r.operationDir(operationID), digest, params); err != nil {
		return nil, rpcError("io_error", err.Error(), false)
	}
	if err := launchOperationWorker(r.operationDir(operationID)); err != nil {
		operation.mu.Lock()
		operation.Manifest.State = "failed"
		operation.Manifest.UpdatedAt = time.Now()
		operation.mu.Unlock()
		_ = r.persistOperation(operation)
		return nil, rpcError("process_start_failed", err.Error(), false)
	}
	if err := r.refreshOperation(operation); err != nil {
		return nil, rpcError("io_error", err.Error(), true)
	}
	go r.watchOperation(operation)
	return operation.result(), nil
}

func (r *Runtime) watchOperation(operation *Operation) {
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for range ticker.C {
		if err := r.refreshOperation(operation); err != nil {
			continue
		}
		operation.mu.Lock()
		manifest := operation.Manifest
		operation.mu.Unlock()
		if terminalState(manifest.State) {
			if manifest.CompletionEventID == "" {
				event := r.emit("process.exited", manifest.OperationID, map[string]any{
					"workspaceId": manifest.WorkspaceID, "originSessionId": manifest.OriginSessionID,
					"originTeamId": manifest.OriginTeamID, "originToolCallId": manifest.OriginToolCallID,
					"notifyOnExit": manifest.NotifyOnExit, "exitCode": valueOrOne(manifest.ExitCode),
					"signal": manifest.Signal, "stdoutEndOffset": manifest.StdoutEndOffset,
					"stderrEndOffset": manifest.StderrEndOffset, "finishedAt": formatFinishedAt(manifest.FinishedAt),
				})
				manifest.CompletionEventID = event.ID
				operation.mu.Lock()
				operation.Manifest = manifest
				operation.mu.Unlock()
				_ = r.persistOperation(operation)
			}
			return
		}
	}
}

func valueOrOne(value *int) int {
	if value == nil {
		return 1
	}
	return *value
}
func formatFinishedAt(value *time.Time) string {
	if value == nil {
		return time.Now().UTC().Format(time.RFC3339Nano)
	}
	return value.UTC().Format(time.RFC3339Nano)
}

func (r *Runtime) refreshOperation(operation *Operation) error {
	operation.mu.Lock()
	operationID := operation.Manifest.OperationID
	operation.mu.Unlock()
	manifest, err := readManifest(r.manifestPath(operationID))
	if err != nil {
		return err
	}
	operation.mu.Lock()
	wasTerminal := terminalState(operation.Manifest.State)
	operation.Manifest = manifest
	if terminalState(manifest.State) && !wasTerminal {
		close(operation.done)
	}
	operation.mu.Unlock()
	return nil
}

func terminalState(state string) bool {
	return state == "exited" || state == "failed" || state == "canceled" || state == "lost" || state == "destroyed"
}

func (operation *Operation) result() map[string]any {
	operation.mu.Lock()
	defer operation.mu.Unlock()
	return operation.resultLocked()
}
func (operation *Operation) resultLocked() map[string]any {
	result := map[string]any{"operationId": operation.Manifest.OperationID, "workspaceId": operation.Manifest.WorkspaceID, "state": operation.Manifest.State, "pid": operation.Manifest.PID, "pty": operation.Manifest.PTY, "stdoutEndOffset": operation.Manifest.StdoutEndOffset, "stderrEndOffset": operation.Manifest.StderrEndOffset, "logTruncated": operation.Manifest.LogTruncated, "name": operation.Manifest.Name}
	if operation.Manifest.ExitCode != nil {
		result["exitCode"] = *operation.Manifest.ExitCode
		result["durationMs"] = operation.Manifest.DurationMS
	}
	return result
}

func (r *Runtime) processInspect(operationID string) (any, *RPCError) {
	operation := r.getOperation(operationID)
	if operation == nil {
		return nil, rpcError("not_found", "operation not found", false)
	}
	_ = r.refreshOperation(operation)
	result := operation.result()
	if state, _ := result["state"].(string); state == "exited" {
		result["stdout"], result["stderr"] = "", ""
		metadata, err := json.Marshal(result)
		if err != nil {
			return nil, rpcError("internal_error", "could not encode process metadata", false)
		}
		budget := MaxRPCResultBytes - len(metadata)
		stdoutPath, stderrPath := r.logPaths(operationID)
		for _, log := range []struct{ field, path string }{{"stdout", stdoutPath}, {"stderr", stderrPath}} {
			text, failure := readRPCLog(log.path, &budget)
			if failure != nil {
				return nil, failure
			}
			result[log.field] = text
		}
	}
	return result, nil
}
func (r *Runtime) processList(raw json.RawMessage) (any, *RPCError) {
	r.mu.Lock()
	operations := make([]*Operation, 0, len(r.operations))
	for _, operation := range r.operations {
		operations = append(operations, operation)
	}
	r.mu.Unlock()
	sort.Slice(operations, func(i, j int) bool { return operations[i].Manifest.CreatedAt.Before(operations[j].Manifest.CreatedAt) })
	result := make([]map[string]any, 0, len(operations))
	for _, operation := range operations {
		_ = r.refreshOperation(operation)
		result = append(result, operation.result())
	}
	return map[string]any{"operations": result}, nil
}
func (r *Runtime) processWait(ctx context.Context, operationID string, raw json.RawMessage) (any, *RPCError) {
	operation := r.getOperation(operationID)
	if operation == nil {
		return nil, rpcError("not_found", "operation not found", false)
	}
	var params struct {
		TimeoutMS int `json:"timeoutMs"`
	}
	_ = json.Unmarshal(raw, &params)
	deadline := time.NewTimer(time.Duration(params.TimeoutMS) * time.Millisecond)
	defer deadline.Stop()
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		_ = r.refreshOperation(operation)
		operation.mu.Lock()
		terminal := terminalState(operation.Manifest.State)
		operation.mu.Unlock()
		if terminal {
			return r.processInspect(operationID)
		}
		select {
		case <-ticker.C:
		case <-deadline.C:
			return nil, rpcError("deadline_exceeded", "process is still running", false)
		case <-ctx.Done():
			return nil, rpcError("canceled", "request canceled", false)
		}
	}
}
func (r *Runtime) processLogRead(operationID string, raw json.RawMessage) (any, *RPCError) {
	operation := r.getOperation(operationID)
	if operation == nil {
		return nil, rpcError("not_found", "operation not found", false)
	}
	var p struct {
		LineOffset int `json:"lineOffset"`
		LineLimit  int `json:"lineLimit"`
	}
	_ = json.Unmarshal(raw, &p)
	if p.LineLimit <= 0 {
		p.LineLimit = 200
	}
	stdout, stderr := r.readLogs(operationID)
	text := stdout
	if !operation.Manifest.PTY && stderr != "" {
		text += stderr
	}
	lines := strings.Split(strings.TrimSuffix(text, "\n"), "\n")
	start := p.LineOffset
	if start < 0 {
		start = 0
	}
	if start > len(lines) {
		start = len(lines)
	}
	end := len(lines)
	if p.LineLimit < end-start {
		end = start + p.LineLimit
	}
	operation.mu.Lock()
	state := operation.Manifest.State
	operation.mu.Unlock()
	result := map[string]any{"state": state, "totalLines": len(lines)}
	setPage := func(page []string, nextOffset int) {
		result["lines"] = page
		result["output"] = strings.Join(page, "\n")
		result["nextOffset"] = nextOffset
	}
	fits := func() bool {
		// Match the tunnel's json.Marshal, including HTML escaping and both
		// copies of the log text (lines and output), not just raw log bytes.
		encoded, err := json.Marshal(result)
		return err == nil && len(encoded) <= processLogReadResultBudget
	}
	setPage(lines[start:start], start)
	for next := start; next < end; next++ {
		setPage(lines[start:next+1], next+1)
		if fits() {
			continue
		}
		if next > start {
			// Leave this entire line for the next page; do not skip it.
			setPage(lines[start:next], next)
			break
		}
		// A line that cannot fit on its own is an explicitly truncated preview.
		// Consume exactly that line so readers can continue to later lines.
		result["truncated"] = true
		line := lines[start]
		low, high := 0, len(line)
		for low < high {
			mid := low + (high-low+1)/2
			for mid < len(line) && !utf8.RuneStart(line[mid]) {
				mid++
			}
			setPage([]string{line[:mid]}, start+1)
			if fits() {
				low = mid
			} else {
				high = mid - 1
				for high > low && !utf8.RuneStart(line[high]) {
					high--
				}
			}
		}
		setPage([]string{line[:low]}, start+1)
		break
	}
	return result, nil
}
func (r *Runtime) processInput(operationID string, raw json.RawMessage) (any, *RPCError) {
	operation := r.getOperation(operationID)
	if operation == nil {
		return nil, rpcError("not_found", "operation not found", false)
	}
	var params struct {
		InputSequence int64  `json:"inputSequence"`
		DataBase64    string `json:"dataBase64"`
	}
	if json.Unmarshal(raw, &params) != nil {
		return nil, rpcError("invalid_request", "bad input", false)
	}
	response, err := sendWorkerControl(r.operationDir(operationID), workerControl{Action: "input", InputSequence: params.InputSequence, DataBase64: params.DataBase64})
	if err != nil {
		return nil, rpcError("io_error", err.Error(), true)
	}
	_ = r.refreshOperation(operation)
	return map[string]any{"accepted": !response.Duplicate, "duplicate": response.Duplicate}, nil
}
func (r *Runtime) processStdinClose(operationID string) (any, *RPCError) {
	operation := r.getOperation(operationID)
	if operation == nil {
		return nil, rpcError("not_found", "operation not found", false)
	}
	if _, err := sendWorkerControl(r.operationDir(operationID), workerControl{Action: "stdin.close"}); err != nil {
		// A short-lived worker removes its socket as it exits. Closing stdin is
		// already complete in that case, so use the manifest as the source of
		// truth rather than surfacing the expected socket race as an I/O error.
		if refreshErr := r.refreshOperation(operation); refreshErr == nil {
			operation.mu.Lock()
			terminal := terminalState(operation.Manifest.State)
			operation.mu.Unlock()
			if terminal {
				return map[string]any{"closed": true}, nil
			}
		}
		return nil, rpcError("io_error", err.Error(), true)
	}
	return map[string]any{"closed": true}, nil
}
func (r *Runtime) processResize(operationID string, raw json.RawMessage) (any, *RPCError) {
	if r.getOperation(operationID) == nil {
		return nil, rpcError("not_found", "operation not found", false)
	}
	var params struct {
		Cols uint16 `json:"cols"`
		Rows uint16 `json:"rows"`
	}
	if json.Unmarshal(raw, &params) != nil || params.Cols == 0 || params.Rows == 0 {
		return nil, rpcError("invalid_request", "cols and rows required", false)
	}
	if _, err := sendWorkerControl(r.operationDir(operationID), workerControl{Action: "resize", Cols: params.Cols, Rows: params.Rows}); err != nil {
		return nil, rpcError("io_error", err.Error(), true)
	}
	return map[string]any{"resized": true}, nil
}
func (r *Runtime) processSignal(operationID string, raw json.RawMessage) (any, *RPCError) {
	if r.getOperation(operationID) == nil {
		return nil, rpcError("not_found", "operation not found", false)
	}
	var params struct {
		Signal string `json:"signal"`
	}
	_ = json.Unmarshal(raw, &params)
	if !validSignal(params.Signal) {
		return nil, rpcError("invalid_request", "unsupported signal", false)
	}
	if _, err := sendWorkerControl(r.operationDir(operationID), workerControl{Action: "signal", Signal: params.Signal}); err != nil {
		return nil, rpcError("io_error", err.Error(), true)
	}
	return map[string]any{"signaled": true}, nil
}
func (r *Runtime) processCancel(operationID string, raw json.RawMessage) (any, *RPCError) {
	var p struct {
		GraceMS int `json:"graceMs"`
	}
	_ = json.Unmarshal(raw, &p)
	if p.GraceMS <= 0 {
		p.GraceMS = 5000
	}
	if _, err := r.processSignal(operationID, json.RawMessage(`{"signal":"SIGTERM"}`)); err != nil {
		return nil, err
	}
	operation := r.getOperation(operationID)
	select {
	case <-operation.done:
		return operation.result(), nil
	case <-time.After(time.Duration(p.GraceMS) * time.Millisecond):
		_, _ = r.processSignal(operationID, json.RawMessage(`{"signal":"SIGKILL"}`))
		<-operation.done
		return operation.result(), nil
	}
}
func (r *Runtime) processDestroy(operationID string, raw json.RawMessage) (any, *RPCError) {
	operation := r.getOperation(operationID)
	if operation == nil {
		return nil, rpcError("not_found", "operation not found", false)
	}
	var p struct {
		Force bool `json:"force"`
	}
	_ = json.Unmarshal(raw, &p)
	operation.mu.Lock()
	state := operation.Manifest.State
	operation.mu.Unlock()
	if (state == "running" || state == "starting") && !p.Force {
		return nil, rpcError("invalid_state", "running operation requires force", false)
	}
	if (state == "running" || state == "starting") && p.Force {
		_, _ = r.processCancel(operationID, json.RawMessage(`{"graceMs":1000}`))
	}
	r.mu.Lock()
	delete(r.operations, operationID)
	r.mu.Unlock()
	_ = os.RemoveAll(r.operationDir(operationID))
	return map[string]any{"destroyed": true}, nil
}

func (r *Runtime) uploadBegin(operationID string, raw json.RawMessage, streams StreamSink) (any, *RPCError) {
	if !validOperationID(operationID) || streams == nil {
		return nil, rpcError("invalid_request", "valid operationId and upload stream required", false)
	}
	var p struct {
		WorkspaceID string `json:"workspaceId"`
		Path        string `json:"path"`
		SHA256      string `json:"sha256"`
		Size        int64  `json:"size"`
		Mode        uint32 `json:"mode"`
		Replace     bool   `json:"replace"`
	}
	if json.Unmarshal(raw, &p) != nil || p.Path == "" || p.Size < 0 || p.Size > 1<<30 {
		return nil, rpcError("invalid_request", "invalid upload", false)
	}
	path, failure := resolveDevicePath(p.Path)
	if failure != nil {
		return nil, failure
	}
	p.Path = path
	r.mu.Lock()
	if existing := r.uploads[operationID]; existing != nil {
		r.mu.Unlock()
		existing.mu.Lock()
		defer existing.mu.Unlock()
		if existing.Replace != p.Replace || existing.WorkspaceID != p.WorkspaceID || existing.Mode != os.FileMode(p.Mode) || existing.Path != p.Path || existing.Size != p.Size || existing.SHA256 != p.SHA256 {
			return nil, rpcError("operation_conflict", "upload operation conflicts", false)
		}
		streamID := newID("st")
		if existing.State == "collision" {
			return nil, destinationExists()
		}
		if err := streams.OpenUpload(streamID, operationID, existing.AcceptedOffset); err != nil {
			return nil, fileError(err)
		}
		return map[string]any{"operationId": operationID, "streamId": streamID, "acceptedOffset": existing.AcceptedOffset, "state": existing.State}, nil
	}
	defer r.mu.Unlock()
	if !p.Replace {
		if _, err := os.Lstat(p.Path); err == nil {
			return nil, destinationExists()
		} else if !os.IsNotExist(err) {
			return nil, fileError(err)
		}
	}
	if err := os.MkdirAll(filepath.Dir(p.Path), 0o755); err != nil {
		return nil, fileError(err)
	}
	staging, err := os.CreateTemp(filepath.Dir(p.Path), ".nia-upload-*")
	if err != nil {
		return nil, fileError(err)
	}
	upload := &Upload{OperationID: operationID, WorkspaceID: p.WorkspaceID, Path: p.Path, StagingPath: staging.Name(), Size: p.Size, SHA256: p.SHA256, Mode: os.FileMode(p.Mode), Replace: p.Replace, State: "receiving", UpdatedAt: time.Now(), file: staging}
	r.uploads[operationID] = upload
	_ = r.persistUpload(upload)
	streamID := newID("st")
	if err := streams.OpenUpload(streamID, operationID, 0); err != nil {
		return nil, rpcError("io_error", err.Error(), true)
	}
	return map[string]any{"operationId": operationID, "streamId": streamID, "acceptedOffset": 0, "state": "receiving"}, nil
}
func (r *Runtime) AcceptUpload(operationID string, offset int64, payload []byte, fin bool) *RPCError {
	r.mu.Lock()
	upload := r.uploads[operationID]
	r.mu.Unlock()
	if upload == nil {
		return rpcError("not_found", "upload not found", false)
	}
	upload.mu.Lock()
	defer upload.mu.Unlock()
	if upload.file == nil {
		return rpcError("invalid_request", "upload is not receiving", false)
	}
	if offset != upload.AcceptedOffset {
		return rpcError("offset_mismatch", fmt.Sprintf("expected offset %d", upload.AcceptedOffset), false)
	}
	if int64(len(payload)) > upload.Size-upload.AcceptedOffset {
		return rpcError("offset_mismatch", "upload exceeds declared size", false)
	}
	if _, err := upload.file.Write(payload); err != nil {
		return fileError(err)
	}
	upload.AcceptedOffset += int64(len(payload))
	upload.UpdatedAt = time.Now()
	if fin {
		_ = upload.file.Sync()
		_ = upload.file.Close()
		upload.file = nil
		upload.State = "sealed"
	}
	_ = r.persistUpload(upload)
	return nil
}
func (r *Runtime) uploadStatus(operationID string) (any, *RPCError) {
	r.mu.Lock()
	upload := r.uploads[operationID]
	r.mu.Unlock()
	if upload == nil {
		return nil, rpcError("not_found", "upload not found", false)
	}
	upload.mu.Lock()
	defer upload.mu.Unlock()
	return map[string]any{"operationId": operationID, "acceptedOffset": upload.AcceptedOffset, "state": upload.State, "size": upload.Size}, nil
}
func (r *Runtime) uploadCommit(operationID string) (any, *RPCError) {
	r.mu.Lock()
	upload := r.uploads[operationID]
	r.mu.Unlock()
	if upload == nil {
		return nil, rpcError("not_found", "upload not found", false)
	}
	upload.mu.Lock()
	defer upload.mu.Unlock()
	if upload.State == "committed" {
		return map[string]any{"committed": true, "path": upload.Path}, nil
	}
	if upload.State == "collision" {
		return nil, destinationExists()
	}
	if upload.AcceptedOffset != upload.Size {
		return nil, rpcError("offset_mismatch", "upload size is incomplete", false)
	}
	if upload.file != nil {
		_ = upload.file.Sync()
		_ = upload.file.Close()
		upload.file = nil
	}
	file, err := os.Open(upload.StagingPath)
	if err != nil {
		return nil, fileError(err)
	}
	hash := sha256.New()
	_, err = io.Copy(hash, file)
	_ = file.Close()
	if err != nil {
		return nil, fileError(err)
	}
	if hex.EncodeToString(hash.Sum(nil)) != strings.ToLower(upload.SHA256) {
		return nil, rpcError("integrity_mismatch", "upload SHA-256 mismatch", false)
	}
	if upload.Mode != 0 {
		if err := os.Chmod(upload.StagingPath, upload.Mode); err != nil {
			return nil, fileError(err)
		}
	}
	if err = placeUpload(upload.StagingPath, upload.Path, upload.Replace); err != nil {
		if !upload.Replace && os.IsExist(err) {
			_ = removeUploadStaging(upload.StagingPath)
			upload.State = "collision"
			upload.UpdatedAt = time.Now()
			_ = r.persistUpload(upload)
			return nil, destinationExists()
		}
		return nil, fileError(err)
	}
	if dir, err := os.Open(filepath.Dir(upload.Path)); err == nil {
		_ = dir.Sync()
		_ = dir.Close()
	}
	upload.State = "committed"
	upload.UpdatedAt = time.Now()
	_ = r.persistUpload(upload)
	return map[string]any{"committed": true, "path": upload.Path}, nil
}
func (r *Runtime) uploadAbort(operationID string) (any, *RPCError) {
	r.mu.Lock()
	upload := r.uploads[operationID]
	delete(r.uploads, operationID)
	r.mu.Unlock()
	if upload == nil {
		return map[string]any{"aborted": true}, nil
	}
	upload.mu.Lock()
	if upload.file != nil {
		_ = upload.file.Close()
	}
	_ = removeUploadStaging(upload.StagingPath)
	upload.State = "aborted"
	upload.mu.Unlock()
	_ = os.Remove(r.uploadManifestPath(operationID))
	return map[string]any{"aborted": true}, nil
}
func (r *Runtime) downloadOpen(raw json.RawMessage, streams StreamSink) (any, *RPCError) {
	var p struct {
		Path   string `json:"path"`
		Offset int64  `json:"offset"`
		Length int64  `json:"length"`
	}
	if json.Unmarshal(raw, &p) != nil || p.Path == "" || p.Offset < 0 || streams == nil {
		return nil, rpcError("invalid_request", "invalid download", false)
	}
	path, failure := resolveDevicePath(p.Path)
	if failure != nil {
		return nil, failure
	}
	p.Path = path
	info, err := os.Stat(p.Path)
	if err != nil {
		return nil, fileError(err)
	}
	if info.IsDir() {
		return nil, rpcError("is_directory", "path is a directory", false)
	}
	if !info.Mode().IsRegular() {
		return nil, rpcError("io_error", "path is not a regular file", false)
	}
	if p.Offset > info.Size() {
		return nil, rpcError("offset_mismatch", "offset exceeds file size", false)
	}
	streamID := newID("st")
	if err = streams.OpenDownload(streamID, p.Path, p.Offset, p.Length); err != nil {
		return nil, fileError(err)
	}
	return map[string]any{"path": path, "streamId": streamID, "size": info.Size(), "modifiedAt": info.ModTime().UnixMilli(), "offset": p.Offset}, nil
}
func (r *Runtime) bundleInstall(operationID string, raw json.RawMessage) (any, *RPCError) {
	var p struct {
		UploadOperationID, TargetDirectory, Format string
		Replace                                    bool
	}
	if json.Unmarshal(raw, &p) != nil || !validOperationID(p.UploadOperationID) || p.TargetDirectory == "" || p.Format != "zip" {
		return nil, rpcError("invalid_request", "invalid bundle install", false)
	}
	r.mu.Lock()
	upload := r.uploads[p.UploadOperationID]
	r.mu.Unlock()
	if upload == nil || upload.State != "committed" {
		return nil, rpcError("invalid_state", "bundle upload is not committed", false)
	}
	staging := p.TargetDirectory + ".nia-staging-" + newID("bundle")
	if err := extractZipSafe(upload.Path, staging); err != nil {
		_ = os.RemoveAll(staging)
		return nil, rpcError("path_invalid", err.Error(), false)
	}
	if !p.Replace {
		if _, err := os.Stat(p.TargetDirectory); err == nil {
			_ = os.RemoveAll(staging)
			return nil, rpcError("already_exists", "target exists", false)
		}
	}
	backup := p.TargetDirectory + ".nia-old-" + newID("bundle")
	if p.Replace {
		_ = os.Rename(p.TargetDirectory, backup)
	}
	if err := os.Rename(staging, p.TargetDirectory); err != nil {
		_ = os.Rename(backup, p.TargetDirectory)
		return nil, rpcError("io_error", err.Error(), false)
	}
	_ = os.RemoveAll(backup)
	return map[string]any{"committed": true, "targetDirectory": p.TargetDirectory}, nil
}

func credentialProject(raw json.RawMessage) (any, *RPCError) {
	var p struct {
		WorkspaceID string `json:"workspaceId"`
		Files       []struct {
			Path, ContentBase64 string
			Mode                uint32 `json:"mode"`
		} `json:"files"`
	}
	if json.Unmarshal(raw, &p) != nil {
		return nil, rpcError("invalid_request", "invalid credential projection", false)
	}
	for _, file := range p.Files {
		data, err := base64.StdEncoding.DecodeString(file.ContentBase64)
		if err != nil {
			return nil, rpcError("invalid_request", "bad credential base64", false)
		}
		if err = os.MkdirAll(filepath.Dir(file.Path), 0o700); err != nil {
			return nil, rpcError("io_error", err.Error(), false)
		}
		tmp := file.Path + ".tmp"
		mode := os.FileMode(file.Mode)
		if mode == 0 {
			mode = 0o600
		}
		if err = os.WriteFile(tmp, data, mode); err != nil {
			return nil, rpcError("io_error", err.Error(), false)
		}
		if err = os.Rename(tmp, file.Path); err != nil {
			return nil, rpcError("io_error", err.Error(), false)
		}
	}
	return map[string]any{"projected": len(p.Files)}, nil
}
func credentialClear(raw json.RawMessage) (any, *RPCError) {
	var p struct {
		Paths []string `json:"paths"`
	}
	_ = json.Unmarshal(raw, &p)
	for _, path := range p.Paths {
		_ = os.Remove(path)
	}
	return map[string]any{"cleared": len(p.Paths)}, nil
}

func (r *Runtime) reconcileResult() map[string]any {
	r.mu.Lock()
	defer r.mu.Unlock()
	operations := make([]map[string]any, 0, len(r.operations))
	for _, operation := range r.operations {
		operations = append(operations, operation.result())
	}
	uploads := make([]map[string]any, 0, len(r.uploads))
	for _, upload := range r.uploads {
		upload.mu.Lock()
		uploads = append(uploads, map[string]any{"operationId": upload.OperationID, "workspaceId": upload.WorkspaceID, "state": upload.State, "acceptedOffset": upload.AcceptedOffset})
		upload.mu.Unlock()
	}
	pending := r.nextEventSequence + 1
	if len(r.events) > 0 {
		pending = r.events[0].Sequence
	}
	return map[string]any{"runtimeInstanceId": r.instanceID, "operations": operations, "pendingEventSequenceFrom": pending, "activeUploads": uploads}
}
func (r *Runtime) cleanup() map[string]any {
	cutoff := time.Now().Add(-operationRetention)
	removed := 0
	r.mu.Lock()
	for id, operation := range r.operations {
		operation.mu.Lock()
		finished := operation.Manifest.FinishedAt
		operation.mu.Unlock()
		if finished != nil && finished.Before(cutoff) {
			delete(r.operations, id)
			_ = os.RemoveAll(r.operationDir(id))
			removed++
		}
	}
	for id, upload := range r.uploads {
		upload.mu.Lock()
		stale := upload.State != "committed" && upload.UpdatedAt.Before(time.Now().Add(-time.Hour))
		path := upload.StagingPath
		upload.mu.Unlock()
		if stale {
			delete(r.uploads, id)
			_ = os.Remove(path)
			_ = os.Remove(r.uploadManifestPath(id))
			removed++
		}
	}
	r.mu.Unlock()
	return map[string]any{"removed": removed}
}

func (r *Runtime) emit(name, operationID string, data map[string]any) Event {
	r.mu.Lock()
	if name == mcpCatalogEvent {
		// Catalogs are replaceable snapshots, not operation completions.
		// Keep only the newest snapshot across offline changes and reconnects.
		kept := r.events[:0]
		for _, event := range r.events {
			if event.Name != mcpCatalogEvent {
				kept = append(kept, event)
			}
		}
		clear(r.events[len(kept):])
		r.events = kept
	}
	r.nextEventSequence++
	event := Event{ID: newID("ev"), Sequence: r.nextEventSequence, Name: name, OperationID: operationID, Data: data}
	r.events = append(r.events, event)
	_ = r.persistEventsLocked()
	r.mu.Unlock()
	select {
	case r.eventNotify <- struct{}{}:
	default:
	}
	return event
}
func (r *Runtime) getOperation(id string) *Operation {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.operations[id]
}
func (r *Runtime) operationDir(id string) string { return filepath.Join(r.root, "operations", id) }
func (r *Runtime) manifestPath(id string) string {
	return filepath.Join(r.operationDir(id), "manifest.json")
}
func (r *Runtime) logPaths(id string) (string, string) {
	dir := r.operationDir(id)
	_ = os.MkdirAll(dir, 0o700)
	return filepath.Join(dir, "stdout.log"), filepath.Join(dir, "stderr.log")
}
func (r *Runtime) readLogs(id string) (string, string) {
	stdoutPath, stderrPath := r.logPaths(id)
	stdout, _ := os.ReadFile(stdoutPath)
	stderr, _ := os.ReadFile(stderrPath)
	return string(stdout), string(stderr)
}

// Bound captured output before loading it and account for Go JSON escaping
// before marshaling the reply. The two logs share the remaining result budget.
func readRPCLog(path string, budget *int) (string, *RPCError) {
	tooLarge := func() (string, *RPCError) {
		return "", rpcError("resource_exhausted", "process output exceeds the RPC result limit", false)
	}
	if *budget < 0 {
		return tooLarge()
	}
	file, err := os.Open(path)
	if os.IsNotExist(err) {
		return "", nil
	}
	if err != nil {
		return "", fileError(err)
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return "", fileError(err)
	}
	if info.Size() > int64(*budget) {
		return tooLarge()
	}
	raw, err := io.ReadAll(io.LimitReader(file, int64(*budget)+1))
	if err != nil {
		return "", fileError(err)
	}
	if len(raw) > *budget {
		return tooLarge()
	}
	text := string(raw)
	for remaining := text; len(remaining) > 0; {
		size, cost := rpcTextRuneCost(remaining)
		*budget -= cost
		if *budget < 0 {
			return tooLarge()
		}
		remaining = remaining[size:]
	}
	return text, nil
}

func (r *Runtime) persistOperation(operation *Operation) error {
	operation.mu.Lock()
	data, err := json.MarshalIndent(operation.Manifest, "", "  ")
	operation.mu.Unlock()
	if err != nil {
		return err
	}
	dir := r.operationDir(operation.Manifest.OperationID)
	if err = os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	tmp := r.manifestPath(operation.Manifest.OperationID) + ".tmp"
	if err = os.WriteFile(tmp, data, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, r.manifestPath(operation.Manifest.OperationID))
}
func (r *Runtime) uploadManifestPath(id string) string {
	return filepath.Join(r.root, "uploads", id+".json")
}
func (r *Runtime) persistUpload(upload *Upload) error {
	data, err := json.MarshalIndent(upload, "", "  ")
	if err != nil {
		return err
	}
	tmp := r.uploadManifestPath(upload.OperationID) + ".tmp"
	if err = os.WriteFile(tmp, data, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, r.uploadManifestPath(upload.OperationID))
}
func (r *Runtime) persistEventsLocked() error {
	data, err := json.MarshalIndent(struct {
		Next   int64   `json:"next"`
		Events []Event `json:"events"`
	}{r.nextEventSequence, r.events}, "", "  ")
	if err != nil {
		return err
	}
	tmp := filepath.Join(r.root, "events.json.tmp")
	if err = os.WriteFile(tmp, data, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, filepath.Join(r.root, "events.json"))
}
func (r *Runtime) reconcileDisk() error {
	entries, _ := os.ReadDir(filepath.Join(r.root, "operations"))
	for _, entry := range entries {
		data, err := os.ReadFile(filepath.Join(r.root, "operations", entry.Name(), "manifest.json"))
		if err != nil {
			continue
		}
		var manifest Manifest
		if json.Unmarshal(data, &manifest) != nil {
			continue
		}
		if manifest.State == "running" || manifest.State == "starting" || manifest.State == "accepted" {
			if !workerHealthy(filepath.Join(r.root, "operations", entry.Name())) {
				manifest.State = "lost"
				manifest.Signal = "runtime_restarted"
				now := time.Now()
				manifest.FinishedAt = &now
				manifest.UpdatedAt = now
			}
		}
		operation := &Operation{Manifest: manifest, done: make(chan struct{})}
		if terminalState(manifest.State) {
			close(operation.done)
		}
		r.operations[manifest.OperationID] = operation
		_ = r.persistOperation(operation)
		if !terminalState(manifest.State) || manifest.CompletionEventID == "" {
			go r.watchOperation(operation)
		}
	}
	if data, err := os.ReadFile(filepath.Join(r.root, "events.json")); err == nil {
		var persisted struct {
			Next   int64   `json:"next"`
			Events []Event `json:"events"`
		}
		if json.Unmarshal(data, &persisted) == nil {
			r.nextEventSequence = persisted.Next
			r.events = persisted.Events
		}
	}
	uploadEntries, _ := filepath.Glob(filepath.Join(r.root, "uploads", "*.json"))
	for _, path := range uploadEntries {
		data, err := os.ReadFile(path)
		if err != nil {
			continue
		}
		var upload Upload
		if json.Unmarshal(data, &upload) != nil {
			continue
		}
		if upload.State == "receiving" {
			if file, err := os.OpenFile(upload.StagingPath, os.O_APPEND|os.O_WRONLY, 0o600); err == nil {
				upload.file = file
			}
		}
		r.uploads[upload.OperationID] = &upload
	}
	return nil
}

func extractZipSafe(source, target string) error {
	reader, err := zip.OpenReader(source)
	if err != nil {
		return err
	}
	defer reader.Close()
	if err = os.MkdirAll(target, 0o755); err != nil {
		return err
	}
	cleanTarget := filepath.Clean(target) + string(os.PathSeparator)
	for _, entry := range reader.File {
		name := filepath.Clean(entry.Name)
		if filepath.IsAbs(name) || strings.HasPrefix(name, "..") || !strings.HasPrefix(filepath.Join(target, name), cleanTarget) {
			return fmt.Errorf("unsafe zip entry %q", entry.Name)
		}
		if entry.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("symlink entry rejected: %s", entry.Name)
		}
		destination := filepath.Join(target, name)
		if entry.FileInfo().IsDir() {
			if err = os.MkdirAll(destination, entry.Mode().Perm()); err != nil {
				return err
			}
			continue
		}
		if err = os.MkdirAll(filepath.Dir(destination), 0o755); err != nil {
			return err
		}
		input, err := entry.Open()
		if err != nil {
			return err
		}
		output, err := os.OpenFile(destination, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, entry.Mode().Perm())
		if err != nil {
			input.Close()
			return err
		}
		_, copyErr := io.Copy(output, input)
		closeErr := output.Close()
		input.Close()
		if copyErr != nil {
			return copyErr
		}
		if closeErr != nil {
			return closeErr
		}
	}
	return nil
}
func digestJSON(raw []byte) string { sum := sha256.Sum256(raw); return hex.EncodeToString(sum[:]) }
func newID(prefix string) string {
	return prefix + "_" + strconv.FormatInt(time.Now().UnixNano(), 36) + "_" + strconv.Itoa(os.Getpid())
}
