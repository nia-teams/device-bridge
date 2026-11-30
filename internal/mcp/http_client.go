package mcp

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"mime"
	"net/http"
	"strings"
	"sync"
)

type httpClient struct {
	cfg                 serverConfig
	client              *http.Client
	configuredSessionID string

	mu      sync.Mutex
	session httpSession
	init    initialization
}

type httpSession struct {
	id              string
	protocolVersion string
	generation      uint64
}

func newHTTPClient(cfg serverConfig) *httpClient {
	var sessionID string
	for name, value := range cfg.Headers {
		if strings.EqualFold(name, "Mcp-Session-Id") {
			sessionID = value
		}
	}
	return &httpClient{cfg: cfg, configuredSessionID: sessionID, session: httpSession{id: sessionID}, client: &http.Client{
		Transport: http.DefaultTransport.(*http.Transport).Clone(),
		// Do not forward user-configured credentials or silently rewrite POST
		// requests on redirect. The configured endpoint is the trust boundary.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}
}

func (c *httpClient) rpc(ctx context.Context, key string, msg rpcMessage, raw json.RawMessage) (json.RawMessage, error) {
	if msg.Method == "initialize" {
		return c.initialize(ctx, key, msg.ID, raw)
	}
	c.mu.Lock()
	session := c.session
	handled := c.init.pending != nil || c.init.result != nil
	c.mu.Unlock()
	if msg.Method == "notifications/initialized" && len(msg.ID) == 0 && handled {
		return nil, nil
	}
	payload, sessionID, err := c.post(ctx, session, key, raw)
	if err == nil && sessionID != "" && sessionID != session.id {
		c.mu.Lock()
		if c.session.generation == session.generation {
			c.session.id = sessionID
			c.session.generation++
			c.init.result = nil
		}
		c.mu.Unlock()
	}
	return payload, err
}

func (c *httpClient) initialize(ctx context.Context, key string, id, raw json.RawMessage) (json.RawMessage, error) {
	result, err := c.init.begin(ctx, &c.mu)
	if err != nil {
		return nil, err
	}
	if result != nil {
		return replayInitResult(id, result), nil
	}
	defer func() {
		c.mu.Lock()
		c.init.finish()
		c.mu.Unlock()
	}()

	// Only an explicit configuration header may accompany initialize.
	c.mu.Lock()
	session := httpSession{id: c.configuredSessionID, generation: c.session.generation}
	c.mu.Unlock()
	payload, sessionID, err := c.post(ctx, session, key, raw)
	if err != nil {
		return nil, err
	}
	result = responseResult(payload)
	if result == nil {
		return payload, nil // A JSON-RPC error is not a completed handshake.
	}
	var initialized struct {
		ProtocolVersion string `json:"protocolVersion"`
	}
	_ = json.Unmarshal(result, &initialized)
	if sessionID != "" {
		session.id = sessionID
	}
	session.protocolVersion = initialized.ProtocolVersion
	c.mu.Lock()
	if c.session.generation != session.generation {
		c.mu.Unlock()
		return nil, errUnavailable
	}
	session.generation++
	c.session = session
	c.mu.Unlock()

	if _, _, err := c.post(ctx, session, "", json.RawMessage(initializedNotification)); err != nil {
		// Do not reuse a session whose handshake did not complete.
		c.resetSession(session.generation)
		return nil, fmt.Errorf("MCP HTTP initialized notification failed: %w", err)
	}
	c.mu.Lock()
	if c.session.generation != session.generation {
		c.mu.Unlock()
		return nil, errUnavailable
	}
	c.init.result = result
	c.mu.Unlock()
	return replayInitResult(id, result), nil
}

// post uses a fixed snapshot so late responses can only expire the session
// generation to which the request belonged.
func (c *httpClient) post(ctx context.Context, session httpSession, key string, raw json.RawMessage) (json.RawMessage, string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.cfg.URL, bytes.NewReader(raw))
	if err != nil {
		return nil, "", fmt.Errorf("invalid MCP HTTP request")
	}
	for name, value := range c.cfg.Headers {
		req.Header.Set(name, value)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	req.Header.Del("Mcp-Session-Id")
	if session.id != "" {
		req.Header.Set("Mcp-Session-Id", session.id)
	}
	req.Header.Del("MCP-Protocol-Version")
	if session.protocolVersion != "" {
		req.Header.Set("MCP-Protocol-Version", session.protocolVersion)
	}

	response, err := c.client.Do(req)
	if err != nil {
		// net/http errors can contain the configured URL or header names.
		return nil, "", fmt.Errorf("MCP HTTP request failed")
	}
	defer response.Body.Close()
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		if response.StatusCode == http.StatusNotFound && session.id != "" {
			c.resetSession(session.generation)
		}
		return nil, "", fmt.Errorf("MCP HTTP server returned status %d", response.StatusCode)
	}
	id := response.Header.Get("Mcp-Session-Id")
	if key == "" {
		return nil, id, nil // Includes 202/204 responses to notifications.
	}
	mediaType, _, _ := mime.ParseMediaType(response.Header.Get("Content-Type"))
	var payload json.RawMessage
	switch mediaType {
	case "application/json":
		payload, err = io.ReadAll(io.LimitReader(response.Body, maxMessageBytes+1))
		if err != nil || len(payload) > maxMessageBytes || !matchesResponse(payload, key) {
			return nil, "", fmt.Errorf("MCP HTTP server did not return a matching JSON-RPC response")
		}
	case "text/event-stream":
		payload, err = readSSE(response.Body, key)
		if err != nil {
			return nil, "", err
		}
	default:
		return nil, "", fmt.Errorf("unsupported MCP HTTP response content type")
	}
	return payload, id, nil
}

// resetSession ignores failures from requests made before a session change.
func (c *httpClient) resetSession(generation uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.session.generation == generation {
		c.session = httpSession{generation: generation + 1}
		c.init.result = nil
	}
}

func matchesResponse(raw []byte, key string) bool {
	var msg rpcMessage
	if json.Unmarshal(raw, &msg) != nil || !msg.isResponse() {
		return false
	}
	actual, ok := idKey(msg.ID)
	return ok && actual == key
}

func readSSE(body io.Reader, key string) (json.RawMessage, error) {
	scanner := bufio.NewScanner(body)
	scanner.Buffer(make([]byte, 4096), maxMessageBytes)
	var event bytes.Buffer
	for scanner.Scan() {
		line := scanner.Bytes()
		if len(line) == 0 {
			if matchesResponse(event.Bytes(), key) {
				return bytes.Clone(event.Bytes()), nil
			}
			event.Reset()
			continue
		}
		field, value, _ := bytes.Cut(line, []byte(":"))
		if string(field) == "data" {
			value = bytes.TrimPrefix(value, []byte(" "))
			if event.Len()+len(value)+1 > maxMessageBytes {
				return nil, fmt.Errorf("MCP SSE event exceeds size limit")
			}
			event.Write(value)
			event.WriteByte('\n')
		}
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("read MCP SSE stream: %w", err)
	}
	if matchesResponse(event.Bytes(), key) {
		return bytes.Clone(event.Bytes()), nil
	}
	return nil, fmt.Errorf("MCP SSE stream ended without a matching JSON-RPC response")
}
