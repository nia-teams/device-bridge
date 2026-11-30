package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestHTTPProxyJSONSSEAndSession(t *testing.T) {
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "POST" || r.Header.Get("Accept") != "application/json, text/event-stream" || r.Header.Get("Content-Type") != "application/json" || r.Header.Get("Authorization") != "Bearer local" {
			t.Errorf("unexpected request: %s %v", r.Method, r.Header)
		}
		var msg rpcMessage
		if err := json.NewDecoder(r.Body).Decode(&msg); err != nil {
			t.Error(err)
			return
		}
		if msg.Method != "initialize" && (r.Header.Get("Mcp-Session-Id") != "test-session" || r.Header.Get("MCP-Protocol-Version") != "2025-06-18") {
			t.Errorf("session or version not replayed: %v", r.Header)
		}
		switch msg.Method {
		case "initialize":
			if r.Header.Get("Mcp-Session-Id") != "" {
				t.Error("new HTTP instance reused the old session")
			}
			w.Header().Set("Mcp-Session-Id", "test-session")
			w.Header().Set("Content-Type", "application/json; charset=utf-8")
			fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%s,"result":{"protocolVersion":"2025-06-18"}}`, msg.ID)
		case "notifications/initialized":
			w.WriteHeader(http.StatusAccepted)
		case "notifications/test":
			w.WriteHeader(http.StatusNoContent)
		case "tools/list":
			w.Header().Set("Content-Type", "text/event-stream")
			fmt.Fprintf(w, ": keepalive\r\nid: 7\r\ndata: {\"jsonrpc\":\"2.0\",\"id\":\"other\",\"result\":{}}\r\n\r\nevent: message\r\ndata: {\"jsonrpc\":\"2.0\",\r\ndata: \"id\":%s,\"error\":{\"code\":-32601,\"message\":\"unsupported\"}}\r\n\r\n", msg.ID)
			w.(http.Flusher).Flush()
			<-r.Context().Done() // Real SSE streams needn't close to complete the POST.
		case "tools/call":
			<-r.Context().Done()
		}
	}))
	defer s.Close()
	path := filepath.Join(t.TempDir(), "mcp.json")
	writeConfig(t, path, fmt.Sprintf(`{"mcpServers":{"http":{"url":%q,"headers":{"Authorization":"Bearer local"}}}}`, s.URL))
	m := testManager(t, path)
	call := func(raw string) json.RawMessage {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		result, err := m.RPC(ctx, "http", json.RawMessage(raw))
		if err != nil {
			t.Fatal(err)
		}
		return result
	}
	init := `{"jsonrpc":"2.0","id":42,"method":"initialize"}`
	if raw := call(init); !strings.Contains(string(raw), `"protocolVersion":"2025-06-18"`) {
		t.Fatal(string(raw))
	}
	for _, reply := range []string{"initialized", "test"} {
		if raw := call(fmt.Sprintf(`{"jsonrpc":"2.0","method":"notifications/%s"}`, reply)); raw != nil {
			t.Fatalf("notification result = %s", raw)
		}
	}
	if raw := call(`{"jsonrpc":"2.0","id":"list","method":"tools/list"}`); !strings.Contains(string(raw), `"error":{"code":-32601`) {
		t.Fatal(string(raw))
	}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if _, err := m.RPC(ctx, "http", json.RawMessage(`{"jsonrpc":"2.0","id":1,"method":"tools/call"}`)); err == nil || err.Code != "deadline_exceeded" {
		t.Fatalf("deadline error = %#v", err)
	}
	m.Reload(context.Background(), "http")
	call(init)
}

type failingSSEReader struct{ err error }

func (r failingSSEReader) Read([]byte) (int, error) { return 0, r.err }

func TestSSEFlushesOnEOFAndReturnsReadError(t *testing.T) {
	key, _ := idKey(json.RawMessage(`1`))
	for _, end := range []string{"", "\n", "\r\n"} {
		raw, err := readSSE(strings.NewReader("data: {\"jsonrpc\":\"2.0\",\n"+`data: "id":1.0,"result":{}}`+end), key)
		if err != nil || !json.Valid(raw) {
			t.Fatalf("SSE result=%s err=%v", raw, err)
		}
	}
	want := errors.New("read failed")
	if _, err := readSSE(failingSSEReader{want}, key); !errors.Is(err, want) {
		t.Fatalf("SSE error=%v, want %v", err, want)
	}
}

func TestHTTPStaleResponsesCannotOverwriteOrExpireSession(t *testing.T) {
	for _, staleStatus := range []int{http.StatusOK, http.StatusNotFound} {
		t.Run(fmt.Sprint(staleStatus), func(t *testing.T) {
			started, release := make(chan struct{}), make(chan struct{})
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var msg rpcMessage
				if err := json.NewDecoder(r.Body).Decode(&msg); err != nil {
					t.Error(err)
					return
				}
				session := r.Header.Get("Mcp-Session-Id")
				wantSession := "old"
				switch msg.Method {
				case "slow":
					close(started)
					select {
					case <-release:
					case <-r.Context().Done():
						return
					}
					w.Header().Set("Mcp-Session-Id", "stale")
				case "rotate":
					w.Header().Set("Mcp-Session-Id", "new")
				case "expire":
					wantSession = "new"
				case "verify-cleared":
					wantSession = ""
				}
				if session != wantSession {
					t.Errorf("%s session=%q, want %q", msg.Method, session, wantSession)
				}
				if msg.Method == "expire" || (msg.Method == "slow" && staleStatus == http.StatusNotFound) {
					w.WriteHeader(http.StatusNotFound)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%s,"result":{}}`, msg.ID)
			}))
			defer server.Close()
			client := newHTTPClient(serverConfig{URL: server.URL, Headers: map[string]string{"Mcp-Session-Id": "old"}})
			defer client.client.CloseIdleConnections()
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			call := func(method string) error {
				key, _ := idKey(json.RawMessage(`1`))
				_, err := client.rpc(ctx, key, rpcMessage{Method: method, ID: json.RawMessage(`1`)}, json.RawMessage(fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"method":%q}`, method)))
				return err
			}
			slow := make(chan error, 1)
			go func() { slow <- call("slow") }()
			select {
			case <-started:
			case <-ctx.Done():
				t.Fatal("slow request did not start")
			}
			if err := call("rotate"); err != nil {
				t.Fatal(err)
			}
			close(release)
			if err := <-slow; (err == nil) != (staleStatus == http.StatusOK) {
				t.Fatalf("stale response error = %v", err)
			}
			if err := call("expire"); err == nil {
				t.Fatal("404 was not reported")
			}
			if err := call("verify-cleared"); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestHTTPReloadClosesIdleConnection(t *testing.T) {
	idle, closed := make(chan struct{}, 1), make(chan struct{}, 1)
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"jsonrpc":"2.0","id":1,"result":{}}`)
	}))
	server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		switch state {
		case http.StateIdle:
			idle <- struct{}{}
		case http.StateClosed:
			closed <- struct{}{}
		}
	}
	server.Start()
	defer server.Close()
	path := filepath.Join(t.TempDir(), "mcp.json")
	writeConfig(t, path, fmt.Sprintf(`{"mcpServers":{"http":{"url":%q}}}`, server.URL))
	m := testManager(t, path)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if _, err := m.RPC(ctx, "http", json.RawMessage(`{"jsonrpc":"2.0","id":1,"method":"ping"}`)); err != nil {
		t.Fatal(err)
	}
	select {
	case <-idle:
	case <-ctx.Done():
		t.Fatal("HTTP connection did not become idle")
	}
	if _, _, err := m.Reload(ctx, "http"); err != nil {
		t.Fatal(err)
	}
	select {
	case <-closed:
	case <-ctx.Done():
		t.Fatal("HTTP connection stayed open after replacement")
	}
}

func TestHTTPStrictSingleInitialize(t *testing.T) {
	var mu sync.Mutex
	var sessionID, version string
	var sessions, notifications int
	notifyStarted, releaseNotify := make(chan struct{}), make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var msg rpcMessage
		if err := json.NewDecoder(r.Body).Decode(&msg); err != nil {
			t.Error(err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		sentSession := r.Header.Get("Mcp-Session-Id")
		sentVersion := r.Header.Get("MCP-Protocol-Version")
		mu.Lock()
		switch msg.Method {
		case "initialize":
			defer mu.Unlock()
			if sessionID != "" || sentSession != "" || sentVersion != "" {
				t.Errorf("unexpected initialize: active=%q session=%q version=%q", sessionID, sentSession, sentVersion)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			if string(msg.ID) == `"reject"` {
				w.Header().Set("Mcp-Session-Id", "not-a-session")
				fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%s,"error":{"code":-32600,"message":"Initialization rejected"}}`, msg.ID)
				return
			}
			sessions++
			sessionID, version = fmt.Sprintf("session-%d", sessions), fmt.Sprintf("2025-06-%02d", 17+sessions)
			w.Header().Set("Mcp-Session-Id", sessionID)
			fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%s,"result":{"protocolVersion":%q,"session":%q}}`, msg.ID, version, sessionID)
		case "notifications/initialized", "tools/list", "tools/call", "expire":
			if sessionID == "" || sentSession != sessionID || sentVersion != version {
				t.Errorf("%s: got session=%q version=%q, want %q %q", msg.Method, sentSession, sentVersion, sessionID, version)
				mu.Unlock()
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			if msg.Method == "notifications/initialized" {
				notifications++
				first := notifications == 1
				duplicate := notifications != sessions
				mu.Unlock()
				if duplicate {
					t.Error("duplicate upstream initialized notification")
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				if first {
					close(notifyStarted)
					select {
					case <-releaseNotify:
					case <-r.Context().Done():
						return
					}
				}
				w.WriteHeader(http.StatusAccepted)
				return
			}
			defer mu.Unlock()
			if msg.Method == "expire" {
				sessionID = ""
				w.WriteHeader(http.StatusNotFound)
				return
			}
			if notifications != sessions {
				t.Error("tools request before the handshake completed")
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%s,"result":{"session":%q}}`, msg.ID, sessionID)
		default:
			mu.Unlock()
			t.Errorf("unexpected method %q", msg.Method)
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer server.Close()
	path := filepath.Join(t.TempDir(), "mcp.json")
	writeConfig(t, path, fmt.Sprintf(`{"mcpServers":{"http":{"url":%q}}}`, server.URL))
	m := testManager(t, path)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if raw, err := m.RPC(ctx, "http", initRequest(`"reject"`)); err != nil || !strings.Contains(string(raw), "Initialization rejected") {
		t.Fatalf("initial rejection: response=%s err=%#v", raw, err)
	}

	burstDone := make(chan struct{})
	go func() {
		defer close(burstDone)
		initFromPods(t, ctx, m, "http")
	}()
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseNotify) }) }
	defer func() {
		release()
		<-burstDone
	}()
	select {
	case <-notifyStarted:
	case <-ctx.Done():
		t.Fatal("upstream initialization did not reach the notification")
	}
	short, stop := context.WithTimeout(ctx, 30*time.Millisecond)
	defer stop()
	if raw, err := m.RPC(short, "http", initRequest(`"impatient"`)); raw != nil || err == nil || err.Code != "deadline_exceeded" {
		t.Fatalf("waiting caller: response=%s err=%#v", raw, err)
	}
	if raw, err := m.RPC(ctx, "http", json.RawMessage(initializedNotification)); raw != nil || err != nil {
		t.Fatalf("notification during handshake: response=%s err=%#v", raw, err)
	}
	release()
	<-burstDone
	checkSession := func(number int) {
		t.Helper()
		want := fmt.Sprintf(`{"protocolVersion":"2025-06-%02d","session":"session-%d"}`, 17+number, number)
		for _, id := range []string{`"sequential"`, `-3.0`} {
			if got := initFromPod(t, ctx, m, "http", id); string(got) != want {
				t.Fatalf("pod %s result=%s, want %s", id, got, want)
			}
			for _, method := range []string{"tools/list", "tools/call"} {
				raw, err := m.RPC(ctx, "http", json.RawMessage(fmt.Sprintf(`{"jsonrpc":"2.0","id":%s,"method":%q}`, id, method)))
				if err != nil || string(responseResult(raw)) != fmt.Sprintf(`{"session":"session-%d"}`, number) {
					t.Fatalf("%s id=%s: response=%s err=%#v", method, id, raw, err)
				}
			}
		}
		mu.Lock()
		defer mu.Unlock()
		if sessions != number || notifications != number {
			t.Fatalf("upstream sessions=%d notifications=%d, want %d of each", sessions, notifications, number)
		}
	}
	checkSession(1)
	if _, err := m.RPC(ctx, "http", json.RawMessage(`{"jsonrpc":"2.0","id":1,"method":"expire"}`)); err == nil || !strings.Contains(err.Message, "404") {
		t.Fatalf("expiration error = %#v", err)
	}
	initFromPods(t, ctx, m, "http")
	checkSession(2)
}

func TestHTTPInitializedNotificationFailureResetsSession(t *testing.T) {
	for _, status := range []int{http.StatusInternalServerError, http.StatusNotFound} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			const version = "2025-06-18"
			var mu sync.Mutex
			var inits, notifications int
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var msg rpcMessage
				if err := json.NewDecoder(r.Body).Decode(&msg); err != nil {
					t.Error(err)
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				mu.Lock()
				defer mu.Unlock()
				var wantID, wantVersion string
				switch msg.Method {
				case "initialize":
					inits++
				case "notifications/initialized":
					notifications++
					wantID, wantVersion = fmt.Sprintf("session-%d", inits), version
				case "ping":
					// A request immediately after a failed handshake must not
					// carry the abandoned session or a configured version.
				default:
					t.Errorf("unexpected method %q", msg.Method)
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				if id, ver := r.Header.Get("Mcp-Session-Id"), r.Header.Get("MCP-Protocol-Version"); id != wantID || ver != wantVersion {
					t.Errorf("%s: session=%q version=%q, want %q %q", msg.Method, id, ver, wantID, wantVersion)
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				switch msg.Method {
				case "initialize":
					w.Header().Set("Mcp-Session-Id", fmt.Sprintf("session-%d", inits))
					w.Header().Set("Content-Type", "application/json")
					fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%s,"result":{"protocolVersion":%q,"attempt":%d}}`, msg.ID, version, inits)
				case "notifications/initialized":
					if notifications == 1 {
						w.WriteHeader(status)
					} else {
						w.WriteHeader(http.StatusAccepted)
					}
				case "ping":
					w.Header().Set("Content-Type", "application/json")
					fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%s,"result":{}}`, msg.ID)
				}
			}))
			defer server.Close()
			path := filepath.Join(t.TempDir(), "mcp.json")
			writeConfig(t, path, fmt.Sprintf(`{"mcpServers":{"http":{"url":%q,"headers":{"mcp-protocol-version":"configured-version"}}}}`, server.URL))
			m := testManager(t, path)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			raw, err := m.RPC(ctx, "http", initRequest(`1`))
			if raw != nil || err == nil || !strings.Contains(err.Message, fmt.Sprintf("initialized notification failed: MCP HTTP server returned status %d", status)) {
				t.Fatalf("failed handshake: response=%s error=%#v", raw, err)
			}
			if _, err := m.RPC(ctx, "http", json.RawMessage(`{"jsonrpc":"2.0","id":2,"method":"ping"}`)); err != nil {
				t.Fatalf("ping after reset: %#v", err)
			}
			for _, id := range []string{`3`, `"another-pod"`} {
				if got := initFromPod(t, ctx, m, "http", id); string(got) != `{"protocolVersion":"2025-06-18","attempt":2}` {
					t.Fatalf("initialize %s: result=%s, want successful retry", id, got)
				}
			}
			mu.Lock()
			defer mu.Unlock()
			if inits != 2 || notifications != 2 {
				t.Fatalf("upstream initializes=%d notifications=%d, want two of each", inits, notifications)
			}
		})
	}
}
