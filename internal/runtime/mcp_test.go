//go:build unix

package runtime

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/nia-teams/device-bridge/internal/mcp"
)

func TestRuntimeMCPRPCsAndCatalogEvents(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		raw, _ := io.ReadAll(req.Body)
		switch string(raw) {
		case `{"jsonrpc":"2.0","id":"test","method":"tools/call"}`:
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprint(w, `{"jsonrpc":"2.0","id":"test","error":{"code":-32602,"message":"bad tool argument"}}`)
		case `{"jsonrpc":"2.0","method":"notifications/initialized"}`:
			w.WriteHeader(http.StatusAccepted)
		default:
			t.Errorf("unexpected proxied message: %s", raw)
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer server.Close()
	root := t.TempDir()
	path := filepath.Join(root, "mcp.json")
	r, err := New(root, WithMCPConfigPath(path))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(r.Close)
	ctx := context.Background()
	handle := func(method, params string) any {
		t.Helper()
		result, err := r.Handle(ctx, method, "", json.RawMessage(params), nil)
		if err != nil {
			t.Fatal(err)
		}
		return result
	}
	empty := handle("mcp.listServers", `{}`).(map[string]any)
	if len(empty["servers"].([]mcp.ServerInfo)) != 0 {
		t.Fatal(empty)
	}
	r.PublishMCPSnapshot()
	initial := r.EventsAfter(0)
	if len(initial) != 1 || initial[0].Name != mcpCatalogEvent || !reflect.DeepEqual(initial[0].Data, empty) {
		t.Fatalf("initial snapshot = %#v", initial)
	}
	if err := os.WriteFile(path, []byte(fmt.Sprintf(`{"mcpServers":{"Demo":{"url":%q,"instructions":"Example"}}}`, server.URL)), 0o600); err != nil {
		t.Fatal(err)
	}
	loaded := handle("mcp.reload", `{}`).(map[string]any)
	if want := []mcp.ServerInfo{{Name: "Demo", Transport: "http", Status: "ready", Instructions: "Example"}}; !reflect.DeepEqual(loaded["servers"], want) {
		t.Fatalf("loaded catalog = %#v", loaded)
	}
	if listed := handle("mcp.listServers", `{}`); !reflect.DeepEqual(loaded, listed) {
		t.Fatalf("listed catalog = %#v", listed)
	}
	if events := r.EventsAfter(initial[0].Sequence); len(events) != 1 || events[0].Name != mcpCatalogEvent || events[0].OperationID != "" || !reflect.DeepEqual(events[0].Data, loaded) {
		t.Fatalf("change events = %#v", events)
	}
	for _, tc := range []struct{ params, want string }{
		{`{"serverName":"demo","message":{"jsonrpc":"2.0","id":"test","method":"tools/call"}}`, `{"message":{"jsonrpc":"2.0","id":"test","error":{"code":-32602,"message":"bad tool argument"}}}`},
		{`{"serverName":"demo","message":{"jsonrpc":"2.0","method":"notifications/initialized"}}`, `{}`},
	} {
		result, err := json.Marshal(handle("mcp.rpc", tc.params))
		if err != nil || string(result) != tc.want {
			t.Fatalf("RPC result = %s, %v", result, err)
		}
	}
	for _, tc := range []struct{ params, code string }{
		{`{"serverName":"absent","message":{"jsonrpc":"2.0","method":"ping"}}`, "not_found"},
		{`{"serverName":"demo"}`, "invalid_request"},
		{`{"serverName":"demo","message":{"jsonrpc":"2.0","id":null,"method":"ping"}}`, "invalid_request"},
	} {
		if _, err := r.Handle(ctx, "mcp.rpc", "", json.RawMessage(tc.params), nil); err == nil || err.Code != tc.code {
			t.Fatalf("RPC error = %#v, want %s", err, tc.code)
		}
	}
	for _, name := range []string{"absent", "bad_name"} {
		params := json.RawMessage(fmt.Sprintf(`{"serverName":%q}`, name))
		if result, err := r.Handle(ctx, "mcp.reload", "", params, nil); result != nil || err == nil || err.Code != "not_found" {
			t.Fatalf("reload of %q: result=%#v error=%#v", name, result, err)
		}
	}
	restarted := handle("mcp.reload", `{"serverName":"demo"}`).(map[string]any)
	if restarted["catalogVersion"].(int64) <= loaded["catalogVersion"].(int64) || !reflect.DeepEqual(restarted["servers"], loaded["servers"]) {
		t.Fatalf("restarted catalog = %#v", restarted)
	}
	// A catalog snapshot is replaceable; never discard durable operation events.
	r.emit("process.completed", "operation-1", nil)
	r.PublishMCPSnapshot()
	if events := r.EventsAfter(0); len(events) != 2 || events[0].Name != "process.completed" || events[1].Name != mcpCatalogEvent {
		t.Fatalf("event replay = %#v", events)
	}
}
