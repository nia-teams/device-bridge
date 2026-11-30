package mcp

import (
	"context"
	"encoding/json"
	"sync"
	"testing"
)

func initRequest(id string) json.RawMessage {
	return json.RawMessage(`{"jsonrpc":"2.0","id":` + id + `,"method":"initialize"}`)
}

func initFromPod(t *testing.T, ctx context.Context, m *Manager, server, id string) json.RawMessage {
	t.Helper()
	raw, err := m.RPC(ctx, server, initRequest(id))
	var msg rpcMessage
	if err != nil || json.Unmarshal(raw, &msg) != nil || !msg.isResponse() || msg.Error != nil || string(msg.ID) != id {
		t.Errorf("initialize id=%s: response=%s err=%#v", id, raw, err)
		return nil
	}
	if raw, err := m.RPC(ctx, server, json.RawMessage(initializedNotification)); raw != nil || err != nil {
		t.Errorf("initialized notification id=%s: response=%s err=%#v", id, raw, err)
	}
	return msg.Result
}

func initFromPods(t *testing.T, ctx context.Context, m *Manager, server string) {
	t.Helper()
	// Include equivalent JSON-RPC IDs used by independent cloud callers, and
	// spellings that would change if we decoded and re-marshaled those IDs.
	ids := []string{`"pod-a"`, `"\u0070od-a"`, `100`, `1.00e+2`, `9007199254740993`}
	start := make(chan struct{})
	var wg sync.WaitGroup
	results := make([]json.RawMessage, len(ids))
	for i, id := range ids {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			results[i] = initFromPod(t, ctx, m, server, id)
		}()
	}
	close(start)
	wg.Wait()
	for i, result := range results {
		if string(result) != string(results[0]) {
			t.Errorf("pod %s result=%s, want %s", ids[i], result, results[0])
		}
	}
}
