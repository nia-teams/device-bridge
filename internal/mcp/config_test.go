package mcp

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestParseConfig(t *testing.T) {
	first, err := parseConfig([]byte(`{"mcpServers":{"Local":{"command":"node","args":["mcp.js"],"env":{"B":"2","A":"1"},"cwd":"/tmp","instructions":"开发工具"},"Remote":{"url":"http://localhost/mcp","headers":{"X-Test":"value"}},"off":{"command":"false","enabled":false}}}`))
	if err != nil || len(first) != 2 || first["Local"].Transport != "stdio" || first["Local"].Cwd != "/tmp" || first["Remote"].Transport != "http" || first["Remote"].Headers["X-Test"] != "value" {
		t.Fatalf("config = %#v, %v", first, err)
	}
	second, err := parseConfig([]byte(`{"mcpServers":{"Local":{"enabled":true,"type":"stdio","command":"node","args":["mcp.js"],"env":{"A":"1","B":"2"},"cwd":"/tmp","instructions":"开发工具"}}}`))
	if err != nil || second["Local"].fingerprint != first["Local"].fingerprint {
		t.Fatal("equivalent config has different fingerprint", err)
	}
	for _, invalid := range []string{
		`{"mcpServers":`, `null`, `{"mcpServers":null}`, `{"mcpServers":{}} null`, `{"mcpServers":{} {}}`,
		`{"mcpServers":{"bad_name":{"command":"yes"}}}`,
		`{"mcpServers":{"A":{"command":"yes"},"a":{"command":"yes","enabled":false}}}`,
		`{"mcpServers":{"a":{"command":"yes"},"a":{"command":"yes"}}}`,
		`{"mcpServers":{"a":{"type":"http"}}}`,
		`{"mcpServers":{"a":{"url":"file:///tmp/test"}}}`,
		`{"mcpServers":{"a":{"type":"sse","url":"http://localhost"}}}`,
		fmt.Sprintf(`{"mcpServers":{"a":{"command":"yes","instructions":"%s"}}}`, strings.Repeat("界", 501)),
	} {
		if _, err := parseConfig([]byte(invalid)); err == nil {
			t.Errorf("accepted invalid config %q", invalid)
		}
	}
	var entries []string
	for i := range 17 {
		entries = append(entries, fmt.Sprintf(`"s%d":{"command":"yes"}`, i))
	}
	withEntries := func(entries []string) []byte { return []byte(`{"mcpServers":{` + strings.Join(entries, ",") + `}}`) }
	if _, err := parseConfig(withEntries(entries)); err == nil {
		t.Fatal("accepted more than 16 enabled servers")
	}
	entries[16] = `"s16":{"command":"yes","enabled":false}`
	if servers, err := parseConfig(withEntries(entries)); err != nil || len(servers) != 16 {
		t.Fatalf("disabled entry counted against limit: %v", err)
	}
}

func writeConfig(t *testing.T, path, raw string) {
	t.Helper()
	// Common editor behavior: replace mcp.json with a different inode.
	if err := os.WriteFile(path+".tmp", []byte(raw), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(path+".tmp", path); err != nil {
		t.Fatal(err)
	}
}

func await(t *testing.T, description string, ready func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if ready() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("timed out waiting for", description)
}

func testManager(t *testing.T, path string) *Manager {
	t.Helper()
	m, err := NewManager(Options{ConfigPath: path})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(m.Close)
	return m
}

func getEntry(m *Manager, key string) *serverEntry {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.entries[key]
}

func TestWatchAndIncrementalReload(t *testing.T) {
	dir := filepath.Join(t.TempDir(), ".nia")
	path := filepath.Join(dir, "mcp.json")
	m := testManager(t, path)
	if _, servers := m.ListServers(); len(servers) != 0 {
		t.Fatal(servers)
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	writeConfig(t, path, `{"mcpServers":{"a":{"url":"http://localhost/a"},"b":{"url":"http://localhost/b"},"c":{"url":"http://localhost/c"}}}`)
	await(t, "initial config in new directory", func() bool {
		_, servers := m.ListServers()
		return len(servers) == 3 && servers[2].Status == "ready"
	})
	oldA, oldB, oldC := getEntry(m, "a"), getEntry(m, "b"), getEntry(m, "c")
	oldVersion, _ := m.ListServers()
	for _, invalid := range []string{`{"mcpServers":`, `{"mcpServers":null}`} {
		writeConfig(t, path, invalid)
		_, _, _ = m.Reload(context.Background(), "")
		if m.ConfigError() == nil {
			t.Fatalf("expected a configuration error for %s", invalid)
		}
		if version, servers := m.ListServers(); version != oldVersion || len(servers) != 3 || getEntry(m, "a") != oldA {
			t.Fatalf("invalid JSON replaced valid catalog: %d %#v", version, servers)
		}
	}
	writeConfig(t, path, `{"mcpServers":{"d":{"url":"http://localhost/d"},"a":{"url":"http://localhost/a"},"c":{"url":"http://localhost/new-c"},"b":{"url":"http://localhost/b","enabled":false}}}`)
	await(t, "incremental catalog", func() bool {
		_, servers := m.ListServers()
		return len(servers) == 3 && servers[1].Name == "c" && servers[1].Status == "ready" && servers[2].Name == "d" && servers[2].Status == "ready"
	})
	if oldB.ctx.Err() == nil || oldC.ctx.Err() == nil || getEntry(m, "a") != oldA || getEntry(m, "c") == oldC || m.ConfigError() != nil {
		t.Fatal("invalid incremental diff")
	}
	before, _ := m.ListServers()
	after, _, err := m.Reload(context.Background(), "A")
	if err != nil || after <= before || oldA.ctx.Err() == nil || getEntry(m, "a") == oldA {
		t.Fatal("targeted reload did not replace instance")
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	await(t, "config deletion", func() bool { _, servers := m.ListServers(); return len(servers) == 0 })
}

func TestCatalogCallbackRunsUnlockedAndInOrder(t *testing.T) {
	path := filepath.Join(t.TempDir(), "mcp.json")
	entered, release, completed := make(chan struct{}), make(chan struct{}), make(chan struct{})
	versions := make(chan int64, 4)
	var m *Manager
	var err error
	m, err = NewManager(Options{ConfigPath: path, OnCatalogChanged: func(version int64, servers []ServerInfo) {
		current, _ := m.ListServers() // Would deadlock if the callback held mu.
		if current < version {
			t.Errorf("callback version %d exceeds manager version %d", version, current)
		}
		if version == 0 {
			close(entered)
			<-release
		}
		versions <- version
	}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(m.Close)
	go func() { m.PublishSnapshot(); close(completed) }()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("callback could not read the manager")
	}
	writeConfig(t, path, `{"mcpServers":{"new":{"url":"http://localhost/mcp"}}}`)
	version, _, reloadErr := m.Reload(context.Background(), "")
	close(release)
	select {
	case <-completed:
	case <-time.After(time.Second):
		t.Fatal("callback delivery did not finish")
	}
	if reloadErr != nil || len(versions) != 2 || <-versions != 0 || <-versions != version || version == 0 {
		t.Fatalf("expected the initial and latest catalog, latest=%d reloadErr=%v", version, reloadErr)
	}
}
