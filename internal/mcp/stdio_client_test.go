//go:build unix

package mcp

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

func TestMCPHelperProcess(t *testing.T) {
	if os.Getenv("TEST_NIA_MCP_HELPER") != "1" {
		return
	}
	if os.Getenv("TEST_NIA_IGNORE_TERM") == "1" {
		signal.Ignore(syscall.SIGTERM)
	}
	scanner := bufio.NewScanner(os.Stdin)
	var held json.RawMessage
	notified := false
	for scanner.Scan() {
		var msg rpcMessage
		if err := json.Unmarshal(scanner.Bytes(), &msg); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(3)
		}
		switch msg.Method {
		case "notifications/initialized":
			notified = true
			fmt.Println(`{"jsonrpc":"2.0","method":"notifications/tools/list_changed"}`)
		case "exit":
			fmt.Fprintln(os.Stderr, "mock process failed")
			os.Exit(4)
		case "hold":
		case "pair":
			if held == nil {
				held = msg.ID
				continue
			}
			fmt.Printf("{\"jsonrpc\":\"2.0\",\"id\":%s,\"result\":%s}\n", msg.ID, msg.ID)
			fmt.Printf("{\"jsonrpc\":\"2.0\",\"id\":%s,\"result\":%s}\n", held, held)
			held = nil
		default:
			cwd, _ := os.Getwd()
			fmt.Printf("{\"jsonrpc\":\"2.0\",\"id\":%s,\"result\":{\"cwd\":%q,\"pid\":%d,\"notified\":%t}}\n", msg.ID, cwd, os.Getpid(), notified)
		}
	}
	os.Exit(0)
}

func stdioManager(t *testing.T, ignoreTerm bool) (*Manager, string) {
	t.Helper()
	return stdioManagerWithHelper(t, ignoreTerm, "TestMCPHelperProcess")
}

func stdioManagerWithHelper(t *testing.T, ignoreTerm bool, helper string) (*Manager, string) {
	t.Helper()
	home := t.TempDir()
	t.Setenv("HOME", home)
	cwd := t.TempDir()
	cwd, err := filepath.EvalSymlinks(cwd) // macOS /var may resolve to /private/var.
	if err != nil {
		t.Fatal(err)
	}
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	bin := filepath.Join(home, ".nia", "bin")
	if err := os.MkdirAll(bin, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(executable, filepath.Join(bin, "mcp-test")); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(home, ".nia", "mcp.json")
	env := "0"
	if ignoreTerm {
		env = "1"
	}
	writeConfig(t, path, fmt.Sprintf(`{"mcpServers":{"local":{"command":"mcp-test","args":["-test.run=^%s$"],"cwd":%q,"env":{"TEST_NIA_MCP_HELPER":"1","TEST_NIA_IGNORE_TERM":%q,"GORACE":"atexit_sleep_ms=0"}}}}`, helper, cwd, env))
	m := testManager(t, path)
	await(t, "stdio ready", func() bool {
		_, servers := m.ListServers()
		return len(servers) == 1 && servers[0].Status == "ready"
	})
	return m, cwd
}

func TestStdioConcurrentRPCNotificationsAndRecovery(t *testing.T) {
	m, cwd := stdioManager(t, false)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	call := func(raw string) (json.RawMessage, *RPCErrorLike) { return m.RPC(ctx, "local", json.RawMessage(raw)) }
	var wg sync.WaitGroup
	for _, id := range []string{`"1"`, `1`} { // String and numeric IDs must not collide.
		wg.Add(1)
		go func(id string) {
			defer wg.Done()
			response, err := call(fmt.Sprintf("{\n\"jsonrpc\":\"2.0\",\"method\":\"pair\",\"id\":%s}", id))
			if err != nil || !strings.Contains(string(response), `"result":`+id) {
				t.Errorf("id %s: response=%s error=%#v", id, response, err)
			}
		}(id)
	}
	wg.Wait()
	version, _ := m.ListServers()
	if response, err := call(`{"jsonrpc":"2.0","method":"notifications/initialized"}`); response != nil || err != nil {
		t.Fatalf("notification response = %s, %#v", response, err)
	}
	await(t, "stdio tools/list_changed catalog version", func() bool {
		next, _ := m.ListServers()
		return next > version
	})
	identity := func(id int, notified bool) int {
		t.Helper()
		res, err := call(fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"method":"identity"}`, id))
		if err != nil {
			t.Fatal(err)
		}
		var decoded struct {
			Result struct {
				Cwd      string
				PID      int
				Notified bool
			}
		}
		if json.Unmarshal(res, &decoded) != nil || decoded.Result.Cwd != cwd || decoded.Result.Notified != notified || decoded.Result.PID <= 0 {
			t.Fatal(string(res))
		}
		return decoded.Result.PID
	}
	oldPID := identity(2, true)
	short, stop := context.WithTimeout(ctx, 30*time.Millisecond)
	defer stop()
	if _, err := m.RPC(short, "local", json.RawMessage(`{"jsonrpc":"2.0","id":3,"method":"hold"}`)); err == nil || err.Code != "deadline_exceeded" {
		t.Fatalf("deadline error = %#v", err)
	}
	if _, err := call(`{"jsonrpc":"2.0","id":4,"method":"exit"}`); err == nil || err.Code != "invalid_state" {
		t.Fatalf("exit error = %#v", err)
	}
	await(t, "stdio restart", func() bool {
		m.mu.Lock()
		defer m.mu.Unlock()
		e := m.entries["local"]
		return e.stdio != nil && e.stdio.cmd.Process.Pid != oldPID && e.info.Status == "ready"
	})
	newPID := identity(5, false)
	m.Close()
	for _, pid := range []int{oldPID, newPID} {
		if err := syscall.Kill(pid, 0); !errors.Is(err, syscall.ESRCH) {
			t.Errorf("process %d wasn't reaped: %v", pid, err)
		}
	}
}

func TestStdioShutdownEscalatesAfterGracePeriod(t *testing.T) {
	m, _ := stdioManager(t, true)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if _, err := m.RPC(ctx, "local", json.RawMessage(`{"jsonrpc":"2.0","id":1,"method":"identity"}`)); err != nil {
		t.Fatal(err)
	}
	client := getEntry(m, "local").stdio // Stable after the identity response.
	start := time.Now()
	m.Close()
	if elapsed := time.Since(start); elapsed < stopGrace || elapsed > stopGrace+2*time.Second {
		t.Errorf("unexpected shutdown time: %s", elapsed)
	}
	if status := client.cmd.ProcessState.Sys().(syscall.WaitStatus); !status.Signaled() || status.Signal() != syscall.SIGKILL {
		t.Errorf("expected SIGKILL, got %v", status)
	}
}

func TestStderrRingKeepsTail(t *testing.T) {
	var ring stderrRing
	_, _ = ring.Write([]byte(strings.Repeat("a", len(ring.data)+3)))
	_, _ = ring.Write([]byte("tail"))
	if got := ring.String(); got != strings.Repeat("a", len(ring.data)-4)+"tail" {
		t.Fatal("stderr buffer did not retain the latest bytes")
	}
}

func TestStrictStdioMCPHelperProcess(t *testing.T) {
	if os.Getenv("TEST_NIA_MCP_HELPER") != "1" {
		return
	}
	scanner := bufio.NewScanner(os.Stdin)
	inits, notifications := 0, 0
	for scanner.Scan() {
		var msg rpcMessage
		if json.Unmarshal(scanner.Bytes(), &msg) != nil {
			os.Exit(3)
		}
		id := msg.ID
		if id == nil {
			id = json.RawMessage("null")
		}
		reject := func(message string) {
			fmt.Printf(`{"jsonrpc":"2.0","id":%s,"error":{"code":-32600,"message":%q}}`+"\n", id, message)
		}
		switch msg.Method {
		case "initialize":
			if string(id) == `"reject"` && inits == 0 {
				reject("Initialization rejected")
				continue
			}
			inits++
			if inits != 1 {
				reject("Server already initialized")
				continue
			}
			if string(id) == `"stall"` {
				// The child accepted initialize but has not returned a result.
				fmt.Println(`{"jsonrpc":"2.0","method":"notifications/tools/list_changed"}`)
				continue
			}
			fmt.Printf(`{"jsonrpc":"2.0","id":%s,"result":{"pid":%d,"protocolVersion":"2025-06-18"}}`+"\n", id, os.Getpid())
		case "notifications/initialized":
			notifications++
			if inits != 1 || notifications != 1 {
				reject("Server already initialized")
			}
		case "tools/list", "tools/call":
			if inits != 1 || notifications != 1 {
				reject("Expected exactly one handshake")
				continue
			}
			fmt.Printf(`{"jsonrpc":"2.0","id":%s,"result":{"method":%q,"pid":%d}}`+"\n", id, msg.Method, os.Getpid())
		default:
			reject("Unexpected method")
		}
	}
	os.Exit(0)
}

func TestStdioStrictSingleInitialize(t *testing.T) {
	m, _ := stdioManagerWithHelper(t, false, "TestStrictStdioMCPHelperProcess")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if raw, err := m.RPC(ctx, "local", initRequest(`"reject"`)); err != nil || !strings.Contains(string(raw), "Initialization rejected") {
		t.Fatalf("initial rejection: response=%s err=%#v", raw, err)
	}
	checkProcess := func() int {
		t.Helper()
		// Burst the first initialize, then simulate more pods connecting sequentially.
		initFromPods(t, ctx, m, "local")
		var pid int
		for _, id := range []string{`"pod-a"`, `2`, `-3.0`} {
			reply := initFromPod(t, ctx, m, "local", id)
			var result struct{ PID int }
			if err := json.Unmarshal(reply, &result); err != nil || result.PID < 1 || (pid != 0 && result.PID != pid) {
				t.Fatalf("unexpected initialize result: %s", reply)
			}
			pid = result.PID
			for _, method := range []string{"tools/list", "tools/call"} {
				raw, err := m.RPC(ctx, "local", json.RawMessage(fmt.Sprintf(`{"jsonrpc":"2.0","id":%s,"method":%q}`, id, method)))
				if want := fmt.Sprintf(`{"method":%q,"pid":%d}`, method, pid); err != nil || string(responseResult(raw)) != want {
					t.Fatalf("%s id=%s: response=%s err=%#v", method, id, raw, err)
				}
			}
		}
		return pid
	}
	oldPID := checkProcess()
	if _, _, err := m.Reload(ctx, "local"); err != nil {
		t.Fatal(err)
	}
	await(t, "reloaded stdio ready", func() bool {
		_, servers := m.ListServers()
		return len(servers) == 1 && servers[0].Status == "ready"
	})
	if pid := checkProcess(); pid == oldPID {
		t.Fatalf("reload did not replace process %d", pid)
	}
}

func TestStdioCanceledInitializeReplacesChild(t *testing.T) {
	m, _ := stdioManagerWithHelper(t, false, "TestStrictStdioMCPHelperProcess")
	version, _ := m.ListServers()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	leader, stop := context.WithCancel(ctx)
	defer stop()
	done := make(chan *RPCErrorLike, 1)
	go func() {
		_, err := m.RPC(leader, "local", initRequest(`"stall"`))
		done <- err
	}()
	await(t, "child accepted initialize", func() bool {
		v, _ := m.ListServers()
		return v > version
	})
	short, cancelWaiter := context.WithTimeout(ctx, 30*time.Millisecond)
	defer cancelWaiter()
	if raw, err := m.RPC(short, "local", initRequest(`"waiter"`)); raw != nil || err == nil || err.Code != "deadline_exceeded" {
		t.Fatalf("waiting caller: response=%s err=%#v", raw, err)
	}
	stop()
	if err := <-done; err == nil || err.Message != context.Canceled.Error() {
		t.Fatalf("canceled leader error=%#v", err)
	}
	await(t, "child replaced after canceled initialize", func() bool {
		v, servers := m.ListServers()
		return v > version+1 && len(servers) == 1 && servers[0].Status == "ready"
	})
	initFromPods(t, ctx, m, "local")
	if raw, err := m.RPC(ctx, "local", json.RawMessage(`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`)); err != nil || responseResult(raw) == nil {
		t.Fatalf("tools/list after restart: response=%s err=%#v", raw, err)
	}
}
