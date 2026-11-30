//go:build unix

package runtime

import (
	"archive/zip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

type testStreams struct {
	downloadPath      string
	uploadOperationID string
}

func (s *testStreams) OpenDownload(_ string, path string, _, _ int64) error {
	s.downloadPath = path
	return nil
}
func (s *testStreams) OpenUpload(_ string, operationID string, _ int64) error {
	s.uploadOperationID = operationID
	return nil
}

func newTestRuntime(t *testing.T) *Runtime {
	t.Helper()
	root := t.TempDir()
	t.Cleanup(func() { waitForTestWorkerExits(root) })
	r, err := New(root, WithMCPConfigPath(filepath.Join(root, "mcp.json")))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(r.Close)
	return r
}

func TestProcessOperationIdempotencyAndLogs(t *testing.T) {
	r := newTestRuntime(t)
	params := json.RawMessage(`{"workspaceId":"ws1","command":"printf hello; printf err >&2","pty":false,"foreground":true}`)
	result, rpcErr := r.Handle(context.Background(), "process.start", "op1", params, &testStreams{})
	if rpcErr != nil {
		t.Fatal(rpcErr)
	}
	if result.(map[string]any)["operationId"] != "op1" {
		t.Fatal("wrong operation")
	}
	waitParams := json.RawMessage(`{"timeoutMs":5000}`)
	result, rpcErr = r.Handle(context.Background(), "process.wait", "op1", waitParams, &testStreams{})
	if rpcErr != nil {
		t.Fatal(rpcErr)
	}
	stdout, stderr := r.Logs("op1")
	if stdout != "hello" || stderr != "err" {
		t.Fatalf("logs mismatch stdout=%q stderr=%q", stdout, stderr)
	}
	_, rpcErr = r.Handle(context.Background(), "process.start", "op1", params, &testStreams{})
	if rpcErr != nil {
		t.Fatalf("same digest should be idempotent: %#v", rpcErr)
	}
	_, rpcErr = r.Handle(context.Background(), "process.start", "op1", json.RawMessage(`{"workspaceId":"ws1","command":"echo changed"}`), &testStreams{})
	if rpcErr == nil || rpcErr.Code != "operation_conflict" {
		t.Fatalf("expected operation_conflict, got %#v", rpcErr)
	}
}

func TestProcessStdinCloseIsIdempotentAfterWorkerExit(t *testing.T) {
	r := newTestRuntime(t)
	params := json.RawMessage(`{"workspaceId":"ws1","command":"true","pty":false}`)
	if _, rpcErr := r.Handle(context.Background(), "process.start", "op-stdin-close", params, &testStreams{}); rpcErr != nil {
		t.Fatal(rpcErr)
	}
	if _, rpcErr := r.Handle(context.Background(), "process.wait", "op-stdin-close", json.RawMessage(`{"timeoutMs":5000}`), &testStreams{}); rpcErr != nil {
		t.Fatal(rpcErr)
	}

	// Wait until the worker has removed its socket, reproducing the automatic
	// stdin.close race rather than exercising a live worker control path.
	socketPath, err := workerSocketPath(r.operationDir("op-stdin-close"))
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(time.Second)
	for {
		if _, err = os.Stat(socketPath); os.IsNotExist(err) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("worker socket was not removed: %q", socketPath)
		}
		time.Sleep(10 * time.Millisecond)
	}

	// The terminal manifest makes close an idempotent success.
	result, rpcErr := r.Handle(context.Background(), "process.stdin.close", "op-stdin-close", json.RawMessage(`{}`), &testStreams{})
	if rpcErr != nil {
		t.Fatalf("closing stdin after exit must succeed: %#v", rpcErr)
	}
	if closed := result.(map[string]any)["closed"]; closed != true {
		t.Fatalf("unexpected close result %#v", result)
	}
}

func TestAtomicUploadIntegrity(t *testing.T) {
	r := newTestRuntime(t)
	streams := &testStreams{}
	target := filepath.Join(t.TempDir(), "nested", "file.bin")
	payload := []byte("native upload")
	sum := sha256.Sum256(payload)
	params, _ := json.Marshal(map[string]any{"workspaceId": "ws1", "path": target, "size": len(payload), "sha256": hex.EncodeToString(sum[:]), "replace": true})
	_, rpcErr := r.Handle(context.Background(), "file.upload.begin", "upload1", params, streams)
	if rpcErr != nil {
		t.Fatal(rpcErr)
	}
	if rpcErr = r.AcceptUpload("upload1", 0, payload, true); rpcErr != nil {
		t.Fatal(rpcErr)
	}
	_, rpcErr = r.Handle(context.Background(), "file.upload.commit", "upload1", json.RawMessage(`{}`), streams)
	if rpcErr != nil {
		t.Fatal(rpcErr)
	}
	got, err := os.ReadFile(target)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != string(payload) {
		t.Fatalf("payload mismatch %q", got)
	}
}

func TestWrongUploadOffsetAndDigest(t *testing.T) {
	r := newTestRuntime(t)
	streams := &testStreams{}
	target := filepath.Join(t.TempDir(), "file.bin")
	params, _ := json.Marshal(map[string]any{"workspaceId": "ws1", "path": target, "size": 3, "sha256": "deadbeef", "replace": true})
	_, rpcErr := r.Handle(context.Background(), "file.upload.begin", "upload2", params, streams)
	if rpcErr != nil {
		t.Fatal(rpcErr)
	}
	if err := r.AcceptUpload("upload2", 1, []byte("abc"), true); err == nil || err.Code != "offset_mismatch" {
		t.Fatalf("expected offset mismatch, got %#v", err)
	}
	if err := r.AcceptUpload("upload2", 0, []byte("abc"), true); err != nil {
		t.Fatal(err)
	}
	_, rpcErr = r.Handle(context.Background(), "file.upload.commit", "upload2", json.RawMessage(`{}`), streams)
	if rpcErr == nil || rpcErr.Code != "integrity_mismatch" {
		t.Fatalf("expected integrity mismatch, got %#v", rpcErr)
	}
	if _, err := os.Stat(target); !os.IsNotExist(err) {
		t.Fatal("target must remain invisible before valid commit")
	}
}

func TestCredentialProjectionAndClear(t *testing.T) {
	r := newTestRuntime(t)
	root := t.TempDir()
	tokenPath := filepath.Join(root, ".nia", "mcp", "token")
	params, _ := json.Marshal(map[string]any{"workspaceId": "ws1", "files": []map[string]any{{"path": tokenPath, "contentBase64": "dG9rZW4=", "mode": 384}}})
	_, rpcErr := r.Handle(context.Background(), "credential.project", "", params, &testStreams{})
	if rpcErr != nil {
		t.Fatal(rpcErr)
	}
	data, err := os.ReadFile(tokenPath)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "token" {
		t.Fatalf("credential mismatch %q", data)
	}
	info, err := os.Stat(tokenPath)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("credential mode = %o", info.Mode().Perm())
	}
	clearParams, _ := json.Marshal(map[string]any{"paths": []string{tokenPath}})
	_, rpcErr = r.Handle(context.Background(), "credential.clear", "", clearParams, &testStreams{})
	if rpcErr != nil {
		t.Fatal(rpcErr)
	}
	if _, err = os.Stat(tokenPath); !os.IsNotExist(err) {
		t.Fatal("credential was not cleared")
	}
}

func TestBundleRejectsTraversalAndSymlink(t *testing.T) {
	dir := t.TempDir()
	zipPath := filepath.Join(dir, "bad.zip")
	file, err := os.Create(zipPath)
	if err != nil {
		t.Fatal(err)
	}
	writer := zip.NewWriter(file)
	entry, err := writer.Create("../escape")
	if err != nil {
		t.Fatal(err)
	}
	_, _ = entry.Write([]byte("bad"))
	_ = writer.Close()
	_ = file.Close()
	if err = extractZipSafe(zipPath, filepath.Join(dir, "out")); err == nil {
		t.Fatal("traversal entry must be rejected")
	}

	symlinkZip := filepath.Join(dir, "symlink.zip")
	file, _ = os.Create(symlinkZip)
	writer = zip.NewWriter(file)
	header := &zip.FileHeader{Name: "link", Method: zip.Store}
	header.SetMode(os.ModeSymlink | 0o777)
	entry, _ = writer.CreateHeader(header)
	_, _ = entry.Write([]byte("target"))
	_ = writer.Close()
	_ = file.Close()
	if err = extractZipSafe(symlinkZip, filepath.Join(dir, "out2")); err == nil {
		t.Fatal("symlink entry must be rejected")
	}
}

func TestRuntimeRestartReattachesRunningOperation(t *testing.T) {
	root := t.TempDir()
	t.Cleanup(func() { waitForTestWorkerExits(root) })
	r, err := New(root, WithMCPConfigPath(filepath.Join(root, "mcp.json")))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(r.Close)
	params := json.RawMessage(`{"workspaceId":"ws1","command":"sleep 0.2; printf survived","pty":false}`)
	_, rpcErr := r.Handle(context.Background(), "process.start", "op-restart", params, &testStreams{})
	if rpcErr != nil {
		t.Fatal(rpcErr)
	}
	// A fresh transport runtime scans the same journal and proves the worker
	// socket is alive instead of marking the operation lost.
	r2, err := New(root, WithMCPConfigPath(filepath.Join(root, "mcp.json")))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(r2.Close)
	result, rpcErr := r2.Handle(context.Background(), "process.inspect", "op-restart", json.RawMessage(`{}`), &testStreams{})
	if rpcErr != nil {
		t.Fatal(rpcErr)
	}
	state := result.(map[string]any)["state"]
	if state != "running" && state != "starting" {
		t.Fatalf("expected running reattach, got %#v", result)
	}
	result, rpcErr = r2.Handle(context.Background(), "process.wait", "op-restart", json.RawMessage(`{"timeoutMs":5000}`), &testStreams{})
	if rpcErr != nil {
		t.Fatal(rpcErr)
	}
	if result.(map[string]any)["state"] != "exited" || result.(map[string]any)["stdout"] != "survived" {
		t.Fatalf("reattached result mismatch %#v", result)
	}
	// watchOperation persists the completion-event id asynchronously after the
	// terminal manifest. Wait for that final journal write before TempDir cleanup.
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		manifest, readErr := readManifest(r.manifestPath("op-restart"))
		if readErr == nil && manifest.CompletionEventID != "" {
			break
		}
		time.Sleep(time.Millisecond)
	}
}

func TestCompletionEventReplayAndAck(t *testing.T) {
	r := newTestRuntime(t)
	params := json.RawMessage(`{"workspaceId":"ws1","command":"true","pty":false,"notifyOnExit":true,"originSessionId":"s1","originTeamId":"t1"}`)
	_, rpcErr := r.Handle(context.Background(), "process.start", "op-event", params, &testStreams{})
	if rpcErr != nil {
		t.Fatal(rpcErr)
	}
	_, rpcErr = r.Handle(context.Background(), "process.wait", "op-event", json.RawMessage(`{"timeoutMs":5000}`), &testStreams{})
	if rpcErr != nil {
		t.Fatal(rpcErr)
	}
	deadline := time.Now().Add(3 * time.Second)
	for len(r.EventsAfter(0)) == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	events := r.EventsAfter(0)
	if len(events) != 1 || events[0].Name != "process.exited" {
		t.Fatalf("unexpected events %#v", events)
	}
	r.AckEvents(events[0].Sequence)
	if len(r.EventsAfter(0)) != 0 {
		t.Fatal("acked event should be removed")
	}
}

func TestOperationIDMustBeSafePathComponent(t *testing.T) {
	r := newTestRuntime(t)
	params := json.RawMessage(`{"workspaceId":"ws1","command":"true"}`)
	for _, operationID := range []string{"../escape", "nested/op", "空白", strings.Repeat("a", 129)} {
		_, rpcErr := r.Handle(context.Background(), "process.start", operationID, params, &testStreams{})
		if rpcErr == nil || rpcErr.Code != "invalid_request" {
			t.Fatalf("operationId %q must be rejected, got %#v", operationID, rpcErr)
		}
	}
	for _, operationID := range []string{"op_abc-123", "bootstrap-home-6a4731e87b13265eacdde17e"} {
		if !validOperationID(operationID) {
			t.Fatalf("valid production operationId %q was rejected", operationID)
		}
	}
}

func TestWorkerSocketPathIsShortStableAndPrivate(t *testing.T) {
	root := filepath.Join(t.TempDir(), strings.Repeat("very-long-runtime-root-", 8), "operations", "op_12345678901234567890")
	first, err := workerSocketPath(root)
	if err != nil {
		t.Fatal(err)
	}
	second, err := workerSocketPath(root)
	if err != nil {
		t.Fatal(err)
	}
	if first != second {
		t.Fatalf("socket path must be deterministic: %q != %q", first, second)
	}
	if len([]byte(first)) >= 104 {
		t.Fatalf("Darwin socket path is too long: %d %q", len([]byte(first)), first)
	}
	if filepath.Dir(first) != filepath.Join("/tmp", workerSocketDirPrefix+strconv.Itoa(os.Getuid())) {
		t.Fatalf("unexpected socket directory %q", filepath.Dir(first))
	}
	info, err := os.Stat(filepath.Dir(first))
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o700 {
		t.Fatalf("socket directory mode = %04o", info.Mode().Perm())
	}
}

func TestBundleInstallRejectsUnsafeUploadOperationID(t *testing.T) {
	r := newTestRuntime(t)
	params := json.RawMessage(`{"uploadOperationId":"../escape","targetDirectory":"/tmp/out","format":"zip"}`)
	_, rpcErr := r.Handle(context.Background(), "bundle.install", "bundle-safe", params, &testStreams{})
	if rpcErr == nil || rpcErr.Code != "invalid_request" {
		t.Fatalf("unsafe upload operationId must be rejected, got %#v", rpcErr)
	}
}
