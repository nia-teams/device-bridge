package tunnel

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	bridgeruntime "github.com/nia-teams/device-bridge/internal/runtime"
	"nhooyr.io/websocket"
)

// Failed RPC responses must include an explicit ok:false on the wire.
func TestFailedResponseSerializesExplicitFalseOK(t *testing.T) {
	payload, err := json.Marshal(Frame{
		ProtocolVersion:      ProtocolVersion,
		Type:                 "response",
		ConnectionGeneration: "cg",
		RequestID:            "rq",
		OK:                   false,
		Error: &ProtocolError{
			Code: "process_start_failed", Message: "chdir /workspace: no such file", Retryable: false,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	var decoded map[string]any
	if err = json.Unmarshal(payload, &decoded); err != nil {
		t.Fatal(err)
	}
	ok, exists := decoded["ok"]
	if !exists {
		t.Fatalf("failed response omitted ok: %s", payload)
	}
	if ok != false {
		t.Fatalf("failed response ok = %#v, want false: %s", ok, payload)
	}
}

func TestBinaryFrameRoundTrip(t *testing.T) {
	header := BinaryHeader{Type: "stream.data", ConnectionGeneration: "cg_test", StreamID: "st_test", Sequence: 3, Offset: 1024, Fin: true, Lane: "bulk"}
	payload := bytes.Repeat([]byte{0xab}, 4096)
	encoded, err := EncodeBinary(header, payload)
	if err != nil {
		t.Fatal(err)
	}
	decoded, gotPayload, err := DecodeBinary(encoded)
	if err != nil {
		t.Fatal(err)
	}
	if decoded != header {
		t.Fatalf("header mismatch: %#v != %#v", decoded, header)
	}
	if !bytes.Equal(gotPayload, payload) {
		t.Fatal("payload mismatch")
	}
}

func TestBinaryFrameRejectsOversize(t *testing.T) {
	_, err := EncodeBinary(BinaryHeader{Type: "stream.data", ConnectionGeneration: "cg", StreamID: "st"}, make([]byte, maxBinaryBytes))
	if err == nil {
		t.Fatal("expected oversize frame error")
	}
}

func TestAcceptBinaryZeroByteFinDoesNotSendZeroCreditWindow(t *testing.T) {
	root := t.TempDir()
	local, err := bridgeruntime.New(root, bridgeruntime.WithMCPConfigPath(filepath.Join(root, "mcp.json")))
	if err != nil {
		t.Fatal(err)
	}
	operationID := "upload-zero-fin"

	frames := make(chan Frame, 2)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, acceptErr := websocket.Accept(w, r, nil)
		if acceptErr != nil {
			t.Error(acceptErr)
			return
		}
		defer conn.Close(websocket.StatusNormalClosure, "done")
		for {
			kind, raw, readErr := conn.Read(r.Context())
			if readErr != nil {
				return
			}
			if kind != websocket.MessageText {
				continue
			}
			var frame Frame
			if json.Unmarshal(raw, &frame) == nil {
				frames <- frame
			}
		}
	}))
	defer server.Close()
	ws, _, err := websocket.Dial(context.Background(), strings.Replace(server.URL, "http://", "ws://", 1), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer ws.Close(websocket.StatusNormalClosure, "done")

	transport := &transport{ctx: context.Background(), ws: ws, runtime: local, generation: "gen-zero-fin", streams: map[string]*streamState{}}
	begin, rpcErr := local.Handle(context.Background(), "file.upload.begin", operationID, json.RawMessage(`{
		"workspaceId":"workspace-1",
		"path":"`+strings.ReplaceAll(root, `\`, `\\`)+`/received.bin",
		"size":0,
		"sha256":"e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
		"replace":false
	}`), transport)
	if rpcErr != nil {
		t.Fatalf("upload begin: %s", rpcErr.Message)
	}
	streamID := begin.(map[string]any)["streamId"].(string)
	select {
	case frame := <-frames:
		if frame.Type != "stream.window" || frame.CreditBytes <= 0 {
			t.Fatalf("initial window = %#v", frame)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for initial upload window")
	}

	if err = transport.acceptBinary(BinaryHeader{
		Type: "stream.data", ConnectionGeneration: "gen-zero-fin", StreamID: streamID,
		Sequence: 0, Offset: 0, Fin: true, Lane: "bulk",
	}, nil); err != nil {
		t.Fatal(err)
	}
	select {
	case frame := <-frames:
		t.Fatalf("zero-byte FIN emitted an extra frame: %#v", frame)
	case <-time.After(100 * time.Millisecond):
	}
	status, rpcErr := local.Handle(context.Background(), "file.upload.status", operationID, nil, transport)
	if rpcErr != nil {
		t.Fatal(rpcErr.Message)
	}
	if status.(map[string]any)["state"] != "sealed" {
		t.Fatalf("upload status = %#v, want sealed", status)
	}
}

func TestSendReaderSendsZeroByteFinForEmptyFile(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "empty")
	if err != nil {
		t.Fatal(err)
	}
	if err = file.Close(); err != nil {
		t.Fatal(err)
	}
	file, err = os.Open(file.Name())
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()

	frames := make(chan []byte, 1)
	transport := &transport{
		ctx:        context.Background(),
		generation: "gen-empty",
		streams:    map[string]*streamState{},
	}
	// Capture the encoded binary frame through a local websocket peer so this
	// test verifies the exact wire terminator, not only the loop condition.
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, acceptErr := websocket.Accept(w, r, nil)
		if acceptErr != nil {
			t.Error(acceptErr)
			return
		}
		defer conn.Close(websocket.StatusNormalClosure, "done")
		for {
			kind, raw, readErr := conn.Read(r.Context())
			if readErr != nil {
				return
			}
			if kind != websocket.MessageBinary {
				continue
			}
			frames <- append([]byte(nil), raw...)
			return
		}
	}))
	defer server.Close()
	ws, _, err := websocket.Dial(context.Background(), strings.Replace(server.URL, "http://", "ws://", 1), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer ws.Close(websocket.StatusNormalClosure, "done")
	transport.ws = ws

	state := &streamState{
		ID:     "stream-empty",
		Kind:   "download",
		Reader: file,
		Credit: 0,
	}
	state.cond = sync.NewCond(&state.mu)
	transport.storeStream(state)
	done := make(chan struct{})
	go func() {
		transport.sendReader(transport.ctx, state, 0)
		close(done)
	}()
	select {
	case <-done:
		t.Fatal("empty-file download sent before the server opened the stream window")
	case <-time.After(50 * time.Millisecond):
	}
	transport.addCredit(state.ID, 1024)

	var captured []byte
	select {
	case captured = <-frames:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for empty-file FIN frame")
	}
	header, payload, err := DecodeBinary(captured)
	if err != nil {
		t.Fatal(err)
	}
	if !header.Fin {
		t.Fatalf("empty-file frame fin = false, want true: %#v", header)
	}
	if len(payload) != 0 {
		t.Fatalf("empty-file frame payload length = %d, want 0", len(payload))
	}
}

func TestSendReaderStopsWhenResetBeforeFirstWindow(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "blocked-download")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = file.WriteString("team context"); err != nil {
		t.Fatal(err)
	}
	if _, err = file.Seek(0, io.SeekStart); err != nil {
		t.Fatal(err)
	}

	transport := &transport{ctx: context.Background(), streams: map[string]*streamState{}}
	state := &streamState{ID: "stream-reset", Kind: "download", Reader: file, Credit: 0}
	state.cond = sync.NewCond(&state.mu)
	transport.storeStream(state)
	done := make(chan struct{})
	go func() {
		transport.sendReader(transport.ctx, state, 0)
		close(done)
	}()

	select {
	case <-done:
		t.Fatal("download exited before a window or reset")
	case <-time.After(50 * time.Millisecond):
	}
	transport.resetStream(state.ID)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("download remained blocked after stream reset")
	}
}

func TestDefaultCapabilitiesMeetGatewayContract(t *testing.T) {
	capabilities := DefaultCapabilities()
	if !capabilities.Process.Exec || !capabilities.Process.PTY || !capabilities.Process.RetainedLogs {
		t.Fatal("process capabilities missing")
	}
	if !capabilities.File.AtomicUpload || !capabilities.File.RangeDownload {
		t.Fatal("file capabilities missing")
	}
	if capabilities.MCP == nil || !capabilities.MCP.LocalProxy {
		t.Fatal("local MCP proxy capability missing")
	}
}

func TestDescribeGatewayReadErrorIncludesCloseStatus(t *testing.T) {
	err := fmt.Errorf("wrapped: %w", websocket.CloseError{Code: websocket.StatusPolicyViolation, Reason: "heartbeat expired"})
	message := describeGatewayReadError(err).Error()
	if !strings.Contains(message, "status=1008") || !strings.Contains(message, "heartbeat expired") {
		t.Fatalf("described close error = %q", message)
	}
}

func TestRunGatewayPublishesConnectedAfterHelloAck(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		connection, err := websocket.Accept(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer connection.Close(websocket.StatusNormalClosure, "done")
		_, raw, err := connection.Read(r.Context())
		if err != nil {
			t.Error(err)
			return
		}
		var hello Frame
		if err = json.Unmarshal(raw, &hello); err != nil {
			t.Error(err)
			return
		}
		ack, _ := json.Marshal(Frame{Type: "hello_ack", ProtocolVersion: ProtocolVersion, DeviceID: hello.DeviceID, ConnectionGeneration: "gen-1", HeartbeatIntervalMS: 20_000})
		if err = connection.Write(r.Context(), websocket.MessageText, ack); err != nil {
			t.Error(err)
			return
		}
		<-r.Context().Done()
	}))
	defer server.Close()

	root := t.TempDir()
	local, err := bridgeruntime.New(root, bridgeruntime.WithMCPConfigPath(filepath.Join(root, "mcp.json")))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(local.Close)
	connected := make(chan string, 1)
	t.Cleanup(local.Close)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	errCh := make(chan error, 1)
	go func() {
		errCh <- RunGateway(ctx, GatewayConfig{
			URL: strings.Replace(server.URL, "http://", "ws://", 1), DeviceID: "device-1", Lease: "lease-1",
			OnConnected: func(generation string) error { connected <- generation; cancel(); return nil },
		}, local)
	}()
	select {
	case generation := <-connected:
		if generation != "gen-1" {
			t.Fatalf("generation = %q", generation)
		}
	case <-time.After(time.Second):
		t.Fatal("connected callback not called")
	}
	<-errCh
}

func TestRunGatewayPublishesInitialMCPCatalog(t *testing.T) {
	root := t.TempDir()
	local, err := bridgeruntime.New(root, bridgeruntime.WithMCPConfigPath(filepath.Join(root, "mcp.json")))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(local.Close)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	for _, generation := range []string{"gen-1", "gen-2"} {
		got := make(chan Frame, 1)
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			ws, err := websocket.Accept(w, r, nil)
			if err != nil {
				t.Error(err)
				return
			}
			defer ws.CloseNow()
			_, data, err := ws.Read(ctx)
			var hello Frame
			if err != nil || json.Unmarshal(data, &hello) != nil || hello.Capabilities == nil || hello.Capabilities.MCP == nil || !hello.Capabilities.MCP.LocalProxy {
				t.Errorf("hello missing MCP capability: %s, %v", data, err)
				return
			}
			ack, _ := json.Marshal(Frame{Type: "hello_ack", ProtocolVersion: ProtocolVersion, DeviceID: hello.DeviceID, ConnectionGeneration: generation, HeartbeatIntervalMS: 20_000})
			if err := ws.Write(ctx, websocket.MessageText, ack); err != nil {
				t.Error(err)
				return
			}
			_, data, err = ws.Read(ctx)
			var event Frame
			if err != nil || json.Unmarshal(data, &event) != nil {
				t.Errorf("read initial catalog: %s, %v", data, err)
				return
			}
			got <- event
		}))
		_ = RunGateway(ctx, GatewayConfig{URL: strings.Replace(server.URL, "http://", "ws://", 1), DeviceID: "device-1", Lease: "lease-1"}, local)
		server.Close()
		select {
		case event := <-got:
			data, _ := event.Data.(map[string]any)
			servers, ok := data["servers"].([]any)
			if event.Type != "event" || event.Name != "mcp.servers_changed" || event.ConnectionGeneration != generation || !ok || len(servers) != 0 {
				t.Fatalf("initial catalog = %#v", event)
			}
			local.AckEvents(event.EventSequence) // Prove the next connection publishes without replay.
		default:
			t.Fatalf("gateway did not publish initial snapshot for %s", generation)
		}
	}
}
