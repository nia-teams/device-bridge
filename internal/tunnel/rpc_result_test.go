package tunnel

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	bridgeruntime "github.com/nia-teams/device-bridge/internal/runtime"
	"nhooyr.io/websocket"
)

func TestRPCResultNegotiation(t *testing.T) {
	for _, streamed := range []bool{false, true} {
		name := "legacy"
		if streamed {
			name = "negotiated"
		}
		t.Run(name, func(t *testing.T) {
			root := t.TempDir()
			logs := map[string]string{"small": "hello", "large": strings.Repeat("字😀<\n", 80_000)}
			for _, id := range []string{"small", "large", "huge", "escaped"} {
				dir := filepath.Join(root, "operations", id)
				if err := os.MkdirAll(dir, 0700); err != nil {
					t.Fatal(err)
				}
				manifest, _ := json.Marshal(bridgeruntime.Manifest{OperationID: id, Kind: "process", State: "exited", UpdatedAt: time.Now(), CreatedAt: time.Now()})
				if err := os.WriteFile(filepath.Join(dir, "manifest.json"), manifest, 0600); err != nil {
					t.Fatal(err)
				}
				path := filepath.Join(dir, "stdout.log")
				switch id {
				case "huge":
					f, err := os.Create(path)
					if err != nil {
						t.Fatal(err)
					}
					err = f.Truncate(256 << 20)
					f.Close()
					if err != nil {
						t.Fatal(err)
					}
				case "escaped":
					if err := os.WriteFile(path, bytes.Repeat([]byte("<"), bridgeruntime.MaxRPCResultBytes/6+1), 0600); err != nil {
						t.Fatal(err)
					}
				default:
					if err := os.WriteFile(path, []byte(logs[id]), 0600); err != nil {
						t.Fatal(err)
					}
				}
			}
			local, err := bridgeruntime.New(root)
			if err != nil {
				t.Fatal(err)
			}
			defer local.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			peers := make(chan *websocket.Conn, 1)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				conn, err := websocket.Accept(w, r, nil)
				if err != nil {
					t.Error(err)
					return
				}
				conn.SetReadLimit(legacyRPCFrameBytes)
				peers <- conn
			}))
			defer server.Close()
			gatewayDone := make(chan error, 1)
			go func() {
				gatewayDone <- RunGateway(ctx, GatewayConfig{URL: strings.Replace(server.URL, "http", "ws", 1), DeviceID: "device", Lease: "lease"}, local)
			}()
			var peer *websocket.Conn
			select {
			case peer = <-peers:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			defer func() { cancel(); peer.CloseNow(); <-gatewayDone }()
			type wireFrame struct {
				frame  Frame
				binary *BinaryHeader
				data   []byte
				err    error
			}
			frames := make(chan wireFrame, 4)
			go func() {
				for {
					kind, raw, err := peer.Read(ctx)
					frame := wireFrame{err: err}
					if err == nil && kind == websocket.MessageBinary {
						header, data, err := DecodeBinary(raw)
						frame = wireFrame{binary: &header, data: data, err: err}
					} else if err == nil {
						frame.err = json.Unmarshal(raw, &frame.frame)
						if frame.err == nil && frame.frame.Type == "event" {
							continue
						}
					}
					select {
					case frames <- frame:
					case <-ctx.Done():
						return
					}
					if frame.err != nil {
						return
					}
				}
			}()
			read := func() wireFrame {
				t.Helper()
				select {
				case frame := <-frames:
					if frame.err != nil {
						t.Fatal(frame.err)
					}
					return frame
				case <-ctx.Done():
					t.Fatal(ctx.Err())
					return wireFrame{}
				}
			}
			write := func(frame Frame) {
				t.Helper()
				frame.ProtocolVersion, frame.ConnectionGeneration = 2, "gen"
				payload, err := json.Marshal(frame)
				if err != nil {
					t.Fatal(err)
				}
				if err = peer.Write(ctx, websocket.MessageText, payload); err != nil {
					t.Fatal(err)
				}
			}
			hello := read().frame
			if hello.Type != "hello" || hello.Capabilities == nil || hello.Capabilities.RPC == nil || !hello.Capabilities.RPC.StreamedResult {
				t.Fatalf("hello capability missing: %#v", hello)
			}
			ack := Frame{Type: "hello_ack", DeviceID: hello.DeviceID, HeartbeatIntervalMS: 20_000}
			if streamed {
				ack.Capabilities = &Capabilities{RPC: &RPCCapabilities{StreamedResult: true}}
			}
			write(ack)
			request := func(id, method, op string) Frame {
				t.Helper()
				write(Frame{Type: "request", RequestID: id, OperationID: op, Method: method, TimeoutMS: 1_000, Params: json.RawMessage(`{"timeoutMs":750}`)})
				frame := read().frame
				if frame.Type != "response" || frame.RequestID != id {
					t.Fatalf("unexpected reply: %#v", frame)
				}
				return frame
			}
			assertSmall := func(id string) {
				f := request(id, "process.inspect", "small")
				result, _ := f.Result.(map[string]any)
				if !f.OK || f.ResultStream != nil || result["stdout"] != "hello" {
					t.Fatalf("bad inline result: %#v", f)
				}
			}
			assertSmall("small")
			f := request("large", "process.wait", "large")
			if streamed {
				if !f.OK || f.ResultStream == nil || f.Result != nil {
					t.Fatalf("bad stream descriptor: %#v", f)
				}
				id := f.ResultStream.StreamID
				select {
				case early := <-frames:
					t.Fatalf("frame before window: %#v", early)
				case <-time.After(35 * time.Millisecond):
				}
				var payload bytes.Buffer
				for seq := int64(0); ; seq++ {
					write(Frame{Type: "stream.window", StreamID: id, CreditBytes: 48 * 1024})
					chunk := read()
					if chunk.binary == nil || chunk.binary.StreamID != id || chunk.binary.Sequence != seq || chunk.binary.Offset != int64(payload.Len()) || len(chunk.data) > 48*1024 {
						t.Fatalf("invalid chunk at sequence %d: %#v", seq, chunk.binary)
					}
					payload.Write(chunk.data)
					if chunk.binary.Fin {
						break
					}
				}
				var value map[string]any
				if payload.Len() != f.ResultStream.ByteLength || json.Unmarshal(payload.Bytes(), &value) != nil || value["stdout"] != logs["large"] {
					t.Fatal("stream result did not round-trip")
				}
				f = request("reset", "process.inspect", "large")
				if f.ResultStream == nil {
					t.Fatal("expected stream for reset")
				}
				write(Frame{Type: "stream.reset", StreamID: f.ResultStream.StreamID})
				write(Frame{Type: "stream.window", StreamID: f.ResultStream.StreamID, CreditBytes: 48 * 1024})
				assertSmall("after-reset")
			} else if f.OK || f.ResultStream != nil || f.Error == nil || f.Error.Code != "resource_exhausted" {
				t.Fatalf("legacy oversized reply: %#v", f)
			}
			for _, id := range []string{"huge", "escaped"} {
				f := request(id, "process.wait", id)
				if f.OK || f.ResultStream != nil || f.Error == nil || f.Error.Code != "resource_exhausted" {
					t.Fatalf("oversized %s reply: %#v", id, f)
				}
			}
			assertSmall("after-oversize")
		})
	}
}

func TestResultStreamDeadlineRemovesAbandonedReader(t *testing.T) {
	tx := &transport{ctx: context.Background(), streams: make(map[string]*streamState)}
	ctx, cancel := context.WithTimeout(tx.ctx, 25*time.Millisecond)
	defer cancel()
	tx.openReader(ctx, "abandoned", ioNopCloser{}, 0, 300_000, cancel)
	deadline := time.After(time.Second)
	for tx.stream("abandoned") != nil {
		select {
		case <-deadline:
			t.Fatal("abandoned reader remained registered")
		case <-time.After(time.Millisecond):
		}
	}
}

type ioNopCloser struct{}

func (ioNopCloser) Read([]byte) (int, error) { panic("reader must wait for credit") }
func (ioNopCloser) Close() error             { return nil }

func TestInlineRPCWriteErrorIsReturned(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		peer, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer peer.CloseNow()
		_, _, _ = peer.Read(r.Context())
	}))
	defer server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	ws, _, err := websocket.Dial(ctx, strings.Replace(server.URL, "http", "ws", 1), nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := ws.CloseNow(); err != nil {
		t.Fatal(err)
	}
	tx := &transport{ctx: ctx, ws: ws}
	streamed, err := tx.sendRPCResponse(ctx, cancel, Frame{Type: "response", RequestID: "inline"}, map[string]string{"value": "small"})
	if streamed || err == nil {
		t.Fatalf("inline write to closed socket: streamed=%t err=%v", streamed, err)
	}
}

func TestReplacingStreamClosesBlockedReader(t *testing.T) {
	tx := &transport{ctx: context.Background(), streams: make(map[string]*streamState)}
	r, w := io.Pipe()
	defer w.Close()
	reader := &observedReader{ReadCloser: r, started: make(chan struct{})}
	finished := make(chan struct{})
	tx.openReader(tx.ctx, "same-id", reader, 0, 10, func() { close(finished) })
	tx.addCredit("same-id", 10)
	select {
	case <-reader.started:
	case <-time.After(time.Second):
		t.Fatal("reader did not start")
	}
	replacement := &streamState{ID: "same-id", Kind: "upload"}
	tx.storeStream(replacement)
	select {
	case <-finished:
	case <-time.After(time.Second):
		t.Fatal("old sender did not stop after replacement")
	}
	if reader.closed.Load() != 1 {
		t.Fatalf("reader closed %d times", reader.closed.Load())
	}
	if tx.stream("same-id") != replacement {
		t.Fatal("old sender removed the replacement")
	}
}

type observedReader struct {
	io.ReadCloser
	started chan struct{}
	closed  atomic.Int32
}

func (r *observedReader) Read(p []byte) (int, error) {
	close(r.started)
	return r.ReadCloser.Read(p)
}

func (r *observedReader) Close() error {
	r.closed.Add(1)
	return r.ReadCloser.Close()
}
