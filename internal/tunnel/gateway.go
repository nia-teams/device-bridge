package tunnel

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	bridgeruntime "github.com/nia-teams/device-bridge/internal/runtime"
	"nhooyr.io/websocket"
)

// GatewayConfig is the authenticated Nia Teams Device Gateway contract.
type GatewayConfig struct {
	URL            string
	DeviceID       string
	DeviceName     string
	Lease          string
	LeaseExpiresAt time.Time
	Headers        http.Header
	AppVersion     string
	OnConnected    func(connectionGeneration string) error
}

type streamState struct {
	ID          string
	Kind        string
	OperationID string
	Path        string
	File        *os.File
	Offset      int64
	Sequence    int64
	Credit      int64
	Fin         bool
	mu          sync.Mutex
	cond        *sync.Cond
}

type transport struct {
	ctx              context.Context
	ws               *websocket.Conn
	runtime          *bridgeruntime.Runtime
	generation       string
	writeMu          sync.Mutex
	streamsMu        sync.Mutex
	streams          map[string]*streamState
	lastAck          atomic.Int64
	heartbeatAckCh   chan struct{}
	faultCh          chan error
	faultOnce        sync.Once
	cancel           context.CancelFunc
	lastHeartbeatAck atomic.Int64
}

// RunGateway maintains one native protocol-v2 reverse WSS. Process and file
// resources live in the local runtime journal, not in connection streams.
func RunGateway(ctx context.Context, cfg GatewayConfig, local *bridgeruntime.Runtime) error {
	if cfg.URL == "" || cfg.DeviceID == "" || cfg.Lease == "" {
		return errors.New("gateway URL, device ID and lease are required")
	}
	ws, _, err := websocket.Dial(ctx, cfg.URL, &websocket.DialOptions{HTTPHeader: cfg.Headers})
	if err != nil {
		return fmt.Errorf("connect device gateway: %w", err)
	}
	defer ws.Close(websocket.StatusNormalClosure, "bridge stopped")
	ws.SetReadLimit(1024 * 1024)
	connCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	caps := DefaultCapabilities()
	limits := DefaultLimits()
	t := &transport{ctx: connCtx, ws: ws, runtime: local, streams: map[string]*streamState{}, heartbeatAckCh: make(chan struct{}, 1), faultCh: make(chan error, 1), cancel: cancel}
	if err = t.send(Frame{Type: "hello", ProtocolVersion: ProtocolVersion, DeviceID: cfg.DeviceID, DeviceName: cfg.DeviceName, Lease: cfg.Lease, RuntimeInstanceID: local.InstanceID(), AppVersion: cfg.AppVersion, Platform: runtime.GOOS, Arch: runtime.GOARCH, Capabilities: &caps, Limits: &limits}); err != nil {
		return err
	}
	var hello Frame
	if err = t.readText(&hello); err != nil {
		return fmt.Errorf("read gateway hello ack: %w", err)
	}
	if hello.Type != "hello_ack" || hello.ProtocolVersion != ProtocolVersion || hello.DeviceID != cfg.DeviceID || hello.ConnectionGeneration == "" {
		return fmt.Errorf("unexpected gateway hello response: %s v%d", hello.Type, hello.ProtocolVersion)
	}
	t.generation = hello.ConnectionGeneration
	if cfg.OnConnected != nil {
		if err = cfg.OnConnected(t.generation); err != nil {
			return fmt.Errorf("publish connected state: %w", err)
		}
	}

	reconcile, rpcErr := local.Handle(ctx, "runtime.reconcile", "", json.RawMessage(`{}`), t)
	if rpcErr != nil {
		return errors.New(rpcErr.Message)
	}
	_ = reconcile
	local.PublishMCPSnapshot()

	heartbeatCtx, cancelHeartbeat := context.WithCancel(ctx)
	defer cancelHeartbeat()
	go t.heartbeat(heartbeatCtx, hello.HeartbeatIntervalMS)
	eventCtx, cancelEvents := context.WithCancel(ctx)
	defer cancelEvents()
	go t.eventLoop(eventCtx)

	for {
		messageType, payload, readErr := ws.Read(t.ctx)
		if readErr != nil {
			select {
			case fault := <-t.faultCh:
				return fault
			default:
			}
			return describeGatewayReadError(readErr)
		}
		switch messageType {
		case websocket.MessageText:
			var frame Frame
			if json.Unmarshal(payload, &frame) != nil {
				continue
			}
			if frame.ConnectionGeneration != "" && frame.ConnectionGeneration != t.generation {
				return errors.New("stale gateway generation")
			}
			switch frame.Type {
			case "heartbeat_ack":
				t.notifyHeartbeatAck()
			case "request":
				go t.handleRequest(frame)
			case "event.ack":
				local.AckEvents(frame.ThroughSequence)
				t.lastAck.Store(frame.ThroughSequence)
			case "stream.window":
				t.addCredit(frame.StreamID, frame.CreditBytes)
			case "stream.half_close":
				t.closeUpload(frame.StreamID)
			case "stream.reset":
				t.resetStream(frame.StreamID)
			case "error":
				return fmt.Errorf("gateway error %s: %s", frame.Code, frame.Message)
			}
		case websocket.MessageBinary:
			header, data, decodeErr := DecodeBinary(payload)
			if decodeErr != nil {
				return decodeErr
			}
			if header.ConnectionGeneration != t.generation {
				return errors.New("stale binary generation")
			}
			if err := t.acceptBinary(header, data); err != nil {
				return err
			}
		}
	}
}

func (t *transport) handleRequest(frame Frame) {
	var result any
	var rpcErr *bridgeruntime.RPCError
	defer func() {
		if recovered := recover(); recovered != nil {
			rpcErr = &bridgeruntime.RPCError{Code: "internal_error", Message: fmt.Sprint(recovered), Retryable: false}
		}
		response := Frame{ProtocolVersion: ProtocolVersion, Type: "response", ConnectionGeneration: t.generation, RequestID: frame.RequestID, OperationID: frame.OperationID, OK: rpcErr == nil, Result: result}
		if rpcErr != nil {
			response.Error = &ProtocolError{Code: rpcErr.Code, Message: rpcErr.Message, Retryable: rpcErr.Retryable, Details: rpcErr.Details}
		}
		_ = t.send(response)
	}()
	requestCtx := t.ctx
	var cancel context.CancelFunc
	if frame.TimeoutMS > 0 {
		requestCtx, cancel = context.WithTimeout(t.ctx, time.Duration(frame.TimeoutMS)*time.Millisecond)
		defer cancel()
	}
	result, rpcErr = t.runtime.Handle(requestCtx, frame.Method, frame.OperationID, frame.Params, t)
	if rpcErr == nil && (frame.Method == "process.wait" || frame.Method == "process.inspect") {
		if response, ok := result.(map[string]any); ok {
			if state, _ := response["state"].(string); state == "exited" {
				stdout, stderr := t.runtime.Logs(frame.OperationID)
				response["stdout"] = stdout
				response["stderr"] = stderr
			}
		}
	}
}

func (t *transport) OpenDownload(streamID, path string, offset, length int64) error {
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	if _, err = file.Seek(offset, io.SeekStart); err != nil {
		file.Close()
		return err
	}
	// Start downloads with no client-side credit. The server registers the
	// NativeDeviceStream only after this RPC response returns, then sends the
	// first stream.window. Using zero here makes that window the ready
	// handshake and prevents small files from racing past stream registration.
	state := &streamState{ID: streamID, Kind: "download", Path: path, File: file, Offset: offset, Credit: 0}
	state.cond = sync.NewCond(&state.mu)
	t.storeStream(state)
	go t.sendFile(state, length)
	return nil
}
func (t *transport) OpenUpload(streamID, operationID string, offset int64) error {
	state := &streamState{ID: streamID, Kind: "upload", OperationID: operationID, Offset: offset}
	state.cond = sync.NewCond(&state.mu)
	t.storeStream(state)
	return t.send(Frame{ProtocolVersion: ProtocolVersion, Type: "stream.window", ConnectionGeneration: t.generation, StreamID: streamID, CreditBytes: 1024 * 1024})
}
func (t *transport) storeStream(state *streamState) {
	t.streamsMu.Lock()
	if old := t.streams[state.ID]; old != nil && old.File != nil {
		_ = old.File.Close()
	}
	t.streams[state.ID] = state
	t.streamsMu.Unlock()
}
func (t *transport) stream(id string) *streamState {
	t.streamsMu.Lock()
	defer t.streamsMu.Unlock()
	return t.streams[id]
}
func (t *transport) removeStream(id string) *streamState {
	t.streamsMu.Lock()
	defer t.streamsMu.Unlock()
	state := t.streams[id]
	delete(t.streams, id)
	return state
}
func (t *transport) addCredit(id string, bytes int64) {
	state := t.stream(id)
	if state == nil {
		return
	}
	state.mu.Lock()
	state.Credit += bytes
	state.cond.Broadcast()
	state.mu.Unlock()
}
func (t *transport) resetStream(id string) {
	state := t.removeStream(id)
	if state == nil {
		return
	}
	state.mu.Lock()
	state.Fin = true
	state.cond.Broadcast()
	state.mu.Unlock()
	if state.File != nil {
		_ = state.File.Close()
	}
}
func (t *transport) closeUpload(id string) {
	state := t.removeStream(id)
	if state != nil && state.Kind == "upload" {
		_ = t.runtime.AcceptUpload(state.OperationID, state.Offset, nil, true)
	}
}
func (t *transport) acceptBinary(header BinaryHeader, payload []byte) error {
	state := t.stream(header.StreamID)
	if state == nil {
		return nil
	}
	if state.Kind != "upload" {
		return errors.New("binary data sent to non-upload stream")
	}
	state.mu.Lock()
	expected := state.Offset
	state.mu.Unlock()
	if header.Offset != expected {
		return fmt.Errorf("upload offset mismatch: expected %d got %d", expected, header.Offset)
	}
	if rpcErr := t.runtime.AcceptUpload(state.OperationID, header.Offset, payload, header.Fin); rpcErr != nil {
		return errors.New(rpcErr.Message)
	}
	state.mu.Lock()
	state.Offset += int64(len(payload))
	state.mu.Unlock()
	// Credit replenishes bytes actually consumed. A zero-byte FIN only seals the
	// upload; sending stream.window with creditBytes=0 violates protocol v2 and
	// makes the Gateway close the whole device connection as an invalid frame.
	if len(payload) > 0 {
		_ = t.send(Frame{ProtocolVersion: ProtocolVersion, Type: "stream.window", ConnectionGeneration: t.generation, StreamID: header.StreamID, CreditBytes: int64(len(payload))})
	}
	if header.Fin {
		t.removeStream(header.StreamID)
	}
	return nil
}
func (t *transport) sendFile(state *streamState, length int64) {
	defer func() {
		if state.File != nil {
			_ = state.File.Close()
		}
		t.removeStream(state.ID)
	}()
	buffer := make([]byte, 48*1024)
	remaining := length
	for {
		state.mu.Lock()
		for state.Credit <= 0 && !state.Fin {
			state.cond.Wait()
		}
		if state.Fin {
			state.mu.Unlock()
			return
		}
		allowed := int64(len(buffer))
		if allowed > state.Credit {
			allowed = state.Credit
		}
		if remaining > 0 && allowed > remaining {
			allowed = remaining
		}
		state.mu.Unlock()
		n, err := state.File.Read(buffer[:allowed])
		fin := err == io.EOF || (remaining > 0 && int64(n) >= remaining)
		// A zero-byte EOF still needs a wire frame: the server learns that the
		// stream is complete from `fin`, not from the RPC response. Without this
		// frame an empty file leaves the server-side PassThrough open forever.
		if n > 0 || fin {
			frame, encodeErr := EncodeBinary(BinaryHeader{Type: "stream.data", ConnectionGeneration: t.generation, StreamID: state.ID, Sequence: state.Sequence, Offset: state.Offset, Fin: fin, Lane: "bulk"}, buffer[:n])
			if encodeErr != nil {
				return
			}
			if t.sendBinary(frame) != nil {
				return
			}
			state.mu.Lock()
			state.Credit -= int64(n)
			state.Offset += int64(n)
			state.Sequence++
			state.mu.Unlock()
			if remaining > 0 {
				remaining -= int64(n)
			}
		}
		if fin || err != nil {
			return
		}
	}
}

func (t *transport) eventLoop(ctx context.Context) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		for _, event := range t.runtime.EventsAfter(t.lastAck.Load()) {
			if err := t.send(Frame{ProtocolVersion: ProtocolVersion, Type: "event", ConnectionGeneration: t.generation, EventID: event.ID, EventSequence: event.Sequence, Name: event.Name, OperationID: event.OperationID, Data: event.Data}); err != nil {
				return
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-t.runtime.EventNotify():
		case <-ticker.C:
		}
	}
}

const gatewayWriteDeadline = 5 * time.Second

func (t *transport) heartbeat(ctx context.Context, intervalMS int) {
	if intervalMS <= 0 {
		intervalMS = 20000
	}
	interval := time.Duration(intervalMS) * time.Millisecond
	ticker := time.NewTicker(interval)
	deadline := time.NewTimer(time.Hour)
	if !deadline.Stop() {
		<-deadline.C
	}
	defer ticker.Stop()
	defer deadline.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.heartbeatAckCh:
			if !deadline.Stop() {
				select {
				case <-deadline.C:
				default:
				}
			}
			deadline.Reset(2 * interval)
		case <-deadline.C:
			t.signalFault(fmt.Errorf("gateway heartbeat ACK timeout after %s", 2*interval))
			return
		case <-ticker.C:
			if err := t.send(Frame{ProtocolVersion: ProtocolVersion, Type: "heartbeat", ConnectionGeneration: t.generation, At: time.Now().UnixMilli()}); err != nil {
				t.signalFault(fmt.Errorf("gateway heartbeat write failed: %w", err))
				return
			}
			if !deadline.Stop() {
				select {
				case <-deadline.C:
				default:
				}
			}
			deadline.Reset(2 * interval)
		}
	}
}

func (t *transport) notifyHeartbeatAck() {
	t.lastHeartbeatAck.Store(time.Now().UnixMilli())
	select {
	case t.heartbeatAckCh <- struct{}{}:
	default:
	}
}

func (t *transport) signalFault(err error) {
	t.faultOnce.Do(func() {
		t.faultCh <- err
		t.cancel()
		_ = t.ws.Close(websocket.StatusGoingAway, "gateway connection fault")
	})
}

func (t *transport) send(frame Frame) error {
	payload, err := json.Marshal(frame)
	if err != nil {
		return err
	}
	return t.write(websocket.MessageText, payload)
}

func (t *transport) sendBinary(payload []byte) error {
	return t.write(websocket.MessageBinary, payload)
}

func (t *transport) write(messageType websocket.MessageType, payload []byte) error {
	t.writeMu.Lock()
	defer t.writeMu.Unlock()
	writeCtx, cancel := context.WithTimeout(t.ctx, gatewayWriteDeadline)
	defer cancel()
	return t.ws.Write(writeCtx, messageType, payload)
}
func describeGatewayReadError(err error) error {
	if status := websocket.CloseStatus(err); status != -1 {
		return fmt.Errorf("gateway websocket closed status=%d: %w", status, err)
	}
	return fmt.Errorf("gateway websocket read failed: %w", err)
}

func (t *transport) readText(frame *Frame) error {
	messageType, payload, err := t.ws.Read(t.ctx)
	if err != nil {
		return describeGatewayReadError(err)
	}
	if messageType != websocket.MessageText {
		return errors.New("expected text frame")
	}
	return json.Unmarshal(payload, frame)
}
