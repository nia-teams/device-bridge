package mcp

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"os/exec"
	"sync"
	"time"

	"github.com/nia-teams/device-bridge/internal/childenv"
)

const stopGrace = 3 * time.Second

type stdioProcess struct {
	wait                   func() error
	interrupt, kill, close func()
}

type stdioOptions struct {
	cmd   *exec.Cmd // Used by the Unix implementation.
	start func(stdin, stdout *os.File, stderr io.Writer) (stdioProcess, error)
}

type stdioClient struct {
	cmd       *exec.Cmd
	process   stdioProcess
	stdin     *os.File
	stdout    *os.File
	stderr    stderrRing
	write     chan struct{}
	broken    chan struct{}
	breakOnce sync.Once
	done      chan struct{}

	mu      sync.Mutex
	pending map[string]chan json.RawMessage
	init    initialization
}

func spawnStdio(cfg serverConfig, home string) (*stdioClient, error) {
	env := childenv.Merge(cfg.Env, home)
	options, err := stdioCommand(cfg, env)
	if err != nil {
		return nil, err
	}
	cmd := options.cmd
	if cmd != nil {
		cmd.WaitDelay = 100 * time.Millisecond
	}
	c := &stdioClient{cmd: cmd, write: make(chan struct{}, 1), broken: make(chan struct{}), done: make(chan struct{}), pending: make(map[string]chan json.RawMessage)}
	childIn, stdin, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	defer childIn.Close()
	stdout, childOut, err := os.Pipe()
	if err != nil {
		stdin.Close()
		return nil, err
	}
	defer childOut.Close()
	process, err := options.start(childIn, childOut, &c.stderr)
	if err != nil {
		stdin.Close()
		stdout.Close()
		return nil, err
	}
	c.process = process
	c.stdin, c.stdout = stdin, stdout
	return c, nil
}

// run owns the process and pipes until all readers and the child are reaped.
func (c *stdioClient) run(ctx context.Context, changed func()) error {
	defer close(c.done)
	defer c.stdin.Close()
	defer c.stdout.Close()
	readDone := make(chan error, 1)
	go func() { readDone <- c.readStdout(changed) }()
	wait := make(chan error, 1)
	go func() { wait <- c.process.wait() }()
	terminate := func() error {
		c.process.interrupt()
		timer := time.NewTimer(stopGrace)
		defer timer.Stop()
		select {
		case err := <-wait:
			return err
		case <-timer.C:
			c.process.kill()
			return <-wait
		}
	}
	var err error
	readFinished := false
	select {
	case err = <-wait:
		if err == nil {
			err = errors.New("process exited")
		}
	case <-ctx.Done():
		_ = terminate()
	case <-c.broken:
		err = errors.New("stdio connection is broken")
		_ = terminate()
	case err = <-readDone:
		readFinished = true
		if waitErr := terminate(); waitErr != nil && err == nil {
			err = waitErr
		}
		if err == nil {
			err = errors.New("stdout closed")
		}
	}
	// Wrapper commands (such as npx) can exit before their descendants.
	c.process.close()
	if !readFinished {
		// Drain any final response, but do not let leftover inherited file
		// descriptors prevent the supervisor from reaping this instance.
		timer := time.NewTimer(100 * time.Millisecond)
		defer timer.Stop()
		select {
		case <-readDone:
		case <-timer.C:
			c.stdout.Close()
			<-readDone
		}
	}
	return err
}

func (c *stdioClient) readStdout(changed func()) error {
	scanner := bufio.NewScanner(c.stdout)
	scanner.Buffer(make([]byte, 4096), maxMessageBytes)
	for scanner.Scan() {
		var message rpcMessage
		if json.Unmarshal(scanner.Bytes(), &message) != nil || message.Version != "2.0" {
			continue
		}
		if message.Method == "notifications/tools/list_changed" && len(message.ID) == 0 {
			changed()
		} else if key, ok := idKey(message.ID); ok && message.isResponse() {
			c.mu.Lock()
			if reply := c.pending[key]; reply != nil {
				delete(c.pending, key)
				reply <- bytes.Clone(scanner.Bytes())
			}
			c.mu.Unlock()
		}
	}
	return scanner.Err()
}

func (c *stdioClient) rpc(ctx context.Context, key string, msg rpcMessage, raw json.RawMessage) (json.RawMessage, error) {
	switch {
	case msg.Method == "initialize":
		result, err := c.init.begin(ctx, &c.mu)
		if err != nil {
			return nil, err
		}
		if result == nil {
			defer func() {
				c.mu.Lock()
				c.init.finish()
				c.mu.Unlock()
			}()
		}
		select {
		case <-c.done:
			return nil, errUnavailable
		case <-c.broken:
			return nil, errUnavailable
		default:
		}
		if result != nil {
			return replayInitResult(msg.ID, result), nil
		}
		response, err := c.roundTrip(ctx, key, raw, true)
		if err != nil {
			return nil, err
		}
		if result = responseResult(response); result != nil {
			// The child accepted initialize. Complete its handshake even if
			// the original caller disconnects just after receiving the reply.
			notifyCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), stopGrace)
			defer cancel()
			if err := c.send(notifyCtx, json.RawMessage(initializedNotification)); err != nil {
				c.breakConnection()
				return nil, err
			}
			c.mu.Lock()
			c.init.result = result
			c.mu.Unlock()
			return replayInitResult(msg.ID, result), nil
		}
		return response, nil
	case msg.Method == "notifications/initialized" && len(msg.ID) == 0:
		c.mu.Lock()
		handled := c.init.pending != nil || c.init.result != nil
		c.mu.Unlock()
		if handled {
			return nil, nil
		}
	}
	return c.roundTrip(ctx, key, raw, false)
}

func (c *stdioClient) roundTrip(ctx context.Context, key string, raw json.RawMessage, initializing bool) (json.RawMessage, error) {
	var reply chan json.RawMessage
	if key != "" {
		reply = make(chan json.RawMessage, 1)
		c.mu.Lock()
		if c.pending[key] != nil {
			c.mu.Unlock()
			return nil, fmt.Errorf("JSON-RPC id is already in flight")
		}
		c.pending[key] = reply
		c.mu.Unlock()
		defer func() {
			c.mu.Lock()
			if c.pending[key] == reply {
				delete(c.pending, key)
			}
			c.mu.Unlock()
		}()
	}
	if err := c.send(ctx, raw); err != nil || reply == nil {
		return nil, err
	}
	select {
	case response := <-reply:
		return response, nil
	case <-ctx.Done():
		if initializing {
			select {
			case response := <-reply:
				return response, nil
			default:
				// The frame was sent, so the child may have accepted it.
				// Retry only after replacing this process.
				c.breakConnection()
			}
		}
		return nil, ctx.Err()
	case <-c.done:
		select {
		case response := <-reply:
			return response, nil
		default:
			return nil, errUnavailable
		}
	}
}

func (c *stdioClient) breakConnection() {
	c.breakOnce.Do(func() { close(c.broken) })
}

func (c *stdioClient) send(ctx context.Context, raw json.RawMessage) error {
	// Compact multiline JSON into a single NDJSON frame without translating it.
	var line bytes.Buffer
	if err := json.Compact(&line, raw); err != nil {
		return err
	}
	line.WriteByte('\n')
	select {
	case c.write <- struct{}{}:
		defer func() { <-c.write }()
	case <-ctx.Done():
		return ctx.Err()
	case <-c.done:
		return errUnavailable
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	finished := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		_ = c.stdin.SetWriteDeadline(time.Now())
		close(finished)
	})
	n, err := c.stdin.Write(line.Bytes())
	if !stop() {
		<-finished
		_ = c.stdin.SetWriteDeadline(time.Time{})
	}
	if err != nil {
		if n != 0 || ctx.Err() == nil {
			// A partial NDJSON frame cannot be recovered on this connection.
			c.breakConnection()
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return errUnavailable
	}
	return nil
}

// stderrRing retains only the most recent stderr bytes for local diagnostics.
type stderrRing struct {
	data [4096]byte
	end  int
	used int
}

func (r *stderrRing) Write(p []byte) (int, error) {
	n := len(p)
	if n > len(r.data) {
		p = p[n-len(r.data):]
	}
	first := copy(r.data[r.end:], p)
	copy(r.data[:], p[first:])
	r.end = (r.end + len(p)) % len(r.data)
	r.used = min(r.used+len(p), len(r.data))
	return n, nil
}

func (r *stderrRing) String() string {
	start := (r.end - r.used + len(r.data)) % len(r.data)
	if start <= r.end && r.used < len(r.data) {
		return string(r.data[start:r.end])
	}
	return string(r.data[start:]) + string(r.data[:r.end])
}

func superviseStdio(ctx context.Context, name string, cfg serverConfig, home string, setClient func(*stdioClient, string, string), changed func()) {
	backoff := 250 * time.Millisecond
	for ctx.Err() == nil {
		setClient(nil, "starting", "")
		client, err := spawnStdio(cfg, home)
		if err != nil {
			log.Printf("MCP server %q could not start: %v", name, err)
			setClient(nil, "error", "MCP process could not start")
		} else {
			setClient(client, "ready", "")
			started := time.Now()
			err = client.run(ctx, changed)
			if ctx.Err() != nil {
				return
			}
			log.Printf("MCP server %q exited: %v (recent stderr: %q)", name, err, client.stderr.String())
			setClient(nil, "error", "MCP process exited; see daemon logs")
			if time.Since(started) >= 30*time.Second {
				backoff = 250 * time.Millisecond
			}
		}
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		backoff = min(2*backoff, 10*time.Second)
	}
}
