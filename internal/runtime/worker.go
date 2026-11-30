package runtime

import (
	"bufio"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync"
	"time"
)

type workerRequest struct {
	Digest string      `json:"digest"`
	Params StartParams `json:"params"`
}

type workerControl struct {
	Action        string `json:"action"`
	InputSequence int64  `json:"inputSequence,omitempty"`
	DataBase64    string `json:"dataBase64,omitempty"`
	Cols          uint16 `json:"cols,omitempty"`
	Rows          uint16 `json:"rows,omitempty"`
	Signal        string `json:"signal,omitempty"`
}

type workerResponse struct {
	OK        bool   `json:"ok"`
	Error     string `json:"error,omitempty"`
	Duplicate bool   `json:"duplicate,omitempty"`
}

type operationWorker struct {
	dir      string
	manifest Manifest
	process  *workerProcess
	stdin    io.WriteCloser
	mu       sync.Mutex
	inputMu  sync.Mutex
}

type workerProcess struct {
	pid, pgid  int
	stdin      io.WriteCloser
	output     *os.File
	resize     func(uint16, uint16) error
	signal     func(string) error
	wait       func() (int, string)
	finish     func()
	exitSignal func() string
}

func validSignal(value string) bool {
	return value == "SIGINT" || value == "SIGTERM" || value == "SIGKILL"
}

// RunOperationWorker manages one operation, including its terminal, logs,
// manifest, and local IPC. The worker can outlive a transport daemon restart.
func RunOperationWorker(operationDir string) error {
	// On Unix the worker starts a new session here. Windows starts it detached.
	if err := isolateWorker(); err != nil {
		return err
	}
	requestData, err := os.ReadFile(filepath.Join(operationDir, "request.json"))
	if err != nil {
		return err
	}
	var request workerRequest
	if err = json.Unmarshal(requestData, &request); err != nil {
		return err
	}
	manifestData, err := os.ReadFile(filepath.Join(operationDir, "manifest.json"))
	if err != nil {
		return err
	}
	worker := &operationWorker{dir: operationDir}
	if err = json.Unmarshal(manifestData, &worker.manifest); err != nil {
		return err
	}
	worker.manifest.WorkerPID = os.Getpid()
	worker.manifest.State = "starting"
	worker.manifest.UpdatedAt = time.Now()
	if err = worker.persist(); err != nil {
		return err
	}

	listener, err := listenWorker(operationDir)
	if err != nil {
		worker.fail(err)
		return err
	}
	defer listener.Close()
	go worker.serve(listener)
	return worker.run(request.Params)
}

func (worker *operationWorker) run(params StartParams) error {
	startedAt := time.Now()
	stdoutPath := filepath.Join(worker.dir, "stdout.log")
	stderrPath := filepath.Join(worker.dir, "stderr.log")
	stdoutFile, err := os.OpenFile(stdoutPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		worker.fail(err)
		return err
	}

	var stderrFile *os.File
	if !params.PTY {
		stderrFile, err = os.OpenFile(stderrPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
		if err != nil {
			stdoutFile.Close()
			worker.fail(err)
			return err
		}
	}
	process, err := startWorkerProcess(params, stdoutFile, stderrFile)
	if stderrFile != nil {
		stderrFile.Close()
	}
	if err != nil {
		stdoutFile.Close()
		worker.fail(err)
		return err
	}
	worker.mu.Lock()
	worker.process, worker.stdin = process, process.stdin
	worker.markRunningLocked(process.pid, process.pgid)
	worker.mu.Unlock()
	var flushed chan struct{}
	if params.PTY {
		flushed = make(chan struct{})
		go func() { defer close(flushed); worker.copyLog(stdoutFile, process.output, true) }()
	}

	if params.StdinBase64 != "" {
		if input, err := base64.StdEncoding.DecodeString(params.StdinBase64); err == nil {
			go func() {
				worker.inputMu.Lock()
				defer worker.inputMu.Unlock()
				worker.mu.Lock()
				stdin := worker.stdin
				worker.mu.Unlock()
				if stdin != nil {
					_, _ = stdin.Write(input)
					worker.closeInput()
				}
			}()
		}
	}

	exitCode, signal := process.wait()
	worker.mu.Lock()
	if process.exitSignal != nil {
		signal = process.exitSignal()
	}
	worker.process = nil
	worker.mu.Unlock()
	worker.closeInput()
	process.finish()
	if params.PTY {
		select {
		case <-flushed:
		case <-time.After(time.Second):
			_ = process.output.Close()
		}
		_ = process.output.Close()
	} else {
		// command.Wait has flushed direct output files. Close and stat them before
		// exposing terminal state so offsets and retained bytes are atomic.
		_ = stdoutFile.Close()
		stdoutInfo, _ := os.Stat(stdoutPath)
		stderrInfo, _ := os.Stat(stderrPath)
		worker.mu.Lock()
		if stdoutInfo != nil {
			worker.manifest.StdoutEndOffset = min(stdoutInfo.Size(), logLimitBytes)
		}
		if stderrInfo != nil {
			worker.manifest.StderrEndOffset = min(stderrInfo.Size(), logLimitBytes)
		}
		worker.manifest.LogTruncated = (stdoutInfo != nil && stdoutInfo.Size() > logLimitBytes) ||
			(stderrInfo != nil && stderrInfo.Size() > logLimitBytes)
		_ = worker.persistLocked()
		worker.mu.Unlock()
	}
	worker.mu.Lock()
	now := time.Now()
	worker.manifest.ExitCode = &exitCode
	worker.manifest.Signal = signal
	worker.manifest.State = "exited"
	worker.manifest.FinishedAt = &now
	worker.manifest.UpdatedAt = now
	worker.manifest.DurationMS = time.Since(startedAt).Milliseconds()
	worker.stdin = nil
	worker.mu.Unlock()
	return worker.persist()
}

func (worker *operationWorker) markRunningLocked(pid, pgid int) {
	worker.manifest.State = "running"
	worker.manifest.PID = pid
	worker.manifest.PGID = pgid
	worker.manifest.UpdatedAt = time.Now()
	_ = worker.persistLocked()
}

func (worker *operationWorker) copyLog(destination *os.File, source io.Reader, stdout bool) {
	defer destination.Close()
	buffer := make([]byte, 32*1024)
	for {
		n, err := source.Read(buffer)
		if n > 0 {
			worker.mu.Lock()
			current := worker.manifest.StderrEndOffset
			if stdout {
				current = worker.manifest.StdoutEndOffset
			}
			allowed := int64(n)
			if current+allowed > logLimitBytes {
				allowed = logLimitBytes - current
				worker.manifest.LogTruncated = true
			}
			if allowed > 0 {
				_, _ = destination.Write(buffer[:allowed])
				if stdout {
					worker.manifest.StdoutEndOffset += allowed
				} else {
					worker.manifest.StderrEndOffset += allowed
				}
			}
			worker.manifest.UpdatedAt = time.Now()
			_ = worker.persistLocked()
			worker.mu.Unlock()
		}
		if err != nil {
			return
		}
	}
}

func (worker *operationWorker) serve(listener net.Listener) {
	for {
		connection, err := listener.Accept()
		if err != nil {
			return
		}
		go worker.handle(connection)
	}
}

func (worker *operationWorker) handle(connection net.Conn) {
	defer connection.Close()
	_ = connection.SetDeadline(time.Now().Add(5 * time.Second))
	var request workerControl
	if err := json.NewDecoder(bufio.NewReader(connection)).Decode(&request); err != nil {
		_ = json.NewEncoder(connection).Encode(workerResponse{Error: err.Error()})
		return
	}
	response := worker.control(request)
	_ = json.NewEncoder(connection).Encode(response)
}

func (worker *operationWorker) closeInput() {
	worker.mu.Lock()
	stdin := worker.stdin
	worker.stdin = nil
	worker.mu.Unlock()
	if stdin != nil {
		_ = stdin.Close()
	}
}

func (worker *operationWorker) control(request workerControl) workerResponse {
	switch request.Action {
	case "health":
		return workerResponse{OK: true}
	case "input":
		return worker.writeInput(request)
	case "stdin.close":
		worker.closeInput()
		return workerResponse{OK: true}
	}
	worker.mu.Lock()
	defer worker.mu.Unlock()
	switch request.Action {
	case "resize":
		if worker.process == nil || worker.process.resize == nil {
			return workerResponse{Error: "operation has no PTY"}
		}
		if err := worker.process.resize(request.Cols, request.Rows); err != nil {
			return workerResponse{Error: err.Error()}
		}
		return workerResponse{OK: true}
	case "signal":
		if !validSignal(request.Signal) {
			return workerResponse{Error: "unsupported signal"}
		}
		if worker.process == nil {
			return workerResponse{Error: "process is not running"}
		}
		if err := worker.process.signal(request.Signal); err != nil {
			return workerResponse{Error: err.Error()}
		}
		return workerResponse{OK: true}
	default:
		return workerResponse{Error: "unknown worker action"}
	}
}

func (worker *operationWorker) writeInput(request workerControl) workerResponse {
	worker.inputMu.Lock()
	defer worker.inputMu.Unlock()
	worker.mu.Lock()
	sequence, stdin := worker.manifest.InputSequence, worker.stdin
	worker.mu.Unlock()
	if request.InputSequence <= sequence {
		return workerResponse{OK: true, Duplicate: true}
	}
	if stdin == nil {
		return workerResponse{Error: "stdin is closed"}
	}
	data, err := base64.StdEncoding.DecodeString(request.DataBase64)
	if err != nil {
		return workerResponse{Error: "invalid base64 input"}
	}
	if _, err = stdin.Write(data); err != nil {
		return workerResponse{Error: err.Error()}
	}
	worker.mu.Lock()
	defer worker.mu.Unlock()
	worker.manifest.InputSequence = request.InputSequence
	worker.manifest.UpdatedAt = time.Now()
	_ = worker.persistLocked()
	return workerResponse{OK: true}
}

func sendWorkerControl(operationDir string, request workerControl) (workerResponse, error) {
	connection, err := dialWorker(operationDir)
	if err != nil {
		return workerResponse{}, err
	}
	defer connection.Close()
	_ = connection.SetDeadline(time.Now().Add(5 * time.Second))
	if err = json.NewEncoder(connection).Encode(request); err != nil {
		return workerResponse{}, err
	}
	var response workerResponse
	if err = json.NewDecoder(connection).Decode(&response); err != nil {
		return workerResponse{}, err
	}
	if !response.OK {
		return response, errors.New(response.Error)
	}
	return response, nil
}

func workerHealthy(operationDir string) bool {
	_, err := sendWorkerControl(operationDir, workerControl{Action: "health"})
	return err == nil
}

func (worker *operationWorker) fail(err error) {
	worker.mu.Lock()
	defer worker.mu.Unlock()
	worker.manifest.State = "failed"
	worker.manifest.UpdatedAt = time.Now()
	now := time.Now()
	worker.manifest.FinishedAt = &now
	code := 1
	worker.manifest.ExitCode = &code
	worker.manifest.Signal = fmt.Sprintf("worker_error:%s", err.Error())
	_ = worker.persistLocked()
}

func (worker *operationWorker) persist() error {
	worker.mu.Lock()
	defer worker.mu.Unlock()
	return worker.persistLocked()
}

func (worker *operationWorker) persistLocked() error {
	data, err := json.MarshalIndent(worker.manifest, "", "  ")
	if err != nil {
		return err
	}
	temporary := filepath.Join(worker.dir, "manifest.json.tmp")
	if err = os.WriteFile(temporary, data, 0o600); err != nil {
		return err
	}
	return os.Rename(temporary, filepath.Join(worker.dir, "manifest.json"))
}

func writeWorkerRequest(operationDir, digest string, params StartParams) error {
	data, err := json.MarshalIndent(workerRequest{Digest: digest, Params: params}, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(operationDir, "request.json"), data, 0o600)
}

const workerStartupTimeout = 10 * time.Second

func waitForOperationWorker(operationDir string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if workerHealthy(operationDir) {
			return nil
		}
		manifest, err := readManifest(filepath.Join(operationDir, "manifest.json"))
		if err == nil {
			switch manifest.State {
			case "running", "exited":
				// A very short command may exit and remove worker.sock before the
				// first health probe. Its terminal manifest is still a successful start.
				return nil
			case "failed", "canceled", "lost":
				return fmt.Errorf("operation worker entered %s", manifest.State)
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	return context.DeadlineExceeded
}

var launchOperationWorker = startOperationWorker

func readManifest(path string) (Manifest, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return Manifest{}, err
	}
	var manifest Manifest
	err = json.Unmarshal(data, &manifest)
	return manifest, err
}
