package runtime

import (
	"bytes"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestWindowsWorkerPipe(t *testing.T) {
	dir := t.TempDir()
	listener, err := listenWorker(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	worker := &operationWorker{dir: dir}
	go worker.serve(listener)
	response, err := sendWorkerControl(dir, workerControl{Action: "health"})
	if err != nil || !response.OK {
		t.Fatalf("health: %+v, %v", response, err)
	}
}

func TestWindowsWorkerPowerShellAndConPTY(t *testing.T) {
	for _, pty := range []bool{false, true} {
		name := "hidden"
		if pty {
			name = "conpty"
		}
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			stdout, err := os.Create(filepath.Join(dir, "stdout"))
			if err != nil {
				t.Fatal(err)
			}
			defer stdout.Close()
			process, err := startWorkerProcess(StartParams{PTY: pty, Command: `Start-Sleep -Milliseconds 250; [Console]::WriteLine('nia-smoke')`}, stdout, stdout)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { process.finish() }()
			var output bytes.Buffer
			drained := make(chan struct{})
			if pty {
				go func() { defer close(drained); _, _ = io.Copy(&output, process.output) }()
				defer process.output.Close()
				if err := process.resize(100, 30); err != nil {
					t.Errorf("resize: %v", err)
				}
			}
			code, signal := process.wait()
			_ = process.stdin.Close()
			process.finish()
			process.finish = func() {}
			if code != 0 || signal != "" {
				t.Fatalf("exit: %d %q", code, signal)
			}
			if pty {
				select {
				case <-drained:
				case <-time.After(5 * time.Second):
					t.Fatal("ConPTY did not drain")
				}
			} else {
				out, err := os.ReadFile(stdout.Name())
				if err != nil {
					t.Fatal(err)
				}
				output.Write(out)
			}
			if !bytes.Contains(output.Bytes(), []byte("nia-smoke")) {
				t.Fatalf("output: %q", output.Bytes())
			}
		})
	}
}
