package runtime

import (
	"bytes"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/windows"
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

func TestWindowsWorkerJobClosesDescendants(t *testing.T) {
	stdout, err := os.Create(filepath.Join(t.TempDir(), "stdout"))
	if err != nil {
		t.Fatal(err)
	}
	defer stdout.Close()
	process, err := startWorkerProcess(StartParams{Command: `
$ErrorActionPreference = 'Stop'
$child = Start-Process -FilePath (Get-Process -Id $PID).Path -ArgumentList '-NoProfile -Command "Start-Sleep -Seconds 30"' -NoNewWindow -PassThru
[Console]::WriteLine($child.Id)
Start-Sleep -Seconds 30
`}, stdout, stdout)
	if err != nil {
		t.Fatal(err)
	}
	defer process.stdin.Close()
	defer process.finish()

	var output []byte
	var child windows.Handle
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		output, err = os.ReadFile(stdout.Name())
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Contains(output, []byte{'\n'}) {
			continue
		}
		pid, err := strconv.ParseUint(strings.TrimSpace(string(output)), 10, 32)
		if err != nil || pid == 0 {
			t.Fatalf("expected a descendant PID, got %q", output)
		}
		child, err = windows.OpenProcess(windows.SYNCHRONIZE, false, uint32(pid))
		if err != nil {
			t.Fatalf("open descendant: %v", err)
		}
		break
	}
	if child == 0 {
		t.Fatalf("descendant did not report its PID: %q", output)
	}
	defer windows.CloseHandle(child)
	if status, err := windows.WaitForSingleObject(child, 0); err != nil || status != uint32(windows.WAIT_TIMEOUT) {
		t.Fatalf("descendant was not live before closing the job: status=%d, err=%v", status, err)
	}
	process.finish()
	if status, err := windows.WaitForSingleObject(child, 5000); err != nil || status != windows.WAIT_OBJECT_0 {
		t.Fatalf("descendant survived closing the job: status=%d, err=%v", status, err)
	}
}
