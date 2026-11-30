//go:build unix

package runtime

import (
	"errors"
	"os"
	"os/exec"
	"strings"
	"syscall"

	"github.com/creack/pty"
	"github.com/nia-teams/device-bridge/internal/childenv"
)

func isolateWorker() error {
	if _, err := syscall.Setsid(); err != nil && !errors.Is(err, syscall.EPERM) {
		return err
	}
	return nil
}

func startWorkerProcess(params StartParams, stdout, stderr *os.File) (*workerProcess, error) {
	shellArgs := []string{"-lc", params.Command}
	if params.PTY {
		shellArgs[0] = "-ilc"
	}
	cmd := exec.Command("/bin/bash", shellArgs...)
	cmd.Dir = params.Cwd
	home, _ := os.UserHomeDir()
	cmd.Env = childenv.List(childenv.Merge(params.Env, home))
	process := &workerProcess{}
	if params.PTY {
		ptmx, err := pty.Start(cmd)
		if err != nil {
			return nil, err
		}
		// Canonical TTY input understands EOT while the output remains open.
		process.output = ptmx
		process.stdin = &ptyInput{ptmx}
		process.resize = func(cols, rows uint16) error { return pty.Setsize(ptmx, &pty.Winsize{Cols: cols, Rows: rows}) }
	} else {
		cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
		cmd.Stdout, cmd.Stderr = stdout, stderr
		stdin, err := cmd.StdinPipe()
		if err != nil {
			return nil, err
		}
		if err := cmd.Start(); err != nil {
			_ = stdin.Close()
			return nil, err
		}
		process.stdin = stdin
	}
	process.pid, process.pgid = cmd.Process.Pid, cmd.Process.Pid
	process.signal = func(name string) error { signal, _ := signalValue(name); return syscall.Kill(-process.pgid, signal) }
	process.wait = func() (int, string) {
		if err := cmd.Wait(); err != nil {
			if exit, ok := err.(*exec.ExitError); ok {
				signal := ""
				if status, ok := exit.Sys().(syscall.WaitStatus); ok && status.Signaled() {
					signal = status.Signal().String()
				}
				return exit.ExitCode(), signal
			}
			return 1, ""
		}
		return 0, ""
	}
	process.finish = func() {}
	return process, nil
}

type ptyInput struct{ *os.File }

func (p *ptyInput) Close() error { _, err := p.Write([]byte{4}); return err }

func startOperationWorker(operationDir string) error {
	executable, err := os.Executable()
	if err != nil {
		return err
	}
	// A short shell double-forks the worker so it is not the transport daemon's
	// child. This is the POSIX durability boundary; the worker then
	// calls setsid itself and owns the operation process group.
	script := `trap '' HUP; ` + shellQuote(executable) + ` --operation-worker --operation-dir ` + shellQuote(operationDir) + ` </dev/null >/dev/null 2>&1 &`
	command := exec.Command("/bin/sh", "-c", script)
	command.Stdin = nil
	command.Stdout = nil
	command.Stderr = nil
	if err = command.Run(); err != nil {
		return err
	}
	return waitForOperationWorker(operationDir, workerStartupTimeout)
}

func shellQuote(value string) string { return `'` + strings.ReplaceAll(value, `'`, `'\''`) + `'` }

func signalValue(value string) (syscall.Signal, bool) {
	switch value {
	case "SIGINT":
		return syscall.SIGINT, true
	case "SIGTERM":
		return syscall.SIGTERM, true
	case "SIGKILL":
		return syscall.SIGKILL, true
	default:
		return 0, false
	}
}
