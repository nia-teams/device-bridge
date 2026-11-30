package runtime

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"time"

	"github.com/nia-teams/device-bridge/internal/childenv"
	"github.com/nia-teams/device-bridge/internal/winproc"
	"golang.org/x/sys/windows"
)

func isolateWorker() error { return nil }

func startOperationWorker(operationDir string) error {
	executable, err := os.Executable()
	if err != nil {
		return err
	}
	cmd := exec.Command(executable, "--operation-worker", "--operation-dir", operationDir)
	cmd.SysProcAttr = &syscall.SysProcAttr{CreationFlags: windows.DETACHED_PROCESS | windows.CREATE_NEW_PROCESS_GROUP | windows.CREATE_NO_WINDOW}
	if err := cmd.Start(); err != nil {
		return err
	}
	_ = cmd.Process.Release()
	return waitForOperationWorker(operationDir, workerStartupTimeout)
}

func findPowerShell() (string, error) {
	if path, err := exec.LookPath("pwsh.exe"); err == nil {
		return filepath.Abs(path)
	}
	if root := os.Getenv("SystemRoot"); root != "" {
		path := filepath.Join(root, "System32", "WindowsPowerShell", "v1.0", "powershell.exe")
		if info, err := os.Stat(path); err == nil && info.Mode().IsRegular() {
			return path, nil
		}
	}
	path, err := exec.LookPath("powershell.exe")
	if err != nil {
		return "", err
	}
	return filepath.Abs(path)
}

// The pseudoconsole duplicates its pipe endpoints itself. Unlike os.Pipe on
// Windows, these handles are not inheritable by unrelated children.
func newConsolePipe() (*os.File, *os.File, error) {
	var read, write windows.Handle
	if err := windows.CreatePipe(&read, &write, nil, 0); err != nil {
		return nil, nil, err
	}
	return os.NewFile(uintptr(read), "conpty-read"), os.NewFile(uintptr(write), "conpty-write"), nil
}

func startWorkerProcess(params StartParams, stdout, stderr *os.File) (*workerProcess, error) {
	shell, err := findPowerShell()
	if err != nil {
		return nil, err
	}
	args := []string{"-NoLogo", "-NoProfile"}
	if !params.PTY {
		args = append(args, "-NonInteractive")
	}
	args = append(args, "-ExecutionPolicy", "Bypass", "-Command", params.Command)
	home, _ := os.UserHomeDir()
	o := winproc.Options{Path: shell, Args: args, Dir: params.Cwd, Env: childenv.List(childenv.Merge(params.Env, home))}
	makePipe := os.Pipe
	if params.PTY {
		makePipe = newConsolePipe
	}
	in, stdin, err := makePipe()
	if err != nil {
		return nil, err
	}
	defer in.Close()
	var console windows.Handle
	var output *os.File
	if params.PTY {
		var out *os.File
		output, out, err = newConsolePipe()
		if err != nil {
			stdin.Close()
			return nil, err
		}
		defer out.Close()
		if err = windows.CreatePseudoConsole(windows.Coord{X: 80, Y: 24}, windows.Handle(in.Fd()), windows.Handle(out.Fd()), 0, &console); err != nil {
			stdin.Close()
			output.Close()
			return nil, err
		}
		o.Console = console
	} else {
		o.Files = [3]*os.File{in, stdout, stderr}
	}
	child, err := winproc.Start(o)
	if err != nil {
		stdin.Close()
		if output != nil {
			output.Close()
			windows.ClosePseudoConsole(console)
		}
		return nil, err
	}
	process := &workerProcess{pid: int(child.PID), pgid: int(child.PID), stdin: stdin, output: output}
	var requestedSignal string
	process.signal = func(name string) error {
		requestedSignal = name
		if name == "SIGKILL" {
			return child.Kill()
		}
		child.Interrupt(2 * time.Second)
		if params.PTY && name == "SIGINT" {
			go func() { _, _ = stdin.Write([]byte{3}) }()
		}
		return nil
	}
	process.wait = func() (int, string) { code, _ := child.Wait(); return code, "" }
	process.exitSignal = func() string { return requestedSignal }
	process.finish = func() {
		child.Close()
		if console != 0 {
			windows.ClosePseudoConsole(console)
		}
	}
	if console != 0 {
		process.resize = func(cols, rows uint16) error {
			if cols == 0 || rows == 0 || cols > 32767 || rows > 32767 {
				return fmt.Errorf("invalid terminal dimensions")
			}
			return windows.ResizePseudoConsole(console, windows.Coord{X: int16(cols), Y: int16(rows)})
		}
	}
	return process, nil
}
