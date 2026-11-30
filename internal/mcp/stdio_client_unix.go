//go:build unix

package mcp

import (
	"github.com/nia-teams/device-bridge/internal/childenv"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
)

func stdioCommand(cfg serverConfig, env map[string]string) (stdioOptions, error) {
	command, err := resolveCommand(cfg.Command, cfg.Cwd, env["PATH"])
	if err != nil {
		return stdioOptions{}, err
	}
	cmd := exec.Command(command, cfg.Args...)
	cmd.Args[0], cmd.Dir, cmd.Env = cfg.Command, cfg.Cwd, childenv.List(env)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	start := func(stdin, stdout *os.File, stderr io.Writer) (stdioProcess, error) {
		cmd.Stdin, cmd.Stdout, cmd.Stderr = stdin, stdout, stderr
		if err := cmd.Start(); err != nil {
			return stdioProcess{}, err
		}
		pgid := -cmd.Process.Pid
		kill := func() { _ = syscall.Kill(pgid, syscall.SIGKILL) }
		return stdioProcess{wait: cmd.Wait, interrupt: func() { _ = syscall.Kill(pgid, syscall.SIGTERM) }, kill: kill, close: kill}, nil
	}
	return stdioOptions{cmd: cmd, start: start}, nil
}

func resolveCommand(command, cwd, path string) (string, error) {
	if strings.ContainsRune(command, filepath.Separator) {
		return command, nil // Relative paths resolve from cmd.Dir.
	}
	for _, dir := range filepath.SplitList(path) {
		if dir == "" {
			dir = "."
		}
		if !filepath.IsAbs(dir) {
			dir = filepath.Join(cwd, dir)
		}
		candidate, err := filepath.Abs(filepath.Join(dir, command))
		if err != nil {
			return "", err
		}
		if info, err := os.Stat(candidate); err == nil && info.Mode().IsRegular() && info.Mode().Perm()&0o111 != 0 {
			return candidate, nil
		}
	}
	return "", exec.ErrNotFound
}
