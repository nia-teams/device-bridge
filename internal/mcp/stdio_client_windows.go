package mcp

import (
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"github.com/nia-teams/device-bridge/internal/childenv"
	"github.com/nia-teams/device-bridge/internal/winproc"
)

func stdioCommand(cfg serverConfig, env map[string]string) (stdioOptions, error) {
	path, err := resolveWindowsCommand(cfg.Command, cfg.Cwd, env["PATH"], env["PATHEXT"])
	if err != nil {
		return stdioOptions{}, err
	}
	o := winproc.Options{Path: path, Args: cfg.Args, Dir: cfg.Cwd, Env: childenv.List(env)}
	switch strings.ToLower(filepath.Ext(path)) {
	case ".cmd", ".bat":
		shell := filepath.Join(os.Getenv("SystemRoot"), "System32", "cmd.exe")
		words := append([]string{path}, cfg.Args...)
		for i, arg := range words {
			// cmd.exe variables and nested quote syntax have different parsing rules
			// from Win32 argv. Reject ambiguous values instead of executing fragments.
			if strings.ContainsAny(arg, "%\"\r\n\x00") {
				return stdioOptions{}, fmt.Errorf("unsupported character in batch command or argument")
			}
			words[i] = `"` + arg + `"`
		}
		o.Path = shell
		o.RawCommandLine = `"` + shell + `" /d /v:off /s /c "` + strings.Join(words, " ") + `"`
	}
	return stdioOptions{start: func(stdin, stdout *os.File, stderr io.Writer) (stdioProcess, error) {
		readErr, writeErr, err := os.Pipe()
		if err != nil {
			return stdioProcess{}, err
		}
		defer writeErr.Close()
		o.Files = [3]*os.File{stdin, stdout, writeErr}
		child, err := winproc.Start(o)
		if err != nil {
			readErr.Close()
			return stdioProcess{}, err
		}
		done := make(chan struct{})
		go func() { defer close(done); _, _ = io.Copy(stderr, readErr) }()
		return stdioProcess{
			wait: func() error {
				code, err := child.Wait()
				if err != nil {
					return err
				}
				if code != 0 {
					return fmt.Errorf("process exited with status %d", code)
				}
				return nil
			},
			interrupt: func() { child.Interrupt(stopGrace) }, kill: func() { _ = child.Kill() },
			close: func() { child.Close(); <-done; _ = readErr.Close() },
		}, nil
	}}, nil
}

func resolveWindowsCommand(command, cwd, path, pathext string) (string, error) {
	if pathext == "" {
		pathext = ".COM;.EXE;.BAT;.CMD"
	}
	extensions := filepath.SplitList(pathext)
	candidates := []string{}
	if filepath.IsAbs(command) || filepath.VolumeName(command) != "" || strings.ContainsAny(command, `/\`) {
		if !filepath.IsAbs(command) {
			command = filepath.Join(cwd, command)
		}
		candidates = append(candidates, command)
	} else {
		for _, dir := range filepath.SplitList(path) {
			if !filepath.IsAbs(dir) {
				dir = filepath.Join(cwd, dir)
			}
			candidates = append(candidates, filepath.Join(dir, command))
		}
	}
	for _, candidate := range candidates {
		suffixes := extensions
		if filepath.Ext(candidate) != "" {
			suffixes = []string{""}
		}
		for _, suffix := range suffixes {
			abs, err := filepath.Abs(candidate + suffix)
			if err != nil {
				return "", err
			}
			if info, err := os.Stat(abs); err == nil && info.Mode().IsRegular() {
				return abs, nil
			}
		}
	}
	return "", exec.ErrNotFound
}
