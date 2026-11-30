package mcp

import (
	"context"
	"github.com/nia-teams/device-bridge/internal/childenv"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestWindowsStdioResolvesBatchAndMergesPath(t *testing.T) {
	home := t.TempDir()
	bin := filepath.Join(home, ".nia", "bin")
	if err := os.MkdirAll(bin, 0o700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(bin, "mcp-test.cmd")
	if err := os.WriteFile(path, []byte("@echo off\r\necho test\r\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	env := childenv.Merge(map[string]string{"Path": home}, home)
	if env["PATH"] != bin+";"+home {
		t.Fatal(env["PATH"])
	}
	for name := range env {
		if strings.EqualFold(name, "path") && name != "PATH" {
			t.Fatalf("duplicate path key: %q", name)
		}
	}
	got, err := resolveWindowsCommand("mcp-test", "", env["PATH"], ".EXE;.CMD")
	if err != nil || !strings.EqualFold(got, path) {
		t.Fatalf("resolve: %s, %v", got, err)
	}
	c, err := spawnStdio(serverConfig{Command: "mcp-test", Env: map[string]string{"Path": home}}, home)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.run(ctx, func() {}); err == nil {
		t.Fatal("exiting fake server unexpectedly stayed up")
	}
}
