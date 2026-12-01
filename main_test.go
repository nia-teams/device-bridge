package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/pem"
	"flag"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nia-teams/device-bridge/internal/config"
	"golang.org/x/crypto/ssh"
)

func TestReconcileDevicePublicKeyResetsPairedWhenKeyRotates(t *testing.T) {
	cfg := &config.Config{
		DeviceID:        "dev-1",
		DevicePublicKey: "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIOldKey",
		Paired:          true,
	}
	reconcileDevicePublicKey(cfg, "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIOldKey")
	if !cfg.Paired {
		t.Fatal("unchanged public key must preserve paired state")
	}

	reconcileDevicePublicKey(cfg, "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAINewKey")
	if cfg.Paired {
		t.Fatal("rotated public key must reset paired state so app auto-repairs")
	}
	if cfg.DevicePublicKey != "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAINewKey" {
		t.Fatalf("unexpected public key: %s", cfg.DevicePublicKey)
	}
}

func TestParentLostOnlyAfterOwnedProcessChanges(t *testing.T) {
	if parentLost(42, 42) {
		t.Fatal("unchanged parent must remain owned")
	}
	if !parentLost(42, 1) {
		t.Fatal("reparenting to launchd must lose ownership")
	}
	if parentLost(1, 1) {
		t.Fatal("a process launched without an app owner must not self-trigger")
	}
}

func TestWatchParentEmitsAfterReparenting(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var parent atomic.Int64
	parent.Store(42)
	lost := watchParent(ctx, 42, time.Millisecond, func() int { return int(parent.Load()) })
	select {
	case <-lost:
		t.Fatal("watcher fired while parent was unchanged")
	case <-time.After(5 * time.Millisecond):
	}
	parent.Store(1)
	select {
	case <-lost:
	case <-time.After(100 * time.Millisecond):
		t.Fatal("watcher did not detect lost parent")
	}
}

func TestProfileCLIHelper(t *testing.T) {
	if os.Getenv("BRIDGE_TEST_PROFILE_CLI") != "1" {
		return
	}
	for index, arg := range os.Args {
		if arg == "--" {
			os.Args = append([]string{os.Args[0]}, os.Args[index+1:]...)
			flag.CommandLine = flag.NewFlagSet(os.Args[0], flag.ExitOnError)
			main()
			return
		}
	}
	t.Fatal("missing CLI arguments")
}

func TestProfileDirCLI(t *testing.T) {
	root := t.TempDir()
	home := filepath.Join(root, "home")
	envPath, flagPath := filepath.Join(root, "env"), filepath.Join(root, "flag")
	for _, tc := range []struct{ name, env, flag, want string }{
		{"default", "", "", filepath.Join(home, ".nia", "device-bridge")},
		{"environment", envPath, "", envPath},
		{"flag", envPath, flagPath, flagPath},
	} {
		t.Run(tc.name, func(t *testing.T) {
			command := func(ctx context.Context, mode string) *exec.Cmd {
				args := []string{"-test.run=^TestProfileCLIHelper$", "--", mode}
				if tc.flag != "" {
					args = append(args, "--profile-dir", tc.flag)
				}
				cmd := exec.CommandContext(ctx, os.Args[0], args...)
				cmd.Env = append(os.Environ(), "HOME="+home, "USERPROFILE="+home, "NIA_BRIDGE_PROFILE_DIR="+tc.env, "BRIDGE_TEST_PROFILE_CLI=1")
				return cmd
			}
			invoke := func(mode string) {
				t.Helper()
				cmd := command(context.Background(), mode)
				if out, err := cmd.CombinedOutput(); err != nil {
					t.Fatalf("%s: %v: %s", mode, err, out)
				}
			}
			invoke("--reset-identity")
			configPath := filepath.Join(tc.want, "config.json")
			if data, err := os.ReadFile(configPath); err != nil || !bytes.Contains(data, []byte(`"deviceId"`)) {
				t.Fatalf("config at %s: %v", configPath, err)
			}
			// Unix hosts supply a signing key via an inherited FD. The Windows
			// launcher uses its OS-keystore implementation instead.
			if runtime.GOOS != "windows" {
				_, key, err := ed25519.GenerateKey(rand.Reader)
				if err != nil {
					t.Fatal(err)
				}
				block, err := ssh.MarshalPrivateKey(key, "test")
				if err != nil {
					t.Fatal(err)
				}
				ctx, stop := context.WithTimeout(context.Background(), 5*time.Second)
				defer stop()
				daemon := command(ctx, "--daemon")
				daemon.Env = append(daemon.Env, "NIA_BRIDGE_KEY_FD=0")
				daemon.Stdin = bytes.NewReader(pem.EncodeToMemory(block))
				if err := daemon.Start(); err != nil {
					t.Fatal(err)
				}
				defer func() {
					if daemon.ProcessState == nil {
						stop()
						_ = daemon.Wait()
					}
				}()
				for {
					_, stateErr := os.Stat(filepath.Join(tc.want, "state.json"))
					_, runtimeErr := os.Stat(filepath.Join(tc.want, "runtime", "operations"))
					_, lockErr := os.Stat(filepath.Join(tc.want, "daemon.lock"))
					if stateErr == nil && runtimeErr == nil && lockErr == nil {
						break
					}
					select {
					case <-ctx.Done():
						t.Fatalf("profile state=%v runtime=%v lock=%v", stateErr, runtimeErr, lockErr)
					case <-time.After(5 * time.Millisecond):
					}
				}
				stop()
				_ = daemon.Wait()
			}
			for _, name := range []string{"state.json", ".disabled", "daemon.lock"} {
				if err := os.WriteFile(filepath.Join(tc.want, name), []byte("test"), 0600); err != nil {
					t.Fatal(err)
				}
			}
			invoke("--uninstall")
			for _, name := range []string{"config.json", "state.json", ".disabled", "daemon.lock"} {
				if _, err := os.Stat(filepath.Join(tc.want, name)); !os.IsNotExist(err) {
					t.Fatalf("%s still exists: %v", name, err)
				}
			}
		})
	}
}
