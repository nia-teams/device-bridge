//go:build unix

package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"time"

	"github.com/nia-teams/device-bridge/internal/config"
	"golang.org/x/crypto/ssh"
)

// loadDeviceSigner reads the signing key from a launcher-inherited descriptor.
// On macOS the launcher retrieves the key from Keychain. Legacy keys loaded
// from configuration are removed on a best-effort basis after parsing.
func loadDeviceSigner(cfg *config.Config) (ssh.Signer, error) {
	if fdText := os.Getenv("NIA_BRIDGE_KEY_FD"); fdText != "" {
		fd, err := strconv.Atoi(fdText)
		if err != nil || fd < 0 {
			return nil, fmt.Errorf("invalid NIA_BRIDGE_KEY_FD")
		}
		data, err := io.ReadAll(os.NewFile(uintptr(fd), "nia-bridge-key"))
		if err != nil {
			return nil, fmt.Errorf("read signing key descriptor: %w", err)
		}
		signer, err := ssh.ParsePrivateKey(data)
		if err != nil {
			return nil, err
		}
		// Remove any legacy private key from the configuration.
		if cfg.PrivateKey != "" {
			cfg.PrivateKey = ""
			_ = cfg.Save()
		}
		return signer, nil
	}
	if cfg.PrivateKey != "" {
		signer, err := ssh.ParsePrivateKey([]byte(cfg.PrivateKey))
		if err != nil {
			return nil, err
		}
		cfg.PrivateKey = ""
		_ = cfg.Save()
		return signer, nil
	}
	return nil, errors.New("device signing key must be supplied through NIA_BRIDGE_KEY_FD")
}

func watchDaemonParent(ctx context.Context, pid int) <-chan struct{} {
	return watchParent(ctx, pid, time.Second, os.Getppid)
}
