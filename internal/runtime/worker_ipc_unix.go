//go:build unix

package runtime

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"syscall"
	"time"
)

const workerSocketDirPrefix = "nia-bridge-"

func listenWorker(operationDir string) (net.Listener, error) {
	path, err := workerSocketPath(operationDir)
	if err != nil {
		return nil, err
	}
	_ = os.Remove(path)
	listener, err := net.Listen("unix", path)
	if err != nil {
		return nil, err
	}
	if err = os.Chmod(path, 0o600); err != nil {
		_ = listener.Close()
		return nil, err
	}
	return listener, nil
}

func workerSocketPath(operationDir string) (string, error) {
	base := filepath.Join("/tmp", workerSocketDirPrefix+strconv.Itoa(os.Getuid()))
	if err := ensurePrivateSocketDir(base); err != nil {
		return "", err
	}
	clean, err := filepath.Abs(operationDir)
	if err != nil {
		return "", err
	}
	clean = filepath.Clean(clean)
	digest := sha256.Sum256([]byte(clean))
	return filepath.Join(base, hex.EncodeToString(digest[:16])+".sock"), nil
}

func ensurePrivateSocketDir(path string) error {
	if err := os.Mkdir(path, 0o700); err != nil && !os.IsExist(err) {
		return err
	}
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return errors.New("worker socket directory must be a real directory")
	}
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok || stat.Uid != uint32(os.Getuid()) {
		return errors.New("worker socket directory must be owned by the current user")
	}
	if info.Mode().Perm() != 0o700 {
		return fmt.Errorf("worker socket directory permissions must be 0700, got %04o", info.Mode().Perm())
	}
	return nil
}

func dialWorker(operationDir string) (net.Conn, error) {
	path, err := workerSocketPath(operationDir)
	if err != nil {
		return nil, err
	}
	return net.DialTimeout("unix", path, time.Second)
}
