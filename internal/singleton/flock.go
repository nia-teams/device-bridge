// Package singleton uses an OS-level file lock to prevent overlapping daemon
// instances from sharing one user profile and device identity.
package singleton

import (
	"fmt"
	"os"
)

// heldLock keeps the lock open until the process exits.
var heldLock *os.File

// Acquire takes a non-blocking exclusive lock and creates the file if needed.
func Acquire(path string) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return fmt.Errorf("open lock file %s: %w", path, err)
	}
	if err := flock(f); err != nil {
		f.Close()
		return fmt.Errorf("lock %s held by another process: %w", path, err)
	}
	heldLock = f
	return nil
}
