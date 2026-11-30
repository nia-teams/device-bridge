//go:build unix

package singleton

import (
	"fmt"
	"os"
	"syscall"
)

// flock takes a non-blocking advisory lock. The OS releases it on exit.
func flock(f *os.File) error {
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return fmt.Errorf("flock: %w", err)
	}
	return nil
}
