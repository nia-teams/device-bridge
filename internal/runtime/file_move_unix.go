//go:build unix

package runtime

import (
	"os"
	"os/exec"
)

func placeUpload(from, to string, replace bool) error {
	if replace {
		return os.Rename(from, to)
	}
	if err := os.Link(from, to); err != nil {
		return err
	}
	// The destination is committed once link succeeds. Cleanup cannot undo it.
	_ = removeUploadStaging(from)
	return nil
}

func removeUploadStaging(path string) error { return os.Remove(path) }

func configureGrepProcess(cmd *exec.Cmd) {}
