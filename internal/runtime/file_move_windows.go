package runtime

import (
	"golang.org/x/sys/windows"
	"os"
	"os/exec"
	"syscall"
)

func placeUpload(from, to string, replace bool) error {
	source, err := windows.UTF16PtrFromString(from)
	if err != nil {
		return err
	}
	dest, err := windows.UTF16PtrFromString(to)
	if err != nil {
		return err
	}
	var flags uint32 = windows.MOVEFILE_WRITE_THROUGH
	if replace {
		flags |= windows.MOVEFILE_REPLACE_EXISTING
	}
	return windows.MoveFileEx(source, dest, flags)
}

func removeUploadStaging(path string) error {
	// Windows refuses to delete a read-only staging file.
	_ = os.Chmod(path, 0o600)
	return os.Remove(path)
}

func configureGrepProcess(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{CreationFlags: windows.CREATE_NO_WINDOW}
}
