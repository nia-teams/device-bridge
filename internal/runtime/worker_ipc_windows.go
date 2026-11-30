package runtime

import (
	"crypto/sha256"
	"fmt"
	"net"
	"path/filepath"
	"strings"
	"time"

	"github.com/Microsoft/go-winio"
	"golang.org/x/sys/windows"
)

func workerPipe(operationDir string) (string, string, error) {
	user, err := windows.GetCurrentProcessToken().GetTokenUser()
	if err != nil {
		return "", "", err
	}
	path, err := filepath.Abs(operationDir)
	if err != nil {
		return "", "", err
	}
	sid := user.User.Sid.String()
	digest := sha256.Sum256([]byte(sid + "\x00" + strings.ToLower(path)))
	return fmt.Sprintf(`\\.\pipe\nia-bridge-%x`, digest[:16]), sid, nil
}

func listenWorker(operationDir string) (net.Listener, error) {
	pipe, sid, err := workerPipe(operationDir)
	if err != nil {
		return nil, err
	}
	return winio.ListenPipe(pipe, &winio.PipeConfig{SecurityDescriptor: "D:P(A;;GA;;;" + sid + ")"})
}

func dialWorker(operationDir string) (net.Conn, error) {
	pipe, _, err := workerPipe(operationDir)
	if err != nil {
		return nil, err
	}
	timeout := time.Second
	return winio.DialPipe(pipe, &timeout)
}
