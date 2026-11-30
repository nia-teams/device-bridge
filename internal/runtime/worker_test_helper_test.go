//go:build unix

package runtime

import (
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

const testWorkerDirEnv = "NIA_TEST_OPERATION_WORKER_DIR"

var testWorkerExits sync.Map // operationDir -> <-chan struct{}

func TestMain(m *testing.M) {
	if operationDir := os.Getenv(testWorkerDirEnv); operationDir != "" {
		if err := RunOperationWorker(operationDir); err != nil {
			fmt.Fprintf(os.Stderr, "test operation worker: %v\n", err)
			os.Exit(1)
		}
		os.Exit(0)
	}
	launchOperationWorker = launchTestOperationWorker
	os.Exit(m.Run())
}

func launchTestOperationWorker(operationDir string) error {
	command := exec.Command(os.Args[0])
	// Give the worker an isolated HOME so shell startup files do not affect
	// the stdout and stderr assertions.
	home := filepath.Join(operationDir, "test-home")
	if err := os.MkdirAll(home, 0o700); err != nil {
		return err
	}
	env := make([]string, 0, len(os.Environ())+2)
	for _, value := range os.Environ() {
		if strings.HasPrefix(value, "HOME=") {
			continue
		}
		env = append(env, value)
	}
	env = append(env, "HOME="+home, testWorkerDirEnv+"="+operationDir)
	command.Env = env
	command.Stdin = nil
	command.Stdout = nil
	command.Stderr = os.Stderr
	if err := command.Start(); err != nil {
		return err
	}
	exited := make(chan struct{})
	testWorkerExits.Store(operationDir, (<-chan struct{})(exited))
	go func() {
		_ = command.Wait()
		close(exited)
	}()
	return waitForOperationWorker(operationDir, workerStartupTimeout)
}

func waitForTestWorkerExits(root string) {
	testWorkerExits.Range(func(key, value any) bool {
		operationDir := key.(string)
		if strings.HasPrefix(operationDir, root+string(os.PathSeparator)) {
			<-value.(<-chan struct{})
			testWorkerExits.Delete(key)
		}
		return true
	})
}

func TestWaitForOperationWorkerAcceptsFastSuccessfulExit(t *testing.T) {
	dir := t.TempDir()
	manifest := Manifest{State: "exited"}
	data, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(dir, "manifest.json"), data, 0o600); err != nil {
		t.Fatal(err)
	}
	if err = waitForOperationWorker(dir, 100*time.Millisecond); err != nil {
		t.Fatalf("fast successful exit must count as a successful start: %v", err)
	}
}

func TestWaitForOperationWorkerRejectsFailedManifest(t *testing.T) {
	dir := t.TempDir()
	manifest := Manifest{State: "failed"}
	data, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(dir, "manifest.json"), data, 0o600); err != nil {
		t.Fatal(err)
	}
	if err = waitForOperationWorker(dir, 100*time.Millisecond); err == nil {
		t.Fatal("failed worker manifest must fail startup")
	}
}
