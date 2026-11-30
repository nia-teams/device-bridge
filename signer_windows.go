package main

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"os"
	"path/filepath"
	"time"
	"unsafe"

	"github.com/nia-teams/device-bridge/internal/config"
	"golang.org/x/crypto/ssh"
	"golang.org/x/sys/windows"
)

func cryptDeviceKey(data []byte, protect bool) ([]byte, error) {
	var in, out windows.DataBlob
	in.Size = uint32(len(data))
	if len(data) > 0 {
		in.Data = &data[0]
	}
	var err error
	if protect {
		err = windows.CryptProtectData(&in, nil, nil, 0, nil, windows.CRYPTPROTECT_UI_FORBIDDEN, &out)
	} else {
		err = windows.CryptUnprotectData(&in, nil, nil, 0, nil, windows.CRYPTPROTECT_UI_FORBIDDEN, &out)
	}
	if err != nil {
		return nil, err
	}
	native := unsafe.Slice(out.Data, out.Size)
	defer func() { clear(native); _, _ = windows.LocalFree(windows.Handle(uintptr(unsafe.Pointer(out.Data)))) }()
	return append([]byte(nil), native...), nil
}

// loadDeviceSigner loads or creates an Ed25519 key protected by user-scoped DPAPI.
func loadDeviceSigner(_ *config.Config) (ssh.Signer, error) {
	dir, err := config.Dir()
	if err != nil {
		return nil, err
	}
	path := filepath.Join(dir, "device-key.dpapi")
	encoded, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		_, key, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			return nil, err
		}
		defer clear(key)
		der, err := x509.MarshalPKCS8PrivateKey(key)
		if err != nil {
			return nil, err
		}
		defer clear(der)
		encoded, err = cryptDeviceKey(der, true)
		if err != nil {
			return nil, err
		}
		tmp, err := os.CreateTemp(dir, ".device-key-*")
		if err != nil {
			return nil, err
		}
		defer os.Remove(tmp.Name())
		_, err = tmp.Write(encoded)
		if closeErr := tmp.Close(); err == nil {
			err = closeErr
		}
		if err != nil {
			return nil, err
		}
		from, _ := windows.UTF16PtrFromString(tmp.Name())
		to, _ := windows.UTF16PtrFromString(path)
		if err := windows.MoveFileEx(from, to, windows.MOVEFILE_WRITE_THROUGH); err != nil {
			if !os.IsExist(err) {
				return nil, err
			}
			encoded, err = os.ReadFile(path)
			if err != nil {
				return nil, err
			}
		}
	} else if err != nil {
		return nil, err
	}
	der, err := cryptDeviceKey(encoded, false)
	if err != nil {
		return nil, err
	}
	defer clear(der)
	key, err := x509.ParsePKCS8PrivateKey(der)
	if err != nil {
		return nil, err
	}
	return ssh.NewSignerFromKey(key)
}

func watchDaemonParent(ctx context.Context, pid int) <-chan struct{} {
	lost := make(chan struct{})
	if pid <= 1 {
		return lost
	}
	handle, err := windows.OpenProcess(windows.SYNCHRONIZE, false, uint32(pid))
	if err != nil {
		if err == windows.ERROR_INVALID_PARAMETER {
			close(lost)
		}
		return lost
	}
	go func() {
		defer windows.CloseHandle(handle)
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if status, err := windows.WaitForSingleObject(handle, 0); err == nil && status == windows.WAIT_OBJECT_0 {
					close(lost)
					return
				}
			}
		}
	}()
	return lost
}
