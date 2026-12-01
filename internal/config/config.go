// Package config loads and persists bridge configuration, including a random
// device ID that stays stable across hardware or network changes.
package config

import (
	"crypto/rand"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"

	"golang.org/x/crypto/ssh"
)

// Config holds the persisted device settings. Gateway addresses are supplied by
// the device lease and are not persisted as configuration.
type Config struct {
	DeviceID   string `json:"deviceId"`
	DeviceName string `json:"deviceName"`
	// DevicePublicKey is the Ed25519 public key used for browser pairing.
	DevicePublicKey string `json:"devicePublicKey,omitempty"`
	// PrivateKey is read only to migrate legacy Unix configuration. Save omits it.
	PrivateKey string `json:"privateKey,omitempty"`
	// Paired is a local record of the last pairing result. The service owns
	// device authorization and revocation.
	Paired bool `json:"paired,omitempty"`
	// BridgeSecret is read only to remove historical standalone-client state.
	// Native protocol v2 authenticates with the device signing key + short lease;
	// Save deliberately omits this obsolete transport credential.
	BridgeSecret string `json:"bridgeSecret,omitempty"`
}

var profileDir string

// SetProfileDir applies the CLI override before any mode opens the profile.
func SetProfileDir(path string) { profileDir = path }

// Dir resolves the CLI override, environment, or current user's Nia profile.
func Dir() (string, error) {
	if profileDir != "" {
		return filepath.Abs(profileDir)
	}
	if path := os.Getenv("NIA_BRIDGE_PROFILE_DIR"); path != "" {
		return filepath.Abs(path)
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(home, ".nia", "device-bridge"), nil
}

func path() (string, error) {
	d, err := Dir()
	if err != nil {
		return "", err
	}
	return filepath.Join(d, "config.json"), nil
}

// Load reads the configuration and persists a generated device ID and default
// device name if they are missing.
func Load() (*Config, error) {
	p, err := path()
	if err != nil {
		return nil, err
	}

	cfg := &Config{}
	if data, err := os.ReadFile(p); err == nil {
		if err := json.Unmarshal(data, cfg); err != nil {
			return nil, fmt.Errorf("parse config %s: %w", p, err)
		}
	} else if !os.IsNotExist(err) {
		return nil, fmt.Errorf("read config %s: %w", p, err)
	}

	dirty := false
	if cfg.DeviceID == "" {
		id, err := newUUID()
		if err != nil {
			return nil, fmt.Errorf("generate deviceId: %w", err)
		}
		cfg.DeviceID = id
		dirty = true
	}
	if cfg.DeviceName == "" {
		cfg.DeviceName = defaultDeviceName()
		dirty = true
	}
	if cfg.BridgeSecret != "" {
		cfg.BridgeSecret = ""
		dirty = true
	}
	if dirty {
		if err := cfg.Save(); err != nil {
			return nil, err
		}
	}
	return cfg, nil
}

// DeviceSigner parses a legacy private key loaded from configuration.
func (c *Config) DeviceSigner() (ssh.Signer, error) {
	if c.PrivateKey == "" {
		return nil, fmt.Errorf("device private key is missing")
	}
	return ssh.ParsePrivateKey([]byte(c.PrivateKey))
}

// RotateIdentity saves a new device ID without changing the signing key.
func (c *Config) RotateIdentity() error {
	id, err := newUUID()
	if err != nil {
		return fmt.Errorf("generate deviceId: %w", err)
	}
	// A save failure leaves the in-memory configuration unchanged.
	staged := *c
	staged.DeviceID = id
	staged.BridgeSecret = ""
	if err := staged.Save(); err != nil {
		return err
	}
	c.DeviceID = id
	c.BridgeSecret = ""
	return nil
}

// Save persists the config (0600, config dir created if missing).
func (c *Config) Save() error {
	d, err := Dir()
	if err != nil {
		return err
	}
	if err := os.MkdirAll(d, 0o700); err != nil {
		return err
	}
	p, err := path()
	if err != nil {
		return err
	}
	persisted := *c
	persisted.PrivateKey = ""
	data, err := json.MarshalIndent(&persisted, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(p, data, 0o600)
}

// newUUID returns a random RFC 4122 version 4 UUID or a randomness error.
func newUUID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	b[6] = (b[6] & 0x0f) | 0x40 // version 4
	b[8] = (b[8] & 0x3f) | 0x80 // variant 10
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16]), nil
}

func defaultDeviceName() string {
	if runtime.GOOS == "darwin" {
		return "My Mac"
	}
	host, _ := os.Hostname()
	if host != "" {
		return host
	}
	if runtime.GOOS == "windows" {
		return "My Windows PC"
	}
	return "My Linux PC"
}
