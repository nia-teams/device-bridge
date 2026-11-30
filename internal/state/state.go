// Package state publishes daemon status to state.json for desktop controllers.
package state

import (
	"encoding/json"
	"os"
	"path/filepath"
	"time"

	"github.com/nia-teams/device-bridge/internal/config"
)

// State is the daemon's published status snapshot.
type State struct {
	// Online is true when the native gateway connection is established.
	Online bool `json:"online"`
	// Paired is the local projection of the cloud pairing state.
	Paired bool `json:"paired"`
	// GatewayURL and LeaseExpiresAt describe the authenticated Nia Teams route.
	GatewayURL     string `json:"gatewayUrl,omitempty"`
	LeaseExpiresAt int64  `json:"leaseExpiresAt,omitempty"`
	// DeviceName mirrors config for display.
	DeviceName string `json:"deviceName"`
	// DeviceID mirrors the stable device identifier in the configuration.
	DeviceID string `json:"deviceId,omitempty"`
	// PID identifies the daemon that wrote this snapshot.
	PID int `json:"pid"`
	// UpdatedAt is the time of the last write in Unix milliseconds.
	UpdatedAt int64 `json:"updatedAt"`
}

func filePath() (string, error) {
	d, err := config.Dir()
	if err != nil {
		return "", err
	}
	return filepath.Join(d, "state.json"), nil
}

// Write replaces the status file with a fully written snapshot.
func Write(s State) error {
	s.UpdatedAt = time.Now().UnixMilli()
	if s.PID == 0 {
		s.PID = os.Getpid()
	}
	d, err := config.Dir()
	if err != nil {
		return err
	}
	if err := os.MkdirAll(d, 0o700); err != nil {
		return err
	}
	p, err := filePath()
	if err != nil {
		return err
	}
	data, err := json.MarshalIndent(s, "", "  ")
	if err != nil {
		return err
	}
	tmp := p + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, p)
}

// Read loads the last published state. Returns (zero, false) if the file is
// missing or unreadable.
func Read() (State, bool) {
	p, err := filePath()
	if err != nil {
		return State{}, false
	}
	data, err := os.ReadFile(p)
	if err != nil {
		return State{}, false
	}
	var s State
	if err := json.Unmarshal(data, &s); err != nil {
		return State{}, false
	}
	return s, true
}

// Fresh reports whether the snapshot was written within maxAge.
func (s State) Fresh(maxAge time.Duration) bool {
	if s.UpdatedAt == 0 {
		return false
	}
	age := time.Since(time.UnixMilli(s.UpdatedAt))
	return age >= 0 && age <= maxAge
}

// Clear removes the state file (best-effort, used on daemon shutdown).
func Clear() {
	if p, err := filePath(); err == nil {
		_ = os.Remove(p)
	}
}

// WriteIdle publishes local identity and pairing status without an active
// gateway or lease. Controllers can still identify the device while paused.
func WriteIdle(deviceID, deviceName string, paired bool) error {
	return Write(State{DeviceID: deviceID, DeviceName: deviceName, Paired: paired})
}
