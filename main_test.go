package main

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nia-teams/device-bridge/internal/config"
)

func TestReconcileDevicePublicKeyResetsPairedWhenKeyRotates(t *testing.T) {
	cfg := &config.Config{
		DeviceID:        "dev-1",
		DevicePublicKey: "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIOldKey",
		Paired:          true,
	}
	reconcileDevicePublicKey(cfg, "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIOldKey")
	if !cfg.Paired {
		t.Fatal("unchanged public key must preserve paired state")
	}

	reconcileDevicePublicKey(cfg, "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAINewKey")
	if cfg.Paired {
		t.Fatal("rotated public key must reset paired state so app auto-repairs")
	}
	if cfg.DevicePublicKey != "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAINewKey" {
		t.Fatalf("unexpected public key: %s", cfg.DevicePublicKey)
	}
}

func TestParentLostOnlyAfterOwnedProcessChanges(t *testing.T) {
	if parentLost(42, 42) {
		t.Fatal("unchanged parent must remain owned")
	}
	if !parentLost(42, 1) {
		t.Fatal("reparenting to launchd must lose ownership")
	}
	if parentLost(1, 1) {
		t.Fatal("a process launched without an app owner must not self-trigger")
	}
}

func TestWatchParentEmitsAfterReparenting(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var parent atomic.Int64
	parent.Store(42)
	lost := watchParent(ctx, 42, time.Millisecond, func() int { return int(parent.Load()) })
	select {
	case <-lost:
		t.Fatal("watcher fired while parent was unchanged")
	case <-time.After(5 * time.Millisecond):
	}
	parent.Store(1)
	select {
	case <-lost:
	case <-time.After(100 * time.Millisecond):
		t.Fatal("watcher did not detect lost parent")
	}
}
