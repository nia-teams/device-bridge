// Device Bridge maintains an authenticated outbound gateway connection and
// handles local process, terminal, file, credential, and MCP operations.
// It does not enable SSH access or expose a general-purpose TCP tunnel.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"golang.org/x/crypto/ssh"

	"github.com/nia-teams/device-bridge/internal/cloud"
	"github.com/nia-teams/device-bridge/internal/config"
	bridgeruntime "github.com/nia-teams/device-bridge/internal/runtime"
	"github.com/nia-teams/device-bridge/internal/singleton"
	"github.com/nia-teams/device-bridge/internal/state"
	"github.com/nia-teams/device-bridge/internal/tunnel"
)

// disabledCheckInterval controls how often the daemon checks the .disabled
// marker, which pauses gateway access without stopping the daemon.
const disabledCheckInterval = 5 * time.Second

var tunnelRetryBackoff = []time.Duration{time.Second, 2 * time.Second, 5 * time.Second, 15 * time.Second, 60 * time.Second}

const defaultGatewayURL = "wss://nia-teams.com/ws/mac-bridge"
const defaultAPIBaseURL = "https://nia-teams.com"

type tunnelEvent struct {
	attempt         uint64
	kind            string
	generation      string
	leaseGatewayURL string
	leaseExpiresAt  time.Time
	err             error
}

func main() {
	gatewayURL := flag.String("gateway", envOr("NIA_DEVICE_GATEWAY_URL", defaultGatewayURL), "reserved gateway URL (the device lease selects the active gateway)")
	apiBaseURL := flag.String("api-base", envOr("NIA_TEAMS_API_BASE", defaultAPIBaseURL), "Nia Teams API base URL")
	name := flag.String("name", "", "override the saved device display name")
	daemon := flag.Bool("daemon", false, "run the background daemon (default mode)")
	uninstall := flag.Bool("uninstall", false, "clear local daemon configuration and status, then exit")
	resetIdentity := flag.Bool("reset-identity", false, "rotate the device ID and clear local pairing")
	pair := flag.Bool("pair", false, "create and complete a browser pairing request, then exit")
	operationWorker := flag.Bool("operation-worker", false, "run one durable native operation worker")
	operationDir := flag.String("operation-dir", "", "operation journal directory (worker mode)")
	profileDir := flag.String("profile-dir", "", "device profile directory (overrides NIA_BRIDGE_PROFILE_DIR)")
	flag.Parse()
	config.SetProfileDir(*profileDir)

	if *operationWorker {
		if err := bridgeruntime.RunOperationWorker(*operationDir); err != nil {
			fmt.Fprintf(os.Stderr, "operation worker: %v\n", err)
			os.Exit(1)
		}
		return
	}
	if *uninstall {
		runUninstall()
		return
	}
	if *resetIdentity {
		runResetIdentity()
		return
	}
	if *pair {
		runPairing(*apiBaseURL)
		return
	}

	// Desktop controllers can request daemon mode explicitly; it is also the default.
	_ = *daemon
	runDaemon(*gatewayURL, *apiBaseURL, *name)
}

// runDaemon maintains the tunnel and publishes status to state.json.
func runDaemon(gatewayURL, apiBaseURL, name string) {
	appVersion := envOr("NIA_BRIDGE_VERSION", "dev")
	fmt.Printf("[daemon] Native Bridge v2 starting version=%s pid=%d\n", appVersion, os.Getpid())
	dir, err := config.Dir()
	if err != nil {
		fmt.Fprintf(os.Stderr, "resolve config dir: %v\n", err)
		os.Exit(1)
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		fmt.Fprintf(os.Stderr, "create config dir: %v\n", err)
		os.Exit(1)
	}
	if err := singleton.Acquire(filepath.Join(dir, "daemon.lock")); err != nil {
		fmt.Fprintln(os.Stderr, "another daemon instance is running (lock held)")
		os.Exit(1)
	}

	cfg, err := config.Load()
	if err != nil {
		fmt.Fprintf(os.Stderr, "load config: %v\n", err)
		os.Exit(1)
	}
	if name != "" {
		cfg.DeviceName = name
		_ = cfg.Save()
	}
	deviceSigner, err := loadDeviceSigner(cfg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "device signer: %v\n", err)
		os.Exit(1)
	}
	reconcileDevicePublicKey(cfg, strings.TrimSpace(string(ssh.MarshalAuthorizedKey(deviceSigner.PublicKey()))))
	_ = cfg.Save()

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt, syscall.SIGTERM)
	defer signal.Stop(sig)
	parentPID := os.Getppid()

	nativeRuntime, err := bridgeruntime.New(filepath.Join(dir, "runtime"))
	if err != nil {
		fmt.Fprintf(os.Stderr, "native runtime: %v\n", err)
		os.Exit(1)
	}

	defer nativeRuntime.Close()

	runCtx, cancelRun := context.WithCancel(context.Background())
	defer cancelRun()
	parentLost := watchDaemonParent(runCtx, parentPID)
	_ = state.WriteIdle(cfg.DeviceID, cfg.DeviceName, cfg.Paired)

	disabledMarker := filepath.Join(dir, ".disabled")
	isDisabled := func() bool {
		_, statErr := os.Stat(disabledMarker)
		return statErr == nil
	}

	cloudClient := cloud.New(apiBaseURL)
	var cancelTunnel context.CancelFunc
	var tunnelActive bool
	var currentAttempt uint64
	var gatewayConnected bool
	var leaseExpiresAt time.Time
	var retryTimer *time.Timer
	var retryC <-chan time.Time
	var retryStep int
	tunnelEvents := make(chan tunnelEvent, 8)
	cancelRetry := func() {
		if retryTimer != nil {
			if !retryTimer.Stop() {
				select {
				case <-retryTimer.C:
				default:
				}
			}
		}
		retryTimer = nil
		retryC = nil
	}
	scheduleRetry := func() {
		if isDisabled() || !cfg.Paired || runCtx.Err() != nil || retryC != nil {
			return
		}
		delay := tunnelRetryBackoff[min(retryStep, len(tunnelRetryBackoff)-1)]
		if retryStep < len(tunnelRetryBackoff)-1 {
			retryStep++
		}
		retryTimer = time.NewTimer(delay)
		retryC = retryTimer.C
		fmt.Printf("[daemon] tunnel reconnect scheduled in %s\n", delay)
	}
	var leaseGatewayURL string

	startTunnel := func() {
		if tunnelActive || isDisabled() || !cfg.Paired || runCtx.Err() != nil {
			return
		}
		cancelRetry()
		currentAttempt++
		attempt := currentAttempt
		ctx, cancel := context.WithCancel(runCtx)
		cancelTunnel = cancel
		tunnelActive = true
		go func() {
			lease, err := cloudClient.DeviceLease(ctx, deviceSigner, cfg.DeviceID)
			if err != nil {
				tunnelEvents <- tunnelEvent{attempt: attempt, kind: "done", err: err}
				return
			}
			leaseExpiresAt := time.Now().Add(time.Duration(lease.ExpiresInSeconds) * time.Second)
			leaseGatewayURL := lease.GatewayURL
			_ = state.Write(state.State{
				Online: false, Paired: cfg.Paired, DeviceName: cfg.DeviceName, DeviceID: cfg.DeviceID,
				GatewayURL: leaseGatewayURL, LeaseExpiresAt: leaseExpiresAt.UnixMilli(),
			})
			err = tunnel.RunGateway(ctx, tunnel.GatewayConfig{
				URL: leaseGatewayURL, DeviceID: cfg.DeviceID, DeviceName: cfg.DeviceName,
				Lease: lease.Lease, AppVersion: appVersion,
				OnConnected: func(generation string) error {
					tunnelEvents <- tunnelEvent{attempt: attempt, kind: "connected", generation: generation, leaseGatewayURL: leaseGatewayURL, leaseExpiresAt: leaseExpiresAt}
					return nil
				},
			}, nativeRuntime)
			tunnelEvents <- tunnelEvent{attempt: attempt, kind: "done", err: err}
		}()
		fmt.Println("[daemon] Nia Teams Device Gateway connecting")
	}

	stopTunnel := func() {
		cancelRetry()
		if !tunnelActive {
			return
		}
		cancelTunnel()
		currentAttempt++ // invalidate late lease/connection callbacks
		tunnelActive = false
		gatewayConnected = false
		_ = state.WriteIdle(cfg.DeviceID, cfg.DeviceName, cfg.Paired)
	}

	if cfg.Paired && !isDisabled() {
		startTunnel()
	} else if !cfg.Paired {
		fmt.Println("[daemon] waiting for browser pairing to complete")
	}

	ticker := time.NewTicker(disabledCheckInterval)
	defer ticker.Stop()
	shutdown := func(reason string) {
		if reason != "" {
			fmt.Printf("[daemon] %s; stopping native Bridge\n", reason)
		}
		stopTunnel()
		state.Clear()
	}
	for {
		select {
		case <-sig:
			shutdown("")
			return
		case <-parentLost:
			shutdown(fmt.Sprintf("owner process %d exited", parentPID))
			return
		case event := <-tunnelEvents:
			if event.attempt != currentAttempt {
				continue
			}
			switch event.kind {
			case "connected":
				gatewayConnected = true
				retryStep = 0
				leaseGatewayURL = event.leaseGatewayURL
				leaseExpiresAt = event.leaseExpiresAt
				fmt.Printf("[daemon] Native Bridge v2 connected version=%s generation=%s\n", appVersion, event.generation)
				_ = state.Write(state.State{
					Online: true, Paired: cfg.Paired, DeviceName: cfg.DeviceName, DeviceID: cfg.DeviceID,
					GatewayURL: leaseGatewayURL, LeaseExpiresAt: leaseExpiresAt.UnixMilli(),
				})
			case "done":
				wasConnected := gatewayConnected
				tunnelActive = false
				gatewayConnected = false
				if event.err != nil && runCtx.Err() == nil {
					fmt.Fprintf(os.Stderr, "[daemon] Native Bridge v2 disconnected version=%s error=%v\n", appVersion, event.err)
				}
				_ = state.WriteIdle(cfg.DeviceID, cfg.DeviceName, cfg.Paired)
				if runCtx.Err() == nil && !isDisabled() && cfg.Paired {
					if wasConnected {
						startTunnel()
					} else {
						scheduleRetry()
					}
				}
			}
		case <-retryC:
			retryTimer = nil
			retryC = nil
			startTunnel()
		case <-ticker.C:
			// Pairing is completed by a separate short-lived daemon command.
			if !cfg.Paired {
				if prior, err := config.Load(); err == nil && prior.DeviceID == cfg.DeviceID && prior.Paired {
					cfg.Paired = true
				}
			}
			switch {
			case isDisabled() && (tunnelActive || retryC != nil):
				stopTunnel()
			case !isDisabled() && !tunnelActive && retryC == nil && cfg.Paired:
				startTunnel()
			case tunnelActive && gatewayConnected:
				_ = state.Write(state.State{
					Online: true, Paired: cfg.Paired, DeviceName: cfg.DeviceName, DeviceID: cfg.DeviceID,
					GatewayURL: leaseGatewayURL, LeaseExpiresAt: leaseExpiresAt.UnixMilli(),
				})
			}
		}
	}
}

// parentLost reports whether the daemon has lost its original launcher.
// An initial parent of PID 1 is not watched.
func parentLost(initialParent, currentParent int) bool {
	return initialParent > 1 && currentParent != initialParent
}

// reconcileDevicePublicKey updates the local public key and clears pairing
// when the signing key changes, allowing the launcher to pair again.
func reconcileDevicePublicKey(cfg *config.Config, currentPublicKey string) {
	if cfg.DevicePublicKey != "" && cfg.DevicePublicKey != currentPublicKey && cfg.Paired {
		cfg.Paired = false
	}
	cfg.DevicePublicKey = currentPublicKey
}

// watchParent detects when the daemon is no longer owned by its launcher.
func watchParent(ctx context.Context, initialParent int, interval time.Duration, currentParent func() int) <-chan struct{} {
	lost := make(chan struct{}, 1)
	if initialParent <= 1 {
		return lost
	}
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if parentLost(initialParent, currentParent()) {
					lost <- struct{}{}
					return
				}
			}
		}
	}()
	return lost
}

// runPairing prints a browser verification URL and waits for approval.
func runPairing(apiBaseURL string) {
	cfg, err := config.Load()
	if err != nil {
		fmt.Fprintf(os.Stderr, "load config: %v\n", err)
		os.Exit(1)
	}
	signer, err := loadDeviceSigner(cfg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "device signer: %v\n", err)
		os.Exit(1)
	}
	client := cloud.New(apiBaseURL)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	pairing, nonce, err := client.StartPairing(ctx, cfg, signer)
	if err != nil {
		fmt.Fprintf(os.Stderr, "start pairing: %v\n", err)
		os.Exit(1)
	}
	payload, _ := json.Marshal(map[string]any{
		"pairingId": pairing.PairingID, "pairingCode": pairing.PairingCode,
		"verificationUrl": pairing.VerificationURL, "expiresInSeconds": pairing.ExpiresInSeconds,
	})
	fmt.Println(string(payload))
	for {
		select {
		case <-ctx.Done():
			fmt.Fprintln(os.Stderr, "pairing expired")
			os.Exit(1)
		case <-time.After(2 * time.Second):
			status, err := client.PairingStatus(ctx, pairing.PairingID)
			if err != nil || status.Status != "approved" || status.OwnerUserID == "" {
				continue
			}
			if err := client.CompletePairing(ctx, cfg, signer, pairing.PairingID, nonce, status.OwnerUserID); err != nil {
				fmt.Fprintf(os.Stderr, "complete pairing: %v\n", err)
				os.Exit(1)
			}
			cfg.Paired = true
			if err := cfg.Save(); err != nil {
				fmt.Fprintf(os.Stderr, "save pairing: %v\n", err)
				os.Exit(1)
			}
			fmt.Println(`{"status":"paired"}`)
			return
		}
	}
}

// runUninstall clears local configuration and status. The launcher manages the
// process lifecycle, and signing keys are stored separately.
func runUninstall() {
	state.Clear()
	if dir, err := config.Dir(); err == nil {
		_ = os.Remove(filepath.Join(dir, "config.json"))
		_ = os.Remove(filepath.Join(dir, ".disabled"))
		_ = os.Remove(filepath.Join(dir, "daemon.lock"))
	}
	fmt.Println("[uninstall] local bridge configuration and status cleared")
}

// runResetIdentity rotates the device ID and clears local pairing. It does not
// change the signing key.
func runResetIdentity() {
	cfg, err := config.Load()
	if err != nil {
		fmt.Fprintf(os.Stderr, "load config: %v\n", err)
		os.Exit(1)
	}
	oldID := cfg.DeviceID
	if err := cfg.RotateIdentity(); err != nil {
		fmt.Fprintf(os.Stderr, "rotate identity: %v\n", err)
		os.Exit(1)
	}
	cfg.Paired = false
	if err := cfg.Save(); err != nil {
		fmt.Fprintf(os.Stderr, "persist reset identity: %v\n", err)
		os.Exit(1)
	}
	state.Clear()
	fmt.Printf("[reset] identity rotated: old deviceId=%s -> new deviceId=%s\n", oldID, cfg.DeviceID)
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
