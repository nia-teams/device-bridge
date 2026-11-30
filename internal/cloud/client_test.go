package cloud

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"runtime"
	"testing"

	"github.com/nia-teams/device-bridge/internal/config"
	"golang.org/x/crypto/ssh"
)

func TestCompletePairingSignsCanonicalMessage(t *testing.T) {
	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	signer, err := ssh.NewSignerFromKey(private)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			PairingReference string `json:"pairingReference"`
			Signature        string `json:"signature"`
			Platform         string `json:"platform"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if body.Platform != runtime.GOOS {
			t.Errorf("platform = %s, want %s", body.Platform, runtime.GOOS)
		}
		message := []byte("nia-bridge-register-v1\npair\nmac\nnonce\nowner")
		signature, err := base64.StdEncoding.DecodeString(body.Signature)
		if err != nil || !ed25519.Verify(public, message, signature) {
			t.Errorf("invalid pairing signature: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{}`))
	}))
	defer server.Close()
	client := New(server.URL)
	cfg := &config.Config{DeviceID: "mac"}
	if err := client.CompletePairing(context.Background(), cfg, signer, "pair", "nonce", "owner"); err != nil {
		t.Fatal(err)
	}
}

func TestDeviceLeaseUsesDeviceProof(t *testing.T) {
	_, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	signer, err := ssh.NewSignerFromKey(private)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/mac-bridge/device-challenge":
			_, _ = w.Write([]byte(`{"challengeId":"challenge","nonce":"nonce","ownerUserId":"507f1f77bcf86cd799439011","keyGeneration":1,"expiresInSeconds":120}`))
		case "/api/mac-bridge/device-lease":
			if r.Header.Get("Authorization") != "" {
				t.Fatalf("device lease must not use user bearer token")
			}
			var body map[string]any
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Fatal(err)
			}
			if body["challengeId"] != "challenge" || body["signature"] == "" {
				t.Fatalf("missing device proof: %#v", body)
			}
			_, _ = w.Write([]byte(`{"lease":"l","gatewayUrl":"wss://gateway","expiresInSeconds":300}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	lease, err := New(server.URL).DeviceLease(context.Background(), signer, "mac")
	if err != nil {
		t.Fatal(err)
	}
	if lease.GatewayURL != "wss://gateway" {
		t.Fatalf("unexpected gateway %q", lease.GatewayURL)
	}
}

func TestPairingNonceHasEntropy(t *testing.T) {
	a, err := randomNonce()
	if err != nil {
		t.Fatal(err)
	}
	b, err := randomNonce()
	if err != nil {
		t.Fatal(err)
	}
	if a == b || len(a) < 40 || sha256.Sum256([]byte(a)) == sha256.Sum256([]byte(b)) {
		t.Fatal("pairing nonces are not independent")
	}
}

func TestStartPairingSendsPlatform(t *testing.T) {
	_, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	signer, err := ssh.NewSignerFromKey(key)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		var body map[string]any
		if err := json.NewDecoder(req.Body).Decode(&body); err != nil {
			t.Error(err)
		}
		if req.URL.Path != "/api/mac-bridge/pairing/start" || body["platform"] != runtime.GOOS {
			t.Errorf("pairing start: %s %#v", req.URL.Path, body)
		}
		_, _ = w.Write([]byte(`{"pairingId":"pair","expiresInSeconds":600}`))
	}))
	defer server.Close()
	pair, nonce, err := New(server.URL).StartPairing(context.Background(), &config.Config{DeviceID: "dev"}, signer)
	if err != nil || pair.PairingID != "pair" || nonce == "" {
		t.Fatalf("start: %+v %q %v", pair, nonce, err)
	}
}
