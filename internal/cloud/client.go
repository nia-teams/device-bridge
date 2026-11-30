package cloud

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"runtime"
	"strings"
	"time"

	"github.com/nia-teams/device-bridge/internal/config"
	"golang.org/x/crypto/ssh"
)

type Client struct {
	BaseURL string
	HTTP    *http.Client
}

type PairingStart struct {
	PairingID        string `json:"pairingId"`
	PairingCode      string `json:"pairingCode"`
	VerificationURL  string `json:"verificationUrl"`
	ExpiresInSeconds int    `json:"expiresInSeconds"`
}

type PairingStatus struct {
	Status      string `json:"status"`
	OwnerUserID string `json:"ownerUserId,omitempty"`
}

type DeviceLease struct {
	Lease            string `json:"lease"`
	GatewayURL       string `json:"gatewayUrl"`
	ExpiresInSeconds int    `json:"expiresInSeconds"`
}

type DeviceChallenge struct {
	ChallengeID      string `json:"challengeId"`
	Nonce            string `json:"nonce"`
	OwnerUserID      string `json:"ownerUserId"`
	KeyGeneration    int    `json:"keyGeneration"`
	ExpiresInSeconds int    `json:"expiresInSeconds"`
}

func New(baseURL string) *Client {
	return &Client{
		BaseURL: strings.TrimRight(baseURL, "/"),
		HTTP:    &http.Client{Timeout: 20 * time.Second},
	}
}

func (c *Client) StartPairing(ctx context.Context, cfg *config.Config, signer ssh.Signer) (*PairingStart, string, error) {
	nonce, err := randomNonce()
	if err != nil {
		return nil, "", err
	}
	publicKey := strings.TrimSpace(string(ssh.MarshalAuthorizedKey(signer.PublicKey())))
	var result PairingStart
	if err := c.request(ctx, http.MethodPost, "/api/mac-bridge/pairing/start", "", map[string]any{
		"deviceId":          cfg.DeviceID,
		"deviceName":        cfg.DeviceName,
		"platform":          runtime.GOOS,
		"devicePublicKey":   publicKey,
		"registrationNonce": nonce,
	}, &result); err != nil {
		return nil, "", err
	}
	return &result, nonce, nil
}

func (c *Client) PairingStatus(ctx context.Context, reference string) (*PairingStatus, error) {
	var result PairingStatus
	path := "/api/mac-bridge/pairing/status?reference=" + reference
	if err := c.request(ctx, http.MethodGet, path, "", nil, &result); err != nil {
		return nil, err
	}
	return &result, nil
}

func (c *Client) CompletePairing(
	ctx context.Context,
	cfg *config.Config,
	signer ssh.Signer,
	pairingID, nonce, ownerUserID string,
) error {
	message := []byte(fmt.Sprintf("nia-bridge-register-v1\n%s\n%s\n%s\n%s", pairingID, cfg.DeviceID, nonce, ownerUserID))
	signature, err := signer.Sign(rand.Reader, message)
	if err != nil {
		return err
	}
	return c.request(ctx, http.MethodPost, "/api/mac-bridge/pairing/complete", "", map[string]any{
		"pairingReference": pairingID,
		"platform":         runtime.GOOS,
		"signature":        base64.StdEncoding.EncodeToString(signature.Blob),
	}, &struct{}{})
}

func (c *Client) DeviceChallenge(ctx context.Context, deviceID string) (*DeviceChallenge, error) {
	var result DeviceChallenge
	if err := c.request(ctx, http.MethodPost, "/api/mac-bridge/device-challenge", "", map[string]any{
		"deviceId": deviceID,
	}, &result); err != nil {
		return nil, err
	}
	return &result, nil
}

func signDeviceChallenge(signer ssh.Signer, challenge *DeviceChallenge, deviceID string) (string, error) {
	message := []byte(fmt.Sprintf(
		"nia-bridge-device-auth-v1\n%s\n%s\n%s\n%d\n%s",
		challenge.ChallengeID,
		deviceID,
		challenge.OwnerUserID,
		challenge.KeyGeneration,
		challenge.Nonce,
	))
	signature, err := signer.Sign(rand.Reader, message)
	if err != nil {
		return "", err
	}
	return base64.StdEncoding.EncodeToString(signature.Blob), nil
}

func (c *Client) DeviceLease(ctx context.Context, signer ssh.Signer, deviceID string) (*DeviceLease, error) {
	challenge, err := c.DeviceChallenge(ctx, deviceID)
	if err != nil {
		return nil, err
	}
	signature, err := signDeviceChallenge(signer, challenge, deviceID)
	if err != nil {
		return nil, err
	}
	var result DeviceLease
	if err := c.request(ctx, http.MethodPost, "/api/mac-bridge/device-lease", "", map[string]any{
		"deviceId":    deviceID,
		"challengeId": challenge.ChallengeID,
		"signature":   signature,
	}, &result); err != nil {
		return nil, err
	}
	return &result, nil
}

func (c *Client) request(ctx context.Context, method, path, bearer string, body any, result any) error {
	var reader io.Reader
	if body != nil {
		payload, err := json.Marshal(body)
		if err != nil {
			return err
		}
		reader = bytes.NewReader(payload)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.BaseURL+path, reader)
	if err != nil {
		return err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if bearer != "" {
		req.Header.Set("Authorization", "Bearer "+bearer)
	}
	response, err := c.HTTP.Do(req)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	payload, err := io.ReadAll(io.LimitReader(response.Body, 1<<20))
	if err != nil {
		return err
	}
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return fmt.Errorf("Nia Teams API %s: status=%d body=%s", path, response.StatusCode, strings.TrimSpace(string(payload)))
	}
	if len(payload) == 0 || result == nil {
		return nil
	}
	return json.Unmarshal(payload, result)
}

func randomNonce() (string, error) {
	var nonce [32]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(nonce[:]), nil
}
