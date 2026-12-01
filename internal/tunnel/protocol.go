package tunnel

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
)

const (
	ProtocolVersion = 2
	maxBinaryBytes  = 64 * 1024
)

var binaryMagic = []byte("NBR2")

type Capabilities struct {
	RPC     *RPCCapabilities `json:"rpc,omitempty"`
	Process struct {
		Exec         bool     `json:"exec"`
		PTY          bool     `json:"pty"`
		Resize       bool     `json:"resize"`
		Signals      []string `json:"signals"`
		RetainedLogs bool     `json:"retainedLogs"`
		Reattach     bool     `json:"reattach"`
	} `json:"process"`
	File struct {
		AtomicUpload  bool     `json:"atomicUpload"`
		RangeDownload bool     `json:"rangeDownload"`
		BundleInstall []string `json:"bundleInstall"`
	} `json:"file"`
	CredentialProjection []string `json:"credentialProjection"`
	MCP                  *struct {
		LocalProxy bool `json:"localProxy"`
	} `json:"mcp,omitempty"`
}

type RPCCapabilities struct {
	StreamedResult bool `json:"streamedResult"`
}

type ResultStream struct {
	StreamID   string `json:"streamId"`
	ByteLength int    `json:"byteLength"`
}

type Limits struct {
	MaxActiveOperations int   `json:"maxActiveOperations"`
	MaxStreams          int   `json:"maxStreams"`
	MaxChunkBytes       int   `json:"maxChunkBytes"`
	MaxUploadBytes      int64 `json:"maxUploadBytes"`
}

type Frame struct {
	ProtocolVersion      int             `json:"protocolVersion,omitempty"`
	Type                 string          `json:"type"`
	DeviceID             string          `json:"deviceId,omitempty"`
	DeviceName           string          `json:"deviceName,omitempty"`
	Lease                string          `json:"lease,omitempty"`
	RuntimeInstanceID    string          `json:"runtimeInstanceId,omitempty"`
	AppVersion           string          `json:"appVersion,omitempty"`
	Platform             string          `json:"platform,omitempty"`
	Arch                 string          `json:"arch,omitempty"`
	Capabilities         *Capabilities   `json:"capabilities,omitempty"`
	Limits               *Limits         `json:"limits,omitempty"`
	LeaseExpiresAt       int64           `json:"leaseExpiresAt,omitempty"`
	HeartbeatIntervalMS  int             `json:"heartbeatIntervalMs,omitempty"`
	RequiredCapabilities []string        `json:"requiredCapabilities,omitempty"`
	ConnectionGeneration string          `json:"connectionGeneration,omitempty"`
	RequestID            string          `json:"requestId,omitempty"`
	OperationID          string          `json:"operationId,omitempty"`
	Method               string          `json:"method,omitempty"`
	TimeoutMS            int             `json:"timeoutMs,omitempty"`
	Params               json.RawMessage `json:"params,omitempty"`
	OK                   bool            `json:"ok"`
	ResultStream         *ResultStream   `json:"resultStream,omitempty"`
	Result               any             `json:"result,omitempty"`
	Error                *ProtocolError  `json:"error,omitempty"`
	EventID              string          `json:"eventId,omitempty"`
	EventSequence        int64           `json:"eventSequence,omitempty"`
	Name                 string          `json:"name,omitempty"`
	Data                 any             `json:"data,omitempty"`
	ThroughSequence      int64           `json:"throughSequence,omitempty"`
	StreamID             string          `json:"streamId,omitempty"`
	CreditBytes          int64           `json:"creditBytes,omitempty"`
	Code                 string          `json:"code,omitempty"`
	Message              string          `json:"message,omitempty"`
	At                   int64           `json:"at,omitempty"`
}

type ProtocolError struct {
	Code      string         `json:"code"`
	Message   string         `json:"message"`
	Retryable bool           `json:"retryable"`
	Details   map[string]any `json:"details,omitempty"`
}

type BinaryHeader struct {
	Type                 string `json:"type"`
	ConnectionGeneration string `json:"connectionGeneration"`
	StreamID             string `json:"streamId"`
	Sequence             int64  `json:"sequence"`
	Offset               int64  `json:"offset"`
	Fin                  bool   `json:"fin"`
	Lane                 string `json:"lane,omitempty"`
}

func EncodeBinary(header BinaryHeader, payload []byte) ([]byte, error) {
	headerBytes, err := json.Marshal(header)
	if err != nil {
		return nil, err
	}
	total := 8 + len(headerBytes) + len(payload)
	if total > maxBinaryBytes {
		return nil, errors.New("binary frame exceeds 64 KiB")
	}
	result := make([]byte, total)
	copy(result[:4], binaryMagic)
	binary.BigEndian.PutUint32(result[4:8], uint32(len(headerBytes)))
	copy(result[8:8+len(headerBytes)], headerBytes)
	copy(result[8+len(headerBytes):], payload)
	return result, nil
}

func DecodeBinary(raw []byte) (BinaryHeader, []byte, error) {
	if len(raw) < 8 || !bytes.Equal(raw[:4], binaryMagic) {
		return BinaryHeader{}, nil, errors.New("bad binary magic")
	}
	headerLength := int(binary.BigEndian.Uint32(raw[4:8]))
	if headerLength <= 0 || 8+headerLength > len(raw) || len(raw) > maxBinaryBytes {
		return BinaryHeader{}, nil, errors.New("bad binary header length")
	}
	var header BinaryHeader
	if err := json.Unmarshal(raw[8:8+headerLength], &header); err != nil {
		return BinaryHeader{}, nil, fmt.Errorf("decode binary header: %w", err)
	}
	if header.Type != "stream.data" || header.StreamID == "" {
		return BinaryHeader{}, nil, errors.New("invalid binary header")
	}
	return header, raw[8+headerLength:], nil
}

func DefaultCapabilities() Capabilities {
	var result Capabilities
	result.RPC = &RPCCapabilities{StreamedResult: true}
	result.Process.Exec = true
	result.Process.PTY = true
	result.Process.Resize = true
	result.Process.Signals = []string{"SIGINT", "SIGTERM", "SIGKILL"}
	result.Process.RetainedLogs = true
	result.Process.Reattach = true
	result.File.AtomicUpload = true
	result.File.RangeDownload = true
	result.File.BundleInstall = []string{"zip"}
	result.CredentialProjection = []string{"mcp-v1"}
	result.MCP = &struct {
		LocalProxy bool `json:"localProxy"`
	}{LocalProxy: true}
	return result
}

func DefaultLimits() Limits {
	return Limits{MaxActiveOperations: 16, MaxStreams: 64, MaxChunkBytes: 65536, MaxUploadBytes: 1 << 30}
}
