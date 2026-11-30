package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"math/big"
	"strings"
	"sync"
)

const maxMessageBytes = 16 << 20

var errUnavailable = errors.New("MCP transport is unavailable")

type rpcMessage struct {
	Version string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Method  string          `json:"method"`
	Result  json.RawMessage `json:"result"`
	Error   json.RawMessage `json:"error"`
}

func (m rpcMessage) isResponse() bool {
	return m.Version == "2.0" && m.Method == "" && len(m.ID) > 0 && (len(m.Result) > 0) != (len(m.Error) > 0)
}

func idKey(id json.RawMessage) (string, bool) {
	id = bytes.TrimSpace(id)
	if len(id) == 0 {
		return "", false
	}
	if id[0] == '"' {
		var key string
		err := json.Unmarshal(id, &key)
		return "s:" + key, err == nil
	}
	var number json.Number
	if json.Unmarshal(id, &number) != nil || number == "" { // null leaves number empty
		return "", false
	}
	return "n:" + numericID(string(number)), true
}

// numericID expresses a validated number as significant digits and a decimal
// exponent. This avoids float rounding and never expands a large exponent.
func numericID(number string) string {
	digits, exponent := number, "0"
	if i := strings.IndexAny(number, "eE"); i >= 0 {
		digits, exponent = number[:i], number[i+1:]
	}
	digits, negative := strings.CutPrefix(digits, "-")
	whole, fraction, _ := strings.Cut(digits, ".")
	digits = strings.TrimLeft(whole+fraction, "0")
	if digits == "" {
		return "0"
	}
	significant := strings.TrimRight(digits, "0")
	var scale big.Int
	scale.SetString(exponent, 10)
	scale.Add(&scale, big.NewInt(int64(len(digits)-len(significant)-len(fraction))))
	if negative {
		significant = "-" + significant
	}
	return significant + "e" + scale.String()
}

const initializedNotification = `{"jsonrpc":"2.0","method":"notifications/initialized"}`

// initialization is scoped to a stdio process or HTTP session. The owning
// transport's mutex protects it, but no I/O runs with that mutex held.
type initialization struct {
	result  json.RawMessage
	pending chan struct{}
}

// begin returns the cached result, or reserves the upstream handshake for
// this caller. A caller receiving (nil, nil) must call finish under mu.
func (i *initialization) begin(ctx context.Context, mu *sync.Mutex) (json.RawMessage, error) {
	for {
		mu.Lock()
		if err := ctx.Err(); err != nil {
			mu.Unlock()
			return nil, err
		}
		pending := i.pending
		if pending == nil {
			result := i.result
			if result == nil {
				i.pending = make(chan struct{})
			}
			mu.Unlock()
			return result, nil
		}
		mu.Unlock()
		select {
		case <-pending:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

func (i *initialization) finish() {
	close(i.pending)
	i.pending = nil
}

func responseResult(raw json.RawMessage) json.RawMessage {
	var msg rpcMessage
	if json.Unmarshal(raw, &msg) == nil && msg.isResponse() && msg.Error == nil {
		return msg.Result
	}
	return nil
}

func replayInitResult(id, result json.RawMessage) json.RawMessage {
	// Both arguments are validated JSON. Append them directly so that even
	// the caller's number spelling or string escapes survive unchanged.
	response := make(json.RawMessage, 0, len(id)+len(result)+36)
	response = append(response, `{"jsonrpc":"2.0","id":`...)
	response = append(response, id...)
	response = append(response, `,"result":`...)
	response = append(response, result...)
	return append(response, '}')
}
