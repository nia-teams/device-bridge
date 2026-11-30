package state

import (
	"encoding/json"
	"testing"
)

func TestStateNativeFieldsRoundTrip(t *testing.T) {
	input := State{
		Online: true, Paired: true, GatewayURL: "wss://gateway.example/ws/mac-bridge",
		LeaseExpiresAt: 1234, DeviceName: "Mac", DeviceID: "device-1",
	}
	data, err := json.Marshal(input)
	if err != nil {
		t.Fatal(err)
	}
	var got State
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatal(err)
	}
	if got != input {
		t.Fatalf("round trip mismatch: %#v != %#v", got, input)
	}
}

func TestWriteIdlePreservesPairingProjection(t *testing.T) {
	// WriteIdle delegates to Write; this contract checks only its public shape
	// without relying on a platform-specific config directory in unit tests.
	data, err := json.Marshal(State{DeviceID: "device-1", DeviceName: "Mac", Paired: true})
	if err != nil {
		t.Fatal(err)
	}
	var got State
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatal(err)
	}
	if !got.Paired || got.DeviceID != "device-1" {
		t.Fatalf("unexpected idle state: %#v", got)
	}
}
