package mcp

import (
	"encoding/json"
	"testing"
)

func TestJSONRPCIDKeys(t *testing.T) {
	seen := map[string]bool{}
	for _, equivalents := range [][]string{
		{`1`, `1.0`, `0.01e+2`},
		{`0`, `-0.0`, `0e1000`},
		{`1e1000000000000000000000`, `10e999999999999999999999`},
		{`9007199254740992`}, {`9007199254740993`},
		{`-12.30`, `-123e-1`}, {`"1"`, `"\u0031"`},
	} {
		key, ok := idKey(json.RawMessage(equivalents[0]))
		if !ok || seen[key] {
			t.Fatalf("invalid or colliding key for %v: %s", equivalents, key)
		}
		seen[key] = true
		for _, value := range equivalents[1:] {
			if actual, ok := idKey(json.RawMessage(value)); !ok || actual != key {
				t.Errorf("%s and %s do not match: %q != %q", value, equivalents[0], actual, key)
			}
		}
	}
	for _, value := range []string{``, `null`, `true`, `[]`, `{}`, `1 false`} {
		if key, ok := idKey(json.RawMessage(value)); ok {
			t.Errorf("invalid id %q produced key %q", value, key)
		}
	}
}
