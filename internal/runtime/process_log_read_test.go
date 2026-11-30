//go:build unix

package runtime

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"unicode/utf8"
)

func logReadRuntime(t *testing.T, lines []string) *Runtime {
	t.Helper()
	r := newTestRuntime(t)
	r.operations["log-test"] = &Operation{Manifest: Manifest{OperationID: "log-test", State: "exited"}}
	dir := r.operationDir("log-test")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "stdout.log"), []byte(strings.Join(lines, "\n")+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return r
}

func readLogPage(t *testing.T, r *Runtime, offset, limit int) map[string]any {
	t.Helper()
	params, err := json.Marshal(map[string]int{"lineOffset": offset, "lineLimit": limit})
	if err != nil {
		t.Fatal(err)
	}
	value, rpcErr := r.Handle(context.Background(), "process.log.read", "log-test", params, &testStreams{})
	if rpcErr != nil {
		t.Fatal(rpcErr)
	}
	result := value.(map[string]any)
	encoded, err := json.Marshal(result)
	if err != nil {
		t.Fatal(err)
	}
	if len(encoded) > processLogReadResultBudget {
		t.Fatalf("result is %d bytes, budget %d", len(encoded), processLogReadResultBudget)
	}
	if result["output"] != strings.Join(result["lines"].([]string), "\n") {
		t.Fatal("lines/output contract mismatch")
	}
	if result["state"] != "exited" {
		t.Fatal("state mismatch")
	}
	return result
}

func TestProcessLogReadEscapedXMLPagination(t *testing.T) {
	// Raw pages fit 128 KiB, but duplicate output plus Go HTML escaping do not.
	line := strings.Repeat(`<tag a="&">value</tag>`, 1000)
	lines := []string{line, line, line, "last"}
	r := logReadRuntime(t, lines)
	var got []string
	for offset := 0; offset < len(lines); {
		page := readLogPage(t, r, offset, 200)
		if page["truncated"] == true {
			t.Fatal("whole lines fit individually")
		}
		next := page["nextOffset"].(int)
		if next <= offset || next != offset+len(page["lines"].([]string)) {
			t.Fatal("pagination did not consume exactly the returned lines")
		}
		if offset == 0 && next >= len(lines) {
			t.Fatal("escaped page must be bounded")
		}
		got = append(got, page["lines"].([]string)...)
		if page["totalLines"] != len(lines) {
			t.Fatal("totalLines mismatch")
		}
		offset = next
	}
	if !reflect.DeepEqual(got, lines) {
		t.Fatal("pagination lost or changed lines")
	}
}

func TestProcessLogReadHugeSingleLinePreview(t *testing.T) {
	for _, tc := range []struct{ name, content string }{
		{"plain", strings.Repeat("x", 1<<20)},
		{"escaped", strings.Repeat("<>&\"\\\t", 50000)},
		{"unicode", strings.Repeat("界𐐀\u2028", 50000)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			content := tc.content
			r := logReadRuntime(t, []string{"before", content, "after"})
			first := readLogPage(t, r, 0, 200)
			if !reflect.DeepEqual(first["lines"], []string{"before"}) || first["nextOffset"] != 1 || first["truncated"] == true {
				t.Fatal("oversized line must remain for the next page")
			}
			page := readLogPage(t, r, 1, 200)
			preview := page["lines"].([]string)
			if len(preview) != 1 || len(preview[0]) == 0 || len(preview[0]) >= len(content) || !strings.HasPrefix(content, preview[0]) || !utf8.ValidString(preview[0]) {
				t.Fatal("expected a nonempty UTF-8 prefix preview")
			}
			if page["truncated"] != true || page["nextOffset"] != 2 || page["totalLines"] != 3 {
				t.Fatal("truncated preview must advance exactly one original line")
			}
			last := readLogPage(t, r, 2, 200)
			if !reflect.DeepEqual(last["lines"], []string{"after"}) || last["truncated"] == true || last["nextOffset"] != 3 {
				t.Fatal("line following preview was lost")
			}
		})
	}
}

func TestProcessLogReadOffsetsAndLimits(t *testing.T) {
	r := logReadRuntime(t, []string{"one", "two", "three"})
	for _, tc := range []struct {
		offset, limit, next int
		lines               []string
	}{
		{-5, 1, 1, []string{"one"}}, {1, 1, 2, []string{"two"}},
		{2, int(^uint(0) >> 1), 3, []string{"three"}},
		{99, 1, 3, []string{}}, {0, 0, 3, []string{"one", "two", "three"}},
	} {
		page := readLogPage(t, r, tc.offset, tc.limit)
		if !reflect.DeepEqual(page["lines"], tc.lines) || page["nextOffset"] != tc.next || page["truncated"] == true {
			t.Fatalf("unexpected page: %#v", page)
		}
	}
}

func TestProcessLogReadLargeLog(t *testing.T) {
	// Eleven lines, about 255 KiB raw, including a 121 KiB XML-heavy line.
	lines := []string{strings.Repeat("<>&", (121<<10)/3)}
	for i := 0; i < 10; i++ {
		lines = append(lines, strings.Repeat("<>&", 13400/3))
	}
	r := logReadRuntime(t, lines)
	for offset := 0; offset < len(lines); {
		page := readLogPage(t, r, offset, 200)
		returned := page["lines"].([]string)
		next := page["nextOffset"].(int)
		if next <= offset || next != offset+len(returned) {
			t.Fatal("must advance by returned original lines")
		}
		if page["truncated"] == true {
			if len(returned) != 1 || !strings.HasPrefix(lines[offset], returned[0]) {
				t.Fatal("truncated page must preview one original line")
			}
		} else if !reflect.DeepEqual(returned, lines[offset:next]) {
			t.Fatal("unmarked line truncation")
		}
		offset = next
	}
}
