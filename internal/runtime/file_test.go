package runtime

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"unicode/utf8"
)

func fileTestHome(t *testing.T) string {
	t.Helper()
	home := t.TempDir()
	if runtime.GOOS == "windows" {
		t.Setenv("USERPROFILE", home)
	} else {
		t.Setenv("HOME", home)
	}
	return home
}

func fileParams(values ...any) json.RawMessage {
	params := make(map[string]any)
	for i := 0; i < len(values); i += 2 {
		params[values[i].(string)] = values[i+1]
	}
	raw, err := json.Marshal(params)
	if err != nil {
		panic(err)
	}
	return raw
}

func writeTestFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

func requireFileCode(t *testing.T, err *RPCError, code string) {
	t.Helper()
	if err == nil || err.Code != code || err.Retryable {
		t.Fatalf("want %s (not retryable), got %#v", code, err)
	}
}

func TestResolveDevicePath(t *testing.T) {
	home := fileTestHome(t)
	for _, c := range []struct{ input, result string }{{"", home}, {".", home}, {"~", home}, {"~/Downloads/x", filepath.Join(home, "Downloads", "x")}, {`~\Downloads\x`, filepath.Join(home, "Downloads", "x")}, {"Desktop/../Docs/.", filepath.Join(home, "Docs")}, {filepath.Join(home, "abs"), filepath.Join(home, "abs")}} {
		value, err := resolveDevicePath(c.input)
		if err != nil || value != c.result {
			t.Errorf("%q = %q, %v; want %q", c.input, value, err, c.result)
		}
	}
	_, err := resolveDevicePath("a\x00b")
	requireFileCode(t, err, "invalid_request")
}

func TestFileListContract(t *testing.T) {
	home := fileTestHome(t)
	writeTestFile(t, filepath.Join(home, "z.txt"), "z")
	writeTestFile(t, filepath.Join(home, "a-dir", "inner.txt"), "a")
	for _, raw := range []json.RawMessage{nil, fileParams("path", ""), fileParams("path", ".")} {
		out, err := fileList(raw)
		if err != nil {
			t.Fatal(err)
		}
		result := out.(map[string]any)
		entries := result["entries"].([]map[string]any)
		if result["path"] != home || result["totalEntries"] != 2 || result["truncated"] != false || len(entries) != 2 || entries[0]["name"] != "a-dir" || entries[0]["isFile"] != false || entries[0]["isDirectory"] != true || entries[0]["size"] != int64(0) || entries[1]["name"] != "z.txt" || entries[1]["isFile"] != true {
			t.Fatal(result)
		}
	}
	_, err := fileList(fileParams("path", "missing"))
	requireFileCode(t, err, "not_found")
	_, err = fileList(fileParams("path", "~/z.txt"))
	requireFileCode(t, err, "not_directory")
}

type contractStream struct{}

func (contractStream) OpenDownload(string, string, int64, int64) error { return nil }
func (contractStream) OpenUpload(string, string, int64) error          { return nil }

func TestFileUploadCollisionAndReplace(t *testing.T) {
	home := fileTestHome(t)
	r, err := New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(r.Close)
	payload := []byte("new content")
	destination := filepath.Join(home, "sub", "file.txt")
	begin := func(id string, replace bool) *RPCError {
		_, err := r.Handle(context.Background(), "file.upload.begin", id, fileParams("path", `~\sub\file.txt`, "workspaceId", "ws_123", "size", len(payload), "mode", 0o600, "sha256", fmt.Sprintf("%x", sha256.Sum256(payload)), "replace", replace), contractStream{})
		return err
	}
	if err := begin("race", false); err != nil {
		t.Fatal(err)
	}
	if err := r.AcceptUpload("race", 0, payload, true); err != nil {
		t.Fatal(err)
	}
	writeTestFile(t, destination, "winner")
	_, failure := r.uploadCommit("race")
	requireFileCode(t, failure, "already_exists")
	_, failure = r.uploadCommit("race")
	requireFileCode(t, failure, "already_exists")
	if got, _ := os.ReadFile(destination); string(got) != "winner" {
		t.Fatalf("race clobbered destination: %q", got)
	}
	if _, err := os.Stat(r.uploads["race"].StagingPath); !os.IsNotExist(err) {
		t.Fatalf("collision staging leak: %v", err)
	}
	requireFileCode(t, begin("exists", false), "already_exists")
	if err := begin("replace", true); err != nil {
		t.Fatal(err)
	}
	manifest, err := os.ReadFile(r.uploadManifestPath("replace"))
	if err != nil {
		t.Fatal(err)
	}
	var disk Upload
	if json.Unmarshal(manifest, &disk) != nil || !disk.Replace || disk.WorkspaceID != "ws_123" || disk.Mode != 0o600 || disk.Path != destination {
		t.Fatalf("unexpected manifest: %s", manifest)
	}
	if err := r.AcceptUpload("replace", 0, payload, true); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		result, err := r.uploadCommit("replace")
		if err != nil || result.(map[string]any)["path"] != destination {
			t.Fatalf("commit: %v %v", result, err)
		}
	}
	if got, _ := os.ReadFile(destination); string(got) != string(payload) {
		t.Fatalf("replace content: %q", got)
	}
	if err := os.Remove(destination); err != nil {
		t.Fatal(err)
	}
	if err := begin("new", false); err != nil {
		t.Fatal(err)
	}
	if err := r.AcceptUpload("new", 0, payload, true); err != nil {
		t.Fatal(err)
	}
	if _, err := r.uploadCommit("new"); err != nil {
		t.Fatal(err)
	}
}

func fileReadLines(raw json.RawMessage) (any, *RPCError) { return readLines(context.Background(), raw) }

func TestFileReadLinesContract(t *testing.T) {
	home := fileTestHome(t)
	writeTestFile(t, filepath.Join(home, "lines"), "one\r\n\r\nthree\nfour")
	writeTestFile(t, filepath.Join(home, "binary"), "first\nsecond\x00")
	for _, v := range []struct {
		offset          int
		limit           *int
		content         string
		start, returned int
	}{
		{2, ptr(2), "\r\nthree\n", 2, 2}, {0, ptr(1), "one\r\n", 1, 1}, {4, nil, "four", 4, 1}, {100, nil, "", 100, 0}, {1, ptr(0), "", 1, 0},
	} {
		params := fileParams("path", "lines", "offset", v.offset, "limit", v.limit)
		value, err := fileReadLines(params)
		if err != nil {
			t.Fatal(err)
		}
		result := value.(map[string]any)
		if result["totalLines"] != 4 || result["path"] != filepath.Join(home, "lines") || result["content"] != v.content || result["startLine"] != v.start || result["linesReturned"] != v.returned || result["truncated"] != false {
			t.Fatal(result)
		}
	}
	_, err := fileReadLines(fileParams("path", "binary", "limit", 1))
	requireFileCode(t, err, "binary_file")
	_, err = fileReadLines(fileParams("path", "."))
	requireFileCode(t, err, "is_directory")
	_, err = fileReadLines(fileParams("path", "unknown"))
	requireFileCode(t, err, "not_found")
	writeTestFile(t, filepath.Join(home, "long"), strings.Repeat("x", maxReadLinesBytes+3)+"\nend\n")
	value, err := fileReadLines(fileParams("path", "long"))
	if err != nil {
		t.Fatal(err)
	}
	result := value.(map[string]any)
	requireBoundedFileResult(t, result, 2)
	if result["totalLines"] != 2 || result["linesReturned"] != 1 || result["truncated"] != true {
		t.Fatalf("wrong budget: returned=%v total=%v truncated=%v", result["linesReturned"], result["totalLines"], result["truncated"])
	}
}

func ptr(x int) *int { return &x }

func withGrepEngines(t *testing.T, test func(t *testing.T, home string, useRG bool)) {
	t.Helper()
	rg, _ := exec.LookPath("rg")
	for _, useRG := range []bool{false, true} {
		t.Run(fmt.Sprintf("ripgrep=%v", useRG), func(t *testing.T) {
			home := fileTestHome(t)
			if useRG {
				if rg == "" {
					t.Skip("real ripgrep is not installed")
				}
				t.Setenv("PATH", filepath.Dir(rg))
			} else {
				t.Setenv("PATH", t.TempDir())
			}
			test(t, home, useRG)
		})
	}
}

func TestFileGrepEngines(t *testing.T) {
	withGrepEngines(t, func(t *testing.T, home string, useRG bool) {
		for name, data := range map[string]string{"src/test.txt": "no\nFound a\r\nfound b\n", ".git/ignored": "found\n", "node_modules/ignored": "found\n", "late.bin": "found then binary\n\x00", "large": "found\n" + strings.Repeat(" ", grepFileBudget)} {
			writeTestFile(t, filepath.Join(home, filepath.FromSlash(name)), data)
		}
		for _, tc := range []struct {
			path      string
			limit     int
			count     int
			first     string
			truncated bool
		}{{"", 0, 2, "src/test.txt", false}, {".", 1, 1, "src/test.txt", true}, {"src/test.txt", 2, 2, "test.txt", false}, {"late.bin", 2, 0, "", false}, {"large", 2, 0, "", false}} {
			value, err := fileGrep(context.Background(), fileParams("path", tc.path, "pattern", "(?i)^found", "limit", tc.limit))
			if err != nil {
				t.Fatal(err)
			}
			got := value.(grepResult)
			if got.Matches == nil || len(got.Matches) != tc.count || got.Truncated != tc.truncated {
				t.Fatalf("%q: %#v", tc.path, got)
			}
			if tc.count > 0 && got.Matches[0] != (grepMatch{tc.first, 2, "Found a"}) {
				t.Fatal(got)
			}
		}
		_, err := fileGrep(context.Background(), fileParams("path", "missing", "pattern", "["))
		requireFileCode(t, err, "invalid_regex")
		_, err = fileGrep(context.Background(), fileParams("path", "missing", "pattern", "ok"))
		requireFileCode(t, err, "not_found")
		writeTestFile(t, filepath.Join(home, ".env.example"), "hidden\n")
		writeTestFile(t, filepath.Join(home, "dist", "built.txt"), "hidden\n")
		if useRG {
			// ripgrep consults .gitignore when the search root is a repository.
			writeTestFile(t, filepath.Join(home, ".gitignore"), "dist/\n")
		}
		value, err := fileGrep(context.Background(), fileParams("pattern", "^hidden$"))
		if err != nil {
			t.Fatal(err)
		}
		matches := value.(grepResult).Matches
		want := 2
		if useRG {
			want = 1
		}
		if len(matches) != want || matches[0].Path != ".env.example" {
			t.Fatalf("hidden/ignored matches: %#v", matches)
		}
		writeTestFile(t, filepath.Join(home, "long-match"), "found"+strings.Repeat("界", 1024))
		value, err = fileGrep(context.Background(), fileParams("path", "long-match", "pattern", "^found"))
		if err != nil {
			t.Fatal(err)
		}
		result := value.(grepResult)
		if !result.Truncated || len(result.Matches) != 1 || len(result.Matches[0].Text) != 1022 || !utf8.ValidString(result.Matches[0].Text) {
			t.Fatal("long grep match was not truncated at a UTF-8 boundary")
		}
	})
}

// Assert on literal contract limits, not the implementation's constants. Include
// every field set by the tunnel's successful response envelope.
func requireBoundedFileResult(t *testing.T, result any, maxUnused int) {
	t.Helper()
	const budget = 384 * 1024
	payload, err := json.Marshal(result)
	if err != nil || len(payload) > budget || len(payload) < budget-maxUnused {
		t.Fatalf("result JSON = %d bytes, want at most %d with at most %d bytes unused (%v)", len(payload), budget, maxUnused, err)
	}
	frame, err := json.Marshal(map[string]any{
		"protocolVersion": 2, "type": "response", "connectionGeneration": "generation",
		"requestId": "request", "operationId": "operation", "ok": true, "result": json.RawMessage(payload),
	})
	if err != nil || len(frame) >= 512*1024 {
		t.Fatalf("response frame = %d bytes, want <512 KiB (%v)", len(frame), err)
	}
}

func TestFileRPCJSONBudgets(t *testing.T) {
	home := fileTestHome(t)
	const budget = 384 * 1024
	// The file is smaller than 384 KiB before its bytes are escaped.
	writeTestFile(t, filepath.Join(home, "escaped&"), strings.Repeat("\x01<>&", budget/24+10))
	got, err := fileReadLines(fileParams("path", "escaped&"))
	if err != nil {
		t.Fatal(err)
	}
	requireBoundedFileResult(t, got, 7)
	if got.(map[string]any)["truncated"] != true {
		t.Fatal("escaped content was not truncated")
	}
	writeTestFile(t, filepath.Join(home, "runes"), strings.Repeat("界", budget))
	got, err = fileReadLines(fileParams("path", "runes"))
	if err != nil {
		t.Fatal(err)
	}
	if got.(map[string]any)["truncated"] != true || !utf8.ValidString(got.(map[string]any)["content"].(string)) {
		t.Fatal("truncation split a rune")
	}

	for i := 0; i < 1200; i++ {
		writeTestFile(t, filepath.Join(home, "many&", fmt.Sprintf("%04d_%s", i, strings.Repeat("&", 225))), "")
	}
	got, err = fileList(fileParams("path", "many&"))
	if err != nil {
		t.Fatal(err)
	}
	requireBoundedFileResult(t, got, 1500)
	if got.(map[string]any)["truncated"] != true || got.(map[string]any)["totalEntries"] != 1200 {
		t.Fatal("large directory was not truncated")
	}
}

func TestFileGrepJSONBudget(t *testing.T) {
	withGrepEngines(t, func(t *testing.T, home string, _ bool) {
		// No match exceeds the per-line cap, so only the serialized result
		// budget can truncate these six-fold escapes.
		writeTestFile(t, filepath.Join(home, "matches&"), strings.Repeat("found"+strings.Repeat("\x01<>&", 200)+"\n", 450))
		got, err := fileGrep(context.Background(), fileParams("path", "matches&", "pattern", "^found", "limit", 1000))
		if err != nil {
			t.Fatal(err)
		}
		requireBoundedFileResult(t, got, 5000)
		result := got.(grepResult)
		if !result.Truncated || len(result.Matches) == 0 || len(result.Matches) >= 450 || len(result.Matches[0].Text) != 805 {
			t.Fatalf("matches=%d truncated=%v", len(result.Matches), result.Truncated)
		}
	})
}
