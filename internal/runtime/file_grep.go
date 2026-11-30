package runtime

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
)

const grepFileBudget = 4 << 20

type grepMatch struct {
	Path string `json:"path"`
	Line int    `json:"line"`
	Text string `json:"text"`
}
type grepResult struct {
	Matches   []grepMatch `json:"matches"`
	Truncated bool        `json:"truncated"`
}

func fileGrep(ctx context.Context, raw json.RawMessage) (any, *RPCError) {
	var p struct {
		Path    string `json:"path"`
		Pattern string `json:"pattern"`
		Limit   int    `json:"limit"`
	}
	if json.Unmarshal(raw, &p) != nil || p.Pattern == "" {
		return nil, rpcError("invalid_regex", "pattern required", false)
	}
	re, err := regexp.Compile(p.Pattern)
	if err != nil {
		return nil, rpcError("invalid_regex", err.Error(), false)
	}
	path, failure := resolveDevicePath(p.Path)
	if failure != nil {
		return nil, failure
	}
	info, err := os.Stat(path)
	if err != nil {
		return nil, fileError(err)
	}
	limit := p.Limit
	if limit <= 0 {
		limit = 100
	}
	limit = min(limit, 1000)
	result := grepResult{Matches: make([]grepMatch, 0)}
	envelope, _ := json.Marshal(result)
	responseBudget := fileJSONBudget - len(envelope)
	add := func(candidate string, line int, text string) bool {
		if len(result.Matches) == limit {
			result.Truncated = true
			return false
		}
		name := filepath.Base(path)
		if info.IsDir() {
			name, _ = filepath.Rel(path, candidate)
			name = filepath.ToSlash(name)
		}
		text = strings.TrimSuffix(strings.TrimSuffix(text, "\n"), "\r")
		clipped := clipRPCText(text, 1024, fileJSONBudget)
		if len(clipped) != len(text) {
			result.Truncated = true
		}
		match := grepMatch{name, line, clipped}
		encoded, _ := json.Marshal(match)
		responseBudget -= len(encoded) + 1
		if responseBudget < 0 {
			result.Truncated = true
			return false
		}
		result.Matches = append(result.Matches, match)
		return true
	}
	rg, err := exec.LookPath("rg")
	if err != nil {
		if home, failure := resolveDevicePath("~"); failure == nil {
			rg, _ = exec.LookPath(filepath.Join(home, ".nia", "bin", "rg"))
		}
	}
	if rg != "" {
		err = grepRipgrep(ctx, rg, path, p.Pattern, add)
	} else {
		err = grepGo(ctx, path, info, re, add)
	}
	if errors.Is(err, errGrepRegex) {
		return nil, rpcError("invalid_regex", err.Error(), false)
	}
	if err != nil {
		return nil, fileError(err)
	}
	return result, nil
}

var errGrepRegex = errors.New("ripgrep rejected the regular expression")

func grepGo(ctx context.Context, root string, info fs.FileInfo, re *regexp.Regexp, add func(string, int, string) bool) error {
	ctx, cancel := context.WithCancel(ctx)
	type work struct {
		path string
		data <-chan fileContents
	}
	pending := make(chan work, 4)
	slots := make(chan struct{}, 4)
	walked := make(chan error, 1)
	go func() {
		var workers sync.WaitGroup
		defer close(pending)
		defer workers.Wait()
		submit := func(path string) error {
			select {
			case slots <- struct{}{}:
			case <-ctx.Done():
				return ctx.Err()
			}
			data := make(chan fileContents, 1)
			select {
			case pending <- work{path, data}:
			case <-ctx.Done():
				<-slots
				return ctx.Err()
			}
			workers.Add(1)
			go func() {
				defer workers.Done()
				defer func() { <-slots }()
				bytes, err := grepFile(path, true)
				data <- fileContents{bytes, err}
			}()
			return nil
		}
		var err error
		if !info.IsDir() {
			err = submit(root)
		} else {
			err = filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
				if err != nil {
					return err
				}
				if err := ctx.Err(); err != nil {
					return err
				}
				if entry.IsDir() {
					if path != root && (entry.Name() == ".git" || entry.Name() == "node_modules") {
						return filepath.SkipDir
					}
					return nil
				}
				if !entry.Type().IsRegular() {
					return nil
				}
				return submit(path)
			})
		}
		walked <- err
	}()
	// Consume results in filesystem traversal order even though reads overlap.
	defer func() {
		cancel()
		for range pending {
		}
	}()
	for job := range pending {
		result := <-job.data
		if result.err != nil {
			return result.err
		}
		for line, remaining := 1, result.data; len(remaining) != 0; line++ {
			if err := ctx.Err(); err != nil {
				return err
			}
			text, tail, _ := bytes.Cut(remaining, []byte{'\n'})
			remaining = tail
			text = bytes.TrimSuffix(text, []byte{'\r'})
			if re.Match(text) && !add(job.path, line, string(text)) {
				return nil
			}
		}
	}
	return <-walked
}

type fileContents struct {
	data []byte
	err  error
}

func grepFile(path string, full bool) ([]byte, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Size() > grepFileBudget {
		return nil, nil
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	limit := int64(8 << 10)
	if full {
		limit = grepFileBudget + 1
	}
	data, err := io.ReadAll(io.LimitReader(file, limit))
	if err != nil {
		return nil, err
	}
	if len(data) > grepFileBudget || bytes.IndexByte(data[:min(len(data), 8<<10)], 0) >= 0 {
		return nil, nil
	}
	return data, nil
}

type rgData struct {
	Text  *string `json:"text"`
	Bytes string  `json:"bytes"`
}

func (d rgData) value() string {
	if d.Text != nil {
		return *d.Text
	}
	data, _ := base64.StdEncoding.DecodeString(d.Bytes)
	return string(data)
}

func grepRipgrep(ctx context.Context, rg, root, pattern string, add func(string, int, string) bool) error {
	// Absolute root and -e keep patterns and filenames out of option parsing.
	cmd := exec.CommandContext(ctx, rg, "--no-config", "--json", "--sort=path", "--hidden", "--text", "--max-filesize=4M", "--glob=!.git", "--glob=!node_modules", "-e", pattern, "--", root)
	configureGrepProcess(cmd)
	var stderr grepDiagnostics
	cmd.Stderr = &stderr
	out, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	if err := cmd.Start(); err != nil {
		return err
	}
	defer func() { _ = cmd.Process.Kill(); _ = cmd.Wait() }()
	decoder := json.NewDecoder(out)
	var lastPath string
	var eligible bool
	for {
		var event struct {
			Type string `json:"type"`
			Data struct {
				Path  rgData `json:"path"`
				Lines rgData `json:"lines"`
				Line  int    `json:"line_number"`
			} `json:"data"`
		}
		if err := decoder.Decode(&event); err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return err
		}
		if event.Type != "match" {
			continue
		}
		path := filepath.Clean(event.Data.Path.value())
		if path != lastPath {
			data, err := grepFile(path, false)
			if err != nil {
				return err
			}
			eligible, lastPath = data != nil, path
		}
		if eligible && !add(path, event.Data.Line, event.Data.Lines.value()) {
			return nil
		}
	}
	if err := cmd.Wait(); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		var exit *exec.ExitError
		if errors.As(err, &exit) {
			if exit.ExitCode() == 1 {
				return nil
			}
			message := strings.TrimSpace(stderr.buffer.String())
			if strings.Contains(message, "regex parse error") || strings.Contains(message, "error parsing regex") {
				return fmt.Errorf("%w: %s", errGrepRegex, message)
			}
		}
		return err
	}
	return nil
}

// Keep diagnostics bounded even when ripgrep reports many inaccessible files.
type grepDiagnostics struct{ buffer bytes.Buffer }

func (d *grepDiagnostics) Write(p []byte) (int, error) {
	_, _ = d.buffer.Write(p[:min(len(p), 4096-d.buffer.Len())])
	return len(p), nil
}
