package runtime

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"unicode/utf8"
)

func resolveDevicePath(raw string) (string, *RPCError) {
	if strings.IndexByte(raw, 0) >= 0 {
		return "", rpcError("invalid_request", "invalid path", false)
	}
	if filepath.IsAbs(raw) {
		return filepath.Clean(raw), nil
	}
	// Drive-relative and rooted-without-volume paths have process-dependent semantics.
	if filepath.VolumeName(raw) != "" || (os.PathSeparator == '\\' && strings.HasPrefix(raw, "\\")) || strings.HasPrefix(raw, "/") {
		return "", rpcError("invalid_request", "path requires an absolute drive or UNC path", false)
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", fileError(err)
	}
	if raw == "~" {
		raw = ""
	} else if strings.HasPrefix(raw, "~/") || strings.HasPrefix(raw, `~\`) {
		raw = strings.ReplaceAll(raw[2:], `\`, `/`)
	}
	return filepath.Join(home, raw), nil
}

func fileError(err error) *RPCError {
	switch {
	case os.IsPermission(err):
		return rpcError("permission_denied", err.Error(), false)
	case os.IsNotExist(err):
		return rpcError("not_found", err.Error(), false)
	default:
		return rpcError("io_error", err.Error(), false)
	}
}

func destinationExists() *RPCError {
	return rpcError("already_exists", "destination already exists", false)
}

func fileStat(raw json.RawMessage) (any, *RPCError) {
	var p struct {
		Path string `json:"path"`
	}
	if json.Unmarshal(raw, &p) != nil || p.Path == "" {
		return nil, rpcError("invalid_request", "path required", false)
	}
	path, failure := resolveDevicePath(p.Path)
	if failure != nil {
		return nil, failure
	}
	info, err := os.Stat(path)
	if err != nil {
		return nil, fileError(err)
	}
	result := fileInfoResult(info)
	result["path"] = path
	return result, nil
}

func fileInfoResult(info os.FileInfo) map[string]any {
	return map[string]any{"size": info.Size(), "modifiedAt": info.ModTime().UnixMilli(), "isFile": info.Mode().IsRegular(), "isDirectory": info.IsDir()}
}

// Keep the serialized result within 384 KiB, leaving room for the outer
// response frame under the gateway's 512 KiB limit.
const fileJSONBudget = 384 * 1024

func fileList(raw json.RawMessage) (any, *RPCError) {
	var p struct {
		Path string `json:"path"`
	}
	if len(raw) != 0 && json.Unmarshal(raw, &p) != nil {
		return nil, rpcError("invalid_request", "invalid list request", false)
	}
	path, failure := resolveDevicePath(p.Path)
	if failure != nil {
		return nil, failure
	}
	info, err := os.Stat(path)
	if err != nil {
		return nil, fileError(err)
	}
	if !info.IsDir() {
		return nil, rpcError("not_directory", "path is not a directory", false)
	}
	// os.ReadDir sorts the complete listing by filename before we budget it.
	entries, err := os.ReadDir(path)
	if err != nil {
		return nil, fileError(err)
	}
	items := make([]map[string]any, 0, min(len(entries), 4000))
	result := map[string]any{"path": path, "entries": items, "truncated": false, "totalEntries": len(entries)}
	envelope, _ := json.Marshal(result)
	budget := fileJSONBudget - len(envelope)
	for _, entry := range entries {
		info, err := entry.Info()
		if err != nil {
			return nil, fileError(err)
		}
		item := fileInfoResult(info)
		item["name"] = entry.Name()
		if info.IsDir() {
			item["size"] = int64(0)
		}
		encoded, _ := json.Marshal(item)
		budget -= len(encoded) + 1
		if budget < 0 || len(items) == 4000 {
			result["truncated"] = true
			break
		}
		items = append(items, item)
	}
	result["entries"] = items
	return result, nil
}

func fileMutation(raw json.RawMessage, one, recursive func(string) error, idempotent func(error) bool, result string) (any, *RPCError) {
	var p struct {
		Path      string `json:"path"`
		Recursive bool   `json:"recursive"`
	}
	if json.Unmarshal(raw, &p) != nil || p.Path == "" {
		return nil, rpcError("invalid_request", "path required", false)
	}
	path, failure := resolveDevicePath(p.Path)
	if failure != nil {
		return nil, failure
	}
	action := one
	if p.Recursive {
		action = recursive
	}
	if err := action(path); err != nil && !idempotent(err) {
		return nil, fileError(err)
	}
	return map[string]any{result: true, "path": path}, nil
}

func fileMkdir(raw json.RawMessage) (any, *RPCError) {
	return fileMutation(raw, func(path string) error { return os.Mkdir(path, 0o755) }, func(path string) error { return os.MkdirAll(path, 0o755) }, os.IsExist, "created")
}

func fileRemove(raw json.RawMessage) (any, *RPCError) {
	return fileMutation(raw, os.Remove, os.RemoveAll, os.IsNotExist, "removed")
}

const maxReadLinesBytes = fileJSONBudget

func readLines(ctx context.Context, raw json.RawMessage) (any, *RPCError) {
	var p struct {
		Path   string `json:"path"`
		Offset int    `json:"offset"`
		Limit  *int   `json:"limit"`
	}
	if json.Unmarshal(raw, &p) != nil || p.Path == "" || (p.Limit != nil && *p.Limit < 0) {
		return nil, rpcError("invalid_request", "invalid readLines request", false)
	}
	path, failure := resolveDevicePath(p.Path)
	if failure != nil {
		return nil, failure
	}
	info, err := os.Stat(path)
	if err != nil {
		return nil, fileError(err)
	}
	if info.IsDir() {
		return nil, rpcError("is_directory", "path is a directory", false)
	}
	if !info.Mode().IsRegular() {
		return nil, rpcError("io_error", "path is not a regular file", false)
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, fileError(err)
	}
	defer file.Close()
	reader := bufio.NewReaderSize(file, 64<<10)
	start, total, returned := max(1, p.Offset), 0, 0
	var content bytes.Buffer
	var lineStarted, lineReturned, truncated bool
	for {
		if err := ctx.Err(); err != nil {
			return nil, fileError(err)
		}
		chunk, err := reader.ReadSlice('\n')
		if len(chunk) > 0 {
			lineStarted = true
			if bytes.IndexByte(chunk, 0) >= 0 {
				return nil, rpcError("binary_file", "file contains NUL bytes", false)
			}
			if !truncated && total+1 >= start && (lineReturned || p.Limit == nil || returned < *p.Limit) {
				n := min(len(chunk), maxReadLinesBytes+utf8.UTFMax-1-content.Len())
				if n > 0 {
					content.Write(chunk[:n])
					if !lineReturned {
						returned++
						lineReturned = true
					}
				}
				if n < len(chunk) {
					truncated = true
				}
			}
		}
		if !errors.Is(err, bufio.ErrBufferFull) && lineStarted {
			total++
			lineStarted, lineReturned = false, false
		}
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil && !errors.Is(err, bufio.ErrBufferFull) {
			return nil, fileError(err)
		}
	}
	text := content.String()
	result := map[string]any{"path": path, "content": "", "startLine": start, "linesReturned": returned, "totalLines": total, "truncated": false}
	envelope, _ := json.Marshal(result)
	bounded := clipRPCText(text, maxReadLinesBytes, fileJSONBudget-len(envelope))
	if len(bounded) != len(text) {
		truncated = true
		returned = strings.Count(bounded, "\n")
		if bounded != "" && !strings.HasSuffix(bounded, "\n") {
			returned++
		}
	}
	result["content"], result["linesReturned"], result["truncated"] = bounded, returned, truncated
	return result, nil
}

// clipRPCText caps both local text bytes and their exact Go JSON escape cost.
// Count replacement runes for malformed UTF-8 as the JSON encoder emits them.
func clipRPCText(text string, raw, escaped int) string {
	used, wire := 0, 0
	for used < len(text) {
		size, cost := rpcTextRuneCost(text[used:])
		if used+size > raw || wire+cost > escaped {
			break
		}
		used += size
		wire += cost
	}
	return text[:used]
}

func rpcTextRuneCost(text string) (int, int) {
	r, size := utf8.DecodeRuneInString(text)
	cost := size
	switch {
	case r == utf8.RuneError && size == 1:
		cost = 6
	case strings.ContainsRune(`"\`, r) || r == '\b' || r == '\f' || r == '\n' || r == '\r' || r == '\t':
		cost = 2
	case r < 0x20 || r == '<' || r == '>' || r == '&' || r == 0x2028 || r == 0x2029:
		cost = 6
	}
	return size, cost
}
