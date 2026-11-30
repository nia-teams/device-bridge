// Package mcp hosts user-configured MCP servers and proxies JSON-RPC messages.
package mcp

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net/url"
	"os"
	"regexp"
	"strings"
	"unicode/utf8"
)

const maxConfigBytes = 1 << 20

var serverNamePattern = regexp.MustCompile(`^[A-Za-z0-9-]{1,64}$`)

type serverConfig struct {
	Transport    string            `json:"type"`
	Command      string            `json:"command"`
	Args         []string          `json:"args"`
	Env          map[string]string `json:"env"`
	Cwd          string            `json:"cwd"`
	URL          string            `json:"url"`
	Headers      map[string]string `json:"headers"`
	Enabled      *bool             `json:"enabled"`
	Instructions string            `json:"instructions"`
	fingerprint  [sha256.Size]byte
}

func loadConfig(path string) (map[string]serverConfig, error) {
	file, err := openConfigFile(path)
	if os.IsNotExist(err) {
		return nil, nil // Deletion is an empty configuration.
	}
	if err != nil {
		return nil, err
	}
	defer file.Close()
	if info, err := file.Stat(); err != nil || !info.Mode().IsRegular() {
		return nil, fmt.Errorf("mcp.json is not a regular file")
	}
	raw, err := io.ReadAll(io.LimitReader(file, maxConfigBytes+1))
	if err != nil {
		return nil, err
	}
	if len(raw) > maxConfigBytes {
		return nil, fmt.Errorf("mcp.json exceeds %d bytes", maxConfigBytes)
	}
	return parseConfig(raw)
}

func parseConfig(raw []byte) (map[string]serverConfig, error) {
	var doc map[string]json.RawMessage
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, err
	}
	if doc == nil {
		return nil, fmt.Errorf("mcp.json must be an object")
	}
	configs := make(map[string]serverConfig)
	if doc["mcpServers"] == nil {
		return configs, nil
	}
	dec := json.NewDecoder(bytes.NewReader(doc["mcpServers"]))
	if token, err := dec.Token(); err != nil || token != json.Delim('{') {
		return nil, fmt.Errorf("mcpServers must be an object")
	}
	seen := make(map[string]bool)
	for dec.More() {
		token, err := dec.Token()
		name, ok := token.(string)
		if err != nil || !ok || !serverNamePattern.MatchString(name) {
			return nil, fmt.Errorf("invalid MCP server name (expected 1-64 ASCII letters, digits or hyphens)")
		}
		key := strings.ToLower(name)
		if seen[key] {
			return nil, fmt.Errorf("duplicate MCP server name %q", name)
		}
		seen[key] = true
		var cfg *serverConfig
		if err := dec.Decode(&cfg); err != nil || cfg == nil {
			return nil, fmt.Errorf("MCP server %q has invalid configuration fields", name)
		}
		if utf8.RuneCountInString(cfg.Instructions) > 500 {
			return nil, fmt.Errorf("MCP server %q instructions exceed 500 characters", name)
		}
		switch {
		case cfg.Transport == "http" || (cfg.Transport == "" && cfg.URL != ""):
			endpoint, err := url.Parse(cfg.URL)
			if err != nil || (endpoint.Scheme != "http" && endpoint.Scheme != "https") || endpoint.Hostname() == "" || endpoint.User != nil || endpoint.Fragment != "" || cfg.Command != "" {
				return nil, fmt.Errorf("MCP server %q requires an HTTP(S) URL and no command", name)
			}
			cfg.Transport = "http"
		case cfg.Transport == "stdio" || cfg.Transport == "":
			if strings.TrimSpace(cfg.Command) == "" || cfg.URL != "" {
				return nil, fmt.Errorf("MCP server %q requires a stdio command and no URL", name)
			}
			cfg.Transport = "stdio"
		default:
			return nil, fmt.Errorf("MCP server %q has unsupported transport", name)
		}
		if cfg.Enabled != nil && !*cfg.Enabled {
			continue
		}
		if len(configs) == 16 {
			return nil, fmt.Errorf("at most 16 MCP servers may be enabled")
		}
		// Normalize defaults; encoding/json sorts map keys before hashing.
		cfg.Enabled = nil
		encoded, err := json.Marshal(cfg)
		if err != nil {
			return nil, err
		}
		cfg.fingerprint = sha256.Sum256(encoded)
		configs[name] = *cfg
	}
	if token, err := dec.Token(); err != nil || token != json.Delim('}') {
		return nil, fmt.Errorf("mcpServers must end with a closing object delimiter")
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, fmt.Errorf("unexpected data after mcpServers object")
	}
	return configs, nil
}
