package runtime

import (
	"context"
	"encoding/json"

	"github.com/nia-teams/device-bridge/internal/mcp"
)

const mcpCatalogEvent = "mcp.servers_changed"

func mcpCatalog(version int64, servers []mcp.ServerInfo) map[string]any {
	return map[string]any{"catalogVersion": version, "servers": servers}
}

// PublishMCPSnapshot queues the current catalog on the native event channel.
func (r *Runtime) PublishMCPSnapshot() { r.mcp.PublishSnapshot() }

// Close shuts down runtime-owned MCP servers. Durable operation workers are
// intentionally supervised separately and can survive a daemon restart.
func (r *Runtime) Close() { r.mcp.Close() }

func (r *Runtime) handleMCP(ctx context.Context, method string, raw json.RawMessage) (any, *RPCError) {
	var params struct {
		ServerName string          `json:"serverName"`
		Message    json.RawMessage `json:"message"`
	}
	switch method {
	case "mcp.listServers":
		return mcpCatalog(r.mcp.ListServers()), nil
	case "mcp.reload":
		if len(raw) != 0 && json.Unmarshal(raw, &params) != nil {
			return nil, rpcError("invalid_request", "invalid MCP reload params", false)
		}
		version, servers, err := r.mcp.Reload(ctx, params.ServerName)
		if err != nil {
			return nil, rpcError(err.Code, err.Message, err.Retryable)
		}
		if ctx.Err() == context.DeadlineExceeded {
			return nil, rpcError("deadline_exceeded", "MCP reload deadline exceeded", true)
		}
		return mcpCatalog(version, servers), nil
	default: // mcp.rpc
		if json.Unmarshal(raw, &params) != nil || params.ServerName == "" || len(params.Message) == 0 {
			return nil, rpcError("invalid_request", "serverName and message are required", false)
		}
		message, err := r.mcp.RPC(ctx, params.ServerName, params.Message)
		if err != nil {
			return nil, rpcError(err.Code, err.Message, err.Retryable)
		}
		return struct {
			Message json.RawMessage `json:"message,omitempty"`
		}{Message: message}, nil
	}
}
