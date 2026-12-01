# Device Bridge

Device Bridge is the local execution, file, and Model Context Protocol (MCP)
daemon for Nia Teams on macOS and Windows. It also builds and runs on Linux.
Use it with a trusted Nia Teams service and launcher: operations run with the
permissions of the local daemon user.

## Architecture

- **Gateway:** The daemon authenticates with its Ed25519 device identity,
  obtains a short-lived lease, and connects to the gateway over an outbound
  WebSocket Secure (WSS) tunnel using wire protocol v2. It does not expose an
  SSH server or listen for inbound gateway connections.
- **Execution:** Workers journal operations and retain output logs. macOS and
  Linux use Bash, POSIX PTYs, process groups, and Unix sockets. Windows uses
  PowerShell, ConPTY, Job Objects, and current-user named pipes.
- **Files:** Chunked uploads are staged and committed atomically. Ranged
  downloads, ZIP installation, and native file operations such as directory
  listing, text reads, and search are available over the same connection.
- **MCP:** The daemon discovers configured local stdio and HTTP MCP servers,
  advertises their catalog, and proxies calls over the gateway connection.
- **Identity:** A macOS launcher supplies its Keychain-backed signing key through
  an inherited file descriptor. Linux launchers supply a key through the same
  descriptor interface (`NIA_BRIDGE_KEY_FD`). Windows generates and stores a
  user-scoped DPAPI-protected key. Device configuration and status live under
  `~/.nia/device-bridge/` by default. Hosts can select a profile with
  `--profile-dir` or `NIA_BRIDGE_PROFILE_DIR`; the CLI flag takes precedence.
  Pass the same profile to daemon, pairing, reset and uninstall commands.

## CLI

| Flag | Purpose |
| --- | --- |
| `--daemon` | Run the daemon. This is also the default with no mode flag. |
| `--api-base` | API base for pairing and leases. Defaults to `NIA_TEAMS_API_BASE` or `https://nia-teams.com`. |
| `--gateway` | Reserved gateway URL setting. Defaults to `NIA_DEVICE_GATEWAY_URL` or `wss://nia-teams.com/ws/mac-bridge`. The active gateway URL comes from the authenticated lease. |
| `--name` | Set the device display name. If omitted, the persisted name or a platform default is used. |
| `--pair` | Print a browser verification URL, wait for approval, and exit. |
| `--reset-identity` | Rotate the device ID and clear local pairing without changing the signing key. |
| `--uninstall` | Clear local daemon configuration and status without deleting the signing key. Stop the daemon through its launcher first. |
| `--operation-worker`, `--operation-dir` | Internal worker mode and its journal directory. |

## Local MCP servers

Add trusted servers to `~/.nia/mcp.json`. The daemon watches the file and keeps
its last valid configuration if an edit is invalid. Deleting the file removes
all entries from the catalog.

```json
{
  "mcpServers": {
    "local-tool": {"command": "my-mcp-server", "args": ["--stdio"]},
    "local-http": {"type": "http", "url": "http://127.0.0.1:8080/mcp"}
  }
}
```

Stdio entries can set `env` and `cwd`. HTTP entries can set `headers`. Set
`enabled: false` to disable an entry and keep any credentials in this file private.

## Build and test

Use Go 1.23.4. Run the following from the repository root:

```sh
go build .
go test -count=1 ./...
```

The build produces `device-bridge` on macOS/Linux or `device-bridge.exe` on
Windows. CI runs native tests on Ubuntu, macOS, and Windows, and verifies builds
for Windows amd64/arm64 and macOS arm64. For example:

```sh
CGO_ENABLED=0 GOOS=windows GOARCH=arm64 go build -trimpath -o dist/device-bridge-arm64.exe .
```

Licensed under the [MIT License](LICENSE).
