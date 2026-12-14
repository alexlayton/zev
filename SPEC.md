# zev — stdio MCP servers on your tailnet

> Named after Zev, the comms liaison in *Dungeon Crawler Carl*: she carries messages between the crawlers and the outside world.

## Problem

AI apps are developed on one machine. The MCP servers they need (Unreal Editor MCP, Roblox Studio MCP) are stdio processes that run on a different machine (`rig`, Windows), because they bridge into a locally running Studio or Editor. zev exposes those stdio servers as Streamable HTTP MCP endpoints at one stable tailnet hostname:

```
http://mcp.<tailnet>.ts.net/<name>
```

## Components

One binary, `zev`, with two subcommands.

### `zev serve` (runs on the always-on Mac mini)

```
zev serve [--hostname mcp] [--state-dir DIR] [--port 80]
```

- Starts an **embedded tailscale-rs node** (`tailscale` crate, pure Rust) with hostname `mcp`. This is the **only** zev node on the tailnet.
- Auth: on first run, logs an interactive login URL. Otherwise it uses `TS_AUTH_KEY`. Node state lives in `<state-dir>/tailscale.json` (default `<platform data dir>/zev`).
- `serve` waits for a tailnet address (up to 15 min, or `ZEV_LOGIN_TIMEOUT_SECS`) before binding: tailscale-rs long-polls control for the login result, and touching the device too early kills that poll with `internal error (actor missing or shutdown)`.
- Plain HTTP on the tailnet (WireGuard encrypts the traffic; tailscale-rs has no HTTPS certs or MagicDNS).
- **Registry**: in memory only, `name -> (upstream SocketAddr, last_seen)`. An entry expires 30s after its last heartbeat. Registering an existing name **overwrites** it.
- **Internal API**:
  - `PUT /api/register` with body `{"name": "...", "port": 1234}`. Upstream = `http://<peer tailnet IP of the request>:<port>/mcp`. Idempotent; also serves as the heartbeat.
  - `DELETE /api/register/{name}`
  - `GET /api/routes`: JSON list of `{name, upstream, last_seen_secs_ago}`.
- **Proxy**: `ANY /{name}` (and `/{name}/{*rest}`) streams a reverse proxy to the upstream `/mcp`.
  - No buffering, so SSE streams work.
  - All headers pass through, including `Mcp-Session-Id`.
  - Unknown name → 404. Upstream unreachable → 502.
- `api` is a reserved name and can't be registered.

### `zev serve --local <addr>` (development only)

Serves the same gateway on a plain TCP socket, with no tailnet node, dialling
`connect` nodes over ordinary TCP. It exists so the whole path can be tested on
one machine; `connect --bind 127.0.0.1` is its counterpart. Hidden from
`--help`, never used in production.

### `zev connect` (runs on rig, Windows)

```
zev connect --name <name> [--server mcp] [--bind <ip>] -- <cmd> [args...]
```

- **No embedded tailnet node.** It uses the host's existing Tailscale install, so only `mcp` is visible on the tailnet.
- `--bind` defaults to the host's tailnet IPv4 (an interface address in `100.64.0.0/10`). The port is random (`:0`).
- `--server` is a host or `host:port`, resolved by the OS (MagicDNS on the host). Default `mcp`.
- Spawns the child **once** at startup and **shares it across all MCP sessions**. Studio and Editor bridges bind fixed local ports, so multiple copies would conflict.
  - The child inherits zev's environment and working directory.
  - On Windows the command runs through `cmd /c` so `npx`/`uvx`-style `.cmd` shims work.
- Uses rmcp to initialize the child over stdio as an MCP client, then serves an rmcp **Streamable HTTP** server at `http://<bind>:<port>/mcp`.
  - Each HTTP session gets a handler that forwards to the shared child peer: tools, resources, resource templates, prompts, completion.
  - Server info and capabilities mirror the child's initialize result.
- Heartbeat: `PUT http://<server>/api/register` every 10s. This survives server restarts.
- Ctrl-C: `DELETE /api/register/{name}` (best effort), kill the child, exit 0. If the child exits or crashes, zev exits non-zero.
- Foreground only. No daemon mode.

## Non-goals (v1)

- Relaying child notifications and child-initiated requests (sampling,
  elicitation, progress, `*/list_changed`) through to HTTP clients. Server-initiated
  requests would need per-session routing that a single shared stdio child cannot
  provide; request/response methods are fully forwarded.
- Auth or ACLs (personal tailnet only).
- Legacy SSE transport. The client is a custom harness that speaks Streamable HTTP.
- Aggregating tools across servers.
- Persisting the registry.
- `serve` hosting stdio servers itself (run a `connect` next to it instead).
- Publishing to crates.io.

## Future

- `zev connect --name unreal --url http://localhost:PORT/mcp`: HTTP passthrough mode, in case Epic's built-in Unreal MCP is HTTP rather than stdio.
- Reverse-tunnel mode (connect dials out) if Windows Firewall inbound rules become a problem.

## Platforms

- `connect`: Windows x86_64 (must-have).
- `serve`: macOS ARM64.
- Both subcommands must build on both platforms.
- tailscale-rs needs Rust 1.97 or later.

## Verification

1. `cargo build`, `cargo clippy --all-targets`, `cargo test`.
2. `cargo check --target x86_64-pc-windows-msvc` (or `-gnu` with mingw when MSVC
   headers are unavailable on the dev machine).
3. `python3 scripts/smoke.py`: real `zev connect` (child process + stdio + rmcp
   Streamable HTTP) behind `zev serve --local`, driven with `initialize`,
   `notifications/initialized`, `tools/list` and `tools/call`.
4. Real run: serve on the Mac mini, connect on rig with Roblox Studio MCP, client
   from the dev machine.
