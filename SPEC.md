# zev — stdio MCP servers on your tailnet

> Named after Zev, the comms liaison in *Dungeon Crawler Carl*: she carries messages between the crawlers and the outside world.

## Problem

AI apps are developed on one machine. The MCP servers they need (Unreal Editor MCP, Roblox Studio MCP) are stdio processes that run on a different machine (`rig`, Windows), because they bridge into a locally running Studio or Editor. zev exposes those stdio servers as Streamable HTTP MCP endpoints, over HTTPS, at one stable tailnet hostname:

```
https://mcp.<tailnet>.ts.net/<name>
```

## Components

One binary, `zev`, with two subcommands.

### `zev serve` (runs on the always-on Mac mini)

```
zev serve [--hostname mcp] [--port 8788]
zev serve --embedded [--hostname mcp] [--state-dir DIR] [--port 80]
```

**Default: Tailscale Service over HTTPS.** Some MCP clients refuse plain HTTP,
and tailscale-rs can neither get certificates nor host a Service, so the default
mode leans on the host's own Tailscale install:

- Preflight via `tailscale status --json`: backend running, this node is
  **tagged** (Service hosts can't be user-owned), MagicDNS on, HTTPS
  certificates enabled (`CertDomains` non-empty). If anything is missing, zev
  exits with a numbered setup guide covering those steps plus the control-side
  ones it can't check yet (define, approve, grant). zev never edits the tailnet
  itself; that would need an API key and policy-file writes.
- Binds `127.0.0.1:<port>` (default 8788), then runs
  `tailscale serve --service=svc:<hostname> --https=443 --yes http://127.0.0.1:<port>`.
  This is idempotent, persists across reboots, and (re-)advertises the host.
  `tailscaled` terminates TLS for `<hostname>.<tailnet>.ts.net` and reverse-proxies
  to zev (Go's reverse proxy flushes `text/event-stream` immediately, so SSE
  streams).
- Watches the node's `service-host` capability (the signal `tailscale serve`
  uses for "approval required"): logs when `svc:<hostname>` goes live or drops,
  and after 15s of not being live prints how to define the Service or approve
  the host. Undefined and unapproved look the same locally, so both are listed.
- Registrations take the caller from `X-Forwarded-For`, which `tailscale serve`
  **sets** (overwrites) to the tailnet source address. This is only trustworthy
  because zev listens on loopback.
- Outbound proxying to `connect` nodes uses plain TCP through the host's network
  stack; `tailscaled` routes 100.x addresses.
- Ctrl-C: stops accepting connections, waits at most 2s for open ones (an open
  SSE stream would otherwise block graceful shutdown), then runs
  `tailscale serve drain svc:<hostname>` (best effort) so clients aren't routed
  to a stopped backend; the next start re-advertises.
- The CLI is found via `$ZEV_TAILSCALE`, `PATH`, then the macOS app bundle.
- One-time tailnet setup (README): define `svc:mcp` with `tcp:443`, tag owner
  for the host, a grant to `svc:mcp:443`, optional `autoApprovers.services`.

**`--embedded`: the original plain-HTTP mode.**

- Starts an **embedded tailscale-rs node** (`tailscale` crate, pure Rust) with hostname `mcp`. This is the **only** zev node on the tailnet.
- Auth: on first run, logs an interactive login URL. Otherwise it uses `TS_AUTH_KEY`. Node state lives in `<state-dir>/tailscale.json` (default `<platform data dir>/zev`).
- `serve` waits for a tailnet address (up to 15 min, or `ZEV_LOGIN_TIMEOUT_SECS`) before binding: tailscale-rs long-polls control for the login result, and touching the device too early kills that poll with `internal error (actor missing or shutdown)`.
- Plain HTTP on the tailnet, port 80 by default (WireGuard encrypts the traffic; tailscale-rs has no HTTPS certs or MagicDNS). Registrations take the caller from the socket.

**Both modes:**

- **Registry**: in memory only, `name -> (upstream SocketAddr, last_seen)`. An entry expires 30s after its last heartbeat. Registering an existing name **overwrites** it. Only registrations renew the lease; proxied client requests don't.
- **Internal API**:
  - `PUT /api/register` with body `{"name": "...", "port": 1234}`. Upstream = `http://<peer tailnet IP of the request>:<port>/mcp` (the socket peer, or `X-Forwarded-For` behind `tailscale serve`). Idempotent; also serves as the heartbeat.
  - `DELETE /api/register/{name}?port={port}` removes the route only if it still points at the caller (`X-Forwarded-For`, or the socket, plus `port`). Without `port` it removes whatever is registered, for older `connect`s.
  - `GET /api/routes`: JSON list of `{name, upstream, last_seen_secs_ago}`.
- **Proxy**: `ANY /{name}` (and `/{name}/{*rest}`) streams a reverse proxy to the upstream `/mcp`.
  - No buffering, so SSE streams work.
  - All headers pass through, including `Mcp-Session-Id`.
  - Unknown name → 404. Upstream unreachable → 502. A dial that hasn't
    connected after 10s is abandoned with a 502.
- `api` is a reserved name and can't be registered.

### `zev serve --local <addr>` (development only)

Serves the same gateway on a plain TCP socket, with no tailnet node, dialling
`connect` nodes over ordinary TCP. It exists so the whole path can be tested on
one machine; `connect --bind 127.0.0.1` is its counterpart. Hidden from
`--help`, never used in production.

### `zev connect` (runs on rig, Windows)

```
zev connect --name <name> [--server mcp] [--bind <ip>] -- <cmd> [args...]
zev connect --name <name> [--server mcp] [--bind <ip>] --url http://127.0.0.1:PORT/mcp
```

- **No embedded tailnet node.** It uses the host's existing Tailscale install, so only `mcp` is visible on the tailnet.
- `--bind` defaults to the host's tailnet IPv4 (an interface address in `100.64.0.0/10`). The port is random (`:0`).
- `--server` is a URL, host or `host:port`. Default `mcp`.
  - No scheme means HTTPS. A bare name is expanded with the tailnet's MagicDNS suffix (`tailscale status --json`), because the Service certificate only covers `mcp.<tailnet>.ts.net`.
  - IP literals and `localhost` use plain HTTP (for `serve --local`).
  - An explicit scheme is used as given: `--server http://mcp` for an `--embedded` gateway.
- Spawns the child **once** at startup and **shares it across all MCP sessions**. Studio and Editor bridges bind fixed local ports, so multiple copies would conflict.
  - The child inherits zev's environment and working directory.
  - On Windows the command runs through `cmd /c` so `npx`/`uvx`-style `.cmd` shims work.
- Uses rmcp to initialize the child over stdio as an MCP client, then serves an rmcp **Streamable HTTP** server at `http://<bind>:<port>/mcp`.
  - Each HTTP session gets a handler that forwards to the shared child peer: tools, resources, resource templates, prompts, completion.
  - When a client cancels a request with `notifications/cancelled`, the forwarded call is dropped, which sends `notifications/cancelled` for that request to the child, so the shared child stops work nobody is waiting for. Ending the session (`DELETE`) cancels its unanswered requests too, after rmcp's 5s drain. Only dropping the connection does not cancel straight away, because the client may reconnect and resume with `Last-Event-ID`; if it doesn't, the session closes after at most 5 idle minutes and its requests are cancelled then.
  - Server info and capabilities mirror the child's initialize result.
- **`--url` (HTTP passthrough)**: instead of spawning a child, serve
  `/mcp[/rest]` as a streaming reverse proxy to an existing Streamable HTTP MCP
  server, typically bound to loopback (`<url path>[/rest]`, queries merged).
  - No MCP parsing: sessions, SSE and server-initiated messages pass through.
  - `Host` is rewritten to the target's authority, for servers with
    DNS-rebinding protection. Other headers are untouched.
  - `http://` only (the gateway terminates HTTPS); no credentials in the URL.
  - An unreachable target at startup is a warning, not an error (it may start
    later); requests get 502 until it's up. `connect` runs until Ctrl-C.
  - The gateway can't tell the two modes apart: both register a port and serve `/mcp`.
- Heartbeat: `PUT <gateway>/api/register` every 10s. This survives server restarts.
- Ctrl-C: `DELETE /api/register/{name}?port={port}` (best effort), kill the child, exit 0. Because the gateway checks the port, a `connect` that is shutting down can't remove the route of a newer `connect` that has taken over the name. If the child exits or crashes, zev exits non-zero.
- Ctrl-C and shutdowns wait at most 2s for open connections (an open SSE
  stream would otherwise block graceful shutdown forever), then exit anyway.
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

- Reverse-tunnel mode (connect dials out) if Windows Firewall inbound rules become a problem.

## Platforms

- `connect`: Windows x86_64 (must-have).
- `serve`: macOS ARM64, with Tailscale (1.86+) installed for the default Service mode.
- Both subcommands must build on both platforms.
- tailscale-rs needs Rust 1.97 or later.

## Verification

1. `cargo build`, `cargo clippy --all-targets`, `cargo test`.
2. `cargo check --target x86_64-pc-windows-msvc` (or `-gnu` with mingw when MSVC
   headers are unavailable on the dev machine).
3. `python3 scripts/smoke.py`: real `zev connect` (child process + stdio + rmcp
   Streamable HTTP) behind `zev serve --local`, driven with `initialize`,
   `notifications/initialized`, `tools/list` and `tools/call`; then the same
   again through a `connect --url` pointed at that `connect`'s `/mcp`.
4. Real run: serve on the (tagged) Mac mini, connect on rig with Roblox Studio
   MCP, client from the dev machine over `https://mcp.<tailnet>.ts.net/<name>`.
