# zev

> Named after Zev, the comms liaison in *Dungeon Crawler Carl*: she carries
> messages between the crawlers and the outside world.

Expose **stdio or HTTP MCP servers** running on one machine as **Streamable
HTTP** on your tailnet, over HTTPS at one stable hostname:

```
https://mcp.<your-tailnet>.ts.net/<name>
```

Built for the case where your AI app runs on a laptop but the MCP servers you
need (Roblox Studio MCP, Unreal Editor MCP) are stdio processes bound to a
Studio or Editor on another box, and you'd rather not install anything else.

See [SPEC.md](SPEC.md) for the full design.

## How it works

Two processes, one binary:

- **`zev serve`** runs on an always-on machine (a Mac mini here). It listens on
  loopback and publishes itself as the [Tailscale Service][services] `svc:mcp`
  through the host's Tailscale install (`tailscale serve --service`), which
  provides the HTTPS certificate for `mcp.<tailnet>.ts.net` regardless of the
  host's own device name. It keeps an in-memory registry of connected servers
  and reverse-proxies `/{name}` to them, streaming the body so SSE works and
  passing `Mcp-Session-Id` through untouched.
- **`zev connect`** runs next to the MCP server on the other machine. It uses
  that machine's existing Tailscale install (no extra node appears on your
  tailnet), spawns the stdio child once (or, with `--url`, reverse-proxies an
  HTTP MCP server that's already running), and serves Streamable HTTP over the
  host's tailnet address. Every 10s it re-registers with `serve` over HTTPS, so the
  route survives a gateway restart. Stop `connect` and the route disappears.

`connect` shares **one** child process between all MCP sessions: Studio and
Editor bridges bind fixed local ports, so a second copy would fight the first.

## Installation

Prebuilt binaries come from [GitHub Releases][releases]. The installer picks the
right archive for your platform, verifies its SHA-256 checksum, checks that the
archive contains only expected files, and installs `zev` atomically into
`~/.local/bin` (or `--bin-dir`). It never uses `sudo` and does not touch your
shell configuration.

```sh
curl -fsSL https://raw.githubusercontent.com/alexlayton/zev/main/install.sh | sh
```

Pin a version or choose a directory:

```sh
curl -fsSL https://raw.githubusercontent.com/alexlayton/zev/main/install.sh \
  | sh -s -- --version v0.1.0 --bin-dir /usr/local/bin
```

**Windows:** run the same script from Git Bash (it detects MINGW/MSYS/Cygwin,
downloads the `.zip` artifact and installs `zev.exe`), or grab
`zev-<version>-x86_64-pc-windows-msvc.zip` from the release page and put
`zev.exe` on your `PATH`. `unzip` and `curl` are required in Git Bash; both ship
with Git for Windows.

Or build from source: `cargo install --path .` (needs Rust 1.97+ for
tailscale-rs).

## Tailnet setup (once)

Tailscale Services need a little admin setup before `zev serve` can host one:

1. **DNS**: enable MagicDNS and HTTPS Certificates
   ([DNS page](https://login.tailscale.com/admin/dns)).
2. **Tag the gateway host.** Service hosts can't be user-owned devices. Add a
   tag owner to the policy file, then tag the Mac mini:

   ```jsonc
   "tagOwners": { "tag:mcp-host": ["autogroup:admin"] },
   ```

   ```sh
   sudo tailscale up --advertise-tags=tag:mcp-host
   ```

   Tagging changes the device's identity for access rules: make sure
   `tag:mcp-host` can still reach the `connect` machines (zev dials them on a
   random port).
3. **Define the Service** on the [Services page](https://login.tailscale.com/admin/services):
   name `mcp`, endpoint `tcp:443`.
4. **Grant access and (optionally) auto-approve the host** in the policy file:

   ```jsonc
   "grants": [
     { "src": ["autogroup:member"], "dst": ["svc:mcp"], "ip": ["443"] },
     // `connect` machines register through the Service too; add any tagged
     // ones, e.g. { "src": ["tag:rig"], "dst": ["svc:mcp"], "ip": ["443"] },
   ],
   "autoApprovers": { "services": { "svc:mcp": ["tag:mcp-host"] } },
   ```

   Without `autoApprovers`, approve the host on the Services page after the
   first `zev serve`.
5. If an old embedded `mcp` device from an earlier zev is still in the
   [Machines list](https://login.tailscale.com/admin/machines), remove it so the
   name is free for the Service.

You don't need to memorise this: `zev serve` checks the tag, MagicDNS and HTTPS
before it starts and prints exactly the missing steps (with the policy snippets
filled in). Once running it watches whether `svc:mcp` actually goes live, and if
it doesn't within ~15s, explains how to define the Service or approve the host. Clients need Tailscale 1.94+ (or `--accept-routes` on older Linux) to
reach Services.

## Usage

On the always-on machine (after the setup above):

```sh
zev serve                      # publishes svc:mcp -> 127.0.0.1:8788
```

It runs `tailscale serve --service=svc:mcp --https=443 http://127.0.0.1:8788`
for you, and `tailscale serve drain svc:mcp` on Ctrl-C so clients aren't sent
to a stopped gateway. `--hostname` picks another Service name, `--port` another
loopback port. If `tailscale` isn't on `PATH`, set `ZEV_TAILSCALE` to the CLI.

On the machine with the MCP server (Windows):

```sh
zev connect --name roblox -- npx -y @modelcontextprotocol/roblox-studio-server

# .cmd/.bat shims work: commands run through `cmd /c` on Windows.
# Override the discovered tailnet address or the gateway if needed:
zev connect --name unreal --server mcp.example.ts.net --bind 100.101.102.103 -- \
    "C:\path\to\unreal-mcp.exe"
```

`--server` defaults to `mcp`; a bare name is expanded with the tailnet's
MagicDNS suffix (from `tailscale status`) and reached over HTTPS, since the
certificate only covers the full name.

For an MCP server that already speaks Streamable HTTP (say on
`http://127.0.0.1:3000/mcp`), pass `--url` instead of a command. zev streams
requests through to it untouched (sessions, SSE, server-initiated messages),
so it can stay bound to loopback:

```sh
zev connect --name unreal --url http://127.0.0.1:3000/mcp
```

Only `http://` targets are supported; HTTPS comes from the gateway. The `Host`
header is rewritten to the target's own (`127.0.0.1:3000`) so servers with
DNS-rebinding protection accept it. The target doesn't have to be up yet:
requests get a 502 until it is.

Then point your MCP client at:

```
https://mcp.<your-tailnet>.ts.net/roblox
```

`GET /api/routes` on the gateway lists live routes.

### Embedded mode (plain HTTP)

`zev serve --embedded` is the original design: no Tailscale install or Service
needed, zev runs its own embedded [tailscale-rs](https://crates.io/crates/tailscale)
node named `mcp` and serves plain HTTP on it (tailscale-rs has no certificate
support). Point `connect` at it with `--server http://mcp`.

```sh
# First run prints a login URL; or set TS_AUTH_KEY.
zev serve --embedded [--state-dir DIR] [--port 80]
```

On a first run it waits (15 minutes by default, `ZEV_LOGIN_TIMEOUT_SECS` to
change) for you to authorize the node in a browser before it starts listening.

### Notes on `connect`

`--bind` defaults to the host's tailnet IPv4 (an interface address in
`100.64.0.0/10`). Windows will prompt once for a firewall rule for the inbound
listener; allow it on private networks.

## Development

```sh
cargo build
cargo clippy --all-targets
cargo test
python3 scripts/smoke.py   # end-to-end: connect -> gateway -> HTTP client
```

`scripts/smoke.py` uses `zev serve --local 127.0.0.1:8787` (a hidden,
tailnet-free mode) and the bundled `zev-echo-mcp` example server, so the whole
path can be exercised on one machine without joining a tailnet.

## Releasing

Releases are cut from tags: bump `version` in `Cargo.toml`, then push a matching
tag.

```sh
git tag v0.1.1 && git push origin v0.1.1
```

`.github/workflows/release.yml` then runs format/clippy/tests, builds archives
for macOS arm64/x86_64, Linux x86_64/arm64 and **Windows x86_64**, smoke-tests
each binary's `--version`, publishes `SHA256SUMS`, attests build provenance, and
opens a **draft** release for you to review and publish.

## Notes

- HTTPS is terminated by `tailscaled` on the gateway host; the hops from there
  to zev (loopback) and to `connect` (WireGuard) are plain HTTP.
- `--embedded` serves plain HTTP only: [tailscale-rs](https://github.com/tailscale/tailscale-rs)
  has no certificate or MagicDNS support yet.
- No auth beyond tailnet membership and grants; this is meant for a personal
  tailnet.
- tailscale-rs needs Rust 1.97+.

[releases]: https://github.com/alexlayton/zev/releases
[services]: https://tailscale.com/docs/features/tailscale-services
