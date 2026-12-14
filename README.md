# zev

> Named after Zev, the comms liaison in *Dungeon Crawler Carl*: she carries
> messages between the crawlers and the outside world.

Expose a **stdio MCP server** running on one machine as **Streamable HTTP** on
your tailnet, at one stable hostname:

```
http://mcp.<your-tailnet>.ts.net/<name>
```

Built for the case where your AI app runs on a laptop but the MCP servers you
need (Roblox Studio MCP, Unreal Editor MCP) are stdio processes bound to a
Studio or Editor on another box, and you'd rather not install anything else.

See [SPEC.md](SPEC.md) for the full design.

## How it works

Two processes, one binary:

- **`zev serve`** runs on an always-on machine (a Mac mini here). It is the only
  zev node on your tailnet: an embedded [tailscale-rs](https://crates.io/crates/tailscale)
  node named `mcp`. It keeps an in-memory registry of connected servers and
  reverse-proxies `/{name}` to them, streaming the body so SSE works and passing
  `Mcp-Session-Id` through untouched.
- **`zev connect`** runs next to the stdio server on the other machine. It uses
  that machine's existing Tailscale install (no extra node appears on your
  tailnet), spawns the child once, and serves Streamable HTTP over the host's
  tailnet address. Every 10s it re-registers with `serve`, so the route survives
  a gateway restart. Stop `connect` and the route disappears.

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

## Usage

On the always-on machine:

```sh
# First run prints a login URL; or set TS_AUTH_KEY.
zev serve --hostname mcp
```

On the machine with the MCP server (Windows):

```sh
zev connect --name roblox -- npx -y @modelcontextprotocol/roblox-studio-server

# .cmd/.bat shims work: commands run through `cmd /c` on Windows.
# Override the discovered tailnet address or the gateway if needed:
zev connect --name unreal --server mcp --bind 100.101.102.103 -- \
    "C:\path\to\unreal-mcp.exe"
```

Then point your MCP client at:

```
http://mcp.<your-tailnet>.ts.net/roblox
```

`GET /api/routes` on the gateway lists live routes.

On a first run `serve` prints a login URL and then waits (15 minutes by
default, `ZEV_LOGIN_TIMEOUT_SECS` to change) for you to authorize the node in a
browser before it starts listening. Re-runs skip that wait.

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

- Plain HTTP, not HTTPS: [tailscale-rs](https://github.com/tailscale/tailscale-rs)
  has no certificate or MagicDNS support yet, and WireGuard already encrypts the
  traffic.
- No auth beyond tailnet membership; this is meant for a personal tailnet.
- tailscale-rs needs Rust 1.97+.

[releases]: https://github.com/alexlayton/zev/releases
