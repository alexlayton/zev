//! zev — expose stdio MCP servers on your tailnet as Streamable HTTP.
//!
//! Two subcommands share one binary:
//!
//! * [`serve`] runs on an always-on machine. It keeps a registry of connected
//!   MCP servers and reverse-proxies `/{name}` to them, published over HTTPS as
//!   the Tailscale Service `svc:mcp` (or, with `--embedded`, over plain HTTP
//!   from an embedded tailnet node).
//! * [`connect`] runs next to the MCP server. It spawns a stdio child and
//!   speaks stdio MCP to it (or, with `--url`, streams to an existing HTTP MCP
//!   server), serves Streamable HTTP over the host's own Tailscale address, and
//!   registers itself with `serve`.

mod connect;
mod net;
mod serve;
mod setup;
mod tailscale_cli;

use std::path::PathBuf;

pub use zev::proxy;

use anyhow::Result;
use clap::{Parser, Subcommand};

/// Expose stdio MCP servers on your tailnet as Streamable HTTP.
#[derive(Debug, Parser)]
#[command(name = "zev", version, about)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Run the tailnet gateway that proxies `/{name}` to connected MCP servers.
    Serve(ServeArgs),
    /// Publish a stdio MCP server (spawned from a command) or an existing HTTP
    /// MCP server (`--url`) through a `zev serve` gateway.
    Connect(ConnectArgs),
}

#[derive(Debug, clap::Args)]
struct ServeArgs {
    /// Gateway name: the Tailscale Service `svc:<hostname>`, reachable at
    /// `https://<hostname>.<tailnet>.ts.net`. With `--embedded`, the hostname
    /// requested for the embedded node instead.
    #[arg(long, default_value = "mcp")]
    hostname: String,
    /// Loopback port `tailscale serve` proxies to (default 8788). With
    /// `--embedded`, the plain-HTTP port inside the tailnet (default 80).
    #[arg(long)]
    port: Option<u16>,
    /// Legacy mode: run an embedded tailscale-rs node serving plain HTTP,
    /// instead of a Tailscale Service on this host's Tailscale install.
    #[arg(long, conflicts_with = "local")]
    embedded: bool,
    /// Directory for persistent state (embedded tailnet node keys).
    #[arg(long, requires = "embedded")]
    state_dir: Option<PathBuf>,
    /// Development only: serve on a plain TCP address with no tailnet node.
    #[arg(long, hide = true)]
    local: Option<std::net::SocketAddr>,
}

#[derive(Debug, clap::Args)]
struct ConnectArgs {
    /// Name this server is reachable under, i.e. `https://<gateway>/<name>`.
    #[arg(long)]
    name: String,
    /// Gateway: a URL, a host, or `host:port`. Without a scheme it is reached
    /// over HTTPS, and a bare name like `mcp` is expanded with this tailnet's
    /// MagicDNS suffix so it matches the certificate. Use `http://mcp` for a
    /// `serve --embedded` gateway.
    #[arg(long, default_value = "mcp")]
    server: String,
    /// Address to serve MCP on. Defaults to this host's tailnet IPv4.
    #[arg(long)]
    bind: Option<std::net::IpAddr>,
    /// Publish an existing Streamable HTTP MCP server instead of spawning one,
    /// e.g. `--url http://127.0.0.1:3000/mcp`. Requests are streamed through
    /// untouched (apart from `Host`), so it may listen on loopback only.
    #[arg(long, conflicts_with = "command", required_unless_present = "command")]
    url: Option<String>,
    /// The stdio MCP server to spawn, e.g. `-- npx -y some-mcp-server`.
    #[arg(trailing_var_arg = true, required_unless_present = "url")]
    command: Vec<String>,
}

fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::builder()
                .with_default_directive(tracing::level_filters::LevelFilter::INFO.into())
                .from_env_lossy(),
        )
        .init();

    let cli = Cli::parse();
    let runtime = tokio::runtime::Runtime::new()?;
    runtime.block_on(async {
        match cli.command {
            Command::Serve(args) => serve::run(args).await,
            Command::Connect(args) => connect::run(args).await,
        }
    })
}
