//! zev — expose stdio MCP servers on your tailnet as Streamable HTTP.
//!
//! Two subcommands share one binary:
//!
//! * [`serve`] runs on an always-on machine and is the only zev node on the
//!   tailnet. It keeps a registry of connected MCP servers and reverse-proxies
//!   `/{name}` to them.
//! * [`connect`] runs next to the stdio MCP server. It spawns the child, speaks
//!   stdio MCP to it, and serves Streamable HTTP over the host's own Tailscale
//!   address, registering itself with `serve`.

mod connect;
mod net;
mod serve;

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
    /// Spawn a stdio MCP server and register it with a `zev serve` gateway.
    Connect(ConnectArgs),
}

#[derive(Debug, clap::Args)]
struct ServeArgs {
    /// Hostname to request for the tailnet node.
    #[arg(long, default_value = "mcp")]
    hostname: String,
    /// Directory for persistent state (tailnet node keys).
    #[arg(long)]
    state_dir: Option<PathBuf>,
    /// Port to listen on inside the tailnet.
    #[arg(long, default_value_t = 80)]
    port: u16,
    /// Development only: serve on a plain TCP address with no tailnet node.
    #[arg(long, hide = true)]
    local: Option<std::net::SocketAddr>,
}

#[derive(Debug, clap::Args)]
struct ConnectArgs {
    /// Name this server is reachable under, i.e. `http://<gateway>/<name>`.
    #[arg(long)]
    name: String,
    /// Gateway host or `host:port`, resolved by the OS (MagicDNS works).
    #[arg(long, default_value = "mcp")]
    server: String,
    /// Address to serve MCP on. Defaults to this host's tailnet IPv4.
    #[arg(long)]
    bind: Option<std::net::IpAddr>,
    /// The stdio MCP server to spawn, e.g. `-- npx -y some-mcp-server`.
    #[arg(trailing_var_arg = true, required = true)]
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
