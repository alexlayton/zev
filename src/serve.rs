//! `zev serve`: the tailnet gateway.
//!
//! By default the gateway is a **Tailscale Service**: zev listens on loopback
//! and the host's own Tailscale install publishes it as `svc:<hostname>` over
//! HTTPS (`tailscale serve --service`), with a real certificate for
//! `<hostname>.<tailnet>.ts.net`. The Service name is independent of the host's
//! device name, and some MCP clients refuse plain HTTP.
//!
//! `--embedded` keeps the original mode: an embedded tailscale-rs node named
//! `<hostname>` serving plain HTTP. tailscale-rs has no certificates or Service
//! support, which is why it is no longer the default.
//!
//! Either way the shared gateway core lives in [`crate::proxy`].

use std::future::IntoFuture;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use anyhow::{Context, Result};
use tailscale::{AuthState, Config, Device};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::signal;
use tracing::{info, warn};

use crate::ServeArgs;
use crate::proxy::{self, Dialer, PeerAddr, PeerSource, Registry};
use crate::setup::{self, Gateway};
use crate::tailscale_cli::{self, TailscaleCli};

/// Default loopback port for the Service backend.
const DEFAULT_SERVICE_PORT: u16 = 8788;
/// Default tailnet port for the embedded node.
const DEFAULT_EMBEDDED_PORT: u16 = 80;
/// How often to re-check whether the Service is live.
const SERVICE_POLL_INTERVAL: std::time::Duration = std::time::Duration::from_secs(5);
/// How long a fresh advertisement may take to go live before zev explains
/// what's probably missing.
const SERVICE_GRACE: std::time::Duration = std::time::Duration::from_secs(15);

/// Dials `connect` nodes through the embedded tailnet device.
#[derive(Clone)]
struct TailscaleDialer(Arc<Device>);

impl Dialer for TailscaleDialer {
    type Stream = TailscaleStream;

    async fn dial(&self, addr: SocketAddr) -> Result<Self::Stream> {
        // The upstream is another tailnet node, so the connection has to leave
        // through the embedded device rather than the host's network stack.
        Ok(TailscaleStream(
            self.0
                .tcp_connect(addr)
                .await
                .with_context(|| format!("connecting to {addr}"))?,
        ))
    }
}

/// Newtype so the tailnet stream can be handed to hyper without leaking the
/// concrete `netstack` type into the proxy module.
struct TailscaleStream(tailscale::netstack::TcpStream);

impl AsyncRead for TailscaleStream {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.0).poll_read(cx, buf)
    }
}

impl AsyncWrite for TailscaleStream {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        std::pin::Pin::new(&mut self.0).poll_write(cx, buf)
    }

    fn poll_flush(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.0).poll_flush(cx)
    }

    fn poll_shutdown(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.0).poll_shutdown(cx)
    }
}

pub async fn run(args: ServeArgs) -> Result<()> {
    if let Some(addr) = args.local {
        return run_local(addr).await;
    }
    if args.embedded {
        return run_embedded(args).await;
    }
    run_service(args).await
}

/// Default mode: publish the gateway as the Tailscale Service
/// `svc:<hostname>` over HTTPS through the host's Tailscale install.
async fn run_service(args: ServeArgs) -> Result<()> {
    let name = args.hostname;
    anyhow::ensure!(
        tailscale_cli::is_valid_service_name(&name),
        "invalid --hostname {name:?} for a Tailscale Service: use lowercase letters, \
         digits and '-'"
    );
    let service = format!("svc:{name}");
    let port = args.port.unwrap_or(DEFAULT_SERVICE_PORT);

    let cli = TailscaleCli::locate()?;
    let status = cli.status().await?;
    let tag = status
        .first_tag()
        .unwrap_or(setup::SUGGESTED_TAG)
        .to_owned();
    let host_name = status.host_name().map(str::to_owned);
    let gateway = Gateway {
        name: &name,
        host_name: host_name.as_deref(),
        tag: &tag,
    };
    if let Some(guide) = setup::preflight_guide(status.readiness(), gateway) {
        anyhow::bail!(guide);
    }

    // Loopback only: requests are trusted to come from `tailscale serve`, which
    // is what makes its `X-Forwarded-For` header safe to believe.
    let addr = SocketAddr::from(([127, 0, 0, 1], port));
    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .with_context(|| format!("binding {addr}"))?;
    info!(address = %addr, "gateway backend listening");

    cli.serve_service(&service, port).await?;
    let url = match status.magic_dns_suffix() {
        Some(suffix) => format!("https://{name}.{suffix}/"),
        None => format!("https://{name}/"),
    };
    let monitor = tokio::spawn(monitor_service(
        cli.clone(),
        name.clone(),
        url,
        host_name.clone(),
        tag.clone(),
    ));

    let registry = Registry::new();
    registry.spawn_sweeper();

    // `connect` nodes are other devices on the tailnet; the host's own
    // Tailscale install routes to them, so plain TCP is enough.
    let app = proxy::router_with_peer_source(proxy::TcpDialer, registry, PeerSource::ForwardedFor);
    // Serve through the bounded shutdown, so an idle SSE client can't keep
    // zev from draining the Service below.
    let served = proxy::serve_until_shutdown(shutdown_signal(), |stop| {
        axum::serve(
            listener,
            app.into_make_service_with_connect_info::<PeerAddr>(),
        )
        .with_graceful_shutdown(async move {
            let _ = stop.await;
        })
        .into_future()
    })
    .await;
    monitor.abort();

    // Stop advertising so clients aren't routed to a dead backend while zev is
    // down; the next start re-advertises.
    match cli.drain_service(&service).await {
        Ok(()) => info!(%service, "drained tailscale service"),
        Err(err) => warn!(%err, "could not drain tailscale service"),
    }

    served?;
    Ok(())
}

/// Watch whether control has made this host live for the Service, logging
/// when it goes live (or stops being live) and explaining the likely missing
/// admin-console steps if it doesn't go live after [`SERVICE_GRACE`].
///
/// Being live is read from the node's `service-host` capability, the same
/// signal `tailscale serve` uses for its "approval required" message. It can't
/// tell an undefined Service from an unapproved host, so the guide covers both.
async fn monitor_service(
    cli: TailscaleCli,
    name: String,
    url: String,
    host_name: Option<String>,
    tag: String,
) {
    let service = format!("svc:{name}");
    let gateway = Gateway {
        name: &name,
        host_name: host_name.as_deref(),
        tag: &tag,
    };
    let started = std::time::Instant::now();
    let mut live = false;
    let mut explained = false;

    loop {
        match cli.status().await {
            Ok(status) => match status.service_addrs(&service) {
                Some(addrs) if !live => {
                    info!(%service, %url, addrs = %addrs.join(", "), "tailscale service is live");
                    live = true;
                }
                Some(_) => {}
                None if live => {
                    warn!(%service, "tailscale service is no longer live on this host");
                    live = false;
                    explained = false;
                }
                None if !explained && started.elapsed() >= SERVICE_GRACE => {
                    warn!("{}", setup::pending_service_guide(gateway));
                    explained = true;
                }
                None => {}
            },
            Err(err) => warn!(%err, "could not check tailscale service status"),
        }
        tokio::time::sleep(SERVICE_POLL_INTERVAL).await;
    }
}

/// Legacy mode: an embedded tailscale-rs node serving plain HTTP.
async fn run_embedded(args: ServeArgs) -> Result<()> {
    let state_dir = state_dir(args.state_dir);
    std::fs::create_dir_all(&state_dir)
        .with_context(|| format!("creating {}", state_dir.display()))?;

    let mut config = Config::default_with_key_file(state_dir.join("tailscale.json")).await?;
    config.requested_hostname = Some(args.hostname.clone());
    config.client_name = Some("zev".to_owned());

    info!(hostname = %args.hostname, state_dir = %state_dir.display(), "starting tailnet node");

    // The first run has to be authorized before anything else touches the
    // device: tailscale-rs long-polls control for the login result from the
    // task that created it, and a proxy or listener started too early kills
    // that task (`internal error (actor missing or shutdown)`).
    let mut device = Device::new(&config, tailscale::config::auth_key_from_env()).await?;
    match device.is_authorized().await {
        Ok(AuthState::Authorized) => info!("tailnet node is authorized"),
        Ok(AuthState::NotAuthorized(url)) => {
            warn!("tailnet node is not authorized; visit {url} to log in")
        }
        Err(err) => warn!(%err, "could not query authorization state"),
    }

    // The node is only usable once control has finished the registration
    // long-poll, so wait for a real tailnet address before serving; otherwise
    // early TCP activity trips `internal error (actor missing or shutdown)`.
    let ip = wait_for_addr(&mut device).await?;
    let device = Arc::new(device);
    let listener = device
        .tcp_listen((ip, args.port.unwrap_or(DEFAULT_EMBEDDED_PORT)).into())
        .await?;
    info!(address = %listener.local_addr(), "serving on tailnet");

    let registry = Registry::new();
    registry.spawn_sweeper();

    let app = proxy::router(TailscaleDialer(device), registry);

    proxy::serve_until_shutdown(shutdown_signal(), |stop| {
        axum::serve(
            tailscale::axum::Listener::from(listener),
            app.into_make_service_with_connect_info::<PeerAddr>(),
        )
        .with_graceful_shutdown(async move {
            let _ = stop.await;
        })
        .into_future()
    })
    .await?;

    Ok(())
}

/// Poll the device until it reports a tailnet address.
///
/// On a first run the address only appears after the user has authorized the
/// node in a browser, which can take minutes. Bounding the wait keeps a
/// forgotten login from hanging the process forever while still giving the
/// browser flow plenty of room.
async fn wait_for_addr(device: &mut Device) -> Result<std::net::Ipv4Addr> {
    use std::time::Duration;

    let timeout = std::env::var("ZEV_LOGIN_TIMEOUT_SECS")
        .ok()
        .and_then(|value| value.parse().ok())
        .map(Duration::from_secs)
        .unwrap_or(Duration::from_secs(15 * 60));
    let deadline = std::time::Instant::now() + timeout;
    let mut warned = false;

    loop {
        if let Ok(ip) = device.ipv4_addr().await {
            return Ok(ip);
        }
        if std::time::Instant::now() >= deadline {
            anyhow::bail!(
                "no tailnet address after {}s; run `zev serve` again once you have \
                 authorized the node, or set ZEV_LOGIN_TIMEOUT_SECS",
                timeout.as_secs()
            );
        }
        if !warned {
            warn!(
                "waiting for the tailnet address; authorize this node in a browser \
                 if you have not already"
            );
            warned = true;
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
}

/// Development mode: serve the same gateway on a plain TCP socket, with no
/// tailnet node, dialling `connect` nodes over ordinary TCP. Handy for testing
/// on one machine; `connect --bind 127.0.0.1` pairs with it.
async fn run_local(addr: SocketAddr) -> Result<()> {
    warn!("--local: running a plain TCP gateway with no tailnet node");
    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .with_context(|| format!("binding {addr}"))?;
    info!(address = %listener.local_addr()?, "serving on local address");

    let registry = Registry::new();
    registry.spawn_sweeper();

    proxy::serve_until_shutdown(shutdown_signal(), |stop| {
        axum::serve(
            listener,
            proxy::router(proxy::TcpDialer, registry)
                .into_make_service_with_connect_info::<PeerAddr>(),
        )
        .with_graceful_shutdown(async move {
            let _ = stop.await;
        })
        .into_future()
    })
    .await?;

    Ok(())
}

fn state_dir(explicit: Option<PathBuf>) -> PathBuf {
    explicit.unwrap_or_else(|| {
        dirs::data_dir()
            .unwrap_or_else(|| PathBuf::from("."))
            .join("zev")
    })
}

async fn shutdown_signal() {
    let _ = signal::ctrl_c().await;
    info!("shutting down");
}
