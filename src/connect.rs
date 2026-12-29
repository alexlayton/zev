//! `zev connect`: publish an MCP server through a gateway, either a stdio
//! server it spawns or (`--url`) an HTTP server that is already running.
//!
//! No embedded Tailscale node here: `connect` uses the host's existing
//! Tailscale install, so the gateway stays the only zev machine on the tailnet.

use std::future::IntoFuture;
use std::net::IpAddr;
use std::process::Stdio;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use axum::Router;
use rmcp::model::{
    CallToolRequestParams, CallToolResponse, ClientCapabilities, ClientConfig, ClientRequest,
    CompleteRequest, CompleteRequestParams, CompleteResult, GetPromptRequestParams,
    GetPromptResponse, Implementation, InitializeResult, ListPromptsResult,
    ListResourceTemplatesResult, ListResourcesResult, ListToolsResult, PaginatedRequestParams,
    ProtocolVersion, ReadResourceRequestParams, ReadResourceResponse, ServerResult,
};
use rmcp::service::{NotificationContext, Peer, RequestContext, ServiceError};
use rmcp::transport::TokioChildProcess;
use rmcp::transport::streamable_http_server::session::local::LocalSessionManager;
use rmcp::transport::streamable_http_server::{StreamableHttpServerConfig, StreamableHttpService};
use rmcp::{ErrorData as McpError, RoleClient, RoleServer, ServerHandler, ServiceExt};
use serde_json::json;
use tokio::signal;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use crate::ConnectArgs;
use crate::net::tailnet_ipv4;
use crate::tailscale_cli::TailscaleCli;
use zev::passthrough::{self, Target};

const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(10);

pub async fn run(args: ConnectArgs) -> Result<()> {
    validate_name(&args.name)?;
    // Check the target first, so a bad `--url` fails before anything else.
    let target = args.url.as_deref().map(Target::parse).transpose()?;
    // Resolve the gateway before spawning anything, so a bad `--server` fails
    // fast instead of after the child is up.
    let gateway = resolve_gateway(&args.server).await?;
    info!(%gateway, "using gateway");

    let ip = match args.bind {
        Some(ip) => ip,
        None => IpAddr::V4(tailnet_ipv4()?),
    };

    match target {
        Some(target) => run_http(args, gateway, ip, target).await,
        None => run_stdio(args, gateway, ip).await,
    }
}

/// `--url`: stream `/mcp` through to an existing HTTP MCP server.
async fn run_http(args: ConnectArgs, gateway: String, ip: IpAddr, target: Target) -> Result<()> {
    // The server may well start after us (an editor plugin, say), so an
    // unreachable target is only worth a warning: requests get a 502 until it
    // is up.
    match tokio::time::timeout(
        Duration::from_secs(3),
        tokio::net::TcpStream::connect(target.addr()),
    )
    .await
    {
        Ok(Ok(_)) => info!(%target, "http mcp server reachable"),
        Ok(Err(err)) => warn!(%target, %err, "http mcp server not reachable yet"),
        Err(_) => warn!(%target, "http mcp server not reachable yet (timed out)"),
    }

    let app = passthrough::router(target);
    let cancellation = CancellationToken::new();
    publish(
        &args,
        gateway,
        ip,
        app,
        cancellation,
        std::future::pending(),
    )
    .await
}

/// Spawn the stdio child and serve it as Streamable HTTP.
async fn run_stdio(args: ConnectArgs, gateway: String, ip: IpAddr) -> Result<()> {
    let (program, rest) = args
        .command
        .split_first()
        .context("no command given after --")?;

    // On Windows, `npx`, `uvx` and friends are `.cmd` shims, which
    // `CreateProcess` cannot execute directly. `cmd /c` resolves them the way a
    // shell would.
    #[cfg(windows)]
    let command = {
        let mut cmd = tokio::process::Command::new("cmd");
        cmd.arg("/c").arg(program).args(rest);
        cmd
    };
    #[cfg(not(windows))]
    let command = {
        let mut cmd = tokio::process::Command::new(program);
        cmd.args(rest);
        cmd
    };

    info!(command = %args.command.join(" "), "spawning stdio mcp server");
    let transport = TokioChildProcess::builder(command)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .with_context(|| format!("spawning {program}"))?
        .0;

    let client_info = ClientConfig::new(
        ClientCapabilities::default(),
        Implementation::new("zev", env!("CARGO_PKG_VERSION")),
    );
    let running = client_info
        .serve(transport)
        .await
        .context("initializing stdio mcp server")?;

    let peer = running.peer().clone();
    let peer_info = running
        .peer_info()
        .context("stdio mcp server did not report server info")?;
    // Mirror the child's capabilities exactly: advertising more would make the
    // gateway accept requests the child will reject.
    let mut info = InitializeResult::new(peer_info.capabilities.clone());
    info.protocol_version = peer_info.protocol_version.clone();
    info.server_info = peer_info
        .server_info
        .clone()
        .unwrap_or_else(Implementation::from_build_env);
    info.instructions = peer_info.instructions.clone();
    info!(
        server = %info.server_info.name,
        version = %info.server_info.version,
        "stdio mcp server ready"
    );

    let handler = ProxyHandler {
        upstream: peer.clone(),
        info,
    };

    let cancellation = CancellationToken::new();
    let service: StreamableHttpService<_, LocalSessionManager> = StreamableHttpService::new(
        move || Ok(handler.clone()),
        Default::default(),
        StreamableHttpServerConfig::default()
            // Requests come from the gateway over the tailnet with an arbitrary
            // Host header; DNS-rebinding protection doesn't apply here.
            .with_allowed_hosts(std::iter::empty::<String>())
            .with_cancellation_token(cancellation.child_token()),
    );
    let app = Router::new().route_service(passthrough::MCP_PATH, service);

    let stopped = async move {
        let result = running.waiting().await;
        format!("stdio mcp server stopped: {result:?}")
    };
    publish(&args, gateway, ip, app, cancellation, stopped).await
}

/// Serve `app` on `ip`, keep it registered with the gateway, and shut down on
/// Ctrl-C (`Ok`) or when `stopped` resolves (an error with its reason).
async fn publish(
    args: &ConnectArgs,
    gateway: String,
    ip: IpAddr,
    app: Router,
    cancellation: CancellationToken,
    stopped: impl Future<Output = String>,
) -> Result<()> {
    let listener = tokio::net::TcpListener::bind((ip, 0))
        .await
        .with_context(|| format!("binding {ip}"))?;
    let port = listener.local_addr()?.port();
    info!(%ip, port, name = %args.name, "serving mcp");

    let server_task = tokio::spawn({
        let cancellation = cancellation.clone();
        async move {
            zev::proxy::serve_until_shutdown(
                async move { cancellation.cancelled_owned().await },
                |stop| {
                    axum::serve(listener, app)
                        .with_graceful_shutdown(async move {
                            let _ = stop.await;
                        })
                        .into_future()
                },
            )
            .await
        }
    });

    let notifier = Notifier {
        gateway,
        name: args.name.clone(),
        port,
        client: reqwest_client(),
    };
    if let Err(err) = notifier.register().await {
        warn!(%err, "initial registration failed; will keep retrying");
    }
    let heartbeat = tokio::spawn({
        let notifier = notifier.clone();
        async move {
            let mut interval = tokio::time::interval(HEARTBEAT_INTERVAL);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                interval.tick().await;
                if let Err(err) = notifier.register().await {
                    warn!(%err, "heartbeat failed");
                }
            }
        }
    });

    let reason = tokio::select! {
        _ = signal::ctrl_c() => {
            info!("shutting down");
            None
        }
        reason = stopped => Some(reason),
    };

    heartbeat.abort();
    notifier.unregister().await;
    cancellation.cancel();
    let _ = server_task.await;

    match reason {
        Some(reason) => bail!(reason),
        None => Ok(()),
    }
}

fn reqwest_client() -> reqwest::Client {
    // Keep the heartbeat snappy: a hung registration should not stall the loop
    // for a whole minute.
    reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap_or_else(|_| reqwest::Client::new())
}

fn validate_name(name: &str) -> Result<()> {
    let ok = !name.is_empty()
        && name.len() <= 64
        && name != "api"
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_');
    if !ok {
        bail!("invalid --name {name:?}: use letters, digits, '-' and '_' (not \"api\")");
    }
    Ok(())
}

/// Turn `--server` into the gateway's base URL, asking the host's Tailscale for
/// the MagicDNS suffix only when a bare name needs one.
async fn resolve_gateway(server: &str) -> Result<String> {
    let suffix = match needs_magic_dns_suffix(server) {
        true => {
            let status = TailscaleCli::locate()?.status().await.with_context(|| {
                format!("looking up the MagicDNS suffix to expand --server {server:?}")
            })?;
            status.magic_dns_suffix().map(str::to_owned)
        }
        false => None,
    };
    gateway_base(server, suffix.as_deref())
}

/// Split `host[:port]` (or `[v6]:port`) into the host and the `:port` tail.
fn split_host_port(server: &str) -> (&str, &str) {
    if server.starts_with('[') {
        return match server.find(']') {
            Some(end) => server.split_at(end + 1),
            None => (server, ""),
        };
    }
    match server.matches(':').count() {
        1 => server.split_at(server.find(':').unwrap()),
        _ => (server, ""),
    }
}

fn is_local_or_ip(host: &str) -> bool {
    host == "localhost" || host.trim_matches(['[', ']']).parse::<IpAddr>().is_ok()
}

/// Whether `server` is a bare tailnet name (like `mcp`) that must be expanded
/// to a full MagicDNS name for its HTTPS certificate to match.
fn needs_magic_dns_suffix(server: &str) -> bool {
    let server = server.trim_end_matches('/');
    if server.contains("://") {
        return false;
    }
    let (host, _) = split_host_port(server);
    !host.contains('.') && !is_local_or_ip(host)
}

/// Build the gateway's base URL from `--server`.
///
/// The default gateway is a Tailscale Service served over HTTPS, so anything
/// without a scheme gets `https://`, and a bare name gets the MagicDNS suffix
/// because the certificate only covers `<name>.<tailnet>.ts.net`. IP literals
/// and `localhost` stay on plain HTTP: no certificate covers them, and they only
/// make sense for `serve --local` or an `--embedded` gateway. An explicit
/// scheme is always used as given.
fn gateway_base(server: &str, magic_dns_suffix: Option<&str>) -> Result<String> {
    let server = server.trim_end_matches('/');
    if server.contains("://") {
        return Ok(server.to_owned());
    }
    let (host, port) = split_host_port(server);
    if is_local_or_ip(host) {
        return Ok(format!("http://{server}"));
    }
    if host.contains('.') {
        return Ok(format!("https://{server}"));
    }
    match magic_dns_suffix {
        Some(suffix) => Ok(format!("https://{host}.{suffix}{port}")),
        None => bail!(
            "can't expand --server {server:?} without this tailnet's MagicDNS suffix; pass the \
             full name, e.g. --server https://{host}.<tailnet>.ts.net"
        ),
    }
}

#[derive(Clone)]
struct Notifier {
    /// Base URL of the gateway, from [`gateway_base`].
    gateway: String,
    name: String,
    port: u16,
    client: reqwest::Client,
}

impl Notifier {
    async fn register(&self) -> Result<()> {
        let url = format!("{}/api/register", self.gateway);
        let body = json!({ "name": self.name, "port": self.port });
        let started = std::time::Instant::now();
        let response = self.client.put(&url).json(&body).send().await?;
        if std::env::var_os("ZEV_TRACE_HTTP").is_some() {
            warn!(
                %url,
                elapsed_ms = started.elapsed().as_millis(),
                status = %response.status(),
                "registration request"
            );
        }
        if !response.status().is_success() {
            let status = response.status();
            let text = response.text().await.unwrap_or_default();
            bail!("gateway rejected registration ({status}): {text}");
        }
        Ok(())
    }

    async fn unregister(&self) {
        // Send our port so the gateway only removes the route if it is still
        // ours; otherwise a restart's old process exiting would take out the
        // new process's route.
        let url = format!(
            "{}/api/register/{}?port={}",
            self.gateway, self.name, self.port
        );
        if let Err(err) = self.client.delete(url).send().await {
            warn!(%err, "failed to unregister");
        }
    }
}

/// Forwards every MCP request to the single shared stdio child.
///
/// v1 forwards the request/response methods the Studio and Editor bridges use
/// (tools, resources, prompts, completion). Notifications and server-initiated
/// requests from the child are not relayed to HTTP clients yet; see `SPEC.md`.
#[derive(Clone)]
struct ProxyHandler {
    upstream: Peer<RoleClient>,
    info: InitializeResult,
}

impl ServerHandler for ProxyHandler {
    fn get_info(&self) -> InitializeResult {
        self.info.clone()
    }

    fn supported_protocol_versions(&self) -> std::borrow::Cow<'static, [ProtocolVersion]> {
        std::borrow::Cow::Borrowed(ProtocolVersion::KNOWN_VERSIONS)
    }

    async fn list_tools(
        &self,
        request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, McpError> {
        self.upstream
            .list_tools(request)
            .await
            .map_err(into_mcp_error)
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        _context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, McpError> {
        self.upstream
            .call_tool_once(request)
            .await
            .map_err(into_mcp_error)
    }

    async fn list_resources(
        &self,
        request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListResourcesResult, McpError> {
        self.upstream
            .list_resources(request)
            .await
            .map_err(into_mcp_error)
    }

    async fn list_resource_templates(
        &self,
        request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListResourceTemplatesResult, McpError> {
        self.upstream
            .list_resource_templates(request)
            .await
            .map_err(into_mcp_error)
    }

    async fn read_resource(
        &self,
        request: ReadResourceRequestParams,
        _context: RequestContext<RoleServer>,
    ) -> Result<ReadResourceResponse, McpError> {
        self.upstream
            .read_resource_once(request)
            .await
            .map_err(into_mcp_error)
    }

    async fn list_prompts(
        &self,
        request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListPromptsResult, McpError> {
        self.upstream
            .list_prompts(request)
            .await
            .map_err(into_mcp_error)
    }

    async fn get_prompt(
        &self,
        request: GetPromptRequestParams,
        _context: RequestContext<RoleServer>,
    ) -> Result<GetPromptResponse, McpError> {
        self.upstream
            .get_prompt_once(request)
            .await
            .map_err(into_mcp_error)
    }

    async fn complete(
        &self,
        request: CompleteRequestParams,
        _context: RequestContext<RoleServer>,
    ) -> Result<CompleteResult, McpError> {
        let request = ClientRequest::CompleteRequest(CompleteRequest::new(request));
        let result = self
            .upstream
            .send_request(request)
            .await
            .map_err(into_mcp_error)?;
        match result {
            ServerResult::CompleteResult(result) => Ok(result),
            _ => Err(McpError::internal_error(
                "unexpected response from upstream",
                None,
            )),
        }
    }

    async fn on_initialized(&self, _context: NotificationContext<RoleServer>) {}
}

fn into_mcp_error(error: ServiceError) -> McpError {
    match error {
        ServiceError::McpError(error) => error,
        other => McpError::internal_error(other.to_string(), None),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SUFFIX: Option<&str> = Some("tail1234.ts.net");

    #[test]
    fn bare_names_expand_to_https_magic_dns() {
        assert!(needs_magic_dns_suffix("mcp"));
        assert_eq!(
            gateway_base("mcp", SUFFIX).unwrap(),
            "https://mcp.tail1234.ts.net"
        );
        assert_eq!(
            gateway_base("mcp:8443/", SUFFIX).unwrap(),
            "https://mcp.tail1234.ts.net:8443"
        );
        assert!(gateway_base("mcp", None).is_err());
    }

    #[test]
    fn full_names_default_to_https() {
        assert!(!needs_magic_dns_suffix("mcp.tail1234.ts.net"));
        assert_eq!(
            gateway_base("mcp.tail1234.ts.net", None).unwrap(),
            "https://mcp.tail1234.ts.net"
        );
    }

    #[test]
    fn explicit_schemes_are_kept() {
        assert!(!needs_magic_dns_suffix("http://mcp"));
        assert_eq!(gateway_base("http://mcp/", None).unwrap(), "http://mcp");
        assert_eq!(
            gateway_base("https://mcp.example.ts.net", None).unwrap(),
            "https://mcp.example.ts.net"
        );
    }

    #[test]
    fn ips_and_localhost_stay_plain_http() {
        for server in [
            "127.0.0.1:8787",
            "100.64.0.1",
            "localhost:8787",
            "[::1]:8787",
        ] {
            assert!(!needs_magic_dns_suffix(server), "{server}");
            assert_eq!(
                gateway_base(server, None).unwrap(),
                format!("http://{server}")
            );
        }
    }
}
