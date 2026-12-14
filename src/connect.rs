//! `zev connect`: spawn a stdio MCP server and publish it through a gateway.
//!
//! No embedded Tailscale node here: `connect` uses the host's existing
//! Tailscale install, so the gateway stays the only zev machine on the tailnet.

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

const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(10);

pub async fn run(args: ConnectArgs) -> Result<()> {
    validate_name(&args.name)?;

    let ip = match args.bind {
        Some(ip) => ip,
        None => IpAddr::V4(tailnet_ipv4()?),
    };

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

    let listener = tokio::net::TcpListener::bind((ip, 0))
        .await
        .with_context(|| format!("binding {ip}"))?;
    let port = listener.local_addr()?.port();
    info!(%ip, port, name = %args.name, "serving mcp");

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

    let app = Router::new().route_service("/mcp", service);
    let server_task = tokio::spawn({
        let cancellation = cancellation.clone();
        async move {
            axum::serve(listener, app)
                .with_graceful_shutdown(async move { cancellation.cancelled_owned().await })
                .await
        }
    });

    let notifier = Notifier {
        server: args.server.clone(),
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

    let waiting = running.waiting();
    tokio::pin!(waiting);
    let reason = tokio::select! {
        _ = signal::ctrl_c() => {
            info!("shutting down");
            None
        }
        result = &mut waiting => Some(format!("stdio mcp server stopped: {result:?}")),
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

fn gateway_url(server: &str, path: &str) -> String {
    let has_scheme = server.contains("://");
    let base = match has_scheme {
        true => server.trim_end_matches('/').to_owned(),
        false => format!("http://{}", server.trim_end_matches('/')),
    };
    format!("{base}{path}")
}

#[derive(Clone)]
struct Notifier {
    server: String,
    name: String,
    port: u16,
    client: reqwest::Client,
}

impl Notifier {
    async fn register(&self) -> Result<()> {
        let url = gateway_url(&self.server, "/api/register");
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
        let url = gateway_url(&self.server, &format!("/api/register/{}", self.name));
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
