//! The gateway core: a name → `connect` registry plus a streaming reverse proxy.
//!
//! Nothing here knows about Tailscale. `serve` plugs in a dialer (through the
//! embedded tailnet node, or the host's own network stack) and says where the
//! registering node's address comes from; tests plug in a plain TCP dialer and
//! exercise the same routes and proxy.

use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use axum::body::Body;
use axum::extract::connect_info::Connected;
use axum::extract::{ConnectInfo, Path, Query, State};
use axum::http::{HeaderMap, HeaderValue, Request, Response, StatusCode, Uri};
use axum::response::IntoResponse;
use axum::routing::{delete, get, put};
use axum::{Json, Router};
use http_body_util::BodyExt;
use hyper_util::rt::TokioIo;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncWrite};
use tracing::{debug, info, warn};

/// How long a registration survives without a heartbeat. `connect` beats every
/// 10s, so this tolerates two missed beats plus slack.
pub const REGISTRY_TTL: Duration = Duration::from_secs(30);
/// How often expired registrations are swept.
const SWEEP_INTERVAL: Duration = Duration::from_secs(5);
/// Reserved first path segment used for the internal API.
pub const API_PREFIX: &str = "api";

/// What [`Registry::remove_if_owned_by`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Removal {
    /// The route pointed at the caller and was removed.
    Removed,
    /// There was no route with that name.
    Absent,
    /// The route existed but pointed somewhere else; left alone.
    OwnedBy(SocketAddr),
}

/// Dials a `connect` node. `serve` dials through the tailnet; tests dial TCP.
pub trait Dialer: Clone + Send + Sync + 'static {
    type Stream: AsyncRead + AsyncWrite + Unpin + Send + 'static;

    fn dial(&self, addr: SocketAddr) -> impl Future<Output = Result<Self::Stream>> + Send;
}

/// Dials plain TCP. Used by `serve --local` and by tests.
#[derive(Clone, Copy, Debug)]
pub struct TcpDialer;

impl Dialer for TcpDialer {
    type Stream = tokio::net::TcpStream;

    async fn dial(&self, addr: SocketAddr) -> Result<Self::Stream> {
        Ok(tokio::net::TcpStream::connect(addr).await?)
    }
}

#[derive(Debug, Clone)]
struct Entry {
    /// The `connect` node's MCP address, as seen by the registration request.
    peer: SocketAddr,
    last_seen: Instant,
}

/// Live `name -> connect` routes.
#[derive(Debug, Clone, Default)]
pub struct Registry(Arc<RwLock<HashMap<String, Entry>>>);

impl Registry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Record (or overwrite) a route. Returns the replaced entry, if any.
    pub fn upsert(&self, name: &str, peer: SocketAddr) -> Option<SocketAddr> {
        self.0
            .write()
            .unwrap()
            .insert(
                name.to_owned(),
                Entry {
                    peer,
                    last_seen: Instant::now(),
                },
            )
            .map(|entry| entry.peer)
    }

    pub fn remove(&self, name: &str) -> bool {
        self.0.write().unwrap().remove(name).is_some()
    }

    /// Refresh a route's lease and return its upstream address.
    pub fn touch(&self, name: &str) -> Option<SocketAddr> {
        let mut guard = self.0.write().unwrap();
        match guard.get_mut(name) {
            Some(entry) => {
                entry.last_seen = Instant::now();
                Some(entry.peer)
            }
            None => None,
        }
    }

    pub fn snapshot(&self) -> Vec<RouteInfo> {
        let guard = self.0.read().unwrap();
        let mut routes = guard
            .iter()
            .map(|(name, entry)| RouteInfo {
                name: name.clone(),
                upstream: format!("http://{}/mcp", entry.peer),
                last_seen_secs_ago: entry.last_seen.elapsed().as_secs(),
            })
            .collect::<Vec<_>>();
        routes.sort_by(|a, b| a.name.cmp(&b.name));
        routes
    }

    /// Drop routes whose last heartbeat is older than [`REGISTRY_TTL`].
    fn sweep(&self) -> usize {
        let mut guard = self.0.write().unwrap();
        let before = guard.len();
        guard.retain(|_, entry| entry.last_seen.elapsed() < REGISTRY_TTL);
        before - guard.len()
    }

    /// Run [`Self::sweep`] forever in the background.
    pub fn spawn_sweeper(&self) {
        let registry = self.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(SWEEP_INTERVAL).await;
                let dropped = registry.sweep();
                if dropped > 0 {
                    info!(dropped, "expired stale registrations");
                }
            }
        });
    }
}

impl Registry {
    /// Remove `name` only if it still points at `owner`.
    ///
    /// A `connect` that is stopping must not remove the route a newer `connect`
    /// (restarted on a new port, or another machine) has taken over.
    pub fn remove_if_owned_by(&self, name: &str, owner: SocketAddr) -> Removal {
        let mut guard = self.0.write().unwrap();
        match guard.get(name) {
            Some(entry) if entry.peer == owner => {
                guard.remove(name);
                Removal::Removed
            }
            Some(entry) => Removal::OwnedBy(entry.peer),
            None => Removal::Absent,
        }
    }
}

#[derive(Debug, Serialize)]
pub struct RouteInfo {
    pub name: String,
    pub upstream: String,
    pub last_seen_secs_ago: u64,
}

#[derive(Debug, Deserialize)]
struct RegisterRequest {
    name: String,
    port: u16,
}

/// Where the gateway learns a registering `connect` node's tailnet address.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum PeerSource {
    /// The TCP peer of the registration request. Right when `connect` talks to
    /// the gateway directly (embedded node, `--local`).
    #[default]
    Socket,
    /// The `X-Forwarded-For` header set by a trusted reverse proxy in front of
    /// the gateway, i.e. `tailscale serve`. Every request then arrives from
    /// loopback, so the socket peer says nothing about the caller.
    ///
    /// Only sound when the gateway listens on loopback: `tailscale serve`
    /// overwrites (rather than appends to) the header, so a value it forwarded
    /// cannot have been spoofed by the tailnet client, but anyone able to reach
    /// the listener directly could set it.
    ForwardedFor,
}

#[derive(Clone)]
struct AppState<D> {
    registry: Registry,
    dialer: D,
    peer_source: PeerSource,
}

/// Connection metadata for a request arriving at the gateway.
///
/// `axum`'s built-in `ConnectInfo<SocketAddr>` only knows about tokio's
/// `TcpListener`; the tailnet listener is a different type, so the peer address
/// has to be pulled out explicitly.
#[derive(Clone, Copy, Debug)]
pub struct PeerAddr(pub SocketAddr);

impl Connected<SocketAddr> for PeerAddr {
    fn connect_info(addr: SocketAddr) -> Self {
        Self(addr)
    }
}

impl Connected<axum::serve::IncomingStream<'_, tokio::net::TcpListener>> for PeerAddr {
    fn connect_info(stream: axum::serve::IncomingStream<'_, tokio::net::TcpListener>) -> Self {
        Self(*stream.remote_addr())
    }
}

impl Connected<axum::serve::IncomingStream<'_, tailscale::axum::Listener>> for PeerAddr {
    fn connect_info(stream: axum::serve::IncomingStream<'_, tailscale::axum::Listener>) -> Self {
        Self(*stream.remote_addr())
    }
}

/// Build the gateway routes: `/{name}` proxies, `/api/...` administers.
///
/// Registrations take the caller's address from the socket; see
/// [`router_with_peer_source`] for a gateway behind a reverse proxy.
pub fn router<D: Dialer>(dialer: D, registry: Registry) -> Router {
    router_with_peer_source(dialer, registry, PeerSource::Socket)
}

/// [`router`], choosing where registering nodes' addresses come from.
pub fn router_with_peer_source<D: Dialer>(
    dialer: D,
    registry: Registry,
    peer_source: PeerSource,
) -> Router {
    Router::new()
        .route("/api/register", put(register::<D>))
        .route("/api/register/{name}", delete(unregister::<D>))
        .route("/api/routes", get(routes::<D>))
        .fallback(proxy::<D>)
        .with_state(AppState {
            registry,
            dialer,
            peer_source,
        })
}

/// Work out the registering node's IP address.
///
/// With [`PeerSource::ForwardedFor`] the last `X-Forwarded-For` entry wins: it
/// is the one added by the proxy nearest to us, which is the only one we trust.
pub fn resolve_peer_ip(
    source: PeerSource,
    socket_peer: SocketAddr,
    headers: &HeaderMap,
) -> Result<IpAddr, String> {
    match source {
        PeerSource::Socket => Ok(socket_peer.ip()),
        PeerSource::ForwardedFor => {
            let value = headers
                .get_all("x-forwarded-for")
                .iter()
                .next_back()
                .ok_or_else(|| {
                    "missing X-Forwarded-For; register through `tailscale serve`".to_owned()
                })?
                .to_str()
                .map_err(|_| "X-Forwarded-For is not valid text".to_owned())?;
            let last = value.rsplit(',').next().unwrap_or_default().trim();
            last.parse::<IpAddr>()
                .map_err(|_| format!("X-Forwarded-For {last:?} is not an IP address"))
        }
    }
}

async fn register<D: Dialer>(
    State(state): State<AppState<D>>,
    ConnectInfo(PeerAddr(peer)): ConnectInfo<PeerAddr>,
    headers: HeaderMap,
    Json(request): Json<RegisterRequest>,
) -> Result<Json<RouteInfo>, (StatusCode, String)> {
    let name = request.name.trim().to_owned();
    if !is_valid_name(&name) {
        return Err((
            StatusCode::BAD_REQUEST,
            format!("invalid name {name:?}: use letters, digits, '-' and '_'"),
        ));
    }
    if request.port == 0 {
        return Err((StatusCode::BAD_REQUEST, "port must not be zero".to_owned()));
    }

    // The connecting node's own address (from the socket, or from the proxy in
    // front of us); only the port is local to that node.
    let ip = resolve_peer_ip(state.peer_source, peer, &headers)
        .map_err(|message| (StatusCode::BAD_REQUEST, message))?;
    let upstream = SocketAddr::new(ip, request.port);
    match state.registry.upsert(&name, upstream) {
        // The same node checking in every 10s is the normal case; logging it
        // at info would drown out real changes.
        Some(previous) if previous == upstream => debug!(%name, %upstream, "heartbeat"),
        Some(previous) if previous.ip() == upstream.ip() => {
            info!(%name, %upstream, %previous, "re-registered on a new port")
        }
        Some(previous) => warn!(
            %name,
            %upstream,
            %previous,
            "route taken over by another node"
        ),
        None => info!(%name, %upstream, "registered"),
    }

    Ok(Json(RouteInfo {
        name,
        upstream: format!("http://{upstream}/mcp"),
        last_seen_secs_ago: 0,
    }))
}

#[derive(Debug, Deserialize)]
struct UnregisterQuery {
    port: Option<u16>,
}

async fn unregister<D: Dialer>(
    State(state): State<AppState<D>>,
    ConnectInfo(PeerAddr(peer)): ConnectInfo<PeerAddr>,
    headers: HeaderMap,
    Path(name): Path<String>,
    Query(query): Query<UnregisterQuery>,
) -> Result<StatusCode, (StatusCode, String)> {
    let removal = match query.port {
        // Only remove the route this caller owns: a route may have been
        // replaced since the caller registered, and the replacement must
        // survive.
        Some(port) => {
            let ip = resolve_peer_ip(state.peer_source, peer, &headers)
                .map_err(|message| (StatusCode::BAD_REQUEST, message))?;
            state
                .registry
                .remove_if_owned_by(&name, SocketAddr::new(ip, port))
        }
        // No port: the caller isn't identifying itself (an older `connect`), so
        // fall back to removing whatever is registered.
        None if state.registry.remove(&name) => Removal::Removed,
        None => Removal::Absent,
    };
    match removal {
        Removal::Removed => info!(%name, "unregistered"),
        Removal::Absent => debug!(%name, "unregister: no such route"),
        Removal::OwnedBy(owner) => warn!(
            %name,
            %owner,
            "ignored unregister: route now belongs to another node"
        ),
    }
    Ok(StatusCode::NO_CONTENT)
}

async fn routes<D: Dialer>(State(state): State<AppState<D>>) -> Json<Vec<RouteInfo>> {
    Json(state.registry.snapshot())
}

/// Reverse-proxy `/{name}[/...]` to the registered upstream's `/mcp`.
///
/// Bodies pass through as a stream so SSE responses are not buffered, and all
/// headers (notably `Mcp-Session-Id`) cross the proxy untouched.
async fn proxy<D: Dialer>(
    State(state): State<AppState<D>>,
    request: Request<Body>,
) -> Response<Body> {
    let Some((name, rest)) = split_path(request.uri()) else {
        return not_found("expected /<name>");
    };
    if name == API_PREFIX {
        return not_found("unknown api route");
    }

    let Some(upstream) = state.registry.touch(&name) else {
        return not_found(&format!("no server registered as {name:?}"));
    };

    let uri = match rest.is_empty() {
        true => "/mcp".to_owned(),
        false => format!("/mcp/{rest}"),
    };

    match forward(&state.dialer, upstream, request, uri).await {
        Ok(response) => response,
        Err(err) => {
            warn!(%name, %upstream, %err, "upstream request failed");
            (
                StatusCode::BAD_GATEWAY,
                format!("upstream {name} failed: {err:#}"),
            )
                .into_response()
        }
    }
}

async fn forward<D: Dialer>(
    dialer: &D,
    upstream: SocketAddr,
    request: Request<Body>,
    uri: String,
) -> Result<Response<Body>> {
    let stream = dialer
        .dial(upstream)
        .await
        .with_context(|| format!("connecting to {upstream}"))?;
    forward_over(stream, request, &uri, None).await
}

/// Send `request` to `uri` (a path and query) over an already-dialed
/// connection, streaming both bodies.
///
/// `host`, when given, replaces the inbound `Host` header: upstream servers
/// that guard against DNS rebinding only accept their own name.
pub async fn forward_over<S>(
    stream: S,
    request: Request<Body>,
    uri: &str,
    host: Option<HeaderValue>,
) -> Result<Response<Body>>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .context("starting http/1 client")?;
    tokio::spawn(async move {
        if let Err(err) = connection.await {
            warn!(%err, "upstream connection error");
        }
    });

    let (mut parts, body) = request.into_parts();
    parts.uri = uri
        .parse::<Uri>()
        .with_context(|| format!("building upstream uri {uri}"))?;
    parts.version = axum::http::Version::HTTP_11;
    // The inbound connection may have been keep-alive with different framing;
    // let hyper recompute the message framing for the upstream request.
    parts.headers.remove(axum::http::header::CONNECTION);
    parts.headers.remove("transfer-encoding");
    if let Some(host) = host {
        parts.headers.insert(axum::http::header::HOST, host);
    }

    let response = sender
        .send_request(Request::from_parts(parts, body))
        .await?;
    let (parts, body) = response.into_parts();
    let body = Body::new(body.map_err(std::io::Error::other).boxed());
    Ok(Response::from_parts(parts, body))
}

/// Split `/<name>/<rest>` into its first segment and the remainder.
fn split_path(uri: &Uri) -> Option<(String, String)> {
    let path = uri.path().trim_start_matches('/');
    if path.is_empty() {
        return None;
    }
    let mut segments = path.splitn(2, '/');
    let name = segments.next()?.to_owned();
    let rest = segments.next().unwrap_or_default();
    let rest = match uri.query() {
        Some(query) => format!("{rest}?{query}"),
        None => rest.to_owned(),
    };
    Some((name, rest))
}

pub fn is_valid_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 64
        && name != API_PREFIX
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
}

fn not_found(message: &str) -> Response<Body> {
    (StatusCode::NOT_FOUND, message.to_owned()).into_response()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn headers(values: &[&str]) -> HeaderMap {
        let mut map = HeaderMap::new();
        for value in values {
            map.append("x-forwarded-for", value.parse().unwrap());
        }
        map
    }

    const LOOPBACK: &str = "127.0.0.1:50000";

    #[test]
    fn socket_source_ignores_forwarded_for() {
        let ip = resolve_peer_ip(
            PeerSource::Socket,
            LOOPBACK.parse().unwrap(),
            &headers(&["100.64.0.9"]),
        );
        assert_eq!(ip, Ok("127.0.0.1".parse().unwrap()));
    }

    #[test]
    fn forwarded_for_uses_the_nearest_proxy_entry() {
        let peer = LOOPBACK.parse().unwrap();
        let resolve =
            |values: &[&str]| resolve_peer_ip(PeerSource::ForwardedFor, peer, &headers(values));

        assert_eq!(resolve(&["100.64.0.9"]), Ok("100.64.0.9".parse().unwrap()));
        assert_eq!(
            resolve(&["1.2.3.4, 100.64.0.9"]),
            Ok("100.64.0.9".parse().unwrap())
        );
        assert_eq!(
            resolve(&["1.2.3.4", "fd7a:115c:a1e0::1"]),
            Ok("fd7a:115c:a1e0::1".parse().unwrap())
        );
        assert!(resolve(&[]).is_err());
        assert!(resolve(&["not-an-ip"]).is_err());
    }
}
