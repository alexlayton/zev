//! `connect --url`: publish an existing Streamable HTTP MCP server.
//!
//! The server usually listens on loopback (that's why it can't just be pointed
//! at directly), so `connect` serves `/mcp` on its tailnet address and streams
//! every request through to the target URL, exactly like the gateway streams
//! to `connect`. No MCP parsing happens here: sessions, SSE and
//! server-initiated messages all pass through untouched.

use std::fmt;
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use axum::Router;
use axum::body::Body;
use axum::extract::State;
use axum::http::{HeaderValue, Request, Response, StatusCode, Uri};
use axum::response::IntoResponse;
use tracing::warn;

use crate::proxy::forward_over;

/// Path `connect` serves on; the gateway always proxies `/{name}` here.
pub const MCP_PATH: &str = "/mcp";

/// A plain-HTTP MCP endpoint to forward to, e.g. `http://127.0.0.1:3000/mcp`.
#[derive(Debug, Clone)]
pub struct Target {
    url: String,
    /// `host:port` to dial.
    addr: String,
    /// `Host` header to send: the target's own authority.
    host: HeaderValue,
    /// Base path, without a trailing slash (empty for `/`).
    path: String,
    query: Option<String>,
}

impl Target {
    pub fn parse(url: &str) -> Result<Self> {
        let uri: Uri = url
            .parse()
            .with_context(|| format!("invalid --url {url:?}"))?;
        match uri.scheme_str() {
            Some("http") => {}
            Some("https") => bail!(
                "--url {url:?}: only plain http:// targets are supported (the server is \
                 expected to be local; the gateway provides HTTPS)"
            ),
            _ => bail!("--url {url:?} must be an absolute http:// URL"),
        }
        let authority = uri
            .authority()
            .with_context(|| format!("--url {url:?} has no host"))?;
        if authority.as_str().contains('@') {
            bail!("--url {url:?}: credentials in the URL are not supported");
        }
        let addr = match authority.port_u16() {
            Some(_) => authority.as_str().to_owned(),
            None => format!("{}:80", authority.host()),
        };
        let path = uri.path().trim_end_matches('/').to_owned();
        Ok(Self {
            url: url.to_owned(),
            addr,
            host: HeaderValue::from_str(authority.as_str())?,
            path,
            query: uri.query().map(str::to_owned),
        })
    }

    /// The `host:port` this target is dialled at.
    pub fn addr(&self) -> &str {
        &self.addr
    }

    /// Map an inbound `/mcp[/rest][?query]` to the target's path and query.
    /// Returns `None` for paths outside `/mcp`.
    pub fn upstream_uri(&self, inbound: &Uri) -> Option<String> {
        let rest = inbound.path().strip_prefix(MCP_PATH)?;
        if !(rest.is_empty() || rest.starts_with('/')) {
            return None;
        }
        let mut uri = format!("{}{rest}", self.path);
        if uri.is_empty() {
            uri.push('/');
        }
        let query = [self.query.as_deref(), inbound.query()]
            .into_iter()
            .flatten()
            .filter(|q| !q.is_empty())
            .collect::<Vec<_>>()
            .join("&");
        if !query.is_empty() {
            uri.push('?');
            uri.push_str(&query);
        }
        Some(uri)
    }
}

impl fmt::Display for Target {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.url)
    }
}

/// Serve `/mcp` (and below), streaming every request to `target`.
pub fn router(target: Target) -> Router {
    Router::new().fallback(forward).with_state(Arc::new(target))
}

async fn forward(State(target): State<Arc<Target>>, request: Request<Body>) -> Response<Body> {
    let Some(uri) = target.upstream_uri(request.uri()) else {
        return (StatusCode::NOT_FOUND, format!("expected {MCP_PATH}")).into_response();
    };
    let result = async {
        let stream = tokio::net::TcpStream::connect(target.addr())
            .await
            .with_context(|| format!("connecting to {}", target.addr()))?;
        forward_over(stream, request, &uri, Some(target.host.clone())).await
    }
    .await;
    match result {
        Ok(response) => response,
        Err(err) => {
            warn!(target = %target, %err, "upstream request failed");
            (
                StatusCode::BAD_GATEWAY,
                format!("upstream {target} failed: {err:#}"),
            )
                .into_response()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn map(target: &str, inbound: &str) -> Option<String> {
        Target::parse(target)
            .unwrap()
            .upstream_uri(&inbound.parse().unwrap())
    }

    #[test]
    fn maps_paths_and_queries() {
        assert_eq!(map("http://localhost:3000/mcp", "/mcp").unwrap(), "/mcp");
        assert_eq!(
            map("http://localhost:3000/mcp/", "/mcp/x?a=1").unwrap(),
            "/mcp/x?a=1"
        );
        assert_eq!(map("http://localhost:3000", "/mcp").unwrap(), "/");
        assert_eq!(map("http://localhost:3000/", "/mcp/sse").unwrap(), "/sse");
        assert_eq!(
            map("http://localhost:3000/api?token=t", "/mcp?a=1").unwrap(),
            "/api?token=t&a=1"
        );
        assert_eq!(map("http://localhost:3000/mcp", "/other"), None);
        assert_eq!(map("http://localhost:3000/mcp", "/mcpx"), None);
    }

    #[test]
    fn parses_addresses() {
        let target = Target::parse("http://localhost/mcp").unwrap();
        assert_eq!(target.addr(), "localhost:80");
        assert_eq!(target.host, "localhost");
        let target = Target::parse("http://[::1]:8080/mcp").unwrap();
        assert_eq!(target.addr(), "[::1]:8080");
        assert_eq!(target.host, "[::1]:8080");
    }

    #[test]
    fn rejects_unsupported_urls() {
        assert!(Target::parse("https://localhost/mcp").is_err());
        assert!(Target::parse("localhost:3000/mcp").is_err());
        assert!(Target::parse("http://user:pw@localhost/mcp").is_err());
    }
}
