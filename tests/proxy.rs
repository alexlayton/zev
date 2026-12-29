//! End-to-end tests for the gateway core: registration, routing, proxying.

use std::net::SocketAddr;

use axum::Router;
use axum::extract::Request;
use axum::http::{StatusCode, header};
use axum::response::IntoResponse;
use axum::routing::post;
use http_body_util::BodyExt;
use serde_json::{Value, json};
use zev::passthrough::{self, Target};
use zev::proxy::{self, Dialer, PeerAddr, PeerSource, Registry};

#[derive(Clone)]
struct TcpDialer;

impl Dialer for TcpDialer {
    type Stream = tokio::net::TcpStream;

    async fn dial(&self, addr: SocketAddr) -> anyhow::Result<Self::Stream> {
        Ok(tokio::net::TcpStream::connect(addr).await?)
    }
}

/// Stand-in for a `connect` node: records the path it saw and echoes the body.
async fn upstream(request: Request) -> impl IntoResponse {
    let path = request.uri().path().to_owned();
    let query = request.uri().query().map(str::to_owned);
    let session = request
        .headers()
        .get("mcp-session-id")
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    let host = request
        .headers()
        .get(header::HOST)
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    let body = request.into_body().collect().await.unwrap().to_bytes();
    let body: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);

    let response = json!({
        "path": path,
        "host": host,
        "query": query,
        "session": session,
        "body": body,
    });
    (
        [(header::CONTENT_TYPE, "application/json")],
        response.to_string(),
    )
}

async fn spawn_upstream() -> SocketAddr {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = Router::new().fallback(post(upstream));
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    addr
}

async fn spawn_gateway() -> SocketAddr {
    spawn_gateway_with(PeerSource::Socket).await
}

async fn spawn_gateway_with(peer_source: PeerSource) -> SocketAddr {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = proxy::router_with_peer_source(TcpDialer, Registry::new(), peer_source);
    tokio::spawn(async move {
        axum::serve(
            listener,
            app.into_make_service_with_connect_info::<PeerAddr>(),
        )
        .await
        .unwrap()
    });
    addr
}

async fn register(gateway: SocketAddr, name: &str, port: u16) -> StatusCode {
    let response = reqwest::Client::new()
        .put(format!("http://{gateway}/api/register"))
        .json(&json!({ "name": name, "port": port }))
        .send()
        .await
        .unwrap();
    response.status()
}

async fn post_through(gateway: SocketAddr, path: &str) -> (StatusCode, Value) {
    let response = reqwest::Client::new()
        .post(format!("http://{gateway}{path}"))
        .header("mcp-session-id", "abc123")
        .header(header::CONTENT_TYPE, "application/json")
        .body(json!({ "hello": "world" }).to_string())
        .send()
        .await
        .unwrap();
    let status = response.status();
    (status, response.json().await.unwrap_or(Value::Null))
}

#[tokio::test]
async fn proxies_to_the_registered_upstream() {
    let upstream = spawn_upstream().await;
    let gateway = spawn_gateway().await;

    let status = register(gateway, "fake", upstream.port()).await;
    assert_eq!(status, StatusCode::OK);

    let (status, body) = post_through(gateway, "/fake").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["path"], json!("/mcp"));
    assert_eq!(body["session"], json!("abc123"));
    assert_eq!(body["body"], json!({ "hello": "world" }));
}

#[tokio::test]
async fn preserves_subpath_and_query() {
    let upstream = spawn_upstream().await;
    let gateway = spawn_gateway().await;
    register(gateway, "fake", upstream.port()).await;

    let (status, body) = post_through(gateway, "/fake/extra?a=1").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["path"], json!("/mcp/extra"));
    assert_eq!(body["query"], json!("a=1"));
}

/// `/fake?q=1` must reach the upstream as `/mcp?q=1`: stdio `connect` only
/// routes exact `/mcp`, so a stray `/mcp/` would 404.
#[tokio::test]
async fn query_without_subpath_keeps_the_bare_mcp_path() {
    let upstream = spawn_upstream().await;
    let gateway = spawn_gateway().await;
    register(gateway, "fake", upstream.port()).await;

    let (status, body) = post_through(gateway, "/fake?q=1").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["path"], json!("/mcp"));
    assert_eq!(body["query"], json!("q=1"));
}

#[tokio::test]
async fn unknown_name_is_not_found() {
    let gateway = spawn_gateway().await;
    let (status, _) = post_through(gateway, "/nope").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn unregister_removes_the_route() {
    let upstream = spawn_upstream().await;
    let gateway = spawn_gateway().await;
    register(gateway, "fake", upstream.port()).await;

    let response = reqwest::Client::new()
        .delete(format!(
            "http://{gateway}/api/register/fake?port={}",
            upstream.port()
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NO_CONTENT);

    let (status, _) = post_through(gateway, "/fake").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

/// A `connect` that is shutting down must not remove the route of a newer
/// `connect` that has taken over the name since it registered.
#[tokio::test]
async fn unregister_keeps_a_newer_connects_route() {
    let old = spawn_upstream().await;
    let new = spawn_upstream().await;
    let gateway = spawn_gateway().await;
    register(gateway, "fake", old.port()).await;
    register(gateway, "fake", new.port()).await;

    let response = reqwest::Client::new()
        .delete(format!(
            "http://{gateway}/api/register/fake?port={}",
            old.port()
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NO_CONTENT);

    let (status, _) = post_through(gateway, "/fake").await;
    assert_eq!(status, StatusCode::OK);
}

/// An older `connect` sends no port, so it still removes whatever is registered.
#[tokio::test]
async fn unregister_without_a_port_removes_the_route() {
    let upstream = spawn_upstream().await;
    let gateway = spawn_gateway().await;
    register(gateway, "fake", upstream.port()).await;

    let response = reqwest::Client::new()
        .delete(format!("http://{gateway}/api/register/fake"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NO_CONTENT);

    let (status, _) = post_through(gateway, "/fake").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

/// Behind `tailscale serve` the caller is identified by `X-Forwarded-For`, so a
/// route owned by another machine survives a `DELETE` from this one.
#[tokio::test]
async fn unregister_from_another_machine_keeps_the_route() {
    let upstream = spawn_upstream().await;
    let gateway = spawn_gateway_with(PeerSource::ForwardedFor).await;
    let client = reqwest::Client::new();

    let response = client
        .put(format!("http://{gateway}/api/register"))
        .header("x-forwarded-for", "100.64.0.9")
        .json(&json!({ "name": "fake", "port": upstream.port() }))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);

    let response = client
        .delete(format!(
            "http://{gateway}/api/register/fake?port={}",
            upstream.port()
        ))
        .header("x-forwarded-for", "100.64.0.10")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NO_CONTENT);

    let routes: Value = client
        .get(format!("http://{gateway}/api/routes"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(routes.as_array().unwrap().len(), 1);
}

#[tokio::test]
async fn re_registering_replaces_the_route() {
    let first = spawn_upstream().await;
    let second = spawn_upstream().await;
    let gateway = spawn_gateway().await;

    register(gateway, "fake", first.port()).await;
    let status = register(gateway, "fake", second.port()).await;
    assert_eq!(status, StatusCode::OK);

    let routes: Value = reqwest::Client::new()
        .get(format!("http://{gateway}/api/routes"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let routes = routes.as_array().unwrap();
    assert_eq!(routes.len(), 1);
    assert_eq!(routes[0]["name"], json!("fake"));
    assert_eq!(
        routes[0]["upstream"],
        json!(format!("http://{}/mcp", second))
    );
}

#[tokio::test]
async fn rejects_bad_names_and_ports() {
    let upstream = spawn_upstream().await;
    let gateway = spawn_gateway().await;

    assert_eq!(
        register(gateway, "api", upstream.port()).await,
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        register(gateway, "has space", upstream.port()).await,
        StatusCode::BAD_REQUEST
    );
    assert_eq!(register(gateway, "ok", 0).await, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn unreachable_upstream_is_a_bad_gateway() {
    let gateway = spawn_gateway().await;
    // Port 1 on loopback: reliably nothing listening.
    register(gateway, "dead", 1).await;
    let (status, _) = post_through(gateway, "/dead").await;
    assert_eq!(status, StatusCode::BAD_GATEWAY);
}

/// Behind `tailscale serve` every request comes from loopback, so the upstream
/// address has to come from `X-Forwarded-For` instead.
#[tokio::test]
async fn forwarded_for_gateway_registers_the_forwarded_address() {
    let upstream = spawn_upstream().await;
    let gateway = spawn_gateway_with(PeerSource::ForwardedFor).await;

    let register_from = |forwarded: Option<&str>| {
        let mut request = reqwest::Client::new()
            .put(format!("http://{gateway}/api/register"))
            .json(&json!({ "name": "fake", "port": upstream.port() }));
        if let Some(forwarded) = forwarded {
            request = request.header("x-forwarded-for", forwarded);
        }
        request.send()
    };

    let missing = register_from(None).await.unwrap();
    assert_eq!(missing.status(), StatusCode::BAD_REQUEST);

    let response = register_from(Some("127.0.0.1")).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let (status, body) = post_through(gateway, "/fake").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["path"], json!("/mcp"));

    let response = register_from(Some("100.64.0.9")).await.unwrap();
    let route: Value = response.json().await.unwrap();
    assert_eq!(
        route["upstream"],
        json!(format!("http://100.64.0.9:{}/mcp", upstream.port()))
    );
}

/// `connect --url`: gateway -> passthrough -> an HTTP MCP server on loopback,
/// with the target's own path, query and `Host`.
#[tokio::test]
async fn passthrough_reaches_an_http_server() {
    let upstream = spawn_upstream().await;
    let target = Target::parse(&format!("http://{upstream}/custom?token=t")).unwrap();

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let connect = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, passthrough::router(target))
            .await
            .unwrap()
    });

    let gateway = spawn_gateway().await;
    register(gateway, "http", connect.port()).await;

    let (status, body) = post_through(gateway, "/http/extra?a=1").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["path"], json!("/custom/extra"));
    assert_eq!(body["query"], json!("token=t&a=1"));
    assert_eq!(body["host"], json!(upstream.to_string()));
    assert_eq!(body["session"], json!("abc123"));
    assert_eq!(body["body"], json!({ "hello": "world" }));
}

#[tokio::test]
async fn passthrough_to_a_dead_server_is_a_bad_gateway() {
    let target = Target::parse("http://127.0.0.1:1/mcp").unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let connect = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, passthrough::router(target))
            .await
            .unwrap()
    });
    let gateway = spawn_gateway().await;
    register(gateway, "dead", connect.port()).await;
    let (status, _) = post_through(gateway, "/dead").await;
    assert_eq!(status, StatusCode::BAD_GATEWAY);
}

#[test]
fn name_rules() {
    assert!(proxy::is_valid_name("roblox"));
    assert!(proxy::is_valid_name("unreal-5"));
    assert!(proxy::is_valid_name("a_b"));
    assert!(!proxy::is_valid_name(""));
    assert!(!proxy::is_valid_name("api"));
    assert!(!proxy::is_valid_name("a/b"));
    assert!(!proxy::is_valid_name("has space"));
    assert!(!proxy::is_valid_name(&"x".repeat(65)));
}
