#![cfg(feature = "acp-http")]
#![recursion_limit = "256"]
use std::sync::Arc;

use axum::body::Body;
use axum::http::{HeaderValue, Method, Request, Response, StatusCode};
use axum::Router;
use goose::acp::server::AcpBuiltinSelection;
use goose::acp::server::{management_mcp::ManagementMcp, AcpHttpOptions};
use goose::acp::server_factory::{AcpServer, AcpServerFactoryConfig};
use goose::acp::transport::{create_acp_router, create_authenticated_acp_router, create_router};
use goose::agents::{GoosePlatform, StateMachineServices, StateMachineServicesConfig};
use goose::config::permission::PermissionManager;
use goose::session::SessionManager;
use serde_json::{json, Value};
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

const SECRET: &str = "test-secret-token";

fn management_router(dir: &tempfile::TempDir, options: AcpHttpOptions) -> Router {
    let config_dir = dir.path().join("goose");
    let server = Arc::new(AcpServer::new(AcpServerFactoryConfig {
        builtins: AcpBuiltinSelection::default(),
        config_dir: config_dir.clone(),
        goose_platform: GoosePlatform::GooseCli,
        additional_source_roots: vec![],
        session_cwd: None,
        enable_scheduler: false,
    }));
    let services = StateMachineServices::with_config(StateMachineServicesConfig::new(
        Arc::new(SessionManager::new(config_dir.clone())),
        Arc::new(PermissionManager::new(config_dir)),
        None,
        true,
        GoosePlatform::GooseCli,
    ));
    goose::acp::transport::create_authenticated_management_router(
        server,
        ManagementMcp::new(services),
        SECRET.into(),
        options,
        CancellationToken::new(),
    )
}

#[test]
fn management_host_configuration_rejects_invalid_supplied_values() {
    for value in [
        "null",
        "{}",
        "[1]",
        r#"[""]"#,
        r#"["  "]"#,
        r#"["user@localhost"]"#,
        r#"["https://localhost"]"#,
        r#"["host/path"]"#,
        r#"["host?"]"#,
        r#"["host#fragment"]"#,
        r#"["host:"]"#,
        r#"["host:abc"]"#,
        r#"["host:+80"]"#,
        r#"["host:65536"]"#,
        r#"["[::1]:"]"#,
        r#"["[::1]:65536"]"#,
    ] {
        assert!(
            AcpHttpOptions::from_mcp_allowed_hosts_json(value).is_err(),
            "{value}"
        );
    }
}

#[tokio::test]
async fn management_auth_origin_cors_and_native_host_matching() {
    let dir = tempfile::tempdir().unwrap();
    let router = management_router(
        &dir,
        AcpHttpOptions::from_mcp_allowed_hosts_json(
            r#"[" management.example:4567 ", "[2001:db8::1]:8080", "host-only.example"]"#,
        )
        .unwrap(),
    );
    for method in [Method::GET, Method::POST, Method::DELETE] {
        assert_eq!(
            send(&router, method.clone(), "/mcp", &[("Host", "localhost")]).await,
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            send(
                &router,
                method,
                "/mcp",
                &[("Host", "localhost"), ("X-Secret-Key", "wrong")]
            )
            .await,
            StatusCode::UNAUTHORIZED
        );
    }
    for host in [
        "localhost:1234",
        "127.0.0.1:45",
        "[::1]:8768",
        "MANAGEMENT.EXAMPLE:4567",
        "[2001:db8::1]:8080",
        "host-only.example:1",
        "host-only.example:65535",
    ] {
        let status = send(
            &router,
            Method::GET,
            "/mcp",
            &[("Host", host), ("X-Secret-Key", SECRET)],
        )
        .await;
        assert_ne!(status, StatusCode::FORBIDDEN, "{host}");
        assert_ne!(status, StatusCode::UNAUTHORIZED, "{host}");
    }
    for host in [
        "management.example:4568",
        "management.example",
        "[2001:db8::1]:8081",
        "other.example",
    ] {
        assert_eq!(
            send(
                &router,
                Method::GET,
                "/mcp",
                &[("Host", host), ("X-Secret-Key", SECRET)]
            )
            .await,
            StatusCode::FORBIDDEN,
            "{host}"
        );
    }
    for method in [Method::POST, Method::OPTIONS] {
        assert_eq!(
            send(
                &router,
                method,
                "/mcp",
                &[
                    ("Host", "localhost"),
                    ("X-Secret-Key", SECRET),
                    ("Origin", "https://other.example")
                ]
            )
            .await,
            StatusCode::FORBIDDEN
        );
    }
    for origin in [
        "http://localhost:1234",
        "https://127.0.0.1:5678",
        "http://[::1]",
        "null",
        "file://",
    ] {
        let response = send_response(&router, Method::OPTIONS, "/mcp", &[
            ("Origin", origin), ("Access-Control-Request-Method", "POST"),
            ("Access-Control-Request-Headers", "content-type,x-secret-key,mcp-session-id,mcp-protocol-version,mcp-method,mcp-name,mcp-param-sessionid"),
        ]).await;
        assert!(response.status().is_success());
        assert_eq!(response.headers()["access-control-allow-origin"], origin);
        assert_eq!(response.headers()["access-control-allow-headers"], "*");
    }
    let response = send_response(
        &router,
        Method::GET,
        "/mcp",
        &[
            ("Host", "localhost"),
            ("X-Secret-Key", SECRET),
            ("Origin", "http://localhost:1234"),
        ],
    )
    .await;
    let exposed = response.headers()["access-control-expose-headers"]
        .to_str()
        .unwrap();
    assert!(exposed.contains("mcp-session-id") && exposed.contains("mcp-protocol-version"));
    assert_ne!(
        send(
            &router,
            Method::GET,
            "/mcp?token=test-secret-token",
            &[("Host", "localhost")]
        )
        .await,
        StatusCode::UNAUTHORIZED
    );
    let defaults = management_router(
        &dir,
        AcpHttpOptions::from_mcp_allowed_hosts_json("[]").unwrap(),
    );
    assert_eq!(
        send(
            &defaults,
            Method::GET,
            "/mcp",
            &[("Host", "other.example"), ("X-Secret-Key", SECRET)]
        )
        .await,
        StatusCode::FORBIDDEN
    );
    assert_ne!(
        send(&defaults, Method::GET, "/acp", &[("X-Secret-Key", SECRET)]).await,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        send(
            &router,
            Method::GET,
            "/status",
            &[("Host", "localhost"), ("X-Secret-Key", SECRET)]
        )
        .await,
        StatusCode::NOT_FOUND
    );
}

#[tokio::test]
async fn management_edit_accepts_streamed_bodies_up_to_the_acp_limit() {
    async fn post(router: &Router, session: Option<&str>, payload: Value) -> Response<Body> {
        let bytes = axum::body::Bytes::from(serde_json::to_vec(&payload).unwrap());
        let stream = futures::stream::unfold(bytes, |mut remaining| async move {
            if remaining.is_empty() {
                None
            } else {
                let chunk = remaining.split_to(remaining.len().min(64 * 1024));
                Some((Ok::<_, std::io::Error>(chunk), remaining))
            }
        });
        let mut request = Request::builder()
            .method(Method::POST)
            .uri("/mcp")
            .header("Host", "localhost")
            .header("X-Secret-Key", SECRET)
            .header("Accept", "application/json, text/event-stream")
            .header("Content-Type", "application/json")
            .header("Mcp-Protocol-Version", "2025-03-26");
        if let Some(session) = session {
            request = request.header("Mcp-Session-Id", session);
        }
        let request = request.body(Body::from_stream(stream)).unwrap();
        assert!(!request.headers().contains_key("Content-Length"));
        router.clone().oneshot(request).await.unwrap()
    }

    async fn response_json(response: Response<Body>) -> Value {
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let text = std::str::from_utf8(&bytes).unwrap();
        text.lines()
            .filter_map(|line| line.strip_prefix("data:"))
            .find_map(|data| serde_json::from_str(data).ok())
            .unwrap()
    }

    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        let dir = tempfile::tempdir().unwrap();
        let router = management_router(&dir, AcpHttpOptions::default());
        let initialized = post(&router, None, json!({
            "jsonrpc":"2.0", "id":1, "method":"initialize", "params":{
                "protocolVersion":"2025-03-26", "capabilities":{},
                "clientInfo":{"name":"body-limit-test","version":"1"}
            }
        })).await;
        assert_eq!(initialized.status(), StatusCode::OK);
        let session = initialized.headers()["mcp-session-id"].to_str().unwrap().to_owned();
        assert_eq!(response_json(initialized).await["id"], 1);
        let initialized = post(&router, Some(&session), json!({
            "jsonrpc":"2.0", "method":"notifications/initialized"
        })).await;
        assert_eq!(initialized.status(), StatusCode::ACCEPTED);

        for megabytes in [4, 16] {
            let response = post(&router, Some(&session), json!({
                "jsonrpc":"2.0", "id":2, "method":"tools/call", "params":{
                    "name":"context_edit", "arguments":{
                        "sessionId":"unowned", "operations":[{"op":"insert", "message":{
                            "role":"user", "content":[{"type":"text","text":"x".repeat(megabytes * 1024 * 1024)}],
                            "userVisible":true, "agentVisible":true
                        }}]
                    }
                }
            })).await;
            if megabytes == 16 {
                assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
            } else {
                assert_eq!(response.status(), StatusCode::OK);
                let response = response_json(response).await;
                assert_eq!(response["result"]["isError"], true);
                assert_eq!(response["result"]["structuredContent"]["error"],
                    serde_json::to_value(agent_client_protocol::Error::invalid_request()
                        .data("session is not owned by the live runtime")).unwrap());
            }
        }
    }).await.unwrap();
}

#[tokio::test]
async fn combined_transport_router_requires_its_secret() {
    let dir = tempfile::tempdir().unwrap();
    let server = Arc::new(AcpServer::new(AcpServerFactoryConfig {
        builtins: AcpBuiltinSelection::default(),
        config_dir: dir.path().join("config"),
        goose_platform: GoosePlatform::GooseCli,
        additional_source_roots: Vec::new(),
        session_cwd: None,
        enable_scheduler: false,
    }));
    let router = create_authenticated_acp_router(server, SECRET.to_string());
    assert_eq!(
        send(&router, Method::GET, "/acp", &[]).await,
        StatusCode::UNAUTHORIZED
    );
    assert_ne!(
        send(&router, Method::GET, "/acp", &[("X-Secret-Key", SECRET)]).await,
        StatusCode::UNAUTHORIZED
    );
}

fn test_router(require_token: bool, dir: &tempfile::TempDir) -> Router {
    test_router_with_origins(require_token, dir, Vec::new())
}

fn test_acp_router(dir: &tempfile::TempDir) -> Router {
    let server = Arc::new(AcpServer::new(AcpServerFactoryConfig {
        builtins: AcpBuiltinSelection::default(),
        config_dir: dir.path().join("config"),
        goose_platform: GoosePlatform::GooseCli,
        additional_source_roots: Vec::new(),
        session_cwd: None,
        enable_scheduler: false,
    }));
    create_acp_router(server)
}

fn test_authenticated_acp_router(dir: &tempfile::TempDir) -> Router {
    let server = Arc::new(AcpServer::new(AcpServerFactoryConfig {
        builtins: AcpBuiltinSelection::default(),
        config_dir: dir.path().join("config"),
        goose_platform: GoosePlatform::GooseCli,
        additional_source_roots: Vec::new(),
        session_cwd: None,
        enable_scheduler: false,
    }));
    create_router(server, SECRET.to_string(), true, Vec::new())
}

fn test_router_with_origins(
    require_token: bool,
    dir: &tempfile::TempDir,
    additional_allowed_origins: Vec<HeaderValue>,
) -> Router {
    let server = Arc::new(AcpServer::new(AcpServerFactoryConfig {
        builtins: AcpBuiltinSelection::default(),
        config_dir: dir.path().join("config"),
        goose_platform: GoosePlatform::GooseCli,
        additional_source_roots: Vec::new(),
        session_cwd: None,
        enable_scheduler: false,
    }));
    create_router(
        server,
        SECRET.to_string(),
        require_token,
        additional_allowed_origins,
    )
}

async fn send(router: &Router, method: Method, uri: &str, headers: &[(&str, &str)]) -> StatusCode {
    send_response(router, method, uri, headers).await.status()
}

async fn send_response(
    router: &Router,
    method: Method,
    uri: &str,
    headers: &[(&str, &str)],
) -> Response<Body> {
    let mut builder = Request::builder().method(method).uri(uri);
    for (name, value) in headers {
        builder = builder.header(*name, *value);
    }
    let request = builder.body(Body::empty()).unwrap();
    router.clone().oneshot(request).await.unwrap()
}

#[tokio::test]
async fn acp_requests_without_token_are_unauthorized() {
    let dir = tempfile::tempdir().unwrap();
    let router = test_router(true, &dir);

    for method in [Method::GET, Method::POST, Method::DELETE] {
        let status = send(&router, method.clone(), "/acp", &[]).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "method: {method}");
    }
}

#[tokio::test]
async fn websocket_handshake_without_token_is_unauthorized() {
    let dir = tempfile::tempdir().unwrap();
    let router = test_router(true, &dir);

    let status = send(
        &router,
        Method::GET,
        "/acp",
        &[
            ("connection", "upgrade"),
            ("upgrade", "websocket"),
            ("sec-websocket-version", "13"),
            ("sec-websocket-key", "dGVzdGtleTEyMzQ1Njc4OQ=="),
        ],
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn websocket_handshake_rejects_arbitrary_web_origins() {
    let dir = tempfile::tempdir().unwrap();
    let router = test_router(false, &dir);

    let status = send(
        &router,
        Method::GET,
        "/acp",
        &[
            ("origin", "https://evil.example"),
            ("connection", "upgrade"),
            ("upgrade", "websocket"),
            ("sec-websocket-version", "13"),
            ("sec-websocket-key", "dGhlIHNhbXBsZSBub25jZQ=="),
        ],
    )
    .await;

    assert_eq!(status, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn acp_router_websocket_handshake_rejects_arbitrary_web_origins() {
    let dir = tempfile::tempdir().unwrap();
    let router = test_acp_router(&dir);

    let status = send(
        &router,
        Method::GET,
        "/acp",
        &[
            ("origin", "https://evil.example"),
            ("connection", "upgrade"),
            ("upgrade", "websocket"),
            ("sec-websocket-version", "13"),
            ("sec-websocket-key", "dGhlIHNhbXBsZSBub25jZQ=="),
        ],
    )
    .await;

    assert_eq!(status, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn acp_router_websocket_handshake_rejects_file_origins_by_default() {
    let dir = tempfile::tempdir().unwrap();
    let router = test_acp_router(&dir);

    for origin in ["null", "file://"] {
        let status = send(
            &router,
            Method::GET,
            "/acp",
            &[
                ("origin", origin),
                ("connection", "upgrade"),
                ("upgrade", "websocket"),
                ("sec-websocket-version", "13"),
                ("sec-websocket-key", "dGhlIHNhbXBsZSBub25jZQ=="),
            ],
        )
        .await;

        assert_eq!(status, StatusCode::FORBIDDEN);
    }
}

#[tokio::test]
async fn authenticated_acp_router_allows_packaged_desktop_null_websocket_origin() {
    let dir = tempfile::tempdir().unwrap();
    let router = test_authenticated_acp_router(&dir);

    let status = send(
        &router,
        Method::GET,
        &format!("/acp?token={SECRET}"),
        &[
            ("origin", "null"),
            ("connection", "upgrade"),
            ("upgrade", "websocket"),
            ("sec-websocket-version", "13"),
            ("sec-websocket-key", "dGhlIHNhbXBsZSBub25jZQ=="),
        ],
    )
    .await;

    assert_eq!(status, StatusCode::NOT_ACCEPTABLE);
}

#[tokio::test]
async fn authenticated_acp_router_allows_packaged_desktop_file_websocket_origin() {
    let dir = tempfile::tempdir().unwrap();
    let router = test_authenticated_acp_router(&dir);

    let status = send(
        &router,
        Method::GET,
        &format!("/acp?token={SECRET}"),
        &[
            ("origin", "file://"),
            ("connection", "upgrade"),
            ("upgrade", "websocket"),
            ("sec-websocket-version", "13"),
            ("sec-websocket-key", "dGhlIHNhbXBsZSBub25jZQ=="),
        ],
    )
    .await;

    assert_eq!(status, StatusCode::NOT_ACCEPTABLE);
}

#[tokio::test]
async fn authenticated_serve_router_allows_null_websocket_origin_by_default() {
    let dir = tempfile::tempdir().unwrap();
    let router = test_router(true, &dir);

    let status = send(
        &router,
        Method::GET,
        &format!("/acp?token={SECRET}"),
        &[
            ("origin", "null"),
            ("connection", "upgrade"),
            ("upgrade", "websocket"),
            ("sec-websocket-version", "13"),
            ("sec-websocket-key", "dGhlIHNhbXBsZSBub25jZQ=="),
        ],
    )
    .await;

    assert_eq!(status, StatusCode::NOT_ACCEPTABLE);
}

#[tokio::test]
async fn authenticated_serve_router_allows_file_websocket_origin_by_default() {
    let dir = tempfile::tempdir().unwrap();
    let router = test_router(true, &dir);

    let status = send(
        &router,
        Method::GET,
        &format!("/acp?token={SECRET}"),
        &[
            ("origin", "file://"),
            ("connection", "upgrade"),
            ("upgrade", "websocket"),
            ("sec-websocket-version", "13"),
            ("sec-websocket-key", "dGhlIHNhbXBsZSBub25jZQ=="),
        ],
    )
    .await;

    assert_eq!(status, StatusCode::NOT_ACCEPTABLE);
}

#[tokio::test]
async fn unauthenticated_serve_router_rejects_null_websocket_origin_by_default() {
    let dir = tempfile::tempdir().unwrap();
    let router = test_router(false, &dir);

    let status = send(
        &router,
        Method::GET,
        "/acp",
        &[
            ("origin", "null"),
            ("connection", "upgrade"),
            ("upgrade", "websocket"),
            ("sec-websocket-version", "13"),
            ("sec-websocket-key", "dGhlIHNhbXBsZSBub25jZQ=="),
        ],
    )
    .await;

    assert_eq!(status, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn unauthenticated_serve_router_rejects_file_websocket_origin_by_default() {
    let dir = tempfile::tempdir().unwrap();
    let router = test_router(false, &dir);

    let status = send(
        &router,
        Method::GET,
        "/acp",
        &[
            ("origin", "file://"),
            ("connection", "upgrade"),
            ("upgrade", "websocket"),
            ("sec-websocket-version", "13"),
            ("sec-websocket-key", "dGhlIHNhbXBsZSBub25jZQ=="),
        ],
    )
    .await;

    assert_eq!(status, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn websocket_handshake_allows_loopback_web_origins_by_default() {
    let dir = tempfile::tempdir().unwrap();
    let router = test_router(false, &dir);

    let status = send(
        &router,
        Method::GET,
        "/acp",
        &[
            ("origin", "http://localhost:5173"),
            ("connection", "upgrade"),
            ("upgrade", "websocket"),
            ("sec-websocket-version", "13"),
            ("sec-websocket-key", "dGhlIHNhbXBsZSBub25jZQ=="),
        ],
    )
    .await;

    assert_eq!(status, StatusCode::NOT_ACCEPTABLE);
}

#[tokio::test]
async fn websocket_handshake_allows_ipv6_loopback_web_origins_by_default() {
    let dir = tempfile::tempdir().unwrap();
    let router = test_router(false, &dir);

    let status = send(
        &router,
        Method::GET,
        "/acp",
        &[
            ("origin", "http://[::1]:5173"),
            ("connection", "upgrade"),
            ("upgrade", "websocket"),
            ("sec-websocket-version", "13"),
            ("sec-websocket-key", "dGhlIHNhbXBsZSBub25jZQ=="),
        ],
    )
    .await;

    assert_eq!(status, StatusCode::NOT_ACCEPTABLE);
}

#[tokio::test]
async fn websocket_handshake_explicit_origins_replace_loopback_defaults() {
    let dir = tempfile::tempdir().unwrap();
    let router = test_router_with_origins(
        false,
        &dir,
        vec![HeaderValue::from_static("app://localhost")],
    );

    let status = send(
        &router,
        Method::GET,
        "/acp",
        &[
            ("origin", "http://localhost:5173"),
            ("connection", "upgrade"),
            ("upgrade", "websocket"),
            ("sec-websocket-version", "13"),
            ("sec-websocket-key", "dGhlIHNhbXBsZSBub25jZQ=="),
        ],
    )
    .await;

    assert_eq!(status, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn websocket_handshake_allows_configured_origins() {
    let dir = tempfile::tempdir().unwrap();
    let router = test_router_with_origins(
        false,
        &dir,
        vec![HeaderValue::from_static("app://localhost")],
    );

    let status = send(
        &router,
        Method::GET,
        "/acp",
        &[
            ("origin", "app://localhost"),
            ("connection", "upgrade"),
            ("upgrade", "websocket"),
            ("sec-websocket-version", "13"),
            ("sec-websocket-key", "dGhlIHNhbXBsZSBub25jZQ=="),
        ],
    )
    .await;

    assert_eq!(status, StatusCode::NOT_ACCEPTABLE);
}

#[tokio::test]
async fn websocket_handshake_explicit_origins_replace_file_defaults() {
    let dir = tempfile::tempdir().unwrap();
    let router = test_router_with_origins(
        false,
        &dir,
        vec![HeaderValue::from_static("app://localhost")],
    );

    for origin in ["null", "file://"] {
        let status = send(
            &router,
            Method::GET,
            "/acp",
            &[
                ("origin", origin),
                ("connection", "upgrade"),
                ("upgrade", "websocket"),
                ("sec-websocket-version", "13"),
                ("sec-websocket-key", "dGhlIHNhbXBsZSBub25jZQ=="),
            ],
        )
        .await;

        assert_eq!(status, StatusCode::FORBIDDEN);
    }
}

#[tokio::test]
async fn header_token_is_accepted() {
    let dir = tempfile::tempdir().unwrap();
    let router = test_router(true, &dir);

    // 406 (missing Accept: text/event-stream) proves the request passed auth.
    let status = send(&router, Method::GET, "/acp", &[("X-Secret-Key", SECRET)]).await;
    assert_eq!(status, StatusCode::NOT_ACCEPTABLE);
}

#[tokio::test]
async fn query_token_is_accepted() {
    let dir = tempfile::tempdir().unwrap();
    let router = test_router(true, &dir);

    let uri = format!("/acp?token={SECRET}");
    let status = send(&router, Method::GET, &uri, &[]).await;
    assert_eq!(status, StatusCode::NOT_ACCEPTABLE);
}

#[tokio::test]
async fn wrong_token_is_unauthorized() {
    let dir = tempfile::tempdir().unwrap();
    let router = test_router(true, &dir);

    let status = send(&router, Method::GET, "/acp", &[("X-Secret-Key", "nope")]).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    let status = send(&router, Method::GET, "/acp?token=nope", &[]).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn health_endpoints_skip_token_check() {
    let dir = tempfile::tempdir().unwrap();
    let router = test_router(true, &dir);

    for path in ["/health", "/status"] {
        let status = send(&router, Method::GET, path, &[]).await;
        assert_eq!(status, StatusCode::OK, "path: {path}");
    }
}

#[tokio::test]
async fn acp_open_when_auth_disabled() {
    let dir = tempfile::tempdir().unwrap();
    let router = test_router(false, &dir);

    let status = send(&router, Method::GET, "/acp", &[]).await;
    assert_eq!(status, StatusCode::NOT_ACCEPTABLE);
}

#[tokio::test]
async fn acp_cors_rejects_arbitrary_web_origins() {
    let dir = tempfile::tempdir().unwrap();
    let router = test_router(false, &dir);

    let response = send_response(
        &router,
        Method::OPTIONS,
        "/acp",
        &[
            ("Origin", "https://evil.example"),
            ("Access-Control-Request-Method", "POST"),
            (
                "Access-Control-Request-Headers",
                "content-type,acp-connection-id",
            ),
        ],
    )
    .await;

    assert!(response
        .headers()
        .get("access-control-allow-origin")
        .is_none());
}

#[tokio::test]
async fn acp_cors_rejects_custom_app_origins_unless_configured() {
    let dir = tempfile::tempdir().unwrap();
    let router = test_router(false, &dir);

    let response = send_response(
        &router,
        Method::OPTIONS,
        "/acp",
        &[
            ("Origin", "app://localhost"),
            ("Access-Control-Request-Method", "POST"),
            (
                "Access-Control-Request-Headers",
                "content-type,acp-connection-id",
            ),
        ],
    )
    .await;

    assert!(response
        .headers()
        .get("access-control-allow-origin")
        .is_none());
}

#[tokio::test]
async fn acp_cors_allows_loopback_web_origins() {
    let dir = tempfile::tempdir().unwrap();
    let router = test_router(false, &dir);

    let response = send_response(
        &router,
        Method::OPTIONS,
        "/acp",
        &[
            ("Origin", "http://localhost:5173"),
            ("Access-Control-Request-Method", "POST"),
            (
                "Access-Control-Request-Headers",
                "content-type,acp-connection-id",
            ),
        ],
    )
    .await;

    assert_eq!(
        response
            .headers()
            .get("access-control-allow-origin")
            .and_then(|value| value.to_str().ok()),
        Some("http://localhost:5173")
    );
}

#[tokio::test]
async fn acp_cors_allows_ipv6_loopback_web_origins() {
    let dir = tempfile::tempdir().unwrap();
    let router = test_router(false, &dir);

    let response = send_response(
        &router,
        Method::OPTIONS,
        "/acp",
        &[
            ("Origin", "http://[::1]:5173"),
            ("Access-Control-Request-Method", "POST"),
            (
                "Access-Control-Request-Headers",
                "content-type,acp-connection-id",
            ),
        ],
    )
    .await;

    assert_eq!(
        response
            .headers()
            .get("access-control-allow-origin")
            .and_then(|value| value.to_str().ok()),
        Some("http://[::1]:5173")
    );
}

#[tokio::test]
async fn authenticated_acp_cors_preflight_skips_token_check() {
    let dir = tempfile::tempdir().unwrap();
    let router = test_authenticated_acp_router(&dir);

    let response = send_response(
        &router,
        Method::OPTIONS,
        "/acp",
        &[
            ("Origin", "http://localhost:5173"),
            ("Access-Control-Request-Method", "POST"),
            (
                "Access-Control-Request-Headers",
                "content-type,x-secret-key,acp-connection-id",
            ),
        ],
    )
    .await;

    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response
            .headers()
            .get("access-control-allow-origin")
            .and_then(|value| value.to_str().ok()),
        Some("http://localhost:5173")
    );
}

#[tokio::test]
async fn authenticated_acp_cors_allows_packaged_desktop_null_origin() {
    let dir = tempfile::tempdir().unwrap();
    let router = test_authenticated_acp_router(&dir);

    let response = send_response(
        &router,
        Method::OPTIONS,
        "/acp",
        &[
            ("Origin", "null"),
            ("Access-Control-Request-Method", "POST"),
            (
                "Access-Control-Request-Headers",
                "content-type,x-secret-key,acp-connection-id",
            ),
        ],
    )
    .await;

    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response
            .headers()
            .get("access-control-allow-origin")
            .and_then(|value| value.to_str().ok()),
        Some("null")
    );
}

#[tokio::test]
async fn authenticated_acp_cors_allows_packaged_desktop_file_origin() {
    let dir = tempfile::tempdir().unwrap();
    let router = test_authenticated_acp_router(&dir);

    let response = send_response(
        &router,
        Method::OPTIONS,
        "/acp",
        &[
            ("Origin", "file://"),
            ("Access-Control-Request-Method", "POST"),
            (
                "Access-Control-Request-Headers",
                "content-type,x-secret-key,acp-connection-id",
            ),
        ],
    )
    .await;

    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response
            .headers()
            .get("access-control-allow-origin")
            .and_then(|value| value.to_str().ok()),
        Some("file://")
    );
}

#[tokio::test]
async fn authenticated_serve_cors_allows_null_origin_by_default() {
    let dir = tempfile::tempdir().unwrap();
    let router = test_router(true, &dir);

    let response = send_response(
        &router,
        Method::OPTIONS,
        "/acp",
        &[
            ("Origin", "null"),
            ("Access-Control-Request-Method", "POST"),
            (
                "Access-Control-Request-Headers",
                "content-type,x-secret-key,acp-connection-id",
            ),
        ],
    )
    .await;

    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response
            .headers()
            .get("access-control-allow-origin")
            .and_then(|value| value.to_str().ok()),
        Some("null")
    );
}

#[tokio::test]
async fn authenticated_serve_cors_allows_file_origin_by_default() {
    let dir = tempfile::tempdir().unwrap();
    let router = test_router(true, &dir);

    let response = send_response(
        &router,
        Method::OPTIONS,
        "/acp",
        &[
            ("Origin", "file://"),
            ("Access-Control-Request-Method", "POST"),
            (
                "Access-Control-Request-Headers",
                "content-type,x-secret-key,acp-connection-id",
            ),
        ],
    )
    .await;

    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response
            .headers()
            .get("access-control-allow-origin")
            .and_then(|value| value.to_str().ok()),
        Some("file://")
    );
}

#[tokio::test]
async fn unauthenticated_serve_cors_rejects_null_origin_by_default() {
    let dir = tempfile::tempdir().unwrap();
    let router = test_router(false, &dir);

    let response = send_response(
        &router,
        Method::OPTIONS,
        "/acp",
        &[
            ("Origin", "null"),
            ("Access-Control-Request-Method", "POST"),
            (
                "Access-Control-Request-Headers",
                "content-type,x-secret-key,acp-connection-id",
            ),
        ],
    )
    .await;

    assert!(response
        .headers()
        .get("access-control-allow-origin")
        .is_none());
}

#[tokio::test]
async fn unauthenticated_serve_cors_rejects_file_origin_by_default() {
    let dir = tempfile::tempdir().unwrap();
    let router = test_router(false, &dir);

    let response = send_response(
        &router,
        Method::OPTIONS,
        "/acp",
        &[
            ("Origin", "file://"),
            ("Access-Control-Request-Method", "POST"),
            (
                "Access-Control-Request-Headers",
                "content-type,x-secret-key,acp-connection-id",
            ),
        ],
    )
    .await;

    assert!(response
        .headers()
        .get("access-control-allow-origin")
        .is_none());
}

#[tokio::test]
async fn acp_cors_explicit_origins_replace_loopback_defaults() {
    let dir = tempfile::tempdir().unwrap();
    let router = test_router_with_origins(
        false,
        &dir,
        vec![HeaderValue::from_static("app://localhost")],
    );

    let response = send_response(
        &router,
        Method::OPTIONS,
        "/acp",
        &[
            ("Origin", "http://localhost:5173"),
            ("Access-Control-Request-Method", "POST"),
            (
                "Access-Control-Request-Headers",
                "content-type,acp-connection-id",
            ),
        ],
    )
    .await;

    assert!(response
        .headers()
        .get("access-control-allow-origin")
        .is_none());
}

#[tokio::test]
async fn acp_cors_allows_additional_configured_origins() {
    let dir = tempfile::tempdir().unwrap();
    let router = test_router_with_origins(
        false,
        &dir,
        vec![HeaderValue::from_static("app://localhost")],
    );

    let response = send_response(
        &router,
        Method::OPTIONS,
        "/acp",
        &[
            ("Origin", "app://localhost"),
            ("Access-Control-Request-Method", "POST"),
            (
                "Access-Control-Request-Headers",
                "content-type,acp-connection-id",
            ),
        ],
    )
    .await;

    assert_eq!(
        response
            .headers()
            .get("access-control-allow-origin")
            .and_then(|value| value.to_str().ok()),
        Some("app://localhost")
    );
}

#[tokio::test]
async fn acp_cors_explicit_origins_replace_file_defaults() {
    let dir = tempfile::tempdir().unwrap();
    let router = test_router_with_origins(
        false,
        &dir,
        vec![HeaderValue::from_static("app://localhost")],
    );

    for origin in ["null", "file://"] {
        let response = send_response(
            &router,
            Method::OPTIONS,
            "/acp",
            &[
                ("Origin", origin),
                ("Access-Control-Request-Method", "POST"),
                (
                    "Access-Control-Request-Headers",
                    "content-type,x-secret-key,acp-connection-id",
                ),
            ],
        )
        .await;

        assert!(response
            .headers()
            .get("access-control-allow-origin")
            .is_none());
    }
}
