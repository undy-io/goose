#![cfg(feature = "acp-http")]
#![recursion_limit = "256"]

#[allow(dead_code)]
#[path = "acp_fixtures/mod.rs"]
mod fixtures;

use axum::{
    routing::{get, post},
    Json, Router,
};
use goose::acp::server::{serve_with_http, AcpBuiltinSelection};
use goose::acp::server_factory::{AcpServer, AcpServerFactoryConfig};
use goose::agents::GoosePlatform;
use goose::config::paths::Paths;
use serde_json::{json, Value};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, DuplexStream, Lines};
use tokio::net::TcpListener;
use tokio::sync::Notify;
use tokio_util::compat::{TokioAsyncReadCompatExt, TokioAsyncWriteCompatExt};
use tokio_util::task::AbortOnDropHandle;

const SECRET: &str = "dual-transport-test-secret";

async fn send(writer: &mut DuplexStream, id: u64, method: &str, params: Value) {
    let request = json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params});
    writer
        .write_all(format!("{request}\n").as_bytes())
        .await
        .unwrap();
}

async fn next(reader: &mut Lines<BufReader<DuplexStream>>) -> Value {
    let line = reader.next_line().await.unwrap().expect("stdio closed");
    serde_json::from_str(&line).unwrap()
}

async fn response(reader: &mut Lines<BufReader<DuplexStream>>, id: u64) -> Value {
    loop {
        let message = next(reader).await;
        if message["id"] == id {
            assert!(message.get("error").is_none(), "{message}");
            return message["result"].clone();
        }
    }
}

async fn http_response(stream: &mut reqwest::Response, id: u64) -> Value {
    let mut buffered = String::new();
    loop {
        while let Some(end) = buffered.find("\n\n") {
            let frame: String = buffered.drain(..end + 2).collect();
            if let Some(data) = frame.lines().find_map(|line| line.strip_prefix("data: ")) {
                let message: Value = serde_json::from_str(data).unwrap();
                if message["id"] == id {
                    assert!(message.get("error").is_none(), "{message}");
                    return message["result"].clone();
                }
            }
        }
        let chunk = stream.chunk().await.unwrap().expect("HTTP stream closed");
        buffered.push_str(std::str::from_utf8(&chunk).unwrap());
    }
}

#[test]
fn http_steers_the_live_stdio_run_without_taking_its_attachment() {
    let root = tempfile::tempdir().unwrap();
    std::env::set_var("GOOSE_PATH_ROOT", root.path());
    fixtures::run_test(async {
        tokio::time::timeout(Duration::from_secs(45), async {
            let entered = Arc::new(Notify::new());
            let release = Arc::new(Notify::new());
            let requests = Arc::new(AtomicUsize::new(0));
            let provider = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let provider_url = format!("http://{}", provider.local_addr().unwrap());
            let route = post({
                let entered = entered.clone();
                let release = release.clone();
                let requests = requests.clone();
                move |Json(body): Json<Value>| {
                    let entered = entered.clone();
                    let release = release.clone();
                    let requests = requests.clone();
                    async move {
                        let reply = if requests.fetch_add(1, Ordering::SeqCst) == 0 {
                            assert!(body.to_string().contains("start work"));
                            entered.notify_one();
                            release.notified().await;
                            include_str!("acp_test_data/openai_steer_first.txt")
                        } else {
                            assert!(body.to_string().contains("steer through HTTP"));
                            include_str!("acp_test_data/openai_steer_second.txt")
                        };
                        ([("content-type", "text/event-stream")], reply)
                    }
                }
            });
            let provider = AbortOnDropHandle::new(tokio::spawn(async move {
                let router = Router::new().route("/v1/chat/completions", route).route(
                    "/v1/models",
                    get(|| async { Json(serde_json::from_str::<Value>(include_str!("acp_test_data/openai_models.json")).unwrap()) }),
                );
                axum::serve(provider, router)
                    .await
                    .unwrap();
            }));

            std::env::set_var("OPENAI_API_KEY", "dummy-key");
            std::env::set_var("OPENAI_HOST", &provider_url);
            std::env::set_var("OPENAI_BASE_PATH", "v1/chat/completions");
            std::env::set_var("GOOSE_PROVIDER", "openai");
            std::env::set_var("GOOSE_MODEL", "gpt-4o");
            let config_dir = Paths::config_dir();
            std::fs::create_dir_all(&config_dir).unwrap();
            std::fs::write(
                config_dir.join(goose::config::base::CONFIG_YAML_NAME),
                "GOOSE_MODEL: gpt-4o\nGOOSE_PROVIDER: openai\nGOOSE_DISABLE_SESSION_NAMING: true\nGOOSE_TOOL_PAIR_SUMMARIZATION: false\n",
            )
            .unwrap();
            let server = Arc::new(
                AcpServer::new(AcpServerFactoryConfig {
                    builtins: AcpBuiltinSelection::default(),
                    config_dir,
                    goose_platform: GoosePlatform::GooseCli,
                    additional_source_roots: Vec::new(),
                    session_cwd: None,
                    enable_scheduler: false,
                })
                .without_platform_tools(),
            );
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let endpoint = format!("http://{}/acp", listener.local_addr().unwrap());
            let (mut input, server_input) = tokio::io::duplex(64 * 1024);
            let (server_output, output) = tokio::io::duplex(64 * 1024);
            let owner = AbortOnDropHandle::new(tokio::spawn(serve_with_http(
                server,
                listener,
                SECRET.to_string(),
                server_input.compat(),
                server_output.compat_write(),
            )));
            let mut output = BufReader::new(output).lines();
            let initialize = json!({"protocolVersion": 1, "clientCapabilities": {}});
            send(&mut input, 1, "initialize", initialize.clone()).await;
            response(&mut output, 1).await;
            let cwd = tempfile::tempdir().unwrap();
            send(
                &mut input,
                2,
                "session/new",
                json!({"cwd": cwd.path(), "mcpServers": []}),
            )
            .await;
            let session = response(&mut output, 2).await["sessionId"]
                .as_str()
                .unwrap()
                .to_string();
            send(
                &mut input,
                3,
                "session/prompt",
                json!({"sessionId": session, "prompt": [{"type": "text", "text": "start work"}]}),
            )
            .await;
            let run = loop {
                let update = next(&mut output).await;
                if let Some(run) = update["params"]["update"]["_meta"]["goose"]["activeRunId"].as_str() {
                    break run.to_string();
                }
                assert_ne!(update["id"], 3, "prompt ended before its active run: {update}");
            };
            entered.notified().await;

            let client = reqwest::Client::builder().no_proxy().build().unwrap();
            let initialized = client
                .post(&endpoint)
                .header("X-Secret-Key", SECRET)
                .json(&json!({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": initialize}))
                .send()
                .await
                .unwrap()
                .error_for_status()
                .unwrap();
            let connection = initialized.headers()["acp-connection-id"].clone();
            assert!(initialized.json::<Value>().await.unwrap().get("error").is_none());
            let mut stream = client
                .get(&endpoint)
                .header("X-Secret-Key", SECRET)
                .header("acp-connection-id", &connection)
                .header("acp-session-id", &session)
                .header("accept", "text/event-stream")
                .send()
                .await
                .unwrap()
                .error_for_status()
                .unwrap();
            let accepted = client
                .post(&endpoint)
                .header("X-Secret-Key", SECRET)
                .header("acp-connection-id", &connection)
                .header("acp-session-id", &session)
                .json(&json!({"jsonrpc": "2.0", "id": 2, "method": "_goose/unstable/session/steer", "params": {
                    "sessionId": session, "expectedRunId": run,
                    "prompt": [{"type": "text", "text": "steer through HTTP"}]
                }}))
                .send()
                .await
                .unwrap();
            assert_eq!(accepted.status(), reqwest::StatusCode::ACCEPTED);
            let steered = http_response(&mut stream, 2).await;
            assert_eq!(steered["runId"], run);
            let message = steered["messageId"].as_str().unwrap();
            let closed = client
                .delete(&endpoint)
                .header("X-Secret-Key", SECRET)
                .header("acp-connection-id", &connection)
                .send()
                .await
                .unwrap();
            assert_eq!(closed.status(), reqwest::StatusCode::ACCEPTED);
            drop(stream);
            release.notify_one();

            let mut text = String::new();
            let mut saw_steer = false;
            loop {
                let update = next(&mut output).await;
                let content = &update["params"]["update"];
                if content["sessionUpdate"] == "agent_message_chunk" {
                    text.push_str(content["content"]["text"].as_str().unwrap());
                }
                if content["sessionUpdate"] == "user_message_chunk"
                    && content["_meta"]["goose"]["messageId"] == message
                {
                    saw_steer = true;
                }
                if update["id"] == 3 {
                    assert_eq!(update["result"]["stopReason"], "end_turn", "{update}");
                    break;
                }
            }
            assert!(saw_steer, "stdio did not receive its steer notification");
            assert!(text.contains("saw steer"), "{text}");
            send(&mut input, 4, "session/list", json!({})).await;
            response(&mut output, 4).await;
            input.shutdown().await.unwrap();
            owner.await.unwrap().unwrap();
            provider.abort();
            assert!(provider.await.unwrap_err().is_cancelled());
        })
        .await
        .expect("dual transport test did not settle");
    });
}
