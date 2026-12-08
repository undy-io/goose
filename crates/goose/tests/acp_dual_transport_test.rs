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
use rmcp::model::{CallToolRequestParams, ProtocolVersion};
use rmcp::service::{ClientLifecycleMode, ClientServiceExt};
use rmcp::transport::streamable_http_client::StreamableHttpClientTransportConfig;
use rmcp::transport::StreamableHttpClientTransport;
use rmcp::{Peer, RoleClient};
use serde_json::{json, Value};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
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
                    return message;
                }
            }
        }
        let chunk = stream.chunk().await.unwrap().expect("HTTP stream closed");
        buffered.push_str(std::str::from_utf8(&chunk).unwrap());
    }
}

async fn http_request(
    request: reqwest::RequestBuilder,
    stream: &mut reqwest::Response,
    id: u64,
    method: &str,
    params: Value,
) -> Value {
    let accepted = request
        .json(&json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params}))
        .send()
        .await
        .unwrap();
    assert_eq!(
        accepted.status(),
        reqwest::StatusCode::ACCEPTED,
        "{}",
        accepted.text().await.unwrap(),
    );
    http_response(stream, id).await
}

async fn mcp_request(client: &Peer<RoleClient>, name: &'static str, arguments: Value) -> Value {
    let result = client
        .call_tool(
            CallToolRequestParams::new(name).with_arguments(arguments.as_object().unwrap().clone()),
        )
        .await
        .unwrap();
    assert_eq!(result.is_error, Some(false), "{result:?}");
    let value = result.structured_content.unwrap();
    assert_eq!(result.content.len(), 1);
    assert_eq!(
        serde_json::from_str::<Value>(&result.content[0].as_text().unwrap().text).unwrap(),
        value
    );
    value
}

#[test]
fn http_controls_the_live_stdio_run_without_taking_its_attachment() {
    let root = tempfile::tempdir().unwrap();
    std::env::set_var("GOOSE_PATH_ROOT", root.path());
    fixtures::run_test(async {
        tokio::time::timeout(Duration::from_secs(45), async {
            let entered = Arc::new(Notify::new());
            let release = Arc::new(Notify::new());
            let requests = Arc::new(AtomicUsize::new(0));
            let management_requests = Arc::new(AtomicUsize::new(0));
            let teacher_enabled = Arc::new(AtomicBool::new(false));
            let teacher_requests = Arc::new(AtomicUsize::new(0));
            let provider = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let provider_url = format!("http://{}", provider.local_addr().unwrap());
            let route = post({
                let entered = entered.clone();
                let release = release.clone();
                let requests = requests.clone();
                let management_requests = management_requests.clone();
                let teacher_enabled = teacher_enabled.clone();
                let teacher_requests = teacher_requests.clone();
                move |Json(body): Json<Value>| {
                    let entered = entered.clone();
                    let release = release.clone();
                    let requests = requests.clone();
                    let management_requests = management_requests.clone();
                    let teacher_enabled = teacher_enabled.clone();
                    let teacher_requests = teacher_requests.clone();
                    async move {
                        let messages = body["messages"].as_array().unwrap();
                        let is_management = messages.len() == 2
                            && messages[0]["role"] == "system"
                            && messages[0]["content"].as_str().is_some_and(|text|
                                text.contains("edited through HTTP") && text.contains("first response"))
                            && messages[1]["role"] == "user"
                            && messages[1]["content"] == "Please summarize the conversation history provided in the system prompt."
                            && body.get("tools").is_none()
                            && body.get("tool_choice").is_none();
                        let text = body.to_string();
                        let reply = if is_management {
                            match management_requests.fetch_add(1, Ordering::SeqCst) {
                                0 => include_str!("acp_test_data/openai_context_compact.txt"),
                                1 => include_str!("acp_test_data/openai_context_recalculate.txt"),
                                extra => panic!("unexpected management request {extra}: {body}"),
                            }
                        } else if teacher_enabled.load(Ordering::SeqCst) {
                            assert!(text.contains("teacher retained input"));
                            match teacher_requests.fetch_add(1, Ordering::SeqCst) {
                                0 => include_str!("acp_test_data/openai_response_breakpoint_draft.txt"),
                                1 => {
                                    assert!(text.contains("teacher instructions"));
                                    assert!(!text.contains("teacher draft to discard"));
                                    assert!(!text.contains("teacher edited draft"));
                                    include_str!("acp_test_data/openai_response_breakpoint_final.txt")
                                }
                                extra => panic!("unexpected teacher request {extra}: {body}"),
                            }
                        } else {
                            assert!(!text.contains("must not be queued"));
                            match requests.fetch_add(1, Ordering::SeqCst) {
                                0 => {
                                    assert!(text.contains("start work"));
                                    entered.notify_one();
                                    release.notified().await;
                                    include_str!("acp_test_data/openai_steer_first.txt")
                                }
                                1 => {
                                    assert!(!text.contains("steer through HTTP"));
                                    assert!(text.contains("recalculated HTTP summary"));
                                    assert!(text.contains("edited through HTTP"));
                                    assert!(text.contains("HTTP instructions"));
                                    entered.notify_one();
                                    release.notified().await;
                                    include_str!("acp_test_data/openai_context_continued_task.txt")
                                }
                                2 => {
                                    assert!(text.contains("steer through HTTP"));
                                    assert!(text.contains("recalculated HTTP summary"));
                                    assert!(text.contains("HTTP instructions"));
                                    include_str!("acp_test_data/openai_steer_second.txt")
                                }
                                3 => {
                                    assert!(text.contains("start work again"));
                                    entered.notify_one();
                                    release.notified().await;
                                    include_str!("acp_test_data/openai_steer_second.txt")
                                }
                                extra => panic!("unexpected ordinary request {extra}: {body}"),
                            }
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
            #[cfg(unix)]
            let (hook_dir, hook_release) = {
                let dir = Paths::plugins_dir().join("held-steer");
                std::fs::create_dir_all(dir.join("hooks")).unwrap();
                std::fs::write(dir.join("hooks/hooks.json"), json!({"hooks": {
                    "UserPromptSubmit": [{"hooks": [{"type": "command",
                        "command": "exec sh \"$PLUGIN_ROOT/hold.sh\""}]}],
                }}).to_string()).unwrap();
                std::fs::write(dir.join("hold.sh"),
                    "IFS= read -r payload || :\ncase \"$payload\" in *hold-management-steer*)\nexec 3< \"$PLUGIN_ROOT/release\"\n: > \"$PLUGIN_ROOT/entered\"\nread -r ignored <&3 || true\n;; esac\n").unwrap();
                let fifo = dir.join("release");
                let path = std::ffi::CString::new(fifo.as_os_str().as_encoded_bytes()).unwrap();
                assert_eq!(unsafe { libc::mkfifo(path.as_ptr(), 0o600) }, 0);
                let release = std::fs::OpenOptions::new().read(true).write(true).open(fifo).unwrap();
                (dir, release)
            };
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
            let mcp_endpoint = format!("http://{}/mcp", listener.local_addr().unwrap());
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
            let management = ().serve_with_lifecycle(
                StreamableHttpClientTransport::with_client(
                    client.clone(),
                    StreamableHttpClientTransportConfig::with_uri(mcp_endpoint).custom_headers(
                        [(reqwest::header::HeaderName::from_static("x-secret-key"),
                            reqwest::header::HeaderValue::from_static(SECRET))].into(),
                    ),
                ),
                ClientLifecycleMode::Discover { preferred_versions: vec![ProtocolVersion::LATEST] },
            ).await.unwrap();
            assert_eq!(management.peer_info().unwrap().protocol_version, ProtocolVersion::LATEST);
            assert_eq!(requests.load(Ordering::SeqCst), 1);
            assert_eq!(management_requests.load(Ordering::SeqCst), 0);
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
            assert!(steered.get("error").is_none(), "{steered}");
            let steered = &steered["result"];
            assert_eq!(steered["runId"], run);
            let message = steered["messageId"].as_str().unwrap();
            let request = client.post(&endpoint)
                .header("X-Secret-Key", SECRET)
                .header("acp-connection-id", &connection)
                .header("acp-session-id", &session);
            let params = json!({"sessionId": session});
            let inspected = http_request(
                request.try_clone().unwrap(), &mut stream, 20,
                "_goose/unstable/session/context/messages/list", params.clone(),
            ).await;
            assert!(inspected.get("error").is_none(), "{inspected}");
            let prompt = inspected["result"]["messages"].as_array().unwrap().iter()
                .find(|message| message["role"] == "user" && message["turnContext"] == false).unwrap();
            let body = http_request(
                request.try_clone().unwrap(), &mut stream, 21,
                "_goose/unstable/session/context/messages/read",
                json!({"sessionId":session, "reference":prompt["reference"]}),
            ).await;
            assert!(body.get("error").is_none(), "{body}");
            assert_eq!(body["result"]["message"]["content"][0]["text"], "start work");
            assert_eq!(mcp_request(&management, "context_messages_list", params.clone()).await,
                inspected["result"]);
            assert_eq!(mcp_request(&management, "context_message_read",
                json!({"sessionId":session, "reference":prompt["reference"]})).await, body["result"]);
            assert_eq!(requests.load(Ordering::SeqCst), 1);
            let manager = goose::session::SessionManager::new(Paths::data_dir());
            let child = manager.create_session(
                cwd.path().to_owned(), "Stored child".into(),
                goose::session::SessionType::SubAgent, goose::config::GooseMode::Auto,
            ).await.unwrap();
            manager.update(&child.id).parent_session_id(Some(session.clone()))
                .apply().await.unwrap();
            manager.add_message(
                &child.id, &goose::conversation::message::Message::assistant().with_text("stored child body"),
            ).await.unwrap();
            let child_params = json!({"sessionId": child.id});
            let accepted = client.post(&endpoint)
                .header("X-Secret-Key", SECRET)
                .header("acp-connection-id", &connection)
                .json(&json!({"jsonrpc":"2.0", "id":22,
                    "method":"_goose/unstable/session/context/messages/list", "params":child_params}))
                .send().await.unwrap();
            assert_eq!(accepted.status(), reqwest::StatusCode::ACCEPTED);
            let mut child_stream = client.get(&endpoint)
                .header("X-Secret-Key", SECRET)
                .header("acp-connection-id", &connection)
                .header("acp-session-id", &child.id)
                .header("accept", "text/event-stream")
                .send().await.unwrap().error_for_status().unwrap();
            let child_list = http_response(&mut child_stream, 22).await;
            assert!(child_list.get("error").is_none(), "{child_list}");
            assert_eq!(child_list["result"]["sessionId"], child.id);
            let child_request = client.post(&endpoint)
                .header("X-Secret-Key", SECRET)
                .header("acp-connection-id", &connection)
                .header("acp-session-id", &child.id);
            let child_body = http_request(
                child_request.try_clone().unwrap(), &mut child_stream, 23,
                "_goose/unstable/session/context/messages/read",
                json!({"sessionId":child.id, "reference":child_list["result"]["messages"][0]["reference"]}),
            ).await;
            assert!(child_body.get("error").is_none(), "{child_body}");
            assert_eq!(child_body["result"]["message"]["content"][0]["text"], "stored child body");
            let child_status = http_request(
                child_request, &mut child_stream, 24,
                "_goose/unstable/session/control/status", child_params,
            ).await;
            assert!(child_status.get("error").is_some(), "{child_status}");
            assert_eq!(requests.load(Ordering::SeqCst), 1);
            drop(child_stream);
            let mut missing_stream = client.get(&endpoint)
                .header("X-Secret-Key", SECRET)
                .header("acp-connection-id", &connection)
                .header("acp-session-id", "not-live")
                .header("accept", "text/event-stream")
                .send().await.unwrap().error_for_status().unwrap();
            let missing = http_request(
                client.post(&endpoint)
                    .header("X-Secret-Key", SECRET)
                    .header("acp-connection-id", &connection)
                    .header("acp-session-id", "not-live"),
                &mut missing_stream, 3,
                "_goose/unstable/session/control/status", json!({"sessionId": "not-live"}),
            ).await;
            assert!(missing.get("error").is_some(), "{missing}");
            drop(missing_stream);
            let paused = mcp_request(&management, "session_pause", params.clone()).await;
            assert_eq!(paused["phase"], "pausing", "{paused}");
            assert_eq!(paused["activeRunId"], run);
            let rejected = http_request(
                request.try_clone().unwrap(), &mut stream, 5,
                "_goose/unstable/session/steer", json!({
                    "sessionId": session, "expectedRunId": run,
                    "prompt": [{"type": "text", "text": "must not be queued"}],
                }),
            ).await;
            assert!(rejected.get("error").is_some(), "{rejected}");
            release.notify_one();
            loop {
                let status = mcp_request(&management, "session_status", params.clone()).await;
                assert_eq!(status["activeRunId"], run, "{status}");
                if status["phase"] == "paused" { break; }
                assert_eq!(status["phase"], "pausing", "{status}");
                tokio::task::yield_now().await;
            }
            assert_eq!(requests.load(Ordering::SeqCst), 1);
            let edit = mcp_request(
                &management, "context_edit", json!({
                    "sessionId":session, "operations":[{"op":"replace",
                        "reference":prompt["reference"], "message":{
                            "role":"user", "content":[{"type":"text", "text":"edited through HTTP"}],
                            "userVisible":true, "agentVisible":true
                        }}],
                    "instructions":{"systemPromptOverride":null,
                        "systemPromptExtras":[{"key":"http", "text":"HTTP instructions"}]}
                }),
            ).await;
            assert_eq!(edit["results"], json!([{"reference":prompt["reference"]}]));
            assert_eq!(mcp_request(&management, "context_instructions_read", params.clone()).await,
                json!({"sessionId":session, "systemPromptOverride":null,
                    "systemPromptExtras":[{"key":"http", "text":"HTTP instructions"}]}));
            send(&mut input, 80, "_goose/unstable/session/context/messages/read",
                json!({"sessionId":session, "reference":prompt["reference"]})).await;
            let edited = response(&mut output, 80).await;
            assert_eq!(edited["message"]["content"][0]["text"], "edited through HTTP");
            let compacted = mcp_request(&management, "context_compact", params.clone()).await;
            let summary_reference = compacted["reference"].as_str().unwrap();
            assert_eq!(summary_reference.parse::<i64>().unwrap().to_string(), summary_reference);
            send(&mut input, 81, "_goose/unstable/session/context/messages/read",
                json!({"sessionId":session, "reference":summary_reference})).await;
            let before = response(&mut output, 81).await;
            assert_eq!(before["reference"], summary_reference);
            assert!(before["message"]["content"].to_string().contains("compacted HTTP summary"));
            let summary_id = before["message"]["id"].as_str().unwrap().to_owned();
            let recalculated = mcp_request(
                &management, "context_recalculate", json!({
                    "sessionId":session, "reference":summary_reference,
                    "inputReferences":compacted["inputReferences"],
                }),
            ).await;
            assert_eq!(recalculated["reference"], summary_reference);
            send(&mut input, 82, "_goose/unstable/session/context/messages/read",
                json!({"sessionId":session, "reference":summary_reference})).await;
            let after = response(&mut output, 82).await;
            assert_eq!(after["reference"], summary_reference);
            assert_eq!(after["message"]["id"], summary_id);
            assert!(after["message"]["content"].to_string().contains("recalculated HTTP summary"));
            let status = mcp_request(&management, "session_status", params.clone()).await;
            assert_eq!(status["phase"], "paused");
            assert_eq!(status["activeRunId"], run);
            assert_eq!(requests.load(Ordering::SeqCst), 1);
            assert_eq!(management_requests.load(Ordering::SeqCst), 2);
            let resumed = mcp_request(&management, "session_resume", params).await;
            assert_eq!(resumed["phase"], "running", "{resumed}");
            entered.notified().await;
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
            let mut steer_notifications = 0;
            loop {
                let update = next(&mut output).await;
                let content = &update["params"]["update"];
                if content["sessionUpdate"] == "agent_message_chunk" {
                    text.push_str(content["content"]["text"].as_str().unwrap());
                }
                if content["sessionUpdate"] == "user_message_chunk"
                    && content["_meta"]["goose"]["messageId"] == message
                {
                    steer_notifications += 1;
                }
                if update["id"] == 3 {
                    assert_eq!(update["result"]["stopReason"], "end_turn", "{update}");
                    break;
                }
            }
            assert_eq!(steer_notifications, 1, "stdio must receive its steer exactly once");
            assert!(text.contains("continued copied task"), "{text}");
            assert!(text.contains("saw steer"), "{text}");
            assert_eq!(requests.load(Ordering::SeqCst), 3);
            assert_eq!(management_requests.load(Ordering::SeqCst), 2);

            teacher_enabled.store(true, Ordering::SeqCst);
            let params = json!({"sessionId":session});
            let armed = mcp_request(&management, "session_set_response_breakpoint",
                json!({"sessionId":session,"enabled":true})).await;
            assert_eq!(armed["pauseAfterResponse"], true);
            assert_eq!(armed["responseReferences"], Value::Null);
            send(&mut input, 90, "session/prompt", json!({"sessionId":session,
                "prompt":[{"type":"text","text":"teacher retained input"}]})).await;
            let teacher_run = loop {
                let update = next(&mut output).await;
                if let Some(run) = update["params"]["update"]["_meta"]["goose"]["activeRunId"].as_str() {
                    break run.to_string();
                }
                assert_ne!(update["id"], 90, "teacher prompt completed before run start: {update}");
            };
            let held = loop {
                let status = mcp_request(&management, "session_status", params.clone()).await;
                assert_eq!(status["activeRunId"], teacher_run, "{status}");
                if status["phase"] == "paused" && status["responseReferences"].is_array() { break status; }
                tokio::task::yield_now().await;
            };
            let first = held["responseReferences"].as_array().unwrap();
            assert!(!first.is_empty());
            let mut draft = None;
            for reference in first {
                let body = mcp_request(&management, "context_message_read",
                    json!({"sessionId":session,"reference":reference})).await;
                if body["message"]["content"].to_string().contains("teacher draft to discard") {
                    assert!(draft.replace(reference.clone()).is_none());
                }
            }
            let draft = draft.expect("receipt must contain the persisted draft");
            mcp_request(&management, "context_edit", json!({"sessionId":session,
                "operations":[{"op":"replace","reference":draft,"message":{
                    "role":"assistant","content":[{"type":"text","text":"teacher edited draft"}],
                    "userVisible":true,"agentVisible":true}}]})).await;
            send(&mut input, 91, "_goose/unstable/session/context/messages/read",
                json!({"sessionId":session,"reference":draft})).await;
            loop {
                let update = next(&mut output).await;
                assert_ne!(update["id"], 90, "teacher prompt completed while held: {update}");
                if update["id"] == 91 {
                    assert!(update.get("error").is_none(), "{update}");
                    assert_eq!(update["result"]["message"]["content"][0]["text"], "teacher edited draft");
                    break;
                }
            }
            let removals: Vec<_> = first.iter().map(|reference|
                json!({"op":"remove","reference":reference})).collect();
            mcp_request(&management, "context_edit", json!({"sessionId":session,
                "operations":removals,"instructions":{"systemPromptOverride":null,
                    "systemPromptExtras":[{"key":"teacher","text":"teacher instructions"}]}})).await;
            assert_eq!(mcp_request(&management, "session_status", params.clone()).await["responseReferences"], held["responseReferences"]);
            assert_eq!(teacher_requests.load(Ordering::SeqCst), 1);
            mcp_request(&management, "session_resume", params.clone()).await;
            let regenerated = loop {
                let status = mcp_request(&management, "session_status", params.clone()).await;
                assert_eq!(status["activeRunId"], teacher_run, "{status}");
                if status["phase"] == "paused" && status["responseReferences"].is_array() { break status; }
                tokio::task::yield_now().await;
            };
            let second = regenerated["responseReferences"].as_array().unwrap();
            assert!(!second.is_empty());
            assert!(second.iter().all(|reference| !first.contains(reference)));
            assert_eq!(teacher_requests.load(Ordering::SeqCst), 2);
            let disabled = mcp_request(&management, "session_set_response_breakpoint",
                json!({"sessionId":session,"enabled":false})).await;
            assert_eq!(disabled["phase"], "paused");
            assert_eq!(disabled["pauseAfterResponse"], false);
            assert_eq!(disabled["responseReferences"], regenerated["responseReferences"]);
            mcp_request(&management, "session_resume", params.clone()).await;
            let mut final_text = String::new();
            loop {
                let update = next(&mut output).await;
                let content = &update["params"]["update"];
                if content["sessionUpdate"] == "agent_message_chunk" {
                    final_text.push_str(content["content"]["text"].as_str().unwrap());
                }
                if update["id"] == 90 {
                    assert_eq!(update["result"]["stopReason"], "end_turn", "{update}");
                    break;
                }
            }
            assert!(final_text.contains("teacher final response"), "{final_text}");
            let finished = mcp_request(&management, "session_status", params).await;
            assert_eq!(finished["phase"], "running");
            assert_eq!(finished["activeRunId"], Value::Null);
            assert_eq!(finished["responseReferences"], Value::Null);
            teacher_enabled.store(false, Ordering::SeqCst);
            assert_eq!(teacher_requests.load(Ordering::SeqCst), 2);
            assert_eq!(requests.load(Ordering::SeqCst), 3);
            assert_eq!(management_requests.load(Ordering::SeqCst), 2);
            management.cancel().await.unwrap();
            send(&mut input, 4, "session/list", json!({})).await;
            response(&mut output, 4).await;
            #[cfg(unix)]
            {
                send(&mut input, 5, "session/prompt", json!({"sessionId": session,
                    "prompt": [{"type": "text", "text": "start work again"}]})).await;
                let run = loop {
                    let update = next(&mut output).await;
                    if let Some(run) = update["params"]["update"]["_meta"]["goose"]["activeRunId"].as_str() {
                        break run.to_string();
                    }
                    assert_ne!(update["id"], 5, "{update}");
                };
                entered.notified().await;
                let initialized = client.post(&endpoint).header("X-Secret-Key", SECRET)
                    .json(&json!({"jsonrpc": "2.0", "id": 1, "method": "initialize",
                        "params": {"protocolVersion": 1, "clientCapabilities": {}}}))
                    .send().await.unwrap().error_for_status().unwrap();
                let connection = initialized.headers()["acp-connection-id"].clone();
                assert!(initialized.json::<Value>().await.unwrap().get("error").is_none());
                let accepted = client.post(&endpoint).header("X-Secret-Key", SECRET)
                    .header("acp-connection-id", &connection).header("acp-session-id", &session)
                    .json(&json!({"jsonrpc": "2.0", "id": 2,
                        "method": "_goose/unstable/session/steer", "params": {
                            "sessionId": session, "expectedRunId": run,
                            "prompt": [{"type": "text", "text": "hold-management-steer"}]}}))
                    .send().await.unwrap();
                assert_eq!(accepted.status(), reqwest::StatusCode::ACCEPTED);
                while !hook_dir.join("entered").exists() { tokio::task::yield_now().await; }
                let status_method = "_goose/unstable/session/control/status";
                send(&mut input, 6, status_method, json!({"sessionId": session})).await;
                assert_eq!(response(&mut output, 6).await["activeRunId"], run);
                let closed = client.delete(&endpoint).header("X-Secret-Key", SECRET)
                    .header("acp-connection-id", &connection).send().await.unwrap();
                assert_eq!(closed.status(), reqwest::StatusCode::ACCEPTED);
                loop {
                    send(&mut input, 6, status_method, json!({"sessionId": session})).await;
                    let status = response(&mut output, 6).await;
                    assert_eq!(status["activeRunId"], run, "{status}");
                    if !status["detail"].is_null() {
                        assert_eq!(status["phase"], "pausing");
                        assert!(status["detail"].as_str().unwrap().contains("dropped"));
                        break;
                    }
                    tokio::task::yield_now().await;
                }
                drop(hook_release);
                release.notify_one();
                for id in [5, 7] {
                    if id == 7 {
                        send(&mut input, id, "session/prompt", json!({"sessionId": session,
                            "prompt": [{"type": "text", "text": "unsafe retry"}]})).await;
                    }
                    let mut saw_run = id == 5;
                    let mut cleared = false;
                    loop {
                        let update = next(&mut output).await;
                        if let Some(active) = update["params"]["update"]["_meta"]["goose"].get("activeRunId") {
                            if active.is_string() { saw_run = true; }
                            if active.is_null() { assert!(saw_run); cleared = true; }
                        }
                        if update["id"] == id {
                            assert!(update["error"].to_string().contains("settlement incomplete"), "{update}");
                            if id == 5 {
                                assert!(saw_run && cleared, "active run indicator was not cleared");
                            } else {
                                assert!(!saw_run && !cleared, "initial refusal changed the run indicator");
                            }
                            break;
                        }
                    }
                }
                send(&mut input, 8, status_method, json!({"sessionId": session})).await;
                let status = response(&mut output, 8).await;
                assert_eq!(status["phase"], "pausing");
                assert!(status.get("activeRunId").unwrap().is_null());
                assert_eq!(requests.load(Ordering::SeqCst), 4);
                assert_eq!(management_requests.load(Ordering::SeqCst), 2);
                let history = goose::session::SessionManager::new(Paths::data_dir())
                    .get_session(&session, true).await.unwrap().conversation.unwrap();
                assert!(!history.messages().iter().any(|message| message.as_concat_text() == "unsafe retry"));
            }
            assert_eq!(teacher_requests.load(Ordering::SeqCst), 2);
            input.shutdown().await.unwrap();
            owner.await.unwrap().unwrap();
            provider.abort();
            assert!(provider.await.unwrap_err().is_cancelled());
        })
        .await
        .expect("dual transport test did not settle");
    });
}
