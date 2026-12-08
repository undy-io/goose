#![cfg(feature = "acp-http")]

use std::sync::Arc;
use std::time::Duration;

use goose::acp::server::management_mcp::ManagementMcp;
use goose::agents::{GoosePlatform, StateMachineServices, StateMachineServicesConfig};
use goose::config::{permission::PermissionManager, GooseMode};
use goose::conversation::message::Message;
use goose::hooks::HookManager;
use goose::session::{SessionManager, SessionType};
use goose_sdk_types::custom_requests::*;
use rmcp::handler::server::common::schema_for_input;
use rmcp::model::{CallToolRequestParams, CallToolResult};
use rmcp::{Peer, RoleClient, ServiceExt};
use serde_json::{json, Value};
use tokio_util::task::AbortOnDropHandle;

async fn call(client: &Peer<RoleClient>, name: &'static str, arguments: Value) -> CallToolResult {
    tokio::time::timeout(
        Duration::from_secs(10),
        client.call_tool(
            CallToolRequestParams::new(name).with_arguments(arguments.as_object().unwrap().clone()),
        ),
    )
    .await
    .unwrap()
    .unwrap()
}

fn payload(result: CallToolResult, failed: bool) -> Value {
    assert_eq!(result.is_error, Some(failed));
    let value = result.structured_content.unwrap();
    assert_eq!(result.content.len(), 1);
    assert_eq!(
        serde_json::from_str::<Value>(&result.content[0].as_text().unwrap().text).unwrap(),
        value
    );
    value
}

async fn invoke(
    client: &Peer<RoleClient>,
    name: &'static str,
    arguments: Value,
    failed: bool,
) -> Value {
    payload(call(client, name, arguments).await, failed)
}

#[tokio::test]
async fn management_inventory_and_calls_reuse_native_context_contracts() {
    let root = tempfile::tempdir().unwrap();
    let manager = Arc::new(SessionManager::new(root.path().join("goose")));
    let stored = manager
        .create_session(
            root.path().into(),
            "MCP inspection".into(),
            SessionType::User,
            GooseMode::Auto,
        )
        .await
        .unwrap();
    let id = &stored.id;
    let canary = "private body canary";
    for message in [
        Message::user().with_text(canary),
        Message::assistant()
            .with_text(canary)
            .with_thinking(canary, "private signature")
            .with_tool_request(
                "call-1",
                Ok(CallToolRequestParams::new("calculator")
                    .with_arguments(json!({"input":canary}).as_object().unwrap().clone())),
            ),
        Message::user().with_tool_response(
            "call-1",
            Ok(CallToolResult::structured(json!({"result":canary}))),
        ),
    ] {
        manager.add_message(id, &message).await.unwrap();
    }
    manager
        .update(id)
        .provider_name("unavailable-management-provider")
        .system_prompt_override(Some(String::new()))
        .system_prompt_extras(
            [
                ("zeta".into(), canary.into()),
                ("alpha".into(), "second".into()),
            ]
            .into(),
        )
        .apply()
        .await
        .unwrap();
    let mut config = StateMachineServicesConfig::new(
        manager.clone(),
        Arc::new(PermissionManager::new(root.path().join("config"))),
        None,
        true,
        GoosePlatform::GooseCli,
    );
    config.hooks = Some(HookManager::default());
    let services = StateMachineServices::with_config(config);
    let (server_io, client_io) = tokio::io::duplex(64 * 1024);
    let adapter = ManagementMcp::new(services.clone());
    let server = AbortOnDropHandle::new(tokio::spawn(async move {
        let running = adapter.serve(server_io).await.unwrap();
        running.waiting().await.unwrap();
    }));
    let client = tokio::time::timeout(Duration::from_secs(10), ().serve(client_io))
        .await
        .unwrap()
        .unwrap();
    let tools = client.list_all_tools().await.unwrap();
    let expected = [
        (
            "session_status",
            schema_for_input::<SessionControlStatusRequest>().unwrap(),
        ),
        (
            "session_pause",
            schema_for_input::<SessionControlPauseRequest>().unwrap(),
        ),
        (
            "session_resume",
            schema_for_input::<SessionControlResumeRequest>().unwrap(),
        ),
        (
            "session_set_response_breakpoint",
            schema_for_input::<SessionControlResponseBreakpointRequest>().unwrap(),
        ),
        (
            "context_messages_list",
            schema_for_input::<StoredContextMessagesListRequest>().unwrap(),
        ),
        (
            "context_message_read",
            schema_for_input::<StoredContextMessageReadRequest>().unwrap(),
        ),
        (
            "context_instructions_read",
            schema_for_input::<StoredContextInstructionsReadRequest>().unwrap(),
        ),
        (
            "context_edit",
            schema_for_input::<StoredContextEditRequest>().unwrap(),
        ),
        (
            "context_compact",
            schema_for_input::<StoredContextCompactRequest>().unwrap(),
        ),
        (
            "context_recalculate",
            schema_for_input::<StoredContextRecalculateRequest>().unwrap(),
        ),
    ];
    assert_eq!(tools.len(), expected.len());
    for (name, schema) in expected {
        let tool = tools.iter().find(|tool| tool.name == name).unwrap();
        assert_eq!(tool.input_schema, schema, "{name}");
    }
    for (name, arguments) in [
        ("context_compact", json!({"sessionId":id,"extra":true})),
        (
            "context_recalculate",
            json!({"sessionId":id,"reference":"1"}),
        ),
        (
            "context_recalculate",
            json!({"sessionId":id,"reference":"1","inputReferences":null}),
        ),
        ("session_set_response_breakpoint", json!({"sessionId":id})),
        (
            "session_set_response_breakpoint",
            json!({"sessionId":id,"enabled":null}),
        ),
        (
            "session_set_response_breakpoint",
            json!({"sessionId":id,"enabled":"true"}),
        ),
        ("session_set_response_breakpoint", json!({"enabled":true})),
        (
            "session_set_response_breakpoint",
            json!({"sessionId":id,"enabled":true,"extra":true}),
        ),
    ] {
        let failure = call(&client, name, arguments).await;
        assert_eq!(failure.is_error, Some(true));
        assert!(failure.structured_content.is_none());
        assert!(failure.content[0]
            .as_text()
            .unwrap()
            .text
            .contains("failed to deserialize parameters"));
    }
    let request = json!({"sessionId":id});
    let unowned = invoke(&client, "session_status", request.clone(), true).await;
    assert_eq!(unowned["error"]["code"], -32603);
    assert_eq!(
        invoke(
            &client,
            "session_set_response_breakpoint",
            json!({"sessionId":id,"enabled":true}),
            true
        )
        .await,
        unowned
    );
    let before = manager.get_session(id, true).await.unwrap();
    let page = invoke(&client, "context_messages_list", request.clone(), false).await;
    assert_eq!(page["messages"].as_array().unwrap().len(), 3);
    assert!(page["nextCursor"].is_null());
    let listing = serde_json::to_string(&page).unwrap();
    assert!(!listing.contains(canary));
    assert!(!listing.contains("private signature"));
    assert_eq!(page["messages"][1]["content"][2]["toolName"], "calculator");
    let reference = page["messages"][1]["reference"].as_str().unwrap();
    let selected = invoke(
        &client,
        "context_message_read",
        json!({"sessionId":id,"reference":reference}),
        false,
    )
    .await;
    let native = manager.read_stored_message(id, reference).await.unwrap();
    assert_eq!(
        selected["message"],
        serde_json::to_value(native.message).unwrap()
    );
    assert_eq!(selected["reference"], reference);
    let instructions = invoke(&client, "context_instructions_read", request.clone(), false).await;
    assert_eq!(instructions["systemPromptOverride"], "");
    assert_eq!(
        instructions["systemPromptExtras"],
        json!([{"key":"zeta","text":canary},{"key":"alpha","text":"second"}])
    );
    assert_eq!(
        invoke(&client, "session_status", request.clone(), true).await,
        unowned
    );
    assert_eq!(
        serde_json::to_value(manager.get_session(id, true).await.unwrap()).unwrap(),
        serde_json::to_value(before).unwrap()
    );
    let missing = invoke(
        &client,
        "context_message_read",
        json!({"sessionId":id,"reference":"9223372036854775807"}),
        true,
    )
    .await;
    assert_eq!(
        missing["error"],
        serde_json::to_value(agent_client_protocol::Error::resource_not_found(Some(
            "9223372036854775807".into()
        )))
        .unwrap()
    );

    services.touch_session(id).await;
    let running = invoke(&client, "session_status", request.clone(), false).await;
    assert_eq!(running["phase"], "running");
    assert_eq!(running["heldInput"], false);
    assert!(running["activeRunId"].is_null());
    assert_eq!(running["pauseAfterResponse"], false);
    assert_eq!(running.get("responseReferences"), Some(&Value::Null));
    let armed = invoke(
        &client,
        "session_set_response_breakpoint",
        json!({"sessionId":id,"enabled":true}),
        false,
    )
    .await;
    assert_eq!(armed["pauseAfterResponse"], true);
    assert_eq!(armed["phase"], "running");
    assert_eq!(armed.get("responseReferences"), Some(&Value::Null));
    assert_eq!(
        invoke(&client, "session_status", request.clone(), false).await,
        armed
    );
    assert_eq!(
        invoke(
            &client,
            "session_set_response_breakpoint",
            json!({"sessionId":id,"enabled":false}),
            false
        )
        .await,
        running
    );
    let edit = json!({"sessionId":id,"operations":[],"instructions":{"systemPromptOverride":null,"systemPromptExtras":[{"key":"zeta","text":"edited"},{"key":"alpha","text":"last"}]}});
    assert_eq!(
        invoke(&client, "context_edit", edit.clone(), true).await["error"]["code"],
        -32600
    );
    let paused = invoke(&client, "session_pause", request.clone(), false).await;
    assert_eq!(paused["phase"], "paused");
    assert_eq!(
        invoke(&client, "session_pause", request.clone(), false).await,
        paused
    );
    for malformed in [
        json!({"sessionId":id,"operations":[],"instructions":null}),
        json!({"sessionId":id,"operations":[],"extra":canary}),
        json!({"sessionId":id,"operations":[{"op":"insert","message":{"role":canary,"content":[],"userVisible":true,"agentVisible":true}}]}),
        json!({"sessionId":id,"operations":[{"op":"insert","message":{"role":"user","content":[{"type":"text","text":{"private":canary}}],"userVisible":true,"agentVisible":true}}]}),
    ] {
        let failure = call(&client, "context_edit", malformed).await;
        assert!(!serde_json::to_string(&failure).unwrap().contains(canary));
        assert_eq!(payload(failure, true)["error"]["code"], -32602);
    }
    let result = invoke(&client, "context_edit", edit, false).await;
    assert_eq!(result, json!({"sessionId":id,"results":[]}));
    let instructions = invoke(&client, "context_instructions_read", request.clone(), false).await;
    assert!(instructions["systemPromptOverride"].is_null());
    assert_eq!(
        instructions["systemPromptExtras"],
        json!([{"key":"zeta","text":"edited"},{"key":"alpha","text":"last"}])
    );
    assert_eq!(
        invoke(&client, "session_status", request.clone(), false).await,
        paused
    );
    for (arguments, code) in [
        (
            json!({"sessionId":id,"reference":"bad","inputReferences":[]}),
            -32602,
        ),
        (
            json!({"sessionId":id,"reference":reference,"inputReferences":[reference,format!("+{reference}")]}),
            -32602,
        ),
        (
            json!({"sessionId":id,"reference":reference,"inputReferences":[]}),
            -32600,
        ),
    ] {
        assert_eq!(
            invoke(&client, "context_recalculate", arguments, true).await["error"]["code"],
            code
        );
    }
    assert_eq!(
        invoke(&client, "context_compact", request.clone(), true).await["error"]["code"],
        -32603
    );
    assert_eq!(
        invoke(&client, "session_status", request.clone(), false).await,
        paused
    );
    assert_eq!(
        invoke(&client, "session_resume", request.clone(), false).await,
        running
    );
    assert_eq!(
        invoke(&client, "session_resume", request, false).await,
        running
    );
    client.cancel().await.unwrap();
    tokio::time::timeout(Duration::from_secs(10), server)
        .await
        .unwrap()
        .unwrap();
}

struct HeldSummary {
    entered: Arc<tokio::sync::Notify>,
    release: tokio_util::sync::CancellationToken,
    calls: std::sync::atomic::AtomicUsize,
}

#[async_trait::async_trait]
impl goose::providers::base::Provider for HeldSummary {
    fn get_name(&self) -> &str {
        "held-management-summary"
    }

    async fn stream(
        &self,
        _model: &goose_providers::model::ModelConfig,
        _system: &str,
        _messages: &[Message],
        tools: &[rmcp::model::Tool],
    ) -> Result<goose::providers::base::MessageStream, goose_providers::errors::ProviderError> {
        assert!(tools.is_empty());
        self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.entered.notify_one();
        self.release.cancelled().await;
        Ok(goose::providers::base::stream_from_single_message(
            Message::assistant().with_text("legacy management summary"),
            goose_providers::conversation::token_usage::ProviderUsage::new(
                "management-model".into(),
                goose_providers::conversation::token_usage::Usage::new(Some(20), Some(5), Some(25)),
            ),
        ))
    }
}

async fn legacy_result(response: reqwest::Response) -> Value {
    let text = response.error_for_status().unwrap().text().await.unwrap();
    let response: Value = text
        .lines()
        .filter_map(|line| line.strip_prefix("data:"))
        .find_map(|data| serde_json::from_str(data).ok())
        .expect("missing JSON-RPC response in legacy SSE body");
    assert!(response.get("error").is_none(), "{response}");
    response["result"].clone()
}

async fn guarded<T>(future: impl std::future::Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(10), future)
        .await
        .unwrap()
}

async fn legacy_tool(request: reqwest::RequestBuilder, id: u64, name: &str, args: Value) -> Value {
    let response = request
        .json(&json!({"jsonrpc":"2.0","id":id,"method":"tools/call",
            "params":{"name":name,"arguments":args}}))
        .send()
        .await
        .unwrap();
    let result: CallToolResult = serde_json::from_value(legacy_result(response).await).unwrap();
    let failed = result.is_error.unwrap();
    payload(result, failed)
}

async fn legacy_session_survives_idle_expiry(blocked: bool) {
    use goose::acp::server::AcpBuiltinSelection;
    use goose::acp::server_factory::{AcpServer, AcpServerFactoryConfig};
    use goose::acp::transport::{create_authenticated_management_router, AcpHttpOptions};
    use rmcp::transport::streamable_http_server::session::local::SessionConfig;
    use tokio_util::sync::CancellationToken;

    let root = tempfile::tempdir().unwrap();
    let manager = Arc::new(SessionManager::new(root.path().join("goose")));
    let stored = manager
        .create_session(
            root.path().into(),
            "legacy MCP".into(),
            SessionType::User,
            GooseMode::Auto,
        )
        .await
        .unwrap();
    for message in [
        Message::user().with_text("source task"),
        Message::assistant().with_text("source reply"),
    ] {
        manager.add_message(&stored.id, &message).await.unwrap();
    }
    let mut config = StateMachineServicesConfig::new(
        manager.clone(),
        Arc::new(PermissionManager::new(root.path().join("config"))),
        None,
        true,
        GoosePlatform::GooseCli,
    );
    config.hooks = Some(HookManager::default());
    let services = StateMachineServices::with_config(config);
    let release = CancellationToken::new();
    let _release_on_exit = release.clone().drop_guard();
    let provider = Arc::new(HeldSummary {
        entered: Arc::new(tokio::sync::Notify::new()),
        release: release.clone(),
        calls: std::sync::atomic::AtomicUsize::new(0),
    });
    services
        .update_provider(
            provider.clone(),
            goose_providers::model::ModelConfig::new("management-model"),
            &stored.id,
        )
        .await
        .unwrap();
    let server = Arc::new(
        AcpServer::new(AcpServerFactoryConfig {
            builtins: AcpBuiltinSelection::default(),
            config_dir: root.path().join("goose"),
            goose_platform: GoosePlatform::GooseCli,
            additional_source_roots: vec![],
            session_cwd: None,
            enable_scheduler: false,
        })
        .without_platform_tools(),
    );
    let cancellation = CancellationToken::new();
    let _cancel_on_exit = cancellation.clone().drop_guard();
    let router = create_authenticated_management_router(
        server,
        ManagementMcp::new(services.clone()),
        "legacy-secret".into(),
        AcpHttpOptions::default(),
        cancellation,
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}/mcp", listener.local_addr().unwrap());
    let owner = AbortOnDropHandle::new(tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    }));
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let base_request = || {
        client
            .post(&endpoint)
            .header("X-Secret-Key", "legacy-secret")
            .header("Accept", "application/json, text/event-stream")
    };
    let initialized = guarded(base_request().json(&json!({"jsonrpc":"2.0","id":1,"method":"initialize",
        "params":{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"legacy-test","version":"1"}}}))
        .send()).await.unwrap().error_for_status().unwrap();
    let session = initialized.headers()["mcp-session-id"].clone();
    assert_eq!(
        guarded(legacy_result(initialized)).await["protocolVersion"],
        "2025-03-26"
    );
    let request = || {
        base_request()
            .header("Mcp-Session-Id", session.clone())
            .header("Mcp-Protocol-Version", "2025-03-26")
    };
    guarded(
        request()
            .json(&json!({"jsonrpc":"2.0","method":"notifications/initialized"}))
            .send(),
    )
    .await
    .unwrap()
    .error_for_status()
    .unwrap();
    let args = json!({"sessionId":stored.id});
    let page = guarded(legacy_tool(
        request(),
        2,
        "context_messages_list",
        args.clone(),
    ))
    .await;
    let inputs: Vec<_> = page["messages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["reference"].clone())
        .collect();
    let error = guarded(legacy_tool(request(), 3, "session_status", args.clone())).await;
    assert_eq!(error["error"]["code"], -32603);
    services.touch_session(&stored.id).await;
    assert_eq!(
        guarded(legacy_tool(request(), 4, "session_pause", args.clone())).await["phase"],
        "paused"
    );
    if !blocked {
        tokio::time::pause();
        tokio::time::advance(SessionConfig::DEFAULT_KEEP_ALIVE + Duration::from_secs(1)).await;
        tokio::task::yield_now().await;
        tokio::time::resume();
        assert_eq!(
            guarded(legacy_tool(request(), 5, "session_status", args.clone())).await["phase"],
            "paused"
        );
    }
    let compact = AbortOnDropHandle::new(tokio::spawn(legacy_tool(
        request(),
        6,
        "context_compact",
        args.clone(),
    )));
    tokio::time::timeout(Duration::from_secs(10), provider.entered.notified())
        .await
        .unwrap();
    if blocked {
        tokio::time::pause();
        tokio::time::advance(SessionConfig::DEFAULT_KEEP_ALIVE + Duration::from_secs(1)).await;
        tokio::task::yield_now().await;
        tokio::time::resume();
    }
    release.cancel();
    let receipt = guarded(compact).await.unwrap();
    assert_eq!(receipt["sessionId"], stored.id);
    assert_eq!(receipt["inputReferences"], json!(inputs));
    let reference = receipt["reference"].as_str().unwrap();
    assert_eq!(reference, reference.parse::<i64>().unwrap().to_string());
    let read = guarded(legacy_tool(
        request(),
        7,
        "context_message_read",
        json!({"sessionId":stored.id,"reference":reference}),
    ))
    .await;
    assert_eq!(
        read["message"],
        serde_json::to_value(
            manager
                .read_stored_message(&stored.id, reference)
                .await
                .unwrap()
                .message
        )
        .unwrap()
    );
    assert!(read.to_string().contains("legacy management summary"));
    assert_eq!(provider.calls.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert_eq!(
        manager
            .list_stored_messages(&stored.id, None, 100)
            .await
            .unwrap()
            .messages
            .iter()
            .filter(|message| message
                .message
                .as_concat_text()
                .contains("legacy management summary"))
            .count(),
        1
    );
    guarded(
        client
            .delete(&endpoint)
            .header("X-Secret-Key", "legacy-secret")
            .header("Mcp-Session-Id", session)
            .header("Mcp-Protocol-Version", "2025-03-26")
            .send(),
    )
    .await
    .unwrap()
    .error_for_status()
    .unwrap();
    owner.abort();
    assert!(owner.await.unwrap_err().is_cancelled());
}

#[tokio::test(flavor = "current_thread")]
async fn legacy_http_tools_survive_idle_session_expiry() {
    legacy_session_survives_idle_expiry(false).await;
}

#[tokio::test(flavor = "current_thread")]
async fn legacy_http_compaction_survives_idle_session_expiry() {
    legacy_session_survives_idle_expiry(true).await;
}

#[tokio::test]
async fn abandoned_combined_owner_closes_the_owned_mcp_stream() {
    use goose::acp::server::{serve_with_http, AcpBuiltinSelection};
    use goose::acp::server_factory::{AcpServer, AcpServerFactoryConfig};
    use tokio_util::compat::{TokioAsyncReadCompatExt, TokioAsyncWriteCompatExt};

    tokio::time::timeout(Duration::from_secs(10), async {
        let root = tempfile::tempdir().unwrap();
        let server = Arc::new(
            AcpServer::new(AcpServerFactoryConfig {
                builtins: AcpBuiltinSelection::default(),
                config_dir: root.path().join("goose"),
                goose_platform: GoosePlatform::GooseCli,
                additional_source_roots: vec![],
                session_cwd: None,
                enable_scheduler: false,
            })
            .without_platform_tools(),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/mcp", listener.local_addr().unwrap());
        let (read, _input) = tokio::io::duplex(4096);
        let (_output, write) = tokio::io::duplex(4096);
        let owner = AbortOnDropHandle::new(tokio::spawn(serve_with_http(
            server,
            listener,
            "lifetime-secret".into(),
            read.compat(),
            write.compat_write(),
        )));
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let request = || {
            client
                .post(&endpoint)
                .header("X-Secret-Key", "lifetime-secret")
                .header("Accept", "application/json, text/event-stream")
        };
        let initialized = request()
            .json(&json!({
                "jsonrpc":"2.0", "id":1, "method":"initialize", "params":{
                    "protocolVersion":"2025-03-26", "capabilities":{},
                    "clientInfo":{"name":"lifetime-test","version":"1"}
                }
            }))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
        let session = initialized.headers()["mcp-session-id"].clone();
        assert!(initialized
            .text()
            .await
            .unwrap()
            .contains("goose-management"));
        request()
            .header("Mcp-Session-Id", session.clone())
            .header("Mcp-Protocol-Version", "2025-03-26")
            .json(&json!({"jsonrpc":"2.0","method":"notifications/initialized"}))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
        let mut stream = client
            .get(&endpoint)
            .header("X-Secret-Key", "lifetime-secret")
            .header("Mcp-Session-Id", session)
            .header("Mcp-Protocol-Version", "2025-03-26")
            .header("Accept", "text/event-stream")
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
        assert!(stream.chunk().await.unwrap().is_some());
        owner.abort();
        assert!(owner.await.unwrap_err().is_cancelled());
        while let Ok(Some(_)) = stream.chunk().await {}
    })
    .await
    .unwrap();
}
