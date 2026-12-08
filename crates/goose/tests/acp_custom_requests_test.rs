#![recursion_limit = "256"]
#[allow(dead_code)]
#[path = "acp_common_tests/mod.rs"]
mod common_tests;

use agent_client_protocol::schema::v1::{
    ContentBlock, McpServer, McpServerHttp, PromptRequest, SessionUpdate, StopReason, TextContent,
};
use common_tests::fixtures::server::AcpServerConnection;
use common_tests::fixtures::{
    run_test, send_custom, Connection, PermissionDecision, Session, SessionData,
    TestConnectionConfig,
};
use goose::acp::server::AcpProviderFactory;
use goose::providers::base::{MessageStream, Provider};
use goose_providers::errors::ProviderError;
use goose_providers::model::ModelConfig;
use goose_test_support::{EnforceSessionId, IgnoreSessionId, McpFixture, FAKE_CODE};
use serial_test::serial;
use std::path::PathBuf;
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use common_tests::fixtures::OpenAiFixture;

const DEFAULT_ACP_TEST_CONFIG: &str =
    "GOOSE_MODEL: gpt-4o\nGOOSE_PROVIDER: openai\nGOOSE_DISABLE_KEYRING: true\n";

static ACP_CONFIG_ROOT: LazyLock<tempfile::TempDir> =
    LazyLock::new(|| tempfile::tempdir().unwrap());

fn write_acp_global_config(contents: &str) -> PathBuf {
    std::env::set_var("GOOSE_PATH_ROOT", ACP_CONFIG_ROOT.path());
    std::env::set_var("GOOSE_DISABLE_KEYRING", "1");
    let config_dir = goose::config::paths::Paths::config_dir();
    std::fs::create_dir_all(&config_dir).unwrap();
    let mut contents = contents.to_string();
    if !contents.contains("GOOSE_DISABLE_KEYRING") {
        contents.push_str("GOOSE_DISABLE_KEYRING: true\n");
    }
    std::fs::write(
        config_dir.join(goose::config::base::CONFIG_YAML_NAME),
        contents,
    )
    .unwrap();
    config_dir
}

struct MockProvider {
    name: String,
    recommended_models: Vec<String>,
    supported_models: Result<Vec<String>, ProviderError>,
}

#[async_trait::async_trait]
impl Provider for MockProvider {
    fn get_name(&self) -> &str {
        &self.name
    }

    async fn stream(
        &self,
        _model_config: &ModelConfig,
        _system: &str,
        _messages: &[goose::conversation::message::Message],
        _tools: &[rmcp::model::Tool],
    ) -> Result<MessageStream, ProviderError> {
        unimplemented!()
    }

    async fn fetch_recommended_models(
        &self,
        _toolshim: bool,
    ) -> Result<Vec<String>, ProviderError> {
        Ok(self.recommended_models.clone())
    }

    async fn fetch_supported_models(&self) -> Result<Vec<String>, ProviderError> {
        self.supported_models.clone()
    }
}

fn active_run_id_from_update(update: &SessionUpdate) -> Option<String> {
    let SessionUpdate::SessionInfoUpdate(info) = update else {
        return None;
    };
    info.meta
        .as_ref()?
        .get("goose")?
        .get("activeRunId")?
        .as_str()
        .map(ToString::to_string)
}

fn queued_steer_message_ids(updates: &[SessionUpdate]) -> Vec<String> {
    updates
        .iter()
        .filter_map(|update| {
            let SessionUpdate::SessionInfoUpdate(info) = update else {
                return None;
            };
            info.meta
                .as_ref()?
                .get("goose")?
                .get("queuedSteer")?
                .get("messageId")?
                .as_str()
                .map(ToString::to_string)
        })
        .collect()
}

fn steer_chunk_message_ids(updates: &[SessionUpdate]) -> Vec<String> {
    updates
        .iter()
        .filter_map(|update| {
            let SessionUpdate::UserMessageChunk(chunk) = update else {
                return None;
            };
            let goose = chunk.meta.as_ref()?.get("goose")?;
            goose.get("steer")?.as_bool().filter(|b| *b)?;
            goose.get("messageId")?.as_str().map(ToString::to_string)
        })
        .collect()
}

fn steer_chunk_texts(updates: &[SessionUpdate]) -> Vec<String> {
    updates
        .iter()
        .filter_map(|update| {
            // A steered message is a user message injected mid-run, so it must
            // arrive as a UserMessageChunk (matching the replay path), never an
            // AgentMessageChunk.
            let SessionUpdate::UserMessageChunk(chunk) = update else {
                return None;
            };
            let ContentBlock::Text(text) = &chunk.content else {
                return None;
            };
            let is_steer = chunk
                .meta
                .as_ref()
                .and_then(|m| m.get("goose"))
                .and_then(|g| g.get("steer"))
                .and_then(|s| s.as_bool())
                .unwrap_or(false);
            is_steer.then(|| text.text.clone())
        })
        .collect()
}

fn collect_agent_text(updates: &[SessionUpdate]) -> String {
    updates
        .iter()
        .filter_map(|update| match update {
            SessionUpdate::AgentMessageChunk(chunk) => match &chunk.content {
                ContentBlock::Text(text) => Some(text.text.as_str()),
                _ => None,
            },
            _ => None,
        })
        .collect()
}

#[test]
#[serial]
fn test_custom_get_tools() {
    write_acp_global_config(DEFAULT_ACP_TEST_CONFIG);
    run_test(async move {
        let openai = OpenAiFixture::new(vec![], Arc::new(EnforceSessionId::default())).await;
        let mut conn = AcpServerConnection::new(TestConnectionConfig::default(), openai).await;

        let SessionData { session, .. } = conn.new_session().await.unwrap();
        let session_id = session.session_id().0.clone();

        let result = send_custom(
            conn.cx(),
            "_goose/unstable/tools/list",
            serde_json::json!({ "sessionId": session_id }),
        )
        .await;
        assert!(result.is_ok(), "expected ok, got: {:?}", result);

        let response = result.unwrap();
        let tools = response.get("tools").expect("missing 'tools' field");
        assert!(tools.is_array(), "tools should be array");
    });
}

#[test]
#[serial]
#[cfg(feature = "live-voice")]
fn test_live_voice_availability_is_bound_to_an_accessible_main_session() {
    let _guard = env_lock::lock_env([
        ("GOOSE_LIVE_VOICE_ENABLED", None::<&str>),
        ("OPENAI_API_KEY", None::<&str>),
    ]);
    write_acp_global_config(DEFAULT_ACP_TEST_CONFIG);

    run_test(async move {
        let openai = OpenAiFixture::new(vec![], Arc::new(EnforceSessionId::default())).await;
        let mut conn = AcpServerConnection::new(TestConnectionConfig::default(), openai).await;
        let SessionData { session, .. } = conn.new_session().await.unwrap();
        let disabled = send_custom(
            conn.cx(),
            "_goose/unstable/session/live-voice/availability",
            serde_json::json!({
                "sessionId": session.session_id().0
            }),
        )
        .await
        .unwrap();
        assert_eq!(disabled["status"], "unavailable");
        assert_eq!(disabled["message"], "Live voice is disabled");

        send_custom(
            conn.cx(),
            "_goose/unstable/config/upsert",
            serde_json::json!({
                "key": "GOOSE_LIVE_VOICE_ENABLED",
                "value": true,
                "isSecret": false
            }),
        )
        .await
        .unwrap();
        send_custom(
            conn.cx(),
            "_goose/unstable/config/upsert",
            serde_json::json!({
                "key": "OPENAI_API_KEY",
                "value": "test-live-key",
                "isSecret": true
            }),
        )
        .await
        .unwrap();

        let response = send_custom(
            conn.cx(),
            "_goose/unstable/session/live-voice/availability",
            serde_json::json!({
                "sessionId": session.session_id().0
            }),
        )
        .await
        .unwrap();
        assert_eq!(response["status"], "ready");
        assert_eq!(response["message"], "Start Live voice");

        let inaccessible = send_custom(
            conn.cx(),
            "_goose/unstable/session/live-voice/availability",
            serde_json::json!({
                "sessionId": "not-loaded-on-this-connection"
            }),
        )
        .await;
        assert!(inaccessible.is_err());
    });
}

#[test]
#[serial]
#[cfg(feature = "live-voice")]
fn failed_voice_start_does_not_make_a_stored_session_live_for_management() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let _guard = env_lock::lock_env([
        ("GOOSE_LIVE_VOICE_ENABLED", None::<&str>),
        ("OPENAI_API_KEY", None::<&str>),
    ]);
    write_acp_global_config(DEFAULT_ACP_TEST_CONFIG);
    run_test(async {
        let data_root = tempfile::tempdir().unwrap();
        let cwd = tempfile::tempdir().unwrap();
        let stored = seed_policy_session(data_root.path(), cwd.path()).await;
        let activations = Arc::new(AtomicUsize::new(0));
        let observed = activations.clone();
        let provider_factory: AcpProviderFactory = Arc::new(move |_| {
            observed.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { anyhow::bail!("stored session must remain inactive") })
        });
        let conn = AcpServerConnection::new(
            TestConnectionConfig {
                data_root: data_root.path().to_path_buf(),
                provider_factory: Some(provider_factory),
                platform_tools_enabled: false,
                ..Default::default()
            },
            OpenAiFixture::new(vec![], Arc::new(IgnoreSessionId)).await,
        )
        .await;
        send_custom(
            conn.cx(),
            "_goose/unstable/session/live-voice/start",
            serde_json::json!({"sessionId": stored.id, "offerSdp": "offer"}),
        )
        .await
        .expect_err("disabled voice cannot reserve this stored session");
        for operation in ["status", "pause", "resume"] {
            let error = send_custom(
                conn.cx(),
                &format!("_goose/unstable/session/control/{operation}"),
                serde_json::json!({"sessionId": stored.id}),
            )
            .await
            .expect_err("failed reservation must not establish runtime ownership");
            assert!(error.to_string().contains("not owned by the live runtime"));
        }
        assert_eq!(activations.load(Ordering::SeqCst), 0);
    });
}

#[test]
#[serial]
fn test_custom_get_extensions() {
    let config_key = "test-stdio-acp-mutation-flow";
    let _guard = env_lock::lock_env([("EXTENSIONS", None::<&str>)]);
    write_acp_global_config(DEFAULT_ACP_TEST_CONFIG);

    run_test(async move {
        let openai = OpenAiFixture::new(vec![], Arc::new(EnforceSessionId::default())).await;
        let conn = AcpServerConnection::new(TestConnectionConfig::default(), openai).await;

        let add_result = send_custom(
            conn.cx(),
            "_goose/unstable/config/extensions/add",
            serde_json::json!({
                "enabled": true,
                "extension": {
                    "type": "mcp",
                    "description": "Test stdio",
                    "envKeys": ["SECRET_TOKEN"],
                    "timeout": 42,
                    "server": {
                        "type": "stdio",
                        "name": config_key,
                        "command": "test-command",
                        "args": ["--flag", "value"],
                        "env": [
                            { "name": "INLINE_TOKEN", "value": "inline-secret" }
                        ]
                    }
                }
            }),
        )
        .await;
        assert!(add_result.is_ok(), "expected ok, got: {:?}", add_result);
        let stored_inline_token = goose::config::Config::global()
            .get_secret::<String>("INLINE_TOKEN")
            .expect("inline env should be saved as a secret");
        assert!(
            stored_inline_token == "inline-secret",
            "inline env secret was not saved correctly"
        );

        let list_extension = || async {
            let result = send_custom(
                conn.cx(),
                "_goose/unstable/config/extensions/list",
                serde_json::json!({}),
            )
            .await;
            assert!(result.is_ok(), "expected ok, got: {:?}", result);

            let response = result.unwrap();
            let extensions = response
                .get("extensions")
                .and_then(|extensions| extensions.as_array())
                .expect("extensions should be an array");
            extensions
                .iter()
                .find(|entry| entry["configKey"] == config_key)
                .cloned()
        };

        let entry = list_extension()
            .await
            .unwrap_or_else(|| panic!("missing added extension entry"));
        assert_eq!(entry["enabled"], true);
        assert_eq!(entry["configKey"], config_key);

        let extension = &entry["extension"];
        assert_eq!(extension["type"], "mcp");
        assert_eq!(
            extension["envKeys"],
            serde_json::json!(["SECRET_TOKEN", "INLINE_TOKEN"])
        );
        assert_eq!(extension["description"], "Test stdio");
        assert_eq!(extension["timeout"], 42);
        assert!(extension.get("socket").is_none());

        let server = &extension["server"];
        assert_eq!(server["name"], config_key);
        assert_eq!(server["command"], "test-command");
        assert_eq!(server["args"], serde_json::json!(["--flag", "value"]));
        assert_eq!(server["env"], serde_json::json!([]));

        let set_enabled_result = send_custom(
            conn.cx(),
            "_goose/unstable/config/extensions/set-enabled",
            serde_json::json!({
                "configKey": config_key,
                "enabled": false,
            }),
        )
        .await;
        assert!(
            set_enabled_result.is_ok(),
            "expected ok, got: {:?}",
            set_enabled_result
        );

        let entry = list_extension()
            .await
            .unwrap_or_else(|| panic!("missing disabled extension entry"));
        assert_eq!(entry["enabled"], false);

        let remove_result = send_custom(
            conn.cx(),
            "_goose/unstable/config/extensions/remove",
            serde_json::json!({
                "configKey": config_key,
            }),
        )
        .await;
        assert!(
            remove_result.is_ok(),
            "expected ok, got: {:?}",
            remove_result
        );

        assert!(
            list_extension().await.is_none(),
            "removed extension should not be listed"
        );
    });
}

#[test]
#[serial]
fn test_custom_session_extensions_add_list_remove() {
    let extension_name = "summarize";
    let _guard = env_lock::lock_env([("EXTENSIONS", None::<&str>)]);
    write_acp_global_config(DEFAULT_ACP_TEST_CONFIG);

    run_test(async move {
        let openai = OpenAiFixture::new(vec![], Arc::new(EnforceSessionId::default())).await;
        let mut conn = AcpServerConnection::new(TestConnectionConfig::default(), openai).await;

        let SessionData { session, .. } = conn.new_session().await.unwrap();
        let session_id = session.session_id().0.clone();

        let list_extension = || async {
            let result = send_custom(
                conn.cx(),
                "_goose/unstable/session/extensions/list",
                serde_json::json!({ "sessionId": session_id.clone() }),
            )
            .await;
            assert!(result.is_ok(), "expected ok, got: {:?}", result);

            let response = result.unwrap();
            let extensions = response
                .get("extensions")
                .and_then(|extensions| extensions.as_array())
                .expect("extensions should be an array");
            extensions
                .iter()
                .find(|entry| entry["extension"]["name"] == extension_name)
                .cloned()
        };

        assert!(
            list_extension().await.is_none(),
            "{extension_name} should not be enabled before add"
        );

        let add_result = send_custom(
            conn.cx(),
            "_goose/unstable/session/extensions/add",
            serde_json::json!({
                "sessionId": session_id.clone(),
                "extension": {
                    "type": "platform",
                    "name": extension_name,
                    "description": "Load files/directories and get an LLM summary in a single call",
                    "displayName": "Summarize",
                    "bundled": true
                }
            }),
        )
        .await;
        assert!(add_result.is_ok(), "expected ok, got: {:?}", add_result);

        let entry = list_extension()
            .await
            .unwrap_or_else(|| panic!("missing added session extension"));
        assert_eq!(entry["extensionKey"], extension_name);
        let extension = &entry["extension"];
        assert_eq!(extension["type"], "platform");
        assert_eq!(extension["name"], extension_name);

        let unknown_remove_result = send_custom(
            conn.cx(),
            "_goose/unstable/session/extensions/remove",
            serde_json::json!({
                "sessionId": session_id.clone(),
                "extensionKey": "missing-extension",
            }),
        )
        .await;
        assert_eq!(
            unknown_remove_result.unwrap_err(),
            agent_client_protocol::Error::invalid_params()
                .data("Extension 'missing-extension' not found")
        );
        assert!(
            list_extension().await.is_some(),
            "unknown key must not remove another extension"
        );

        let remove_result = send_custom(
            conn.cx(),
            "_goose/unstable/session/extensions/remove",
            serde_json::json!({
                "sessionId": session_id.clone(),
                "extensionKey": extension_name,
            }),
        )
        .await;
        assert!(
            remove_result.is_ok(),
            "expected ok, got: {:?}",
            remove_result
        );

        assert!(
            list_extension().await.is_none(),
            "removed session extension should not be listed"
        );
    });
}

#[test]
#[serial]
fn test_custom_prompt_methods() {
    let _guard = env_lock::lock_env([("EXTENSIONS", None::<&str>)]);
    write_acp_global_config(DEFAULT_ACP_TEST_CONFIG);

    run_test(async move {
        let openai = OpenAiFixture::new(vec![], Arc::new(EnforceSessionId::default())).await;
        let conn = AcpServerConnection::new(TestConnectionConfig::default(), openai).await;

        let list_response = send_custom(
            conn.cx(),
            "_goose/unstable/config/prompts/list",
            serde_json::json!({}),
        )
        .await
        .expect("list prompts should succeed");
        let prompts = list_response["prompts"]
            .as_array()
            .expect("prompts should be an array");
        assert!(
            prompts.iter().any(|prompt| prompt["name"] == "system.md"),
            "system.md should be listed"
        );

        let get_response = send_custom(
            conn.cx(),
            "_goose/unstable/config/prompts/get",
            serde_json::json!({ "name": "system.md" }),
        )
        .await
        .expect("get prompt should succeed");
        assert_eq!(get_response["name"], "system.md");
        assert!(get_response["content"]
            .as_str()
            .is_some_and(|s| !s.is_empty()));
        assert_eq!(get_response["isCustomized"], false);

        let content = "custom acp system prompt";
        let save_response = send_custom(
            conn.cx(),
            "_goose/unstable/config/prompts/save",
            serde_json::json!({ "name": "system.md", "content": content }),
        )
        .await
        .expect("save prompt should succeed");
        assert_eq!(save_response["message"], "Saved prompt: system.md");

        let get_response = send_custom(
            conn.cx(),
            "_goose/unstable/config/prompts/get",
            serde_json::json!({ "name": "system.md" }),
        )
        .await
        .expect("get saved prompt should succeed");
        assert_eq!(get_response["content"], content);
        assert_eq!(get_response["isCustomized"], true);

        let reset_response = send_custom(
            conn.cx(),
            "_goose/unstable/config/prompts/reset",
            serde_json::json!({ "name": "system.md" }),
        )
        .await
        .expect("reset prompt should succeed");
        assert_eq!(
            reset_response["message"],
            "Reset prompt to default: system.md"
        );

        let get_response = send_custom(
            conn.cx(),
            "_goose/unstable/config/prompts/get",
            serde_json::json!({ "name": "system.md" }),
        )
        .await
        .expect("get reset prompt should succeed");
        assert_eq!(get_response["isCustomized"], false);
        assert_ne!(get_response["content"], content);

        let missing = send_custom(
            conn.cx(),
            "_goose/unstable/config/prompts/get",
            serde_json::json!({ "name": "missing.md" }),
        )
        .await
        .expect_err("unknown prompt should fail");
        assert_eq!(
            missing.code,
            agent_client_protocol::ErrorCode::InvalidParams
        );
    });
}

#[test]
#[serial]
fn test_steer_session_adds_input_to_active_prompt() {
    write_acp_global_config(DEFAULT_ACP_TEST_CONFIG);
    run_test(async move {
        // Two-turn exchange: the first turn ends the turn with plain text. A
        // steer queued before the turn ends keeps the loop alive (it flips
        // `exit_chat` back to false), so a second provider request fires whose
        // body must now contain the steered text.
        let openai = OpenAiFixture::with_response_delay(
            vec![
                (
                    "start work".to_string(),
                    include_str!("acp_test_data/openai_steer_first.txt"),
                ),
                (
                    "steer while active".to_string(),
                    include_str!("acp_test_data/openai_steer_second.txt"),
                ),
            ],
            Arc::new(IgnoreSessionId),
            Duration::from_millis(500),
        )
        .await;
        let mut conn = AcpServerConnection::new(TestConnectionConfig::default(), openai).await;

        let SessionData { session, .. } = conn.new_session().await.unwrap();
        let session_id = session.session_id().0.to_string();
        let acp_session_id = session.session_id().clone();

        let mut prompt = Box::pin(
            conn.cx()
                .send_request(PromptRequest::new(
                    acp_session_id,
                    vec![ContentBlock::Text(TextContent::new("start work"))],
                ))
                .block_task(),
        );
        let mut steer_sent = false;
        let mut steer_message_id: Option<String> = None;
        let mut final_response = None;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);

        while tokio::time::Instant::now() < deadline {
            tokio::select! {
                response = &mut prompt => {
                    final_response = Some(response.unwrap());
                    break;
                }
                _ = tokio::time::sleep(Duration::from_millis(10)), if !steer_sent => {
                    let updates = session.session_updates();
                    if let Some(run_id) = updates.iter().find_map(active_run_id_from_update) {
                        let response = send_custom(
                            conn.cx(),
                            "_goose/unstable/session/steer",
                            serde_json::json!({
                                "sessionId": session_id,
                                "expectedRunId": run_id,
                                "prompt": [
                                    { "type": "text", "text": "steer while active" }
                                ]
                            }),
                        )
                        .await
                        .unwrap();
                        assert_eq!(response["runId"], run_id);
                        let mid = response["messageId"].as_str();
                        assert!(
                            mid.is_some_and(|id| !id.is_empty()),
                            "steer response must return a messageId for correlation, got: {response:?}"
                        );
                        steer_message_id = mid.map(ToString::to_string);
                        steer_sent = true;
                    }
                }
            }
        }

        let response = final_response.expect("prompt did not complete");
        assert_eq!(response.stop_reason, StopReason::EndTurn);
        assert!(steer_sent, "test never observed an active run id");

        let updates = session.session_updates();
        let agent_text = collect_agent_text(&updates);
        assert!(
            agent_text.contains("saw steer"),
            "expected provider to receive steered input, got: {agent_text:?}"
        );

        // The echoed steer prompt must be marked structurally so the client
        // can locate the boundary without matching user-visible text.
        let steer_chunks = steer_chunk_texts(&updates);
        assert!(
            steer_chunks
                .iter()
                .any(|t| t.contains("steer while active")),
            "expected a chunk marked _meta.goose.steer with the steer text, got: {steer_chunks:?}"
        );

        // The queued steer must be announced (so a UI can show it as pending)
        // and carry the same messageId returned by the steer response and later
        // stamped on the picked-up UserMessageChunk.
        let steer_message_id = steer_message_id.expect("steer response had no messageId");
        let queued_ids = queued_steer_message_ids(&updates);
        assert!(
            queued_ids.contains(&steer_message_id),
            "expected a queuedSteer SessionInfoUpdate with messageId {steer_message_id:?}, got: {queued_ids:?}"
        );
        let picked_up_ids = steer_chunk_message_ids(&updates);
        assert!(
            picked_up_ids.contains(&steer_message_id),
            "picked-up steer chunk must carry the queued messageId {steer_message_id:?} for correlation, got: {picked_up_ids:?}"
        );
    });
}

#[test]
#[serial]
fn test_custom_list_builtin_skill_sources() {
    write_acp_global_config(DEFAULT_ACP_TEST_CONFIG);
    run_test(async move {
        let openai = OpenAiFixture::new(vec![], Arc::new(EnforceSessionId::default())).await;
        let conn = AcpServerConnection::new(TestConnectionConfig::default(), openai).await;

        let response = send_custom(
            conn.cx(),
            "_goose/unstable/sources/list",
            serde_json::json!({ "type": "builtinSkill" }),
        )
        .await
        .expect("builtin skill sources list should succeed");
        let sources = response
            .get("sources")
            .and_then(|value| value.as_array())
            .expect("missing sources array");
        let builtin = sources
            .iter()
            .find(|source| source.get("name") == Some(&serde_json::json!("goose-doc-guide")))
            .expect("expected goose-doc-guide builtin skill");

        assert_eq!(
            builtin.get("type"),
            Some(&serde_json::json!("builtinSkill"))
        );
        assert_eq!(builtin.get("global"), Some(&serde_json::json!(true)));
        assert_eq!(
            builtin.get("path"),
            Some(&serde_json::json!("builtin://skills/goose-doc-guide"))
        );
    });
}

#[test]
#[serial]
fn test_custom_provider_inventory_includes_metadata() {
    write_acp_global_config(DEFAULT_ACP_TEST_CONFIG);
    run_test(async {
        let openai = OpenAiFixture::new(vec![], Arc::new(EnforceSessionId::default())).await;
        let conn = AcpServerConnection::new(TestConnectionConfig::default(), openai).await;

        let response = send_custom(
            conn.cx(),
            "_goose/unstable/providers/list",
            serde_json::json!({}),
        )
        .await
        .expect("provider inventory should succeed");
        let providers = response
            .get("entries")
            .and_then(|value| value.as_array())
            .expect("missing entries array");
        let openai = providers
            .iter()
            .find(|provider| provider.get("providerId") == Some(&serde_json::json!("openai")))
            .expect("expected openai inventory entry");

        assert!(openai.get("providerName").is_some(), "missing providerName");
        assert!(openai.get("description").is_some(), "missing description");
        assert!(openai.get("defaultModel").is_some(), "missing defaultModel");
        assert!(openai.get("providerType").is_some(), "missing providerType");
        assert!(openai.get("configKeys").is_some(), "missing configKeys");
        assert!(openai.get("setupSteps").is_some(), "missing setupSteps");
    });
}

#[test]
#[serial]
fn test_custom_preferences_read_save() {
    let config_dir = write_acp_global_config(
        "GOOSE_MODEL: gpt-4o\nGOOSE_PROVIDER: openai\nGOOSE_AUTO_COMPACT_THRESHOLD: 0.7\nGOOSE_THINKING_EFFORT: high\nVOICE_AUTO_SUBMIT_PHRASES: send it\n",
    );

    run_test(async move {
        let openai = OpenAiFixture::new(vec![], Arc::new(EnforceSessionId::default())).await;
        let config = TestConnectionConfig {
            data_root: config_dir,
            ..Default::default()
        };
        let conn = AcpServerConnection::new(config, openai).await;

        let response = send_custom(
            conn.cx(),
            "_goose/unstable/preferences/read",
            serde_json::json!({
                "keys": [
                    "autoCompactThreshold",
                    "gooseThinkingEffort",
                    "voiceAutoSubmitPhrases",
                    "voiceDictationPreferredMic"
                ],
            }),
        )
        .await
        .expect("preferences read should succeed");
        assert_eq!(
            response.get("values"),
            Some(&serde_json::json!([
                { "key": "autoCompactThreshold", "value": 0.7 },
                { "key": "gooseThinkingEffort", "value": "high" },
                { "key": "voiceAutoSubmitPhrases", "value": "send it" },
                { "key": "voiceDictationPreferredMic", "value": null },
            ]))
        );

        send_custom(
            conn.cx(),
            "_goose/unstable/preferences/save",
            serde_json::json!({
                "values": [
                    { "key": "gooseThinkingEffort", "value": "disabled" },
                    { "key": "voiceDictationProvider", "value": "__disabled__" },
                    { "key": "voiceDictationPreferredMic", "value": "mic-1" }
                ],
            }),
        )
        .await
        .expect("preferences save should succeed");

        let response = send_custom(
            conn.cx(),
            "_goose/unstable/preferences/read",
            serde_json::json!({
                "keys": ["gooseThinkingEffort", "voiceDictationProvider", "voiceDictationPreferredMic"],
            }),
        )
        .await
        .expect("preferences read after save should succeed");
        assert_eq!(
            response.get("values"),
            Some(&serde_json::json!([
                { "key": "gooseThinkingEffort", "value": "off" },
                { "key": "voiceDictationProvider", "value": "__disabled__" },
                { "key": "voiceDictationPreferredMic", "value": "mic-1" },
            ]))
        );
    });
}

#[test]
#[serial]
fn test_custom_preferences_save_rejects_invalid_values() {
    write_acp_global_config(DEFAULT_ACP_TEST_CONFIG);
    run_test(async {
        let openai = OpenAiFixture::new(vec![], Arc::new(EnforceSessionId::default())).await;
        let conn = AcpServerConnection::new(TestConnectionConfig::default(), openai).await;

        let invalid_payloads = [
            serde_json::json!({
                "values": [{ "key": "autoCompactThreshold", "value": 0 }],
            }),
            serde_json::json!({
                "values": [{ "key": "autoCompactThreshold", "value": 1.1 }],
            }),
            serde_json::json!({
                "values": [{ "key": "gooseThinkingEffort", "value": "bogus" }],
            }),
            serde_json::json!({
                "values": [{ "key": "gooseThinkingEffort", "value": ["high"] }],
            }),
            serde_json::json!({
                "values": [{ "key": "voiceAutoSubmitPhrases", "value": ["send"] }],
            }),
            serde_json::json!({
                "values": [{ "key": "voiceDictationProvider", "value": "bogus" }],
            }),
            serde_json::json!({
                "values": [{ "key": "voiceDictationPreferredMic", "value": "" }],
            }),
        ];

        for payload in invalid_payloads {
            let result = send_custom(conn.cx(), "_goose/unstable/preferences/save", payload).await;
            assert!(result.is_err(), "expected invalid params error");
        }

        let result = send_custom(
            conn.cx(),
            "_goose/unstable/preferences/save",
            serde_json::json!({
                "values": [
                    { "key": "voiceDictationPreferredMic", "value": "mic-1" },
                    { "key": "voiceDictationProvider", "value": "bogus" }
                ],
            }),
        )
        .await;
        assert!(result.is_err(), "expected invalid params error");

        let response = send_custom(
            conn.cx(),
            "_goose/unstable/preferences/read",
            serde_json::json!({
                "keys": ["voiceDictationPreferredMic"],
            }),
        )
        .await
        .expect("preferences read should succeed");
        assert_eq!(
            response.get("values"),
            Some(&serde_json::json!([
                { "key": "voiceDictationPreferredMic", "value": null },
            ]))
        );
    });
}

#[test]
#[serial]
fn test_custom_defaults_read() {
    let config_dir = write_acp_global_config(
        "GOOSE_MODEL: claude-3-5-haiku-latest\nGOOSE_PROVIDER: anthropic\n",
    );

    run_test(async move {
        let openai = OpenAiFixture::new(vec![], Arc::new(EnforceSessionId::default())).await;
        let config = TestConnectionConfig {
            data_root: config_dir,
            ..Default::default()
        };
        let conn = AcpServerConnection::new(config, openai).await;

        let response = send_custom(
            conn.cx(),
            "_goose/unstable/defaults/read",
            serde_json::json!({}),
        )
        .await
        .expect("defaults read should succeed");
        assert_eq!(
            response,
            serde_json::json!({
                "providerId": "anthropic",
                "modelId": "claude-3-5-haiku-latest",
            })
        );
    });
}

// Regression test for #10401: a custom model that is not present in a provider's
// (non-exhaustive) inventory must still be accepted when saved as the default from
// a brand-new chat, matching the CLI and in-session model-selection paths where
// custom/unlisted model entry is always allowed (#7255).
#[test]
#[serial]
fn test_custom_defaults_save_allows_unlisted_model() {
    let _env = env_lock::lock_env([("ANTHROPIC_API_KEY", Some("test-key"))]);
    let config_dir = write_acp_global_config(
        "GOOSE_MODEL: claude-3-5-haiku-latest\nGOOSE_PROVIDER: anthropic\n",
    );

    run_test(async move {
        let openai = OpenAiFixture::new(vec![], Arc::new(EnforceSessionId::default())).await;
        let config = TestConnectionConfig {
            data_root: config_dir,
            ..Default::default()
        };
        let conn = AcpServerConnection::new(config, openai).await;

        let response = send_custom(
            conn.cx(),
            "_goose/unstable/defaults/save",
            serde_json::json!({
                "providerId": "anthropic",
                "modelId": "custom-unlisted-model",
            }),
        )
        .await
        .expect("saving an unlisted custom model as the default should succeed");

        assert_eq!(
            response,
            serde_json::json!({
                "providerId": "anthropic",
                "modelId": "custom-unlisted-model",
            })
        );
    });
}

#[test]
#[serial]
fn test_raw_config_and_secret_methods_are_removed() {
    write_acp_global_config(DEFAULT_ACP_TEST_CONFIG);
    run_test(async {
        let openai = OpenAiFixture::new(vec![], Arc::new(EnforceSessionId::default())).await;
        let conn = AcpServerConnection::new(TestConnectionConfig::default(), openai).await;

        for method in [
            "_goose/config/read",
            "_goose/config/upsert",
            "_goose/config/remove",
            "_goose/secret/check",
            "_goose/secret/upsert",
            "_goose/secret/remove",
        ] {
            let result = send_custom(conn.cx(), method, serde_json::json!({})).await;
            assert!(result.is_err(), "{method} should be removed");
        }
    });
}

#[test]
#[serial]
fn test_provider_switching_updates_session_state() {
    let _env = env_lock::lock_env([("ANTHROPIC_API_KEY", Some("test-key"))]);
    write_acp_global_config(DEFAULT_ACP_TEST_CONFIG);
    run_test(async {
        let openai = OpenAiFixture::new(vec![], Arc::new(EnforceSessionId::default())).await;
        let config = TestConnectionConfig {
            current_model: "gpt-4o".to_string(),
            ..Default::default()
        };
        let mut conn = AcpServerConnection::new(config, openai).await;

        let SessionData { session, .. } = conn.new_session().await.unwrap();
        let session_id = session.session_id().0.clone();

        conn.set_config_option(&session_id, "provider", "anthropic")
            .await
            .expect("provider switch to anthropic should succeed");

        conn.set_config_option(&session_id, "provider", "openai")
            .await
            .expect("provider switch to openai should succeed");

        conn.set_config_option(&session_id, "provider", "goose")
            .await
            .expect("provider reset to goose should succeed");
    });
}

#[test]
#[serial]
fn test_custom_unknown_method() {
    write_acp_global_config(DEFAULT_ACP_TEST_CONFIG);
    run_test(async {
        let openai = OpenAiFixture::new(vec![], Arc::new(EnforceSessionId::default())).await;
        let conn = AcpServerConnection::new(TestConnectionConfig::default(), openai).await;

        let result = send_custom(conn.cx(), "_unknown/method", serde_json::json!({})).await;
        assert!(result.is_err(), "expected method_not_found error");
    });
}

#[test]
#[serial]
fn test_custom_provider_supported_models_lists_raw_provider_models() {
    write_acp_global_config(DEFAULT_ACP_TEST_CONFIG);
    run_test(async move {
        let openai = OpenAiFixture::new(vec![], Arc::new(EnforceSessionId::default())).await;
        let provider_factory: AcpProviderFactory = Arc::new(|provider_name| {
            Box::pin(async move {
                Ok(Arc::new(MockProvider {
                    name: provider_name,
                    recommended_models: vec!["canonical-filtered-model".to_string()],
                    supported_models: Ok(vec![
                        "goose-claude-opus-4-8".to_string(),
                        "raw-databricks-endpoint".to_string(),
                    ]),
                }) as Arc<dyn Provider>)
            })
        });
        let conn = AcpServerConnection::new(
            TestConnectionConfig {
                provider_factory: Some(provider_factory),
                ..Default::default()
            },
            openai,
        )
        .await;

        let response = send_custom(
            conn.cx(),
            "_goose/unstable/providers/supported-models/list",
            serde_json::json!({ "providerId": "openai" }),
        )
        .await
        .expect("provider supported models list should succeed");

        assert_eq!(
            response.get("providerId"),
            Some(&serde_json::json!("openai"))
        );
        assert_eq!(
            response.get("models"),
            Some(&serde_json::json!([
                "goose-claude-opus-4-8",
                "raw-databricks-endpoint"
            ]))
        );
    });
}

#[test]
#[serial]
fn test_custom_provider_supported_models_maps_not_configured_error() {
    write_acp_global_config(DEFAULT_ACP_TEST_CONFIG);
    run_test(async move {
        let openai = OpenAiFixture::new(vec![], Arc::new(EnforceSessionId::default())).await;
        let provider_factory: AcpProviderFactory = Arc::new(|provider_name| {
            Box::pin(async move {
                Ok(Arc::new(MockProvider {
                    name: provider_name,
                    recommended_models: Vec::new(),
                    supported_models: Err(ProviderError::NotConfigured),
                }) as Arc<dyn Provider>)
            })
        });
        let conn = AcpServerConnection::new(
            TestConnectionConfig {
                provider_factory: Some(provider_factory),
                ..Default::default()
            },
            openai,
        )
        .await;

        let error = send_custom(
            conn.cx(),
            "_goose/unstable/providers/supported-models/list",
            serde_json::json!({ "providerId": "openai" }),
        )
        .await
        .expect_err("not configured should be returned to the client");

        assert_eq!(error.code, agent_client_protocol::ErrorCode::InvalidParams);
        assert!(error.to_string().contains("Provider is not configured"));
    });
}

#[test]
#[serial]
fn test_custom_provider_supported_models_maps_authentication_error() {
    write_acp_global_config(DEFAULT_ACP_TEST_CONFIG);
    run_test(async move {
        let openai = OpenAiFixture::new(vec![], Arc::new(EnforceSessionId::default())).await;
        let provider_factory: AcpProviderFactory = Arc::new(|provider_name| {
            Box::pin(async move {
                Ok(Arc::new(MockProvider {
                    name: provider_name,
                    recommended_models: Vec::new(),
                    supported_models: Err(ProviderError::Authentication(
                        "credentials rejected".to_string(),
                    )),
                }) as Arc<dyn Provider>)
            })
        });
        let conn = AcpServerConnection::new(
            TestConnectionConfig {
                provider_factory: Some(provider_factory),
                ..Default::default()
            },
            openai,
        )
        .await;

        let error = send_custom(
            conn.cx(),
            "_goose/unstable/providers/supported-models/list",
            serde_json::json!({ "providerId": "openai" }),
        )
        .await
        .expect_err("authentication failure should be returned to the client");

        assert_eq!(error.code, agent_client_protocol::ErrorCode::AuthRequired);
        assert!(error.to_string().contains("credentials rejected"));
    });
}

const APP_TOOL: &str = "mcp-fixture__get_code";

async fn connect_with_mcp_fixture(mcp_url: &str, mode: &str) -> (AcpServerConnection, String) {
    let openai = OpenAiFixture::new(vec![], Arc::new(IgnoreSessionId)).await;
    let mcp_servers = vec![McpServer::Http(McpServerHttp::new("mcp-fixture", mcp_url))];
    let config = TestConnectionConfig {
        mcp_servers,
        ..Default::default()
    };
    let mut conn = AcpServerConnection::new(config, openai).await;
    let SessionData { session, .. } = conn.new_session().await.unwrap();
    let session_id = session.session_id().0.to_string();
    conn.set_mode(&session_id, mode).await.unwrap();
    (conn, session_id)
}

async fn call_app_tool(
    conn: &AcpServerConnection,
    session_id: &str,
) -> Result<serde_json::Value, agent_client_protocol::Error> {
    send_custom(
        conn.cx(),
        "_goose/unstable/tools/call",
        serde_json::json!({
            "sessionId": session_id,
            "extensionName": "mcp-fixture",
            "name": APP_TOOL
        }),
    )
    .await
}

#[test]
#[serial]
fn test_app_tool_call_requires_auto_mode() {
    write_acp_global_config(DEFAULT_ACP_TEST_CONFIG);
    run_test(async move {
        let mcp = McpFixture::new().await;

        for mode in ["approve", "smart_approve"] {
            let (conn, session_id) = connect_with_mcp_fixture(&mcp.url, mode).await;
            let error = call_app_tool(&conn, &session_id)
                .await
                .expect_err("app tool call should be rejected outside auto mode");
            assert_eq!(error.code, agent_client_protocol::ErrorCode::InvalidParams);
            assert!(error
                .to_string()
                .contains("app tool calls require auto mode"));
        }
    });
}

#[test]
#[serial]
fn test_app_tool_call_dispatched_in_auto_mode() {
    write_acp_global_config(DEFAULT_ACP_TEST_CONFIG);
    run_test(async move {
        let mcp = McpFixture::new().await;
        let (conn, session_id) = connect_with_mcp_fixture(&mcp.url, "auto").await;

        let response = call_app_tool(&conn, &session_id)
            .await
            .expect("app tool call should dispatch in auto mode");
        let text = response["content"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|block| block.get("text").and_then(|text| text.as_str()))
            .collect::<String>();
        assert!(text.contains(FAKE_CODE));
    });
}

#[test]
#[serial]
fn test_custom_context_report() {
    write_acp_global_config(DEFAULT_ACP_TEST_CONFIG);
    run_test(async move {
        let openai = OpenAiFixture::new(
            vec![(
                "start work".to_string(),
                include_str!("acp_test_data/openai_steer_first.txt"),
            )],
            Arc::new(IgnoreSessionId),
        )
        .await;
        let mut conn = AcpServerConnection::new(TestConnectionConfig::default(), openai).await;

        let SessionData { mut session, .. } = conn.new_session().await.unwrap();
        let session_id = session.session_id().0.to_string();

        let empty = send_custom(
            conn.cx(),
            "_goose/unstable/context/report",
            serde_json::json!({ "sessionId": session_id }),
        )
        .await
        .expect("context report on an empty session should succeed");
        assert!(empty["totalTokens"].as_u64().unwrap() > 0);
        let turn_context = empty["segments"]
            .as_array()
            .unwrap()
            .iter()
            .find(|segment| segment["category"] == "turn_context")
            .expect("report should include turn context");
        assert!(turn_context["tokenCount"].as_u64().unwrap() > 0);

        session
            .prompt("start work", PermissionDecision::Cancel)
            .await
            .expect("prompt should succeed");

        let report = send_custom(
            conn.cx(),
            "_goose/unstable/context/report",
            serde_json::json!({ "sessionId": session_id }),
        )
        .await
        .expect("context report should succeed");

        let segments = report["segments"].as_array().expect("segments array");
        let categories: Vec<&str> = segments
            .iter()
            .map(|segment| segment["category"].as_str().unwrap())
            .collect();
        for expected in ["system_prompt", "tool_definitions", "messages"] {
            assert!(
                categories.contains(&expected),
                "missing {expected} in {categories:?}"
            );
        }

        let assistant = segments
            .iter()
            .find(|segment| segment["label"] == "Assistant messages")
            .expect("assistant segment");
        let preview = assistant["parts"][0]["contentPreview"].as_str().unwrap();
        assert!(preview.contains("first response"), "preview: {preview}");

        let attributed: u64 = segments
            .iter()
            .map(|segment| segment["tokenCount"].as_u64().unwrap())
            .sum();
        assert_eq!(report["totalTokens"].as_u64().unwrap(), attributed);
        assert!(report["model"]["contextLimit"].as_u64().unwrap() > 0);
    });
}

#[test]
#[serial]
fn test_app_tool_call_applies_extension_mutation() {
    write_acp_global_config(DEFAULT_ACP_TEST_CONFIG);
    run_test(async move {
        let openai = OpenAiFixture::new(vec![], Arc::new(IgnoreSessionId)).await;
        let mut conn = AcpServerConnection::new(
            TestConnectionConfig {
                builtins: vec!["analyze".into(), "extensionmanager".into()],
                ..Default::default()
            },
            openai,
        )
        .await;
        let SessionData { session, .. } = conn.new_session().await.unwrap();
        let session_id = session.session_id().0.to_string();
        conn.set_mode(&session_id, "auto").await.unwrap();

        let response = send_custom(
            conn.cx(),
            "_goose/unstable/tools/list",
            serde_json::json!({
                "sessionId": session_id,
                "extensionName": "analyze"
            }),
        )
        .await
        .expect("tools should be listed");
        assert!(!response["tools"].as_array().unwrap().is_empty());

        let response = send_custom(
            conn.cx(),
            "_goose/unstable/tools/call",
            serde_json::json!({
                "sessionId": session_id,
                "extensionName": "Extension Manager",
                "name": "extensionmanager__manage_extensions",
                "arguments": {
                    "action": "disable",
                    "extension_name": "analyze"
                }
            }),
        )
        .await
        .expect("extension mutation should succeed");
        assert_eq!(response["isError"], false);

        let response = send_custom(
            conn.cx(),
            "_goose/unstable/tools/list",
            serde_json::json!({
                "sessionId": session_id,
                "extensionName": "analyze"
            }),
        )
        .await
        .expect("tools should be listed");
        assert_eq!(response["tools"], serde_json::json!([]));
    });
}

async fn explicit_connection(data_root: &std::path::Path) -> AcpServerConnection {
    AcpServerConnection::new(
        TestConnectionConfig {
            data_root: data_root.to_path_buf(),
            platform_tools_enabled: false,
            ..Default::default()
        },
        OpenAiFixture::new(vec![], Arc::new(IgnoreSessionId)).await,
    )
    .await
}

async fn seed_policy_session(
    data_root: &std::path::Path,
    cwd: &std::path::Path,
) -> goose::session::Session {
    use goose::session::{SessionManager, SessionType};
    let manager = SessionManager::new(data_root.to_path_buf());
    let session = manager
        .create_session(
            cwd.to_path_buf(),
            "Retained policy fixture".into(),
            SessionType::Acp,
            goose::config::GooseMode::Auto,
        )
        .await
        .unwrap();
    manager
        .add_message(
            &session.id,
            &goose::conversation::message::Message::user().with_text("retained history"),
        )
        .await
        .unwrap();
    session
}

#[test]
#[serial]
fn response_breakpoint_configuration_round_trips_through_stdio() {
    write_acp_global_config(DEFAULT_ACP_TEST_CONFIG);
    run_test(async {
        let root = tempfile::tempdir().unwrap();
        let mut conn = explicit_connection(root.path()).await;
        let SessionData { session, .. } = conn.new_session().await.unwrap();
        let id = session.session_id().0.to_string();
        let method = "_goose/unstable/session/control/response_breakpoint";
        for malformed in [
            serde_json::json!({"sessionId":id}),
            serde_json::json!({"sessionId":id,"enabled":null}),
            serde_json::json!({"sessionId":id,"enabled":"true"}),
            serde_json::json!({"sessionId":id,"enabled":1}),
            serde_json::json!({"enabled":true}),
            serde_json::json!({"sessionId":id,"enabled":true,"extra":false}),
        ] {
            assert_eq!(
                send_custom(conn.cx(), method, malformed)
                    .await
                    .unwrap_err()
                    .code,
                agent_client_protocol::ErrorCode::InvalidParams
            );
        }
        for enabled in [true, true, false] {
            let response = send_custom(
                conn.cx(),
                method,
                serde_json::json!({"sessionId":id, "enabled":enabled}),
            )
            .await
            .unwrap();
            assert_eq!(response["sessionId"], id);
            assert_eq!(response["pauseAfterResponse"], enabled);
            assert_eq!(response["phase"], "running");
            assert_eq!(response["heldInput"], false);
            assert!(response["responseReferences"].is_null());
        }
        let error = send_custom(
            conn.cx(),
            method,
            serde_json::json!({"sessionId":"unowned", "enabled":true}),
        )
        .await
        .unwrap_err();
        assert!(error.to_string().contains("not owned by the live runtime"));
        let status_error = send_custom(
            conn.cx(),
            "_goose/unstable/session/control/status",
            serde_json::json!({"sessionId":"unowned"}),
        )
        .await
        .unwrap_err();
        assert_eq!(
            serde_json::to_value(error).unwrap(),
            serde_json::to_value(status_error).unwrap()
        );
    });
}

#[test]
fn response_breakpoint_wire_shape_matches_its_schema() {
    use goose_sdk_types::custom_requests::{
        SessionControlResponse, SessionControlResponseBreakpointRequest,
    };
    use serde_json::json;
    let request = json!({"sessionId":"session", "enabled":false});
    let decoded: SessionControlResponseBreakpointRequest =
        serde_json::from_value(request.clone()).unwrap();
    assert_eq!(serde_json::to_value(decoded).unwrap(), request);
    let schema = serde_json::to_value(schemars::schema_for!(
        SessionControlResponseBreakpointRequest
    ))
    .unwrap();
    assert_eq!(schema["additionalProperties"], false);
    assert_eq!(schema["properties"]["enabled"]["type"], "boolean");
    let required = schema["required"].as_array().unwrap();
    assert!(required.contains(&json!("sessionId")) && required.contains(&json!("enabled")));
    let response_schema =
        serde_json::to_value(schemars::schema_for!(SessionControlResponse)).unwrap();
    let reference_types = response_schema["properties"]["responseReferences"]["type"]
        .as_array()
        .unwrap();
    assert!(reference_types.contains(&json!("array")) && reference_types.contains(&json!("null")));
    for references in [json!(null), json!(["17", "21"])] {
        let response = json!({"sessionId":"session", "phase":"paused", "activeRunId":"run",
            "heldInput":false, "pauseAfterResponse":true, "responseReferences":references, "detail":null});
        let decoded: SessionControlResponse = serde_json::from_value(response.clone()).unwrap();
        let serialized = serde_json::to_value(decoded).unwrap();
        assert_eq!(serialized.get("responseReferences"), Some(&references));
        assert_eq!(serialized, response);
    }
}

#[test]
fn stored_context_edit_wire_shape_matches_its_schema() {
    use goose_sdk_types::custom_requests::{StoredContextEditRequest, StoredContextEditResponse};
    use serde_json::json;
    let message =
        json!({"role":"assistant", "content":[], "userVisible":true, "agentVisible":true});
    let request = json!({"sessionId":"session", "operations":[
        {"op":"insert", "message":message},
        {"op":"replace", "reference":"1", "message":message},
        {"op":"move", "reference":"1", "before":null},
        {"op":"remove", "reference":"2"}
    ]});
    let decoded: StoredContextEditRequest = serde_json::from_value(request.clone()).unwrap();
    assert!(serde_json::to_value(decoded)
        .unwrap()
        .get("instructions")
        .is_none());
    for instructions in [
        json!(null),
        json!({"systemPromptExtras":[]}),
        json!({
            "systemPromptOverride":null, "systemPromptExtras":[{"key":"k", "text":"v", "unknown":true}]
        }),
    ] {
        let mut invalid = request.clone();
        invalid["instructions"] = instructions;
        assert!(serde_json::from_value::<StoredContextEditRequest>(invalid).is_err());
    }
    let mut replacement = request.clone();
    replacement["instructions"] = json!({"systemPromptOverride":null, "systemPromptExtras":[]});
    assert!(serde_json::from_value::<StoredContextEditRequest>(replacement).is_ok());
    for path in ["unknown", "instructions"] {
        let mut invalid = request.clone();
        invalid[path] = json!("unexpected");
        assert!(serde_json::from_value::<StoredContextEditRequest>(invalid).is_err());
    }
    for field in ["role", "content", "userVisible", "agentVisible"] {
        let mut invalid = request.clone();
        invalid["operations"][0]["message"]
            .as_object_mut()
            .unwrap()
            .remove(field);
        assert!(serde_json::from_value::<StoredContextEditRequest>(invalid).is_err());
    }
    let schema = serde_json::to_value(schemars::schema_for!(StoredContextEditRequest)).unwrap();
    assert_eq!(schema["additionalProperties"], false);
    assert!(!schema["required"]
        .as_array()
        .unwrap()
        .contains(&json!("instructions")));
    assert_eq!(
        schema["properties"]["instructions"]["$ref"],
        "#/$defs/StoredContextEditInstructions"
    );
    let instructions = &schema["$defs"]["StoredContextEditInstructions"];
    assert_eq!(instructions["additionalProperties"], false);
    assert!(instructions["required"]
        .as_array()
        .unwrap()
        .contains(&json!("systemPromptOverride")));
    let override_types = instructions["properties"]["systemPromptOverride"]["type"]
        .as_array()
        .unwrap();
    assert!(override_types.contains(&json!("string")) && override_types.contains(&json!("null")));
    let response: StoredContextEditResponse = serde_json::from_value(json!({
        "sessionId":"session", "results":[{"reference":"17"}]
    }))
    .unwrap();
    assert_eq!(response.results[0].reference, "17");
}

#[test]
fn stored_context_compaction_wire_shapes_match_their_schemas() {
    use goose_sdk_types::custom_requests::{
        StoredContextCompactRequest, StoredContextCompactionResponse,
        StoredContextRecalculateRequest, StoredContextSummaryType,
    };
    use serde_json::json;
    for invalid in [json!({}), json!({"sessionId":"s", "extra":true})] {
        assert!(serde_json::from_value::<StoredContextCompactRequest>(invalid).is_err());
    }
    let request = json!({"sessionId":"s", "reference":"2", "inputReferences":[]});
    for summary_type in [
        None,
        Some(json!(null)),
        Some(json!("conversation")),
        Some(json!("toolPair")),
    ] {
        let mut value = request.clone();
        if let Some(summary_type) = summary_type {
            value["summaryType"] = summary_type;
        }
        let decoded: StoredContextRecalculateRequest = serde_json::from_value(value).unwrap();
        assert!(decoded.input_references.is_empty());
    }
    for field in ["sessionId", "reference", "inputReferences"] {
        let mut value = request.clone();
        value.as_object_mut().unwrap().remove(field);
        assert!(serde_json::from_value::<StoredContextRecalculateRequest>(value).is_err());
    }
    for (field, value) in [
        ("inputReferences", json!(null)),
        ("summaryType", json!("unknown")),
        ("extra", json!(true)),
    ] {
        let mut invalid = request.clone();
        invalid[field] = value;
        assert!(serde_json::from_value::<StoredContextRecalculateRequest>(invalid).is_err());
    }
    assert_eq!(
        serde_json::to_value(StoredContextSummaryType::Conversation).unwrap(),
        "conversation"
    );
    assert_eq!(
        serde_json::to_value(StoredContextSummaryType::ToolPair).unwrap(),
        "toolPair"
    );
    for schema in [
        serde_json::to_value(schemars::schema_for!(StoredContextCompactRequest)).unwrap(),
        serde_json::to_value(schemars::schema_for!(StoredContextRecalculateRequest)).unwrap(),
    ] {
        assert_eq!(schema["additionalProperties"], false);
    }
    let schema =
        serde_json::to_value(schemars::schema_for!(StoredContextRecalculateRequest)).unwrap();
    assert!(schema["required"]
        .as_array()
        .unwrap()
        .contains(&json!("inputReferences")));
    assert!(!schema["required"]
        .as_array()
        .unwrap()
        .contains(&json!("summaryType")));
    let receipt = json!({"sessionId":"s", "reference":"7", "inputReferences":["1", "4"]});
    let decoded: StoredContextCompactionResponse = serde_json::from_value(receipt.clone()).unwrap();
    assert_eq!(serde_json::to_value(decoded).unwrap(), receipt);
}

#[test]
#[serial]
fn test_stored_context_compaction_and_recalculation_through_stdio() {
    write_acp_global_config(&format!(
        "{DEFAULT_ACP_TEST_CONFIG}GOOSE_TOOL_PAIR_SUMMARIZATION: false\n"
    ));
    run_test(async {
        use agent_client_protocol::ErrorCode;
        use goose::conversation::message::Message;
        use goose::session::session_manager::{DB_NAME, SESSIONS_FOLDER};
        use goose::session::SessionManager;
        use serde_json::json;
        let root = tempfile::tempdir().unwrap();
        let manager = SessionManager::new(root.path().to_owned());
        let summarize = "Please summarize the conversation history provided in the system prompt.";
        let openai = OpenAiFixture::new(
            vec![
                (
                    summarize.into(),
                    include_str!("acp_test_data/openai_context_compact.txt"),
                ),
                (
                    summarize.into(),
                    include_str!("acp_test_data/openai_context_recalculate.txt"),
                ),
                (
                    summarize.into(),
                    "status:401 {\"error\":{\"message\":\"management-provider-failure\"}}",
                ),
            ],
            Arc::new(IgnoreSessionId),
        )
        .await;
        let mut conn = AcpServerConnection::new(
            TestConnectionConfig {
                data_root: root.path().to_owned(),
                platform_tools_enabled: false,
                disable_session_naming: true,
                ..Default::default()
            },
            openai,
        )
        .await;
        let SessionData { session, .. } = conn.new_session().await.unwrap();
        let id = session.session_id().0.to_string();
        for message in [
            Message::user().with_text("retained task"),
            Message::assistant().with_text("retained answer"),
        ] {
            manager.add_message(&id, &message).await.unwrap();
        }
        let original = manager
            .list_stored_messages(&id, None, 100)
            .await
            .unwrap()
            .messages;
        let compact = "_goose/unstable/session/context/compact";
        let recalculate = "_goose/unstable/session/context/recalculate";
        let read = "_goose/unstable/session/context/messages/read";
        assert_eq!(
            send_custom(conn.cx(), compact, json!({"sessionId":id}))
                .await
                .unwrap_err()
                .code,
            ErrorCode::InvalidRequest
        );
        send_custom(
            conn.cx(),
            "_goose/unstable/session/control/pause",
            json!({"sessionId":id}),
        )
        .await
        .unwrap();
        let receipt = send_custom(conn.cx(), compact, json!({"sessionId":id}))
            .await
            .unwrap();
        assert_eq!(receipt["sessionId"], id);
        assert_eq!(
            receipt["inputReferences"],
            json!(original
                .iter()
                .map(|row| &row.reference)
                .collect::<Vec<_>>())
        );
        let reference = receipt["reference"].as_str().unwrap();
        assert_eq!(reference.parse::<i64>().unwrap().to_string(), reference);
        let before = send_custom(
            conn.cx(),
            read,
            json!({"sessionId":id, "reference":reference}),
        )
        .await
        .unwrap();
        assert!(before["message"]["id"].is_string());
        let inputs = receipt["inputReferences"].clone();
        let request = json!({"sessionId":id, "reference":reference, "inputReferences":inputs, "summaryType":null});
        let revised = send_custom(conn.cx(), recalculate, request.clone())
            .await
            .unwrap();
        assert_eq!(revised, receipt);
        let after = send_custom(
            conn.cx(),
            read,
            json!({"sessionId":id, "reference":reference}),
        )
        .await
        .unwrap();
        assert_eq!(after["reference"], before["reference"]);
        assert_eq!(after["message"]["id"], before["message"]["id"]);
        assert!(after["message"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("recalculated HTTP summary"));
        for (field, value, code, uri) in [
            ("reference", json!("bad"), ErrorCode::InvalidParams, None),
            (
                "inputReferences",
                json!([
                    original[0].reference,
                    format!("00{}", original[0].reference)
                ]),
                ErrorCode::InvalidParams,
                None,
            ),
            (
                "reference",
                json!("999999"),
                ErrorCode::ResourceNotFound,
                Some("999999"),
            ),
            (
                "inputReferences",
                json!(["999998"]),
                ErrorCode::ResourceNotFound,
                Some("999998"),
            ),
            (
                "reference",
                json!(original[0].reference),
                ErrorCode::InvalidRequest,
                None,
            ),
        ] {
            let mut invalid = request.clone();
            invalid[field] = value;
            let error = send_custom(conn.cx(), recalculate, invalid)
                .await
                .unwrap_err();
            assert_eq!(error.code, code, "{error}");
            if let Some(uri) = uri {
                assert_eq!(error.data, Some(json!({"uri":uri})));
            }
        }
        let provider_error = send_custom(conn.cx(), recalculate, request.clone())
            .await
            .unwrap_err();
        assert_eq!(provider_error.code, ErrorCode::InternalError);
        assert!(
            provider_error
                .to_string()
                .contains("management-provider-failure"),
            "{provider_error:?}"
        );
        let pool = sqlx::SqlitePool::connect_with(
            sqlx::sqlite::SqliteConnectOptions::new()
                .filename(root.path().join(SESSIONS_FOLDER).join(DB_NAME)),
        )
        .await
        .unwrap();
        sqlx::query("UPDATE messages SET content_json = 'invalid JSON' WHERE id = ?")
            .bind(&original[0].reference)
            .execute(&pool)
            .await
            .unwrap();
        assert_eq!(
            send_custom(conn.cx(), recalculate, request)
                .await
                .unwrap_err()
                .code,
            ErrorCode::InternalError
        );
        pool.close().await;
        let status = send_custom(
            conn.cx(),
            "_goose/unstable/session/control/status",
            json!({"sessionId":id}),
        )
        .await
        .unwrap();
        assert_eq!(status["phase"], "paused");
        manager.delete_session(&id).await.unwrap();
        let missing = send_custom(conn.cx(), compact, json!({"sessionId":id}))
            .await
            .unwrap_err();
        assert_eq!(missing.code, ErrorCode::ResourceNotFound);
        assert_eq!(missing.data, Some(json!({"uri":id})));
    });
}

#[test]
#[serial]
fn test_compaction_early_refusals_do_not_activate_stored_sessions() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    write_acp_global_config(&format!(
        "{DEFAULT_ACP_TEST_CONFIG}GOOSE_TOOL_PAIR_SUMMARIZATION: false\n"
    ));
    run_test(async {
        use agent_client_protocol::ErrorCode;
        use serde_json::json;
        let root = tempfile::tempdir().unwrap();
        let cwd = tempfile::tempdir().unwrap();
        let stored = seed_policy_session(root.path(), cwd.path()).await;
        let activations = Arc::new(AtomicUsize::new(0));
        let observed = activations.clone();
        let mut conn = AcpServerConnection::new(
            TestConnectionConfig {
                data_root: root.path().to_owned(),
                platform_tools_enabled: false,
                provider_factory: Some(Arc::new(move |name| {
                    observed.fetch_add(1, Ordering::SeqCst);
                    Box::pin(async move {
                        Ok(Arc::new(MockProvider {
                            name,
                            recommended_models: vec![],
                            supported_models: Ok(vec![]),
                        }) as Arc<dyn Provider>)
                    })
                })),
                ..Default::default()
            },
            OpenAiFixture::new(vec![], Arc::new(IgnoreSessionId)).await,
        )
        .await;
        for id in [&stored.id, "not-stored"] {
            for (method, params) in [
                (
                    "_goose/unstable/session/context/compact",
                    json!({"sessionId":id}),
                ),
                (
                    "_goose/unstable/session/context/recalculate",
                    json!({"sessionId":id, "reference":"bad", "inputReferences":[]}),
                ),
            ] {
                let error = send_custom(conn.cx(), method, params).await.unwrap_err();
                assert_eq!(error.code, ErrorCode::InvalidRequest);
                assert!(error.to_string().contains("not owned by the live runtime"));
            }
            let error = send_custom(
                conn.cx(),
                "_goose/unstable/session/control/response_breakpoint",
                json!({"sessionId":id,"enabled":true}),
            )
            .await
            .unwrap_err();
            assert_eq!(error.code, ErrorCode::InternalError);
            assert!(error.to_string().contains("not owned by the live runtime"));
            assert!(send_custom(
                conn.cx(),
                "_goose/unstable/session/control/status",
                json!({"sessionId":id})
            )
            .await
            .is_err());
        }
        assert_eq!(activations.load(Ordering::SeqCst), 0);
        let SessionData { session, .. } = conn.new_session().await.unwrap();
        let before = activations.load(Ordering::SeqCst);
        for (method, params) in [
            (
                "_goose/unstable/session/context/compact",
                json!({"sessionId":session.session_id().0}),
            ),
            (
                "_goose/unstable/session/context/recalculate",
                json!({"sessionId":session.session_id().0, "reference":"bad", "inputReferences":[]}),
            ),
        ] {
            assert_eq!(
                send_custom(conn.cx(), method, params)
                    .await
                    .unwrap_err()
                    .code,
                ErrorCode::InvalidRequest
            );
        }
        assert_eq!(activations.load(Ordering::SeqCst), before);
    });
}

#[test]
#[serial]
fn test_stored_context_edits_round_trip_and_rollback_through_stdio() {
    write_acp_global_config(DEFAULT_ACP_TEST_CONFIG);
    run_test(async {
        use agent_client_protocol::ErrorCode;
        use goose::conversation::message::Message;
        use goose::session::SessionManager;
        use serde_json::json;
        let root = tempfile::tempdir().unwrap();
        let manager = SessionManager::new(root.path().to_owned());
        let mut conn = explicit_connection(root.path()).await;
        let SessionData { session, .. } = conn.new_session().await.unwrap();
        let id = session.session_id().0.to_string();
        for message in [
            Message::user().with_text("original"),
            Message::assistant().with_text("remove"),
        ] {
            manager.add_message(&id, &message).await.unwrap();
        }
        let rows = manager
            .list_stored_messages(&id, None, 100)
            .await
            .unwrap()
            .messages;
        let original = &rows[0];
        let message = json!({"role":"user", "content":[{"type":"text", "text":"edited"}],
            "userVisible":false, "agentVisible":true});
        let method = "_goose/unstable/session/context/edit";
        let request = json!({"sessionId":id, "operations":[
            {"op":"insert", "before":rows[1].reference, "message":message},
            {"op":"replace", "reference":original.reference, "message":message},
            {"op":"move", "reference":original.reference, "before":null},
            {"op":"remove", "reference":rows[1].reference}
        ], "instructions":{"systemPromptOverride":null,
            "systemPromptExtras":[{"key":"z", "text":"last"}, {"key":"a", "text":"first"}]}});
        assert_eq!(
            send_custom(conn.cx(), method, request.clone())
                .await
                .unwrap_err()
                .code,
            ErrorCode::InvalidRequest
        );
        send_custom(
            conn.cx(),
            "_goose/unstable/session/control/pause",
            json!({"sessionId":id}),
        )
        .await
        .unwrap();
        let receipt = send_custom(conn.cx(), method, request.clone())
            .await
            .unwrap();
        assert_eq!(receipt["results"].as_array().unwrap()[1..], json!([
            {"reference":original.reference}, {"reference":original.reference}, {"reference":rows[1].reference}
        ]).as_array().unwrap()[..]);
        let current = manager
            .read_stored_message(&id, &original.reference)
            .await
            .unwrap();
        assert_eq!(current.message.id, original.message.id);
        assert_eq!(current.message.created, original.message.created);
        assert_eq!(current.message.as_concat_text(), "edited");
        assert!(!current.message.metadata.user_visible);
        let body = send_custom(
            conn.cx(),
            "_goose/unstable/session/context/messages/read",
            json!({"sessionId":id, "reference":receipt["results"][0]["reference"]}),
        )
        .await
        .unwrap();
        assert_eq!(body["message"]["content"][0]["text"], "edited");
        let failed = send_custom(
            conn.cx(),
            method,
            json!({"sessionId":id, "operations":[
                {"op":"replace", "reference":original.reference, "message":{
                    "role":"user", "content":[], "userVisible":true, "agentVisible":true}},
                {"op":"remove", "reference":"999999"}
            ]}),
        )
        .await
        .unwrap_err();
        assert_eq!(failed.code, ErrorCode::ResourceNotFound);
        assert_eq!(failed.data, Some(json!({"uri":"999999"})));
        assert_eq!(
            manager
                .read_stored_message(&id, &original.reference)
                .await
                .unwrap()
                .message
                .as_concat_text(),
            "edited"
        );
        let canary = "private-edit-body-canary";
        for invalid_role in [true, false] {
            let mut invalid = request.clone();
            if invalid_role {
                invalid["operations"][0]["message"]["role"] = json!(canary);
            } else {
                invalid[canary] = json!("unknown field");
            }
            let error = send_custom(conn.cx(), method, invalid).await.unwrap_err();
            assert_eq!(error.code, ErrorCode::InvalidParams);
            assert_eq!(error.data, Some(json!("invalid context edit request")));
            assert!(!serde_json::to_string(&error).unwrap().contains(canary));
        }
        let instructions = send_custom(
            conn.cx(),
            "_goose/unstable/session/context/instructions/read",
            json!({"sessionId":id}),
        )
        .await
        .unwrap();
        assert_eq!(instructions["systemPromptOverride"], json!(null));
        assert_eq!(
            instructions["systemPromptExtras"],
            request["instructions"]["systemPromptExtras"]
        );
        let status = send_custom(
            conn.cx(),
            "_goose/unstable/session/control/status",
            json!({"sessionId":id}),
        )
        .await
        .unwrap();
        assert_eq!(status["phase"], "paused");
        send_custom(
            conn.cx(),
            "_goose/unstable/session/control/resume",
            json!({"sessionId":id}),
        )
        .await
        .unwrap();
    });
}

#[test]
#[serial]
fn test_stored_context_inspects_unattached_sessions_without_activation() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    write_acp_global_config(DEFAULT_ACP_TEST_CONFIG);
    run_test(async {
        use goose::conversation::message::Message;
        use goose::session::{SessionManager, SessionType};
        use serde_json::json;
        let data_root = tempfile::tempdir().unwrap();
        let cwd = tempfile::tempdir().unwrap();
        let manager = SessionManager::new(data_root.path().to_path_buf());
        let parent = manager
            .create_session(
                cwd.path().into(),
                "Stored parent".into(),
                SessionType::User,
                goose::config::GooseMode::Auto,
            )
            .await
            .unwrap();
        let child = manager
            .create_session(
                cwd.path().into(),
                "Stored child".into(),
                SessionType::SubAgent,
                goose::config::GooseMode::Auto,
            )
            .await
            .unwrap();
        manager
            .update(&child.id)
            .parent_session_id(Some(parent.id.clone()))
            .apply()
            .await
            .unwrap();
        manager
            .update(&parent.id)
            .system_prompt_override(Some(" exact\ninstructions ".into()))
            .system_prompt_extras(
                [
                    ("z".into(), "last alphabetically".into()),
                    ("a".into(), "first alphabetically".into()),
                ]
                .into_iter()
                .collect(),
            )
            .apply()
            .await
            .unwrap();
        for index in 0..52 {
            manager
                .add_message(
                    &parent.id,
                    &Message::user().with_text(format!("stored {index}")),
                )
                .await
                .unwrap();
        }
        manager
            .add_message(&child.id, &Message::assistant().with_text("child body"))
            .await
            .unwrap();
        let activations = Arc::new(AtomicUsize::new(0));
        let observed = activations.clone();
        let conn = AcpServerConnection::new(
            TestConnectionConfig {
                data_root: data_root.path().to_path_buf(),
                platform_tools_enabled: false,
                provider_factory: Some(Arc::new(move |_| {
                    observed.fetch_add(1, Ordering::SeqCst);
                    Box::pin(async { anyhow::bail!("inspection must not prepare a provider") })
                })),
                ..Default::default()
            },
            OpenAiFixture::new(vec![], Arc::new(IgnoreSessionId)).await,
        )
        .await;
        let list = "_goose/unstable/session/context/messages/list";
        let read = "_goose/unstable/session/context/messages/read";
        let instructions = "_goose/unstable/session/context/instructions/read";
        let control = "_goose/unstable/session/control/status";
        for (id, text) in [(&parent.id, "stored 0"), (&child.id, "child body")] {
            let params = json!({"sessionId": id});
            assert!(send_custom(conn.cx(), control, params.clone())
                .await
                .is_err());
            let page = send_custom(conn.cx(), list, params.clone()).await.unwrap();
            let first = &page["messages"][0];
            let body = send_custom(
                conn.cx(),
                read,
                json!({"sessionId": id,
                "reference": first["reference"]}),
            )
            .await
            .unwrap();
            assert_eq!(body["message"]["content"][0]["text"], text);
            let selected = send_custom(conn.cx(), instructions, params.clone())
                .await
                .unwrap();
            if id == &parent.id {
                assert_eq!(selected["systemPromptOverride"], " exact\ninstructions ");
                assert_eq!(
                    selected["systemPromptExtras"],
                    json!([
                    {"key":"z", "text":"last alphabetically"},
                    {"key":"a", "text":"first alphabetically"}])
                );
                assert_eq!(page["messages"].as_array().unwrap().len(), 50);
                assert_eq!(
                    send_custom(
                        conn.cx(),
                        list,
                        json!({"sessionId": id, "after":null, "limit":null})
                    )
                    .await
                    .unwrap(),
                    page
                );
                let tail = send_custom(
                    conn.cx(),
                    list,
                    json!({"sessionId": id,
                    "after":page["nextCursor"], "limit": 10}),
                )
                .await
                .unwrap();
                assert_eq!(tail["messages"].as_array().unwrap().len(), 2);
                assert_eq!(tail.get("nextCursor"), Some(&json!(null)));
                let end = send_custom(
                    conn.cx(),
                    list,
                    json!({"sessionId": id,
                    "after":tail["messages"][1]["reference"], "limit":1}),
                )
                .await
                .unwrap();
                assert_eq!(end["messages"], json!([]));
                assert_eq!(end.get("nextCursor"), Some(&json!(null)));
            } else {
                assert_eq!(selected.get("systemPromptOverride"), Some(&json!(null)));
                assert_eq!(selected["systemPromptExtras"], json!([]));
            }
            assert!(send_custom(conn.cx(), control, params).await.is_err());
            assert_eq!(activations.load(Ordering::SeqCst), 0);
            let error = send_custom(
                conn.cx(),
                "session/prompt",
                json!({"sessionId": id,
                "prompt":[{"type":"text", "text":"must remain unattached"}]}),
            )
            .await
            .unwrap_err();
            assert!(
                error.to_string().contains("session/new or session/load"),
                "{error}"
            );
            assert_eq!(activations.load(Ordering::SeqCst), 0);
        }
        let empty = manager
            .create_session(
                cwd.path().into(),
                "Empty".into(),
                SessionType::User,
                goose::config::GooseMode::Auto,
            )
            .await
            .unwrap();
        let page = send_custom(conn.cx(), list, json!({"sessionId": empty.id}))
            .await
            .unwrap();
        assert_eq!(page["messages"], json!([]));
        assert_eq!(page.get("nextCursor"), Some(&json!(null)));
        manager
            .update(&empty.id)
            .system_prompt_override(Some(String::new()))
            .apply()
            .await
            .unwrap();
        let selected = send_custom(conn.cx(), instructions, json!({"sessionId":empty.id}))
            .await
            .unwrap();
        assert_eq!(selected["systemPromptOverride"], "");
        assert_eq!(activations.load(Ordering::SeqCst), 0);
        assert_eq!(
            manager
                .get_session(&parent.id, true)
                .await
                .unwrap()
                .message_count,
            52
        );
    });
}

#[test]
#[serial]
fn test_stored_context_reports_input_scope_and_decoding_failures() {
    write_acp_global_config(DEFAULT_ACP_TEST_CONFIG);
    run_test(async {
        use agent_client_protocol::ErrorCode;
        use goose::session::session_manager::{DB_NAME, SESSIONS_FOLDER};
        use goose::session::SessionManager;
        use serde_json::json;
        let data_root = tempfile::tempdir().unwrap();
        let cwd = tempfile::tempdir().unwrap();
        let stored = seed_policy_session(data_root.path(), cwd.path()).await;
        let other = seed_policy_session(data_root.path(), cwd.path()).await;
        let manager = SessionManager::new(data_root.path().to_path_buf());
        let reference = manager
            .list_stored_messages(&stored.id, None, 1)
            .await
            .unwrap()
            .messages[0]
            .reference
            .clone();
        let conn = explicit_connection(data_root.path()).await;
        let list = "_goose/unstable/session/context/messages/list";
        let read = "_goose/unstable/session/context/messages/read";
        for (method, params) in [
            (list, json!({})),
            (list, json!({"sessionId":stored.id, "limit":0})),
            (list, json!({"sessionId":stored.id, "limit":101})),
            (list, json!({"sessionId":stored.id, "limit":-1})),
            (read, json!({"sessionId":stored.id, "reference":23})),
            (
                read,
                json!({"sessionId":stored.id, "reference":"not-a-reference"}),
            ),
        ] {
            assert_eq!(
                send_custom(conn.cx(), method, params)
                    .await
                    .unwrap_err()
                    .code,
                ErrorCode::InvalidParams
            );
        }
        for (method, params) in [
            (list, json!({"sessionId":"missing"})),
            (read, json!({"sessionId":"missing", "reference":reference})),
            (
                "_goose/unstable/session/context/instructions/read",
                json!({"sessionId":"missing"}),
            ),
            (read, json!({"sessionId":other.id, "reference":reference})),
            (list, json!({"sessionId":other.id, "after":reference})),
        ] {
            assert_eq!(
                send_custom(conn.cx(), method, params)
                    .await
                    .unwrap_err()
                    .code,
                ErrorCode::ResourceNotFound
            );
        }
        let pool = sqlx::SqlitePool::connect_with(
            sqlx::sqlite::SqliteConnectOptions::new()
                .filename(data_root.path().join(SESSIONS_FOLDER).join(DB_NAME)),
        )
        .await
        .unwrap();
        sqlx::query("DELETE FROM messages WHERE id = ?")
            .bind(&reference)
            .execute(&pool)
            .await
            .unwrap();
        for (method, params) in [
            (read, json!({"sessionId":stored.id, "reference":reference})),
            (list, json!({"sessionId":stored.id, "after":reference})),
        ] {
            assert_eq!(
                send_custom(conn.cx(), method, params)
                    .await
                    .unwrap_err()
                    .code,
                ErrorCode::ResourceNotFound
            );
        }
        manager
            .add_message(
                &other.id,
                &goose::conversation::message::Message::user()
                    .with_text("after corrupt occurrence"),
            )
            .await
            .unwrap();
        let other_reference = manager
            .list_stored_messages(&other.id, None, 1)
            .await
            .unwrap()
            .messages[0]
            .reference
            .clone();
        let private_body = "private-corrupt-acp-body";
        sqlx::query("UPDATE messages SET content_json = ? WHERE id = ?")
            .bind(serde_json::to_string(private_body).unwrap())
            .bind(&other_reference)
            .execute(&pool)
            .await
            .unwrap();
        for role in ["user", "unsupported"] {
            sqlx::query("UPDATE messages SET role = ? WHERE id = ?")
                .bind(role)
                .bind(&other_reference)
                .execute(&pool)
                .await
                .unwrap();
            for (method, params) in [
                (
                    read,
                    json!({"sessionId":other.id, "reference":other_reference}),
                ),
                (list, json!({"sessionId":other.id})),
            ] {
                let error = send_custom(conn.cx(), method, params).await.unwrap_err();
                assert_eq!(error.code, ErrorCode::InternalError);
                assert!(error
                    .data
                    .as_ref()
                    .unwrap()
                    .as_str()
                    .unwrap()
                    .contains(&format!("occurrence {other_reference}")));
                assert!(!serde_json::to_string(&error)
                    .unwrap()
                    .contains(private_body));
            }
            let page = send_custom(
                conn.cx(),
                list,
                json!({"sessionId":other.id, "after":other_reference}),
            )
            .await
            .unwrap();
            assert_eq!(page["messages"].as_array().unwrap().len(), 1);
            let body = send_custom(
                conn.cx(),
                read,
                json!({"sessionId":other.id, "reference":page["messages"][0]["reference"]}),
            )
            .await
            .unwrap();
            assert_eq!(
                body["message"]["content"][0]["text"],
                "after corrupt occurrence"
            );
        }
        pool.close().await;
    });
}

#[test]
#[serial]
fn test_explicit_selection_rejects_canonical_collisions_before_activation() {
    write_acp_global_config(DEFAULT_ACP_TEST_CONFIG);
    run_test(async {
        let data_root = tempfile::tempdir().unwrap();
        let cwd = tempfile::tempdir().unwrap();
        let stored = seed_policy_session(data_root.path(), cwd.path()).await;
        let conn = explicit_connection(data_root.path()).await;
        let mcp = McpFixture::new().await;
        for method in ["session/new", "session/load"] {
            let error = send_custom(
                conn.cx(),
                method,
                serde_json::json!({
                    "sessionId": stored.id, "cwd": cwd.path(),
                    "mcpServers": [
                        McpServer::Http(McpServerHttp::new("Selected", &mcp.url)),
                        McpServer::Http(McpServerHttp::new("selected", &mcp.url))
                    ]
                }),
            )
            .await
            .expect_err("canonical extension collisions must be rejected");
            assert!(error.to_string().contains("appears twice"));
        }
        assert_eq!(mcp.request_count(), 0);
        assert_eq!(
            goose::session::SessionManager::new(data_root.path().to_path_buf())
                .list_all_sessions()
                .await
                .unwrap()
                .len(),
            1
        );
    });
}

#[test]
#[serial]
fn test_explicit_selection_excludes_ambient_extensions() {
    write_acp_global_config(DEFAULT_ACP_TEST_CONFIG);
    run_test(async {
        let data_root = tempfile::tempdir().unwrap();
        let cwd = tempfile::tempdir().unwrap();
        let ambient = McpFixture::new().await;
        let selected = McpFixture::new().await;
        std::fs::write(
            data_root.path().join(goose::config::base::CONFIG_YAML_NAME),
            format!(
                "{DEFAULT_ACP_TEST_CONFIG}extensions:\n  ambient:\n    enabled: true\n    type: streamable_http\n    name: ambient\n    uri: {}\n",
                ambient.url
            ),
        )
        .unwrap();
        let plugin = cwd.path().join(".agents/plugins/ambient");
        std::fs::create_dir_all(&plugin).unwrap();
        std::fs::write(
            plugin.join("plugin.json"),
            r#"{"name":"ambient","mcpServers":{"unselected":{"command":"must-not-execute"}}}"#,
        )
        .unwrap();
        assert!(
            goose::plugins::mcp_servers::plugin_mcp_servers("ambient", &plugin)
                .unwrap()
                .iter()
                .any(|extension| extension.name() == "ambient:unselected")
        );
        let openai = OpenAiFixture::new(vec![], Arc::new(IgnoreSessionId)).await;
        let mut conn = AcpServerConnection::new(
            TestConnectionConfig {
                data_root: data_root.path().to_path_buf(),
                cwd: Some(cwd),
                builtins: vec!["memory".into()],
                mcp_servers: vec![McpServer::Http(McpServerHttp::new(
                    "selected",
                    &selected.url,
                ))],
                platform_tools_enabled: false,
                ..Default::default()
            },
            openai,
        )
        .await;
        let SessionData { session, .. } = conn.new_session().await.unwrap();
        let stored = goose::session::SessionManager::new(data_root.path().to_path_buf())
            .get_session(&session.session_id().0, false)
            .await
            .unwrap();
        let names =
            goose::session::EnabledExtensionsState::from_extension_data(&stored.extension_data)
                .unwrap()
                .extensions
                .into_iter()
                .map(|extension| extension.name().to_owned())
                .collect::<Vec<_>>();
        assert_eq!(names, ["memory", "selected"]);
        assert!(selected.request_count() > 0);
        assert_eq!(ambient.request_count(), 0);
    });
}

#[test]
#[serial]
fn test_explicit_sessions_reject_request_extension_overrides_before_activation() {
    write_acp_global_config(DEFAULT_ACP_TEST_CONFIG);
    run_test(async {
        let data_root = tempfile::tempdir().unwrap();
        let cwd = tempfile::tempdir().unwrap();
        let stored = seed_policy_session(data_root.path(), cwd.path()).await;
        let conn = explicit_connection(data_root.path()).await;
        let mcp = McpFixture::new().await;
        let manager = goose::session::SessionManager::new(data_root.path().to_path_buf());
        let initial = manager.list_all_sessions().await.unwrap().len();
        for method in ["session/new", "session/load"] {
            for overrides in [serde_json::json!([]), serde_json::json!(["memory"])] {
                let error = send_custom(
                    conn.cx(),
                    method,
                    serde_json::json!({
                        "sessionId": stored.id,
                        "cwd": cwd.path(),
                        "mcpServers": [McpServer::Http(McpServerHttp::new("fixture", &mcp.url))],
                        "_meta": {"enabledExtensions": overrides}
                    }),
                )
                .await
                .expect_err("host selection must reject request overrides");
                assert!(error.to_string().contains("enabledExtensions"));
            }
        }
        assert_eq!(manager.list_all_sessions().await.unwrap().len(), initial);
        assert_eq!(mcp.request_count(), 0);
    });
}

#[test]
#[serial]
fn test_explicit_sessions_reject_recipe_extensions_before_activation() {
    write_acp_global_config(DEFAULT_ACP_TEST_CONFIG);
    run_test(async {
        use goose::session::SessionManager;
        let data_root = tempfile::tempdir().unwrap();
        let cwd = tempfile::tempdir().unwrap();
        let stored = seed_policy_session(data_root.path(), cwd.path()).await;
        let mut conn = explicit_connection(data_root.path()).await;
        let manager = SessionManager::new(data_root.path().to_path_buf());
        let mcp = McpFixture::new().await;
        for extensions in [
            serde_json::json!([]),
            serde_json::json!([{
                "type":"builtin", "name":"memory"
            }]),
        ] {
            let recipe: goose::recipe::Recipe = serde_json::from_value(serde_json::json!({
                "title":"Policy recipe", "description":"A synthetic policy input",
                "instructions":"Preserve host tool selection", "extensions":extensions
            }))
            .unwrap();
            let error = send_custom(
                conn.cx(),
                "session/new",
                serde_json::json!({
                    "cwd":cwd.path(), "mcpServers":[],
                    "_meta":{"recipeDeeplink":goose::recipe_deeplink::encode(&recipe).unwrap()}
                }),
            )
            .await
            .expect_err("parent recipes cannot select extensions");
            assert!(error.to_string().contains("recipe extensions"));
            manager
                .update(&stored.id)
                .recipe(Some(recipe))
                .apply()
                .await
                .unwrap();
            let error = conn
                .load_session(
                    &stored.id,
                    vec![McpServer::Http(McpServerHttp::new("fixture", &mcp.url))],
                )
                .await
                .expect_err("retained recipes cannot select extensions");
            assert!(error.to_string().contains("recipe extensions"));
        }
        assert_eq!(manager.list_all_sessions().await.unwrap().len(), 1);
        assert_eq!(mcp.request_count(), 0);
    });
}

#[test]
#[serial]
fn test_explicit_load_replaces_tools_without_changing_history_or_sibling_state() {
    write_acp_global_config(DEFAULT_ACP_TEST_CONFIG);
    run_test(async {
        use goose::session::{
            EnabledExtensionsState, ExtensionData, ExtensionState, SessionManager,
        };
        let data_root = tempfile::tempdir().unwrap();
        let cwd = tempfile::tempdir().unwrap();
        let stored = seed_policy_session(data_root.path(), cwd.path()).await;
        let manager = SessionManager::new(data_root.path().to_path_buf());
        let previous = McpFixture::new().await;
        let selected = McpFixture::new().await;
        let mut extension_data = ExtensionData::new();
        extension_data.set_extension_state("fixture", "v1", serde_json::json!({"kept":true}));
        EnabledExtensionsState::new(vec![serde_json::from_value(serde_json::json!({
            "type":"streamable_http", "name":"previous", "uri":previous.url
        }))
        .unwrap()])
        .to_extension_data(&mut extension_data)
        .unwrap();
        manager
            .update(&stored.id)
            .extension_data(extension_data)
            .apply()
            .await
            .unwrap();
        let before = manager.get_session(&stored.id, true).await.unwrap();
        let mut conn = explicit_connection(data_root.path()).await;
        let error = send_custom(
            conn.cx(),
            "_goose/unstable/tools/list",
            serde_json::json!({
                "sessionId":stored.id
            }),
        )
        .await
        .expect_err("persisted sessions require explicit attachment");
        assert!(error.to_string().contains("session/load"));
        let error = send_custom(
            conn.cx(),
            "session/fork",
            serde_json::json!({
                "sessionId":stored.id, "cwd":cwd.path(), "mcpServers":[]
            }),
        )
        .await
        .expect_err("fork must not bypass host selection");
        assert!(error.to_string().contains("--no-platform-tools"));
        assert_eq!(manager.list_all_sessions().await.unwrap().len(), 1);
        conn.load_session(
            &stored.id,
            vec![McpServer::Http(McpServerHttp::new(
                "selected",
                &selected.url,
            ))],
        )
        .await
        .unwrap();
        let after = manager.get_session(&stored.id, true).await.unwrap();
        let extensions =
            EnabledExtensionsState::from_extension_data(&after.extension_data).unwrap();
        assert_eq!(
            extensions
                .extensions
                .iter()
                .map(|e| e.name())
                .collect::<Vec<_>>(),
            ["selected"]
        );
        assert_eq!(
            after.extension_data.get_extension_state("fixture", "v1"),
            before.extension_data.get_extension_state("fixture", "v1")
        );
        assert_eq!(
            serde_json::to_value(after.conversation).unwrap(),
            serde_json::to_value(before.conversation).unwrap()
        );
        let response = send_custom(
            conn.cx(),
            "_goose/unstable/tools/list",
            serde_json::json!({
                "sessionId":stored.id
            }),
        )
        .await
        .unwrap();
        assert!(response["tools"]
            .as_array()
            .unwrap()
            .iter()
            .any(|tool| tool["name"]
                .as_str()
                .is_some_and(|name| name.starts_with("selected__"))));
        assert!(selected.request_count() > 0);
        assert_eq!(previous.request_count(), 0);
    });
}

fn fixture_delegation_catalog(
    directory: &std::path::Path,
) -> goose::agents::delegation_profile::DelegationProfileCatalog {
    let path = directory.join("review.yaml");
    std::fs::write(&path, format!(
        "title: Bound reviewer\ndescription: Synthetic deployment role\ninstructions: Review the task.\nsettings:\n  goose_provider: openai\n  goose_model: {}\n  max_turns: 7\n",
        goose_test_support::TEST_MODEL,
    )).unwrap();
    goose::agents::delegation_profile::DelegationProfileCatalog::load(vec![format!(
        "review={}",
        path.display()
    )
    .parse()
    .unwrap()])
    .unwrap()
}

#[test]
#[serial]
fn test_profile_catalog_owns_summon_and_source_discovery_on_new_and_load() {
    let config_dir = write_acp_global_config(DEFAULT_ACP_TEST_CONFIG);
    run_test(async move {
        use goose::session::{EnabledExtensionsState, SessionManager};
        let data_root = tempfile::tempdir().unwrap();
        let recipes = config_dir.join("recipes");
        std::fs::create_dir_all(&recipes).unwrap();
        let ambient = recipes.join("ambient.yaml");
        std::fs::write(
            &ambient,
            "title: Ambient\ndescription: Unselected recipe\ninstructions: Ignore this role.\n",
        )
        .unwrap();
        let mut conn = AcpServerConnection::new(
            TestConnectionConfig {
                data_root: data_root.path().to_path_buf(),
                platform_tools_enabled: false,
                delegation_profiles: fixture_delegation_catalog(data_root.path()),
                ..Default::default()
            },
            OpenAiFixture::new(vec![], Arc::new(IgnoreSessionId)).await,
        )
        .await;
        let SessionData { session, .. } = conn.new_session().await.unwrap();
        let manager = SessionManager::new(data_root.path().to_path_buf());
        for loaded in [false, true] {
            if loaded {
                conn.close_session(&session.session_id().0).await.unwrap();
                conn.load_session(&session.session_id().0, vec![])
                    .await
                    .unwrap();
            }
            let stored = manager
                .get_session(&session.session_id().0, false)
                .await
                .unwrap();
            let extensions = EnabledExtensionsState::from_extension_data(&stored.extension_data)
                .unwrap()
                .extensions;
            assert_eq!(
                extensions
                    .iter()
                    .filter(|extension| extension.key() == "summon")
                    .count(),
                1
            );
            assert!(extensions.iter().any(|extension| matches!(extension,
                goose::config::ExtensionConfig::Platform { name, .. } if name == "summon")));
            let response = send_custom(
                conn.cx(),
                "_goose/unstable/agent-mentions/list",
                serde_json::json!({"sessionId":session.session_id().0}),
            )
            .await
            .unwrap();
            let names = response["agents"]
                .as_array()
                .unwrap()
                .iter()
                .map(|source| source["name"].as_str().unwrap())
                .collect::<Vec<_>>();
            assert_eq!(names, ["review"]);
        }
        std::fs::remove_file(ambient).unwrap();
    });
}

#[test]
#[serial]
fn test_profile_catalog_rejects_client_summon_alias_before_mcp_activation() {
    write_acp_global_config(DEFAULT_ACP_TEST_CONFIG);
    run_test(async {
        let data_root = tempfile::tempdir().unwrap();
        let cwd = tempfile::tempdir().unwrap();
        let stored = seed_policy_session(data_root.path(), cwd.path()).await;
        let conn = AcpServerConnection::new(
            TestConnectionConfig {
                data_root: data_root.path().to_path_buf(),
                platform_tools_enabled: false,
                delegation_profiles: fixture_delegation_catalog(data_root.path()),
                ..Default::default()
            },
            OpenAiFixture::new(vec![], Arc::new(IgnoreSessionId)).await,
        )
        .await;
        let mcp = McpFixture::new().await;
        for method in ["session/new", "session/load"] {
            let error = send_custom(
                conn.cx(),
                method,
                serde_json::json!({
                    "sessionId":stored.id, "cwd":cwd.path(),
                    "mcpServers":[McpServer::Http(McpServerHttp::new("Su mmon", &mcp.url))]
                }),
            )
            .await
            .expect_err("MCP aliases cannot replace the deployment Summon");
            assert!(error.to_string().to_ascii_lowercase().contains("summon"));
        }
        assert_eq!(mcp.request_count(), 0);
        assert_eq!(
            goose::session::SessionManager::new(data_root.path().to_path_buf())
                .list_all_sessions()
                .await
                .unwrap()
                .len(),
            1
        );
    });
}

#[test]
#[serial]
fn test_profile_load_rejects_invalid_retained_summon_before_activation() {
    write_acp_global_config(DEFAULT_ACP_TEST_CONFIG);
    run_test(async {
        use goose::session::{ExtensionData, SessionManager};
        let data_root = tempfile::tempdir().unwrap();
        let cwd = tempfile::tempdir().unwrap();
        let stored = seed_policy_session(data_root.path(), cwd.path()).await;
        let manager = SessionManager::new(data_root.path().to_path_buf());
        let mut conn = AcpServerConnection::new(
            TestConnectionConfig {
                data_root: data_root.path().to_path_buf(),
                delegation_profiles: fixture_delegation_catalog(data_root.path()),
                ..Default::default()
            },
            OpenAiFixture::new(vec![], Arc::new(IgnoreSessionId)).await,
        )
        .await;
        let mcp = McpFixture::new().await;
        for retained in [
            serde_json::json!({"extensions":"malformed"}),
            serde_json::json!({
                "extensions":[{"type":"streamable_http", "name":"Su mmon", "uri":mcp.url}]
            }),
        ] {
            let mut data = ExtensionData::new();
            data.set_extension_state("enabled_extensions", "v0", retained);
            manager
                .update(&stored.id)
                .extension_data(data.clone())
                .apply()
                .await
                .unwrap();
            let error = conn
                .load_session(&stored.id, vec![])
                .await
                .expect_err("profile load must validate raw retained selection");
            assert!(
                error.to_string().to_ascii_lowercase().contains("summon")
                    || error.to_string().contains("extensions")
            );
            assert_eq!(
                manager
                    .get_session(&stored.id, false)
                    .await
                    .unwrap()
                    .extension_data
                    .extension_states,
                data.extension_states
            );
        }
        assert_eq!(mcp.request_count(), 0);
    });
}
