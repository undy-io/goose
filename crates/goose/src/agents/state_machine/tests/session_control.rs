use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use futures::TryStreamExt;
use goose_sdk_types::custom_requests::{SessionControlPhase, SessionControlResponse};
use tokio_util::sync::CancellationToken;
use tokio_util::task::AbortOnDropHandle;

use super::calculator_extension::{value, ADD};
use super::hooks_lifecycle::{HookTestEnv, RECORD_AND_ALLOW_SCRIPT};
use super::pipeline::{test_pipeline, TestPipeline};
use crate::agents::{SessionConfig, StateMachineServices};
use crate::conversation::message::Message;
use crate::session::context_edit::{ContextEditOperation, ContextInstructions, StoredContextEdit};

async fn observed(mut condition: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while !condition() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("session reached the observed control boundary");
}

fn start_reply(
    services: Arc<StateMachineServices>,
    session_id: String,
    text: &'static str,
    cancel: CancellationToken,
) -> AbortOnDropHandle<Result<Vec<crate::agents::AgentEvent>>> {
    AbortOnDropHandle::new(tokio::spawn(async move {
        services
            .reply(
                Message::user().with_text(text),
                SessionConfig {
                    id: session_id,
                    schedule_id: None,
                    max_turns: Some(3),
                },
                Some(cancel),
            )
            .await?
            .try_collect()
            .await
    }))
}

async fn attach_services(pipeline: &TestPipeline) -> Arc<StateMachineServices> {
    let services = pipeline.services().await.clone();
    services
        .attach_session(
            &pipeline.session_id,
            1,
            crate::agents::Attachment {
                client: crate::agents::extension_manager::ClientContext::new(
                    &crate::agents::GoosePlatform::GooseCli,
                    None,
                ),
                session_names: None,
            },
        )
        .await;
    services
}

async fn held_response(services: &StateMachineServices, id: &str) -> SessionControlResponse {
    observed(|| {
        let status = services.control_status(id).unwrap();
        status.phase == SessionControlPhase::Paused && status.response_references.is_some()
    })
    .await;
    services.control_status(id).unwrap()
}

#[tokio::test]
async fn response_breakpoint_precedes_tool_hooks_and_holds_the_following_response() -> Result<()> {
    let hooks = HookTestEnv::new("PreToolUse", RECORD_AND_ALLOW_SCRIPT);
    let (pipeline, api) = test_pipeline().await?;
    let pipeline = pipeline.with_hook_manager(hooks.hook_manager());
    let services = attach_services(&pipeline).await;
    let id = &pipeline.session_id;
    services.control_response_breakpoint(id, true)?;
    api.on("propose a tool").call(ADD, value(1));
    api.on("result: 1").reply("finished after the tool");
    let cancel = CancellationToken::new();
    let _cancel_on_drop = cancel.clone().drop_guard();
    let reply = start_reply(services.clone(), id.clone(), "propose a tool", cancel);

    let first = held_response(&services, id).await;
    assert!(first.pause_after_response);
    assert!(!reply.is_finished());
    assert_eq!(api.call_count(), 1);
    assert_eq!(pipeline.calculator_total(), 0);
    assert!(hooks.payloads().is_empty());
    let references = first.response_references.unwrap();
    assert!(!references.is_empty());
    let mut offered = false;
    for reference in &references {
        offered |= pipeline
            .session_manager
            .read_stored_message(id, reference)
            .await?
            .message
            .is_tool_call();
    }
    assert!(offered);

    services.control_resume(id)?;
    let second = held_response(&services, id).await;
    assert_eq!(pipeline.calculator_total(), 1);
    assert_eq!(hooks.payloads().len(), 1);
    assert_eq!(api.call_count(), 2);
    assert!(!reply.is_finished());
    assert!(second
        .response_references
        .as_ref()
        .unwrap()
        .iter()
        .all(|reference| !references.contains(reference)));
    let disabled = services.control_response_breakpoint(id, false)?;
    assert_eq!(disabled.phase, SessionControlPhase::Paused);
    assert_eq!(disabled.response_references, second.response_references);
    services.control_resume(id)?;
    tokio::time::timeout(Duration::from_secs(10), reply).await???;
    assert_eq!(api.call_count(), 2);
    assert!(services.control_status(id)?.response_references.is_none());
    Ok(())
}

#[tokio::test]
async fn response_breakpoint_holds_plain_text_before_stop_hooks_and_completion() -> Result<()> {
    let hooks = HookTestEnv::new("Stop", RECORD_AND_ALLOW_SCRIPT);
    let (pipeline, api) = test_pipeline().await?;
    let pipeline = pipeline.with_hook_manager(hooks.hook_manager());
    let services = attach_services(&pipeline).await;
    let id = &pipeline.session_id;
    services.control_response_breakpoint(id, true)?;
    api.on("plain response").reply("review this before Stop");
    let cancel = CancellationToken::new();
    let _cancel_on_drop = cancel.clone().drop_guard();
    let reply = start_reply(services.clone(), id.clone(), "plain response", cancel);
    let status = held_response(&services, id).await;
    assert!(!reply.is_finished());
    assert!(hooks.payloads().is_empty());
    assert_eq!(api.call_count(), 1);
    for reference in status.response_references.unwrap() {
        assert!(!pipeline
            .session_manager
            .read_stored_message(id, &reference)
            .await?
            .message
            .as_concat_text()
            .is_empty());
    }
    services.control_response_breakpoint(id, false)?;
    services.control_resume(id)?;
    tokio::time::timeout(Duration::from_secs(10), reply).await???;
    assert_eq!(hooks.payloads().len(), 1);
    assert_eq!(api.call_count(), 1);
    Ok(())
}

#[tokio::test]
async fn removing_the_complete_response_receipt_regenerates_from_edited_context() -> Result<()> {
    let (pipeline, api) = test_pipeline().await?;
    let services = attach_services(&pipeline).await;
    let id = &pipeline.session_id;
    services.control_response_breakpoint(id, true)?;
    api.on("regenerate this response")
        .reply("replacement response");
    api.on("regenerate this response")
        .reply_with_distinct_ids(["discarded first ", "discarded second ", "discarded third"])
        .times(1);
    let cancel = CancellationToken::new();
    let _cancel_on_drop = cancel.clone().drop_guard();
    let reply = start_reply(
        services.clone(),
        id.clone(),
        "regenerate this response",
        cancel,
    );
    let first = held_response(&services, id)
        .await
        .response_references
        .unwrap();
    let rows = pipeline
        .session_manager
        .list_stored_messages(id, None, 100)
        .await?
        .messages;
    assert_eq!(rows[0].message.as_concat_text(), "regenerate this response");
    assert_eq!(
        first,
        rows.iter()
            .skip(1)
            .map(|row| row.reference.clone())
            .collect::<Vec<_>>()
    );
    assert_eq!(
        rows.iter()
            .filter(|row| row.message.as_concat_text().starts_with("discarded"))
            .count(),
        3
    );
    assert!(!reply.is_finished());
    services
        .edit_stored_context(
            id.clone(),
            StoredContextEdit {
                operations: first
                    .iter()
                    .map(|reference| ContextEditOperation::Remove {
                        reference: reference.clone(),
                    })
                    .collect(),
                instructions: Some(ContextInstructions {
                    system_prompt_override: Some("regeneration instruction marker".into()),
                    system_prompt_extras: Vec::new(),
                }),
            },
        )
        .await?;
    assert_eq!(
        services.control_status(id)?.response_references.as_ref(),
        Some(&first)
    );
    services.control_resume(id)?;
    let second = held_response(&services, id)
        .await
        .response_references
        .unwrap();
    assert!(second.iter().all(|reference| !first.contains(reference)));
    assert!(!second.is_empty());
    assert_eq!(api.call_count(), 2);
    let calls = api.calls();
    assert!(calls[1].system_contains("regeneration instruction marker"));
    assert!(calls[1].input_contains("regenerate this response"));
    assert!(!calls[1].input_contains("discarded"));
    for reference in &first {
        assert!(pipeline
            .session_manager
            .read_stored_message(id, reference)
            .await
            .is_err());
    }
    assert!(!reply.is_finished());
    services.control_response_breakpoint(id, false)?;
    services.control_resume(id)?;
    tokio::time::timeout(Duration::from_secs(10), reply).await???;
    assert_eq!(api.call_count(), 2);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn returned_error_after_response_publication_clears_receipt_without_poisoning() -> Result<()>
{
    let (pipeline, api) = test_pipeline().await?;
    let services = attach_services(&pipeline).await;
    let id = &pipeline.session_id;
    services.control_response_breakpoint(id, true)?;
    let response = api
        .on("response before load error")
        .hold_reply("committed before load error");
    struct Release(super::dummy_api::ResponseGate, CancellationToken);
    impl Drop for Release {
        fn drop(&mut self) {
            self.0.release();
            self.1.cancel();
        }
    }
    let cancel = CancellationToken::new();
    let _release = Release(response.clone(), cancel.clone());
    let mut reply = start_reply(
        services.clone(),
        id.clone(),
        "response before load error",
        cancel,
    );
    tokio::time::timeout(Duration::from_secs(10), response.entered()).await?;
    let pool = pipeline.session_manager.storage().pool().await?;
    let damaged: Result<(i64, String)> = async {
        let saved = sqlx::query_as::<_, (i64, String)>(
            "SELECT id, content_json FROM messages WHERE session_id = ? ORDER BY message_order, id LIMIT 1",
        ).bind(id).fetch_one(pool).await?;
        sqlx::query("UPDATE messages SET content_json = '{' WHERE id = ?")
            .bind(saved.0).execute(pool).await?;
        Ok(saved)
    }.await;
    response.release();
    let ended = tokio::time::timeout(Duration::from_secs(10), &mut reply).await;
    if ended.is_err() {
        reply.abort();
        let _ = reply.await;
    }
    if let Ok((reference, content)) = &damaged {
        sqlx::query("UPDATE messages SET content_json = ? WHERE id = ?")
            .bind(content)
            .bind(reference)
            .execute(pool)
            .await?;
    }
    damaged?;
    let error = ended??.expect_err("the settlement read must report stored corruption");
    assert!(error.downcast_ref::<serde_json::Error>().is_some());
    let status = services.control_status(id)?;
    assert_eq!(status.phase, SessionControlPhase::Paused);
    assert!(status.pause_after_response);
    assert!(status.response_references.is_none());
    assert!(status.detail.is_none());
    assert_eq!(api.call_count(), 1);
    assert_eq!(
        pipeline
            .session()
            .await?
            .conversation
            .unwrap()
            .last()
            .unwrap()
            .as_concat_text(),
        "committed before load error"
    );
    services.control_resume(id)?;
    Ok(())
}

#[tokio::test]
async fn response_breakpoint_cancellation_settles_tool_text_empty_and_error_batches() -> Result<()>
{
    for kind in ["tool", "text", "empty", "error"] {
        let expected_calls = if kind == "error" {
            // Transport retries finish inside the one admitted inference.
            goose_providers::retry::DEFAULT_MAX_RETRIES + 1
        } else {
            1
        };
        let hooks = HookTestEnv::new("PreToolUse", RECORD_AND_ALLOW_SCRIPT);
        let (pipeline, api) = test_pipeline().await?;
        let pipeline = pipeline.with_hook_manager(hooks.hook_manager());
        let services = attach_services(&pipeline).await;
        let id = &pipeline.session_id;
        services.control_response_breakpoint(id, true)?;
        match kind {
            "tool" => {
                api.on("cancel held response").call(ADD, value(5));
            }
            "text" => {
                api.on("cancel held response").reply("held response");
            }
            "empty" => {
                api.on("cancel held response").reply("");
            }
            _ => {
                api.on("cancel held response")
                    .server_error("controlled inference failure");
            }
        }
        let cancel = CancellationToken::new();
        let _cancel_on_drop = cancel.clone().drop_guard();
        let reply = start_reply(
            services.clone(),
            id.clone(),
            "cancel held response",
            cancel.clone(),
        );
        let references = held_response(&services, id)
            .await
            .response_references
            .unwrap();
        assert!(!references.is_empty());
        assert_eq!(api.call_count(), expected_calls);
        let mut requests = std::collections::HashSet::new();
        let mut empty_message = false;
        for reference in &references {
            let message = pipeline
                .session_manager
                .read_stored_message(id, reference)
                .await?
                .message;
            requests.extend(
                message
                    .get_tool_request_ids()
                    .into_iter()
                    .map(str::to_owned),
            );
            empty_message |= message.content.is_empty();
        }
        if kind == "empty" {
            assert!(empty_message);
        }
        assert!(!reply.is_finished());
        cancel.cancel();
        tokio::time::timeout(Duration::from_secs(10), reply).await???;
        let status = services.control_status(id)?;
        assert_eq!(status.phase, SessionControlPhase::Paused);
        assert!(status.response_references.is_none());
        assert!(status.detail.is_none());
        let session = pipeline.session().await?;
        let answers = session
            .conversation
            .as_ref()
            .unwrap()
            .iter()
            .flat_map(Message::get_tool_response_ids)
            .collect::<std::collections::HashSet<_>>();
        assert!(requests.iter().all(|id| answers.contains(id.as_str())));
        assert_eq!(pipeline.calculator_total(), 0);
        assert!(hooks.payloads().is_empty());
        assert_eq!(api.call_count(), expected_calls);
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn response_breakpoint_checks_actual_preparation_and_preserves_known_unsupported_prompt(
) -> Result<()> {
    use super::dummy_api::ProviderFeatures;
    use super::pipeline::test_pipeline_with;
    let hooks = HookTestEnv::new("UserPromptSubmit", RECORD_AND_ALLOW_SCRIPT);
    let (pipeline, api) = test_pipeline_with(ProviderFeatures {
        manages_own_context: true,
        ..Default::default()
    })
    .await?;
    let pipeline = pipeline.with_hook_manager(hooks.hook_manager());
    let services = attach_services(&pipeline).await;
    let id = &pipeline.session_id;
    let unsupported = services.provider(id).await?;
    services.control_response_breakpoint(id, true)?;
    let error = tokio::time::timeout(
        Duration::from_secs(10),
        start_reply(
            services.clone(),
            id.clone(),
            "unknown provider capability",
            CancellationToken::new(),
        ),
    )
    .await??
    .unwrap_err();
    assert!(error
        .to_string()
        .contains("providers managing their own context"));
    let status = services.control_status(id)?;
    assert_eq!(status.phase, SessionControlPhase::Paused);
    assert!(status.response_references.is_none());
    assert!(status.detail.is_none());
    assert_eq!(api.call_count(), 0);
    assert_eq!(hooks.payloads().len(), 1);
    assert_eq!(
        pipeline
            .session()
            .await?
            .conversation
            .unwrap()
            .last()
            .unwrap()
            .as_concat_text(),
        "unknown provider capability"
    );
    services.control_response_breakpoint(id, false)?;
    services.control_resume(id)?;

    let response = api
        .on("known unsupported prompt")
        .hold_reply("known unsupported response");
    struct Release(super::dummy_api::ResponseGate);
    impl Drop for Release {
        fn drop(&mut self) {
            self.0.release();
        }
    }
    let _release = Release(response.clone());
    let cancel = CancellationToken::new();
    let _cancel_on_drop = cancel.clone().drop_guard();
    let reply = start_reply(
        services.clone(),
        id.clone(),
        "known unsupported prompt",
        cancel,
    );
    tokio::time::timeout(Duration::from_secs(10), response.entered()).await?;
    services.control_pause(id)?;
    response.release();
    observed(|| services.control_status(id).unwrap().phase == SessionControlPhase::Paused).await;
    let before = pipeline.session().await?;
    let error = services.control_response_breakpoint(id, true).unwrap_err();
    assert!(error
        .to_string()
        .contains("providers managing their own context"));
    assert!(!reply.is_finished());
    assert!(!services.control_status(id)?.pause_after_response);
    let after = pipeline.session().await?;
    assert_eq!(after.conversation, before.conversation);
    assert_eq!(
        after.stored_message_references,
        before.stored_message_references
    );
    assert_eq!(hooks.payloads().len(), 2);
    services.control_resume(id)?;
    tokio::time::timeout(Duration::from_secs(10), reply).await???;
    assert_eq!(api.call_count(), 1);

    let (supported, supported_api) = test_pipeline().await?;
    let provider = supported
        .services()
        .await
        .provider(&supported.session_id)
        .await?;
    services.providers.set_provider(id, provider).await;
    services.control_response_breakpoint(id, true)?;
    supported_api
        .on("rebuilt supported machine")
        .reply("supported response");
    let cancel = CancellationToken::new();
    let _cancel_on_drop = cancel.clone().drop_guard();
    let reply = start_reply(
        services.clone(),
        id.clone(),
        "rebuilt supported machine",
        cancel,
    );
    held_response(&services, id).await;
    services.control_response_breakpoint(id, false)?;
    services.control_resume(id)?;
    tokio::time::timeout(Duration::from_secs(10), reply).await???;
    services.providers.set_provider(id, unsupported).await;
    services.control_response_breakpoint(id, true)?;
    let error = tokio::time::timeout(
        Duration::from_secs(10),
        start_reply(
            services.clone(),
            id.clone(),
            "rebuilt unsupported machine",
            CancellationToken::new(),
        ),
    )
    .await??
    .unwrap_err();
    assert!(error
        .to_string()
        .contains("providers managing their own context"));
    assert_eq!(api.call_count(), 1);
    assert_eq!(supported_api.call_count(), 1);
    assert!(services.control_status(id)?.detail.is_none());
    Ok(())
}

#[tokio::test]
async fn armed_idle_close_and_reload_intercept_the_next_response() -> Result<()> {
    let (pipeline, api) = test_pipeline().await?;
    let services = attach_services(&pipeline).await;
    let id = &pipeline.session_id;
    let provider = services.provider(id).await?;
    services.control_response_breakpoint(id, true)?;
    assert!(services.detach_session(id, 1).await);
    assert!(services.control_status(id)?.pause_after_response);
    assert_eq!(api.call_count(), 0);
    attach_services(&pipeline).await;
    services.providers.set_provider(id, provider).await;
    api.on("after armed reload").reply("reloaded response");
    let cancel = CancellationToken::new();
    let _cancel_on_drop = cancel.clone().drop_guard();
    let reply = start_reply(services.clone(), id.clone(), "after armed reload", cancel);
    let status = held_response(&services, id).await;
    assert!(status.pause_after_response);
    assert!(!reply.is_finished());
    assert_eq!(api.call_count(), 1);
    services.control_response_breakpoint(id, false)?;
    services.control_resume(id)?;
    tokio::time::timeout(Duration::from_secs(10), reply).await???;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn response_breakpoint_preserves_an_accepted_steer_once() -> Result<()> {
    let (pipeline, api) = test_pipeline().await?;
    let services = attach_services(&pipeline).await;
    let id = &pipeline.session_id;
    services.control_response_breakpoint(id, true)?;
    let response = api
        .on("start a steered task")
        .hold_reply("first held answer");
    api.on("accepted teacher steer")
        .reply("answer after the steer");
    struct Release(super::dummy_api::ResponseGate);
    impl Drop for Release {
        fn drop(&mut self) {
            self.0.release();
        }
    }
    let _release = Release(response.clone());
    let cancel = CancellationToken::new();
    let _cancel_on_drop = cancel.clone().drop_guard();
    let reply = start_reply(services.clone(), id.clone(), "start a steered task", cancel);
    tokio::time::timeout(Duration::from_secs(10), response.entered()).await?;
    services
        .steer(id, Message::user().with_text("accepted teacher steer"))
        .await?;
    response.release();
    let first = held_response(&services, id).await;
    assert!(services
        .steer(id, Message::user().with_text("rejected teacher steer"))
        .await
        .is_err());
    services.control_resume(id)?;
    let second = held_response(&services, id).await;
    assert_ne!(first.response_references, second.response_references);
    assert_eq!(api.call_count(), 2);
    let history = pipeline.session().await?.conversation.unwrap();
    assert_eq!(
        history
            .iter()
            .filter(|message| message.as_concat_text() == "accepted teacher steer")
            .count(),
        1
    );
    assert!(!history
        .iter()
        .any(|message| message.as_concat_text() == "rejected teacher steer"));
    services.control_response_breakpoint(id, false)?;
    services.control_resume(id)?;
    tokio::time::timeout(Duration::from_secs(10), reply).await???;
    assert_eq!(api.call_count(), 2);
    Ok(())
}

#[tokio::test]
async fn paused_input_refuses_without_effects_and_requires_explicit_resubmission() -> Result<()> {
    use crate::agents::tool_confirmation_coordinator::ConfirmationAnswer;
    use crate::permission::Permission;

    let hooks = HookTestEnv::new("UserPromptSubmit", RECORD_AND_ALLOW_SCRIPT);
    let (pipeline, api) = test_pipeline().await?;
    let pipeline = pipeline.with_hook_manager(hooks.hook_manager());
    let id = &pipeline.session_id;
    pipeline
        .session_manager
        .add_message(id, &Message::user().with_text("retained history"))
        .await?;
    pipeline
        .session_manager
        .update(id)
        .system_prompt_override(Some("retained override".into()))
        .system_prompt_extras([("retained extra".into(), "instruction".into())].into())
        .apply()
        .await?;
    let services = pipeline.services().await.clone();
    let confirmations = services.runtime.confirmations.session(id);
    confirmations.register_request("retained".into());
    let answer = ConfirmationAnswer::StateMachine(Permission::AllowOnce);
    confirmations.record_answer("retained", answer.clone())?;
    let control = services.runtime.ensure_control(id);
    control.request_pause(|| false)?;
    let before = pipeline.session().await?;
    api.on("paused input").reply("resubmitted once");

    let rejected = start_reply(
        services.clone(),
        id.clone(),
        "paused input",
        CancellationToken::new(),
    );
    let error = tokio::time::timeout(Duration::from_secs(10), rejected)
        .await??
        .unwrap_err();
    assert_eq!(
        error.to_string(),
        "Session is paused for management; retry when normal execution is resumed."
    );
    let after = pipeline.session().await?;
    assert_eq!(after.conversation, before.conversation);
    assert_eq!(
        after.stored_message_references,
        before.stored_message_references
    );
    assert_eq!(after.system_prompt_override, before.system_prompt_override);
    assert_eq!(after.system_prompt_extras, before.system_prompt_extras);
    assert_eq!(confirmations.answer("retained"), Some(answer));
    assert!(hooks.payloads().is_empty());
    assert_eq!(api.call_count(), 0);
    let status = control.snapshot(id, None);
    assert_eq!(status.phase, SessionControlPhase::Paused);
    assert!(!status.held_input);
    assert!(status.detail.is_none());
    assert!(services
        .steer(id, Message::user().with_text("rejected steer"))
        .await
        .is_err());

    control.resume()?;
    assert_eq!(api.call_count(), 0);
    let reply = start_reply(
        services,
        id.clone(),
        "paused input",
        CancellationToken::new(),
    );
    tokio::time::timeout(Duration::from_secs(10), reply).await???;
    let messages = pipeline.session().await?.conversation.unwrap();
    assert_eq!(
        messages
            .messages()
            .iter()
            .filter(|message| message.as_concat_text() == "paused input")
            .count(),
        1
    );
    assert_eq!(
        messages.last().unwrap().as_concat_text(),
        "resubmitted once"
    );
    assert_eq!(hooks.payloads().len(), 1);
    assert_eq!(api.call_count(), 1);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn duplicate_native_reply_does_not_poison_the_original_turn() -> Result<()> {
    let (pipeline, api) = test_pipeline().await?;
    let services = pipeline.services().await.clone();
    let control = services.runtime.ensure_control(&pipeline.session_id);
    let response = api.on("original input").hold_reply("original completed");
    struct Release(super::dummy_api::ResponseGate);
    impl Drop for Release {
        fn drop(&mut self) {
            self.0.release();
        }
    }
    let _release = Release(response.clone());
    let cancel = CancellationToken::new();
    let _cancel_on_drop = cancel.clone().drop_guard();
    let original = start_reply(
        services.clone(),
        pipeline.session_id.clone(),
        "original input",
        cancel,
    );
    tokio::time::timeout(Duration::from_secs(10), response.entered()).await?;
    let duplicate = start_reply(
        services,
        pipeline.session_id.clone(),
        "duplicate input",
        CancellationToken::new(),
    );
    let error = tokio::time::timeout(Duration::from_secs(10), duplicate)
        .await??
        .unwrap_err();
    assert_eq!(error.to_string(), "session already has an active turn");
    assert!(control
        .snapshot(&pipeline.session_id, None)
        .detail
        .is_none());
    response.release();
    tokio::time::timeout(Duration::from_secs(10), original).await???;
    let messages = pipeline.session().await?.conversation.unwrap();
    assert!(!messages
        .messages()
        .iter()
        .any(|message| message.as_concat_text() == "duplicate input"));
    assert_eq!(
        messages.last().unwrap().as_concat_text(),
        "original completed"
    );
    assert_eq!(api.call_count(), 1);
    control.request_pause(|| false)?;
    assert_eq!(
        control.snapshot(&pipeline.session_id, None).phase,
        SessionControlPhase::Paused
    );
    control.resume()?;
    Ok(())
}

#[tokio::test]
async fn cancellation_settles_admitted_preparation_but_abandonment_is_incomplete() -> Result<()> {
    for abandoned in [false, true] {
        let hooks = HookTestEnv::new("UserPromptSubmit", RECORD_AND_ALLOW_SCRIPT);
        let (pipeline, api) = test_pipeline().await?;
        let pipeline = pipeline.with_hook_manager(hooks.hook_manager());
        let services = pipeline.services().await.clone();
        let control = services.runtime.ensure_control(&pipeline.session_id);
        let lifetime = services.runtime.lock_lifetime(&pipeline.session_id).await;
        let cancel = CancellationToken::new();
        let _cancel_on_drop = cancel.clone().drop_guard();
        let reply = start_reply(
            services.clone(),
            pipeline.session_id.clone(),
            "unprepared input",
            cancel.clone(),
        );
        observed(|| control.is_busy()).await;
        control.request_pause(|| false)?;
        assert_eq!(
            control.snapshot(&pipeline.session_id, None).phase,
            SessionControlPhase::Pausing
        );
        if abandoned {
            reply.abort();
            assert!(reply.await.unwrap_err().is_cancelled());
            drop(lifetime);
        } else {
            cancel.cancel();
            drop(lifetime);
            assert!(tokio::time::timeout(Duration::from_secs(10), reply)
                .await???
                .is_empty());
        }
        assert!(pipeline.session().await?.conversation.unwrap().is_empty());
        assert!(hooks.payloads().is_empty());
        assert_eq!(api.call_count(), 0);
        let status = control.snapshot(&pipeline.session_id, None);
        assert_eq!(status.detail.is_some(), abandoned);
        assert_eq!(
            status.phase,
            if abandoned {
                SessionControlPhase::Pausing
            } else {
                SessionControlPhase::Paused
            }
        );
        assert_eq!(control.resume().is_err(), abandoned);
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pause_persists_current_response_before_executing_its_offered_tool() -> Result<()> {
    let (pipeline, api) = test_pipeline().await?;
    let services = pipeline.services().await.clone();
    let control = services.runtime.ensure_control(&pipeline.session_id);
    let response = api.on("add once").hold_call(ADD, value(7));
    api.on("result: 7").reply("finished");
    let reply = start_reply(
        services,
        pipeline.session_id.clone(),
        "add once",
        CancellationToken::new(),
    );
    tokio::time::timeout(Duration::from_secs(10), response.entered()).await?;
    let pause = control.request_pause(|| false);
    let phase = control.snapshot(&pipeline.session_id, None).phase;
    response.release();
    pause?;
    assert_eq!(phase, SessionControlPhase::Pausing);
    observed(|| control.snapshot(&pipeline.session_id, None).phase == SessionControlPhase::Paused)
        .await;

    let session = pipeline.session().await?;
    assert!(session
        .conversation
        .as_ref()
        .unwrap()
        .messages()
        .iter()
        .any(Message::is_tool_call));
    assert_eq!(pipeline.calculator_total(), 0);
    assert_eq!(api.call_count(), 1);
    control.resume()?;
    tokio::time::timeout(Duration::from_secs(10), reply).await???;
    assert_eq!(pipeline.calculator_total(), 7);
    assert_eq!(api.call_count(), 2);
    assert_eq!(
        pipeline
            .session()
            .await?
            .conversation
            .unwrap()
            .last()
            .unwrap()
            .as_concat_text(),
        "finished"
    );
    Ok(())
}

#[tokio::test]
async fn a_returned_preparation_error_allows_a_corrected_retry() -> Result<()> {
    let (pipeline, api) = test_pipeline().await?;
    let services = pipeline.services().await.clone();
    let control = services.runtime.ensure_control(&pipeline.session_id);
    pipeline
        .session_manager
        .update(&pipeline.session_id)
        .system_prompt_override(Some("{{".into()))
        .apply()
        .await?;
    let failed = start_reply(
        services.clone(),
        pipeline.session_id.clone(),
        "first attempt",
        CancellationToken::new(),
    );
    let error = tokio::time::timeout(Duration::from_secs(10), failed)
        .await??
        .expect_err("invalid native prompt template must fail");
    assert!(error.to_string().contains("render system prompt"));
    control.request_pause(|| false)?;
    assert_eq!(
        control.snapshot(&pipeline.session_id, None).phase,
        SessionControlPhase::Paused
    );
    control.resume()?;
    pipeline
        .session_manager
        .update(&pipeline.session_id)
        .system_prompt_override(None)
        .apply()
        .await?;
    api.on("corrected retry").reply("recovered");
    let retry = start_reply(
        services,
        pipeline.session_id.clone(),
        "corrected retry",
        CancellationToken::new(),
    );
    tokio::time::timeout(Duration::from_secs(10), retry).await???;
    assert_eq!(api.call_count(), 1);
    assert_eq!(
        pipeline
            .session()
            .await?
            .conversation
            .unwrap()
            .last()
            .unwrap()
            .as_concat_text(),
        "recovered"
    );
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn a_returned_settlement_load_error_allows_a_corrected_retry() -> Result<()> {
    let (hooks, release) = blocking_hook("Stop")?;
    let (pipeline, api) = test_pipeline().await?;
    let pipeline = pipeline.with_hook_manager(hooks.hook_manager());
    let services = pipeline.services().await.clone();
    let pool = pipeline.session_manager.storage().pool().await?;
    api.on("first attempt")
        .reply("response before storage failure");
    let mut failed = start_reply(
        services.clone(),
        pipeline.session_id.clone(),
        "first attempt",
        CancellationToken::new(),
    );
    observed(|| hooks.path().join("entered").exists()).await;
    let damaged: Result<(i64, String)> = async {
        let saved: (i64, String) = sqlx::query_as(
            "SELECT id, content_json FROM messages WHERE session_id = ? AND role = 'assistant' ORDER BY id DESC LIMIT 1",
        )
        .bind(&pipeline.session_id)
        .fetch_one(pool)
        .await?;
        sqlx::query("UPDATE messages SET content_json = '{' WHERE id = ?")
            .bind(saved.0)
            .execute(pool)
            .await?;
        Ok(saved)
    }
    .await;
    drop(release);
    let ended = tokio::time::timeout(Duration::from_secs(10), &mut failed).await;
    if ended.is_err() {
        failed.abort();
        let _ = failed.await;
    }
    if let Ok((id, contents)) = &damaged {
        sqlx::query("UPDATE messages SET content_json = ? WHERE id = ?")
            .bind(contents)
            .bind(id)
            .execute(pool)
            .await?;
    }
    std::fs::write(hooks.path().join("hook.sh"), RECORD_AND_ALLOW_SCRIPT)?;
    damaged?;
    let error = ended??.expect_err("settlement must report the malformed stored message");
    assert!(error.downcast_ref::<serde_json::Error>().is_some());
    assert_eq!(
        services.control_pause(&pipeline.session_id)?.phase,
        SessionControlPhase::Paused
    );
    services.control_resume(&pipeline.session_id)?;
    api.on("corrected retry")
        .reply("recovered after storage repair");
    tokio::time::timeout(
        Duration::from_secs(10),
        start_reply(
            services,
            pipeline.session_id.clone(),
            "corrected retry",
            CancellationToken::new(),
        ),
    )
    .await???;
    assert_eq!(api.call_count(), 2);
    assert_eq!(
        pipeline
            .session()
            .await?
            .conversation
            .unwrap()
            .last()
            .unwrap()
            .as_concat_text(),
        "recovered after storage repair"
    );
    Ok(())
}

#[tokio::test]
async fn cancelled_approval_resume_persists_the_native_interrupted_outcome() -> Result<()> {
    use crate::config::permission::PermissionLevel;
    use crate::config::GooseMode;
    use crate::conversation::message::MessageContent;
    use crate::permission::Permission;

    let (pipeline, api) = test_pipeline().await?;
    let pipeline = pipeline.with_goose_mode(GooseMode::Approve).await;
    pipeline.set_permission(ADD, PermissionLevel::AskBefore);
    api.on("request approval")
        .calls([("approval", ADD, value(7))]);
    pipeline.run(["request approval"]).await?;
    pipeline.confirm("approval", Permission::AllowOnce).await?;
    let services = pipeline.services().await;
    let control = services.runtime.ensure_control(&pipeline.session_id);
    control.request_pause(|| false)?;
    let cancel = CancellationToken::new();
    cancel.cancel();
    let stream = services
        .resume_turn(
            SessionConfig {
                id: pipeline.session_id.clone(),
                schedule_id: None,
                max_turns: Some(3),
            },
            cancel,
        )
        .await?
        .expect("native saved approval response resumes its turn");
    tokio::time::timeout(Duration::from_secs(10), stream.try_collect::<Vec<_>>()).await??;
    assert_eq!(pipeline.calculator_total(), 0);
    assert_eq!(api.call_count(), 1);
    let session = pipeline.session().await?;
    let response = session
        .conversation
        .as_ref()
        .unwrap()
        .messages()
        .iter()
        .flat_map(|message| &message.content)
        .find_map(|content| match content {
            MessageContent::ToolResponse(response) if response.id == "approval" => Some(response),
            _ => None,
        })
        .expect("native finalizer closes the approved but unexecuted tool call");
    assert_eq!(response.tool_result.as_ref().unwrap().is_error, Some(true));
    assert_eq!(
        control.snapshot(&pipeline.session_id, None).phase,
        SessionControlPhase::Paused
    );
    Ok(())
}

#[cfg(unix)]
fn blocking_hook(event: &str) -> Result<(HookTestEnv, std::fs::File)> {
    let hooks = HookTestEnv::new(
        event,
        "cat > \"$PLUGIN_ROOT/hook.log\"\nexec 3< \"$PLUGIN_ROOT/release\"\n: > \"$PLUGIN_ROOT/entered\"\nread -r ignored <&3 || true\n",
    );
    let fifo = hooks.path().join("release");
    let path = std::ffi::CString::new(fifo.as_os_str().as_encoded_bytes())?;
    // The CString owns a terminated native path for the duration of this call.
    assert_eq!(unsafe { libc::mkfifo(path.as_ptr(), 0o600) }, 0);
    let writer = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(fifo)?;
    Ok((hooks, writer))
}

#[cfg(unix)]
#[tokio::test]
async fn pause_waits_for_admitted_steer_and_post_tool_hooks() -> Result<()> {
    for event in ["UserPromptSubmit", "PostToolUse"] {
        let post_tool = event == "PostToolUse";
        let (hooks, release) = blocking_hook(event)?;
        let (pipeline, api) = test_pipeline().await?;
        let pipeline = pipeline.with_hook_manager(hooks.hook_manager());
        let services = pipeline.services().await.clone();
        let control = services.runtime.ensure_control(&pipeline.session_id);
        let session_id = pipeline.session_id.clone();
        api.on("guarded tool").call(ADD, value(7));
        api.on("result: 7").reply("finished");
        let work = tokio::spawn(async move {
            if post_tool {
                services
                    .reply(
                        Message::user().with_text("guarded tool"),
                        SessionConfig {
                            id: session_id,
                            schedule_id: None,
                            max_turns: Some(3),
                        },
                        None,
                    )
                    .await?
                    .try_collect::<Vec<_>>()
                    .await?;
            } else {
                services
                    .steer(&session_id, Message::user().with_text("late steer"))
                    .await?;
            }
            anyhow::Ok(())
        });
        observed(|| hooks.path().join("entered").exists()).await;
        control.request_pause(|| false)?;
        assert_eq!(
            control.snapshot(&pipeline.session_id, None).phase,
            SessionControlPhase::Pausing
        );
        assert_eq!(hooks.payloads().len(), 1);
        assert_eq!(pipeline.calculator_total(), if post_tool { 7 } else { 0 });
        drop(release);
        observed(|| {
            control.snapshot(&pipeline.session_id, None).phase == SessionControlPhase::Paused
        })
        .await;
        assert_eq!(api.call_count(), usize::from(post_tool));
        control.resume()?;
        tokio::time::timeout(Duration::from_secs(10), work).await???;
    }
    Ok(())
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn active_run_resumes_from_compacted_context_without_repeating_its_tool() -> Result<()> {
    const SUMMARIZE_HISTORY: &str = "Please summarize the conversation history";
    const SUMMARY: &str = "The calculator already added seven; report completion.";
    let (hooks, release) = blocking_hook("PostToolUse")?;
    let (pipeline, api) = test_pipeline().await?;
    let pipeline = pipeline.with_hook_manager(hooks.hook_manager());
    let services = pipeline.services().await.clone();
    let control = services.runtime.ensure_control(&pipeline.session_id);
    api.on("compact this active task")
        .call(ADD, value(7))
        .times(1);
    api.on(SUMMARIZE_HISTORY).reply(SUMMARY).times(1);
    api.on(SUMMARY).reply("finished from compacted context");
    let cancel = CancellationToken::new();
    let _cancel_on_drop = cancel.clone().drop_guard();
    let reply = start_reply(
        services.clone(),
        pipeline.session_id.clone(),
        "compact this active task",
        cancel,
    );

    observed(|| hooks.path().join("entered").exists()).await;
    assert_eq!(pipeline.calculator_total(), 7);
    assert_eq!(hooks.payloads().len(), 1);
    services.control_pause(&pipeline.session_id)?;
    assert_eq!(
        services.control_status(&pipeline.session_id)?.phase,
        SessionControlPhase::Pausing
    );
    drop(release);
    observed(|| control.snapshot(&pipeline.session_id, None).phase == SessionControlPhase::Paused)
        .await;
    assert!(
        !reply.is_finished(),
        "the original native turn remains held"
    );
    assert_eq!(api.call_count(), 1);

    let receipt = services
        .compact_stored_context(pipeline.session_id.clone())
        .await?;
    assert!(!reply.is_finished(), "compaction must not release the turn");
    assert_eq!(api.call_count(), 2);
    let summary = pipeline
        .session_manager
        .read_stored_message(&pipeline.session_id, &receipt.reference)
        .await?;
    assert!(summary.message.is_compaction_summary());
    assert_eq!(summary.message.as_concat_text(), SUMMARY);
    assert_eq!(
        services.control_status(&pipeline.session_id)?.phase,
        SessionControlPhase::Paused
    );

    services.control_resume(&pipeline.session_id)?;
    tokio::time::timeout(Duration::from_secs(10), reply).await???;
    let calls = api.calls();
    assert_eq!(calls.len(), 3);
    assert!(calls[1].input_contains(SUMMARIZE_HISTORY));
    assert!(calls[1].system_contains("result: 7"));
    assert!(calls[2].input_contains(SUMMARY));
    assert!(!calls[2].input_contains("result: 7"));
    assert!(!calls[2].system_contains("result: 7"));
    assert_eq!(pipeline.calculator_total(), 7);
    assert_eq!(hooks.payloads().len(), 1);
    assert_eq!(
        pipeline
            .session()
            .await?
            .conversation
            .unwrap()
            .last()
            .unwrap()
            .as_concat_text(),
        "finished from compacted context"
    );
    let status = services.control_status(&pipeline.session_id)?;
    assert_eq!(status.phase, SessionControlPhase::Running);
    assert!(status.detail.is_none());
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn abandoned_reply_cannot_be_reenabled_by_native_release_and_reopen() -> Result<()> {
    let (pipeline, api) = test_pipeline().await?;
    let services = pipeline.services().await.clone();
    let response = api.on("abandoned input").hold_reply("never accepted");
    let reply = start_reply(
        services.clone(),
        pipeline.session_id.clone(),
        "abandoned input",
        CancellationToken::new(),
    );
    tokio::time::timeout(Duration::from_secs(10), response.entered()).await?;
    reply.abort();
    let aborted = reply.await;
    response.release();
    assert!(aborted.unwrap_err().is_cancelled());
    services.release_session(&pipeline.session_id).await;
    services
        .attach_session(
            &pipeline.session_id,
            42,
            crate::agents::Attachment {
                client: crate::agents::extension_manager::ClientContext::new(
                    &crate::agents::GoosePlatform::GooseCli,
                    None,
                ),
                session_names: None,
            },
        )
        .await;
    let control = services.runtime.control(&pipeline.session_id).unwrap();
    let state = control.snapshot(&pipeline.session_id, None);
    assert_eq!(state.phase, SessionControlPhase::Pausing);
    assert!(state.detail.is_some());
    assert!(control.resume().is_err());
    let retry = start_reply(
        services,
        pipeline.session_id.clone(),
        "unsafe retry",
        CancellationToken::new(),
    );
    assert!(tokio::time::timeout(Duration::from_secs(10), retry)
        .await??
        .is_err());
    let history = pipeline.session().await?.conversation.unwrap();
    assert!(!history
        .messages()
        .iter()
        .any(|message| message.as_concat_text() == "unsafe retry"));
    assert_eq!(api.call_count(), 1);
    Ok(())
}

#[tokio::test]
async fn approval_answer_settles_pause_and_cancel_finalizes_unstarted_tool() -> Result<()> {
    use crate::config::{permission::PermissionLevel, GooseMode};
    use crate::conversation::message::{ActionRequiredData, MessageContent};
    use crate::permission::Permission;

    let (pipeline, api) = test_pipeline().await?;
    let pipeline = pipeline.with_goose_mode(GooseMode::Approve).await;
    pipeline.set_permission(ADD, PermissionLevel::AskBefore);
    let services = pipeline.services().await.clone();
    let control = services.runtime.ensure_control(&pipeline.session_id);
    api.on("approval barrier")
        .calls([("decision", ADD, value(7))]);
    let cancel = CancellationToken::new();
    let reply = start_reply(
        services.clone(),
        pipeline.session_id.clone(),
        "approval barrier",
        cancel.clone(),
    );
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let conversation = pipeline.session().await?.conversation.unwrap();
            if conversation.messages().iter().any(|message| {
                message.content.iter().any(|content| {
                    matches!(content, MessageContent::ActionRequired(action)
                        if matches!(&action.data, ActionRequiredData::ToolConfirmation { id, .. }
                            if id == "decision"))
                })
            }) {
                break;
            }
            tokio::task::yield_now().await;
        }
        anyhow::Ok(())
    })
    .await??;
    control.request_pause(|| false)?;
    assert_eq!(
        control.snapshot(&pipeline.session_id, None).phase,
        SessionControlPhase::Pausing
    );
    services
        .submit_tool_confirmation(&pipeline.session_id, "decision", Permission::AllowOnce)
        .await?;
    observed(|| control.snapshot(&pipeline.session_id, None).phase == SessionControlPhase::Paused)
        .await;
    assert_eq!(pipeline.calculator_total(), 0);
    assert_eq!(api.call_count(), 1);
    cancel.cancel();
    tokio::time::timeout(Duration::from_secs(10), reply).await???;
    assert!(pipeline
        .session()
        .await?
        .conversation
        .unwrap()
        .messages()
        .iter()
        .any(|message| message.get_tool_response_ids().contains("decision")));
    assert_eq!(pipeline.calculator_total(), 0);
    assert_eq!(
        control.snapshot(&pipeline.session_id, None).phase,
        SessionControlPhase::Paused
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn edited_offered_call_reenters_hooks_and_approval_before_execution() -> Result<()> {
    use crate::config::GooseMode;
    use crate::conversation::message::MessageContent;
    use crate::permission::Permission;
    use crate::session::context_edit::{
        ContextEditOperation, ContextInstructionExtra, ContextInstructions, EditableMessage,
        StoredContextEdit,
    };
    use goose_agent::tool_call_state::{request_executable, EXECUTABLE_KEY};
    use serde_json::json;

    let hooks = HookTestEnv::new("PreToolUse", RECORD_AND_ALLOW_SCRIPT);
    let (pipeline, api) = test_pipeline().await?;
    let pipeline = pipeline
        .with_hook_manager(hooks.hook_manager())
        .with_goose_mode(GooseMode::Approve)
        .await;
    let services = attach_services(&pipeline).await;
    services.control_response_breakpoint(&pipeline.session_id, true)?;
    let response = api.on("edit an offered call").hold_call(ADD, value(7));
    api.on("result: 9").reply("finished after edit");
    let cancel = CancellationToken::new();
    struct Release(super::dummy_api::ResponseGate, CancellationToken);
    impl Drop for Release {
        fn drop(&mut self) {
            self.0.release();
            self.1.cancel();
        }
    }
    let _release = Release(response.clone(), cancel.clone());
    let reply = start_reply(
        services.clone(),
        pipeline.session_id.clone(),
        "edit an offered call",
        cancel,
    );
    tokio::time::timeout(Duration::from_secs(10), response.entered()).await?;
    assert!(services
        .control_response_breakpoint(&pipeline.session_id, false)
        .is_err());
    response.release();
    let held = held_response(&services, &pipeline.session_id).await;
    let stored = pipeline
        .session_manager
        .list_stored_messages(&pipeline.session_id, None, 100)
        .await?
        .messages
        .into_iter()
        .find(|row| row.message.is_tool_call())
        .unwrap();
    assert!(held
        .response_references
        .as_ref()
        .unwrap()
        .contains(&stored.reference));
    let original = stored.message.clone();
    let mut content = original.content.clone();
    let call_id = {
        let MessageContent::ToolRequest(request) = &mut content[0] else {
            panic!("expected the actual inferred request")
        };
        request.tool_call.as_mut().unwrap().arguments = Some(value(9).as_object().unwrap().clone());
        request.tool_meta.get_or_insert_with(|| json!({}))[EXECUTABLE_KEY] = json!(true);
        request.id.clone()
    };
    content.insert(0, MessageContent::text("edited context marker"));
    let receipt = services
        .edit_stored_context(
            pipeline.session_id.clone(),
            StoredContextEdit {
                operations: vec![ContextEditOperation::Replace {
                    reference: stored.reference.clone(),
                    message: EditableMessage {
                        role: original.role.clone(),
                        content,
                        user_visible: original.is_user_visible(),
                        agent_visible: original.is_agent_visible(),
                    },
                }],
                instructions: Some(ContextInstructions {
                    system_prompt_override: Some("edited system marker".into()),
                    system_prompt_extras: vec![ContextInstructionExtra {
                        key: "management".into(),
                        text: "edited instruction extra".into(),
                    }],
                }),
            },
        )
        .await?;
    assert_eq!(
        receipt.results.as_slice(),
        std::slice::from_ref(&stored.reference)
    );
    let edited = pipeline
        .session_manager
        .read_stored_message(&pipeline.session_id, &stored.reference)
        .await?
        .message;
    assert_eq!(edited.id, original.id);
    assert_eq!(edited.created, original.created);
    assert_eq!(
        request_executable(edited.content[1].as_tool_request().unwrap()),
        None
    );
    assert_eq!(
        services.control_status(&pipeline.session_id)?.phase,
        SessionControlPhase::Paused
    );
    assert_eq!(pipeline.calculator_total(), 0);
    assert_eq!(api.call_count(), 1);
    assert!(hooks.payloads().is_empty());
    services.control_resume(&pipeline.session_id)?;
    let confirmations = services.runtime.confirmations.session(&pipeline.session_id);
    observed(|| confirmations.contains_request(&call_id)).await;
    assert_eq!(pipeline.calculator_total(), 0);
    assert_eq!(hooks.payloads().len(), 1);
    assert_eq!(hooks.payloads()[0]["tool_input"], value(9));
    services
        .submit_tool_confirmation(&pipeline.session_id, &call_id, Permission::AllowOnce)
        .await?;
    let final_response = held_response(&services, &pipeline.session_id).await;
    assert!(!reply.is_finished());
    assert_eq!(api.call_count(), 2);
    assert_ne!(held.response_references, final_response.response_references);
    services.control_response_breakpoint(&pipeline.session_id, false)?;
    services.control_resume(&pipeline.session_id)?;
    tokio::time::timeout(Duration::from_secs(10), reply).await???;
    assert_eq!(pipeline.calculator_total(), 9);
    assert_eq!(api.call_count(), 2);
    let calls = api.calls();
    let last = calls.last().unwrap();
    assert!(last.system_contains("edited system marker"));
    assert!(last.system_contains("edited instruction extra"));
    assert!(last.input_contains("edited context marker"));
    assert_eq!(hooks.payloads().len(), 1);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn historical_approval_entry_cannot_authorize_the_actual_offered_call() -> Result<()> {
    use crate::agents::tool_confirmation_coordinator::ConfirmationAnswer;
    use crate::config::GooseMode;
    use crate::conversation::message::MessageContent;
    use crate::permission::Permission;
    use crate::session::context_edit::{
        ContextEditOperation, ContextInstructions, EditError, EditFailure, EditableMessage,
        StoredContextEdit,
    };
    use goose_agent::tool_approval::confirmation_response_message;
    use rmcp::model::CallToolResult;

    let hooks = HookTestEnv::new("PreToolUse", RECORD_AND_ALLOW_SCRIPT);
    let (pipeline, api) = test_pipeline().await?;
    let pipeline = pipeline
        .with_hook_manager(hooks.hook_manager())
        .with_goose_mode(GooseMode::Approve)
        .await;
    let services = pipeline.services().await.clone();
    let id = &pipeline.session_id;
    let response = api.on("merge offered history").hold_call(ADD, value(7));
    api.on("result: 7").reply("finished with fresh consent");
    let cancel = CancellationToken::new();
    struct Release(super::dummy_api::ResponseGate, CancellationToken);
    impl Drop for Release {
        fn drop(&mut self) {
            self.0.release();
            self.1.cancel();
        }
    }
    let _release = Release(response.clone(), cancel.clone());
    let reply = start_reply(
        services.clone(),
        id.clone(),
        "merge offered history",
        cancel,
    );
    tokio::time::timeout(Duration::from_secs(10), response.entered()).await?;
    services.control_pause(id)?;
    response.release();
    observed(|| services.control_status(id).unwrap().phase == SessionControlPhase::Paused).await;
    let rows = pipeline
        .session_manager
        .list_stored_messages(id, None, 100)
        .await?
        .messages;
    let kickoff = &rows
        .iter()
        .find(|row| row.message.as_concat_text() == "merge offered history")
        .unwrap()
        .reference;
    let offered = rows.iter().find(|row| row.message.is_tool_call()).unwrap();
    let request = offered
        .message
        .content
        .iter()
        .find_map(MessageContent::as_tool_request)
        .unwrap();
    let call_id = request.id.clone();
    let mut old = request.clone();
    old.tool_call.as_mut().unwrap().arguments = Some(value(1).as_object().unwrap().clone());
    let history = [
        Message::user().with_text("earlier kickoff"),
        Message::assistant().with_content(MessageContent::ToolRequest(old)),
        Message::assistant()
            .with_action_required(
                call_id.clone(),
                ADD.into(),
                value(1).as_object().unwrap().clone(),
                None,
            )
            .user_only(),
        confirmation_response_message(&call_id, Permission::AllowOnce),
        Message::user().with_tool_response(call_id.clone(), Ok(CallToolResult::success(vec![]))),
    ];
    let instructions = |text: &str| {
        Some(ContextInstructions {
            system_prompt_override: Some(text.into()),
            system_prompt_extras: vec![],
        })
    };
    let inserted = services
        .edit_stored_context(
            id.clone(),
            StoredContextEdit {
                operations: history
                    .into_iter()
                    .map(|message| ContextEditOperation::Insert {
                        before: Some(kickoff.clone()),
                        message: EditableMessage {
                            role: message.role.clone(),
                            user_visible: message.is_user_visible(),
                            agent_visible: message.is_agent_visible(),
                            content: message.content,
                        },
                    })
                    .collect(),
                instructions: instructions("retained instruction"),
            },
        )
        .await?;
    let confirmations = services.runtime.confirmations.session(id);
    confirmations.register_request("unrelated".into());
    let retained = ConfirmationAnswer::StateMachine(Permission::AllowOnce);
    confirmations.record_answer("unrelated", retained.clone())?;
    let before = pipeline.session().await?;
    let merge = || {
        [
            kickoff.clone(),
            inserted.results[1].clone(),
            inserted.results[4].clone(),
        ]
        .into_iter()
        .map(|reference| ContextEditOperation::Remove { reference })
        .collect::<Vec<_>>()
    };
    let error = services
        .edit_stored_context(
            id.clone(),
            StoredContextEdit {
                operations: merge(),
                instructions: instructions("must roll back"),
            },
        )
        .await
        .unwrap_err();
    let Some(EditFailure::NotCommitted(EditError::StaleApprovals(stale))) =
        error.downcast_ref::<EditFailure>()
    else {
        panic!("expected stale historical approvals: {error}")
    };
    assert_eq!(stale.len(), 2);
    let stale_refs = stale
        .iter()
        .map(|record| record.reference.clone().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(stale_refs, inserted.results[2..4]);
    assert!(stale.iter().all(|record| record.tool_call_id == call_id));
    let after = pipeline.session().await?;
    assert_eq!(after.conversation, before.conversation);
    assert_eq!(
        after.stored_message_references,
        before.stored_message_references
    );
    assert_eq!(after.system_prompt_override, before.system_prompt_override);
    assert_eq!(after.system_prompt_extras, before.system_prompt_extras);
    assert_eq!(confirmations.answer("unrelated"), Some(retained));
    assert!(!confirmations.contains_request(&call_id));
    assert_eq!(
        services.control_status(id)?.phase,
        SessionControlPhase::Paused
    );
    assert!(services.control_status(id)?.detail.is_none());
    assert_eq!(pipeline.calculator_total(), 0);
    assert!(hooks.payloads().is_empty());
    let mut corrected = merge();
    corrected.extend(
        inserted.results[2..4]
            .iter()
            .cloned()
            .map(|reference| ContextEditOperation::Remove { reference }),
    );
    services
        .edit_stored_context(
            id.clone(),
            StoredContextEdit {
                operations: corrected,
                instructions: None,
            },
        )
        .await?;
    let current = pipeline
        .session_manager
        .read_stored_message(id, &offered.reference)
        .await?
        .message;
    assert_eq!(current, offered.message);
    services.control_resume(id)?;
    observed(|| confirmations.contains_request(&call_id)).await;
    assert!(confirmations.answer(&call_id).is_none());
    assert_eq!(pipeline.calculator_total(), 0);
    assert_eq!(hooks.payloads().len(), 1);
    assert_eq!(hooks.payloads()[0]["tool_input"], value(7));
    services
        .submit_tool_confirmation(id, &call_id, Permission::AllowOnce)
        .await?;
    tokio::time::timeout(Duration::from_secs(10), reply).await???;
    assert_eq!(pipeline.calculator_total(), 7);
    assert_eq!(api.call_count(), 2);
    assert_eq!(hooks.payloads().len(), 1);
    Ok(())
}

#[tokio::test]
async fn sequential_edits_retire_approvals_before_reopening_a_declined_call() -> Result<()> {
    use super::calculator_extension::DIVIDE;
    use crate::agents::tool_confirmation_coordinator::ConfirmationAnswer;
    use crate::config::permission::{PermissionLevel, PermissionManager};
    use crate::config::GooseMode;
    use crate::conversation::message::{ActionRequiredData, MessageContent};
    use crate::permission::Permission;
    use crate::session::context_edit::{
        ContextEditOperation, ContextInstructions, EditError, EditFailure, StoredContextEdit,
    };

    let hooks = HookTestEnv::new("PreToolUse", RECORD_AND_ALLOW_SCRIPT);
    let (pipeline, api) = test_pipeline().await?;
    let pipeline = pipeline
        .with_hook_manager(hooks.hook_manager())
        .with_goose_mode(GooseMode::Approve)
        .await;
    pipeline.set_permission(ADD, PermissionLevel::AskBefore);
    api.on("earlier division")
        .calls([("reused", DIVIDE, value(2))]);
    api.on("result: 0").reply("earlier division complete");
    pipeline.run(["earlier division"]).await?;
    pipeline.confirm("reused", Permission::AlwaysAllow).await?;
    pipeline.resume().await?;
    let old = pipeline
        .session_manager
        .list_stored_messages(&pipeline.session_id, None, 100)
        .await?
        .messages;
    let old_call = old.iter().find(|row| row.message.is_tool_call()).unwrap();
    let old_result = old
        .iter()
        .find(|row| row.message.get_tool_response_ids().contains("reused"))
        .unwrap();
    api.on("current additions")
        .calls([("reused", ADD, value(7)), ("sibling", ADD, value(2))]);
    pipeline.run(["current additions"]).await?;
    pipeline.confirm("reused", Permission::DenyOnce).await?;
    pipeline.resume().await?;
    let services = pipeline.services().await;
    let id = &pipeline.session_id;
    services.touch_session(id).await;
    assert_eq!(
        services.control_pause(id)?.phase,
        SessionControlPhase::Paused
    );
    let rows = pipeline
        .session_manager
        .list_stored_messages(id, None, 100)
        .await?
        .messages;
    let kickoff = rows
        .iter()
        .find(|row| row.message.as_concat_text() == "current additions")
        .unwrap();
    let offered = rows
        .iter()
        .find(|row| row.order > kickoff.order && row.message.is_tool_call())
        .unwrap();
    assert_eq!(
        offered
            .message
            .content
            .iter()
            .filter_map(MessageContent::as_tool_request)
            .count(),
        2
    );
    assert!(offered
        .message
        .metadata
        .operation_note("llm", "advertised_tools")
        .is_some());
    let declined = rows
        .iter()
        .find(|row| {
            row.order > kickoff.order && row.message.get_tool_response_ids().contains("reused")
        })
        .unwrap();
    let answer = rows
        .iter()
        .find(|row| row.order > kickoff.order && row.message.content.iter().any(|block| matches!(block,
            MessageContent::ActionRequired(action) if matches!(&action.data,
                ActionRequiredData::ToolConfirmationResponse { id, permission: Permission::DenyOnce } if id == "reused"))))
        .unwrap();
    let remove = |reference: &str| ContextEditOperation::Remove {
        reference: reference.into(),
    };
    let batch = |operations| StoredContextEdit {
        operations,
        instructions: None,
    };
    let merge = [
        &old_call.reference,
        &old_result.reference,
        &kickoff.reference,
    ]
    .into_iter()
    .map(|reference| remove(reference))
    .collect();
    services
        .edit_stored_context(id.clone(), batch(merge))
        .await?;
    let confirmations = services.runtime.confirmations.session(id);
    confirmations.register_request("sibling".into());
    confirmations.register_request("unrelated".into());
    let retained = ConfirmationAnswer::StateMachine(Permission::AllowOnce);
    confirmations.record_answer("unrelated", retained.clone())?;
    let setting = || {
        let manager = &services.permission_manager;
        assert_eq!(
            manager.get_user_permission(ADD),
            Some(PermissionLevel::AskBefore)
        );
        let reloaded =
            PermissionManager::new(manager.get_config_path().parent().unwrap().to_path_buf());
        assert_eq!(
            reloaded.get_user_permission(ADD),
            Some(PermissionLevel::AskBefore)
        );
    };
    setting();
    let before = pipeline.session().await?;
    let hook_count = hooks.payloads().len();
    let calculator_before = pipeline.calculator_total();
    let reopen = || vec![remove(&declined.reference), remove(&answer.reference)];
    let error = services
        .edit_stored_context(
            id.clone(),
            StoredContextEdit {
                operations: reopen(),
                instructions: Some(ContextInstructions {
                    system_prompt_override: Some("must roll back".into()),
                    system_prompt_extras: vec![],
                }),
            },
        )
        .await
        .unwrap_err();
    let Some(EditFailure::NotCommitted(EditError::StaleApprovals(stale))) =
        error.downcast_ref::<EditFailure>()
    else {
        panic!("expected stale approvals after decision retirement: {error}")
    };
    assert_eq!(stale.len(), 3);
    assert!(stale.iter().all(|record| record.tool_call_id == "reused"));
    let after = pipeline.session().await?;
    assert_eq!(after.conversation, before.conversation);
    assert_eq!(
        after.stored_message_references,
        before.stored_message_references
    );
    assert_eq!(after.system_prompt_override, before.system_prompt_override);
    assert_eq!(after.system_prompt_extras, before.system_prompt_extras);
    assert!(confirmations.contains_request("sibling"));
    assert!(confirmations.answer("sibling").is_none());
    assert_eq!(confirmations.answer("unrelated"), Some(retained));
    assert_eq!(
        services.control_status(id)?.phase,
        SessionControlPhase::Paused
    );
    assert!(services.control_status(id)?.detail.is_none());
    assert_eq!(hooks.payloads().len(), hook_count);
    assert_eq!(pipeline.calculator_total(), calculator_before);
    setting();
    let mut corrected = reopen();
    corrected.extend(rows.iter().filter(|row| row.reference != answer.reference && row.message.content.iter().any(|block| matches!(block,
        MessageContent::ActionRequired(action) if matches!(&action.data,
            ActionRequiredData::ToolConfirmation { id, .. } | ActionRequiredData::ToolConfirmationResponse { id, .. } if id == "reused"))))
        .map(|row| remove(&row.reference)));
    services
        .edit_stored_context(id.clone(), batch(corrected))
        .await?;
    assert!(confirmations.contains_request("sibling"));
    services.control_resume(id)?;
    pipeline.resume().await?;
    let asking = pipeline.session().await?.conversation.unwrap();
    assert_eq!(
        asking
            .messages()
            .iter()
            .flat_map(|message| &message.content)
            .filter(|block| matches!(block,
        MessageContent::ActionRequired(action) if matches!(&action.data,
            ActionRequiredData::ToolConfirmation { id, .. } if id == "reused")))
            .count(),
        1
    );
    assert_eq!(hooks.payloads().len(), hook_count + 1);
    assert_eq!(pipeline.calculator_total(), calculator_before);
    setting();
    pipeline.confirm("reused", Permission::AllowOnce).await?;
    pipeline.confirm("sibling", Permission::DenyOnce).await?;
    api.on("result: 7").reply("finished with fresh consent");
    pipeline.resume().await?;
    assert_eq!(pipeline.calculator_total() - calculator_before, 7);
    assert_eq!(hooks.payloads().len(), hook_count + 1);
    assert_eq!(api.call_count(), 4);
    setting();
    Ok(())
}
