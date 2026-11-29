use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use futures::TryStreamExt;
use goose_sdk_types::custom_requests::SessionControlPhase;
use tokio_util::sync::CancellationToken;

use super::calculator_extension::{value, ADD};
use super::hooks_lifecycle::{HookTestEnv, RECORD_AND_ALLOW_SCRIPT};
use super::pipeline::test_pipeline;
use crate::agents::{SessionConfig, StateMachineServices};
use crate::conversation::message::Message;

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
) -> tokio::task::JoinHandle<Result<Vec<crate::agents::AgentEvent>>> {
    tokio::spawn(async move {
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
    })
}

#[tokio::test]
async fn paused_input_is_unsaved_until_resume_and_cancel_discards_it() -> Result<()> {
    for cancelled in [false, true] {
        let hooks = HookTestEnv::new("UserPromptSubmit", RECORD_AND_ALLOW_SCRIPT);
        let (pipeline, api) = test_pipeline().await?;
        let pipeline = pipeline.with_hook_manager(hooks.hook_manager());
        let services = pipeline.services().await.clone();
        let control = services.runtime.ensure_control(&pipeline.session_id);
        control.request_pause(|| false)?;
        api.on("held input").reply("resumed once");
        let cancel = CancellationToken::new();
        let reply = start_reply(
            services.clone(),
            pipeline.session_id.clone(),
            "held input",
            cancel.clone(),
        );

        observed(|| control.snapshot(&pipeline.session_id, None).held_input).await;
        assert_eq!(
            control.snapshot(&pipeline.session_id, None).phase,
            SessionControlPhase::Paused
        );
        assert_eq!(api.call_count(), 0);
        assert!(pipeline.session().await?.conversation.unwrap().is_empty());
        assert!(hooks.payloads().is_empty());
        assert!(services
            .steer(
                &pipeline.session_id,
                Message::user().with_text("rejected steer")
            )
            .await
            .is_err());
        assert!(hooks.payloads().is_empty());

        if cancelled {
            cancel.cancel();
        } else {
            control.resume()?;
        }
        tokio::time::timeout(Duration::from_secs(10), reply).await???;
        let session = pipeline.session().await?;
        let messages = session.conversation.unwrap();
        if cancelled {
            assert!(messages.is_empty());
            assert!(hooks.payloads().is_empty());
            assert_eq!(api.call_count(), 0);
            assert_eq!(
                control.snapshot(&pipeline.session_id, None).phase,
                SessionControlPhase::Paused
            );
        } else {
            assert_eq!(
                messages
                    .messages()
                    .iter()
                    .filter(|message| message.as_concat_text() == "held input")
                    .count(),
                1
            );
            assert!(messages
                .messages()
                .iter()
                .any(|message| message.as_concat_text() == "resumed once"));
            assert_eq!(hooks.payloads().len(), 1);
            assert_eq!(api.call_count(), 1);
        }
        control.resume()?;
        assert_eq!(api.call_count(), usize::from(!cancelled));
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
