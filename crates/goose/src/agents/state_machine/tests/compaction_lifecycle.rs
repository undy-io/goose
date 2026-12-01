use anyhow::Result;
use goose_providers::conversation::token_usage::{ProviderUsage, Usage as ProviderTokenUsage};
use rmcp::model::{CallToolRequestParams, CallToolResult, ContentBlock};

use super::calculator_extension::{value, ADD};
use super::dummy_api::ProviderFeatures;
use super::pipeline::{
    self, test_pipeline,
    MessageKind::{Agent, Error},
};
use crate::agents::state_machine;
use crate::agents::state_machine::ops_compaction::MAX_CONTEXT_ERROR_COMPACTIONS;
use crate::context_mgmt::{compute_tool_call_cutoff, TOOLCALL_SUMMARIZATION_BATCH_SIZE};
use crate::conversation::message::{Message, MessageErrorKind};
use crate::conversation::Conversation;

const SUMMARIZE_HISTORY: &str = "Please summarize the conversation history";
const SUMMARIZE_TOOL_PAIR: &str = "summarize a tool call & response pair";

#[tokio::test]
async fn proactive_and_manual_compaction_continue_with_replaced_usage() -> Result<()> {
    let (pipeline, api) = test_pipeline().await?;
    api.on("fill the context").reply("filled");
    api.on("check the budget").reply("budget checked");
    api.on(SUMMARIZE_HISTORY).reply("summary");
    api.on("Your context was compacted")
        .reply("continued after compaction");
    api.on("after manual compaction").reply("still working");

    let half_full = format!(
        "fill the context {}",
        "x".repeat(pipeline.context_limit() / 2)
    );
    pipeline.run([half_full.as_str()]).await?;
    let budget = pipeline.run(["check the budget"]).await?;
    budget.assert_message(-1, Agent, "budget checked");
    assert!(!api.calls().last().unwrap().input_contains("<compaction>"));

    pipeline
        .set_total_tokens((pipeline.context_limit() as f64 * 0.79) as i64)
        .await;
    let near_threshold = pipeline.run(["check the budget"]).await?;
    near_threshold.assert_message(-1, Agent, "budget checked");
    assert_eq!(near_threshold.history_replacements(), 0);
    assert!(!api.calls().last().unwrap().input_contains("<compaction>"));

    let filled_usage = (pipeline.context_limit() as f64 * 0.81) as i64;
    pipeline.set_total_tokens(filled_usage).await;
    let compacted = pipeline.run(["continue"]).await?;
    compacted.assert_message(-1, Agent, "continued after compaction");
    compacted.assert_emitted("Performing auto-compaction");
    assert_eq!(compacted.history_replacements(), 1);
    let summary = compacted
        .conversation()
        .iter()
        .find(|m| m.is_compaction_summary())
        .unwrap();
    assert!(compacted
        .conversation()
        .iter()
        .filter(|message| message.is_agent_visible())
        .all(|message| message.id.is_some()));
    let lineage = summary
        .metadata
        .operation_note("compaction", "lineage")
        .unwrap();
    assert_eq!(lineage["kind"], "proactive");
    let stored = pipeline
        .session_manager
        .read_stored_message(&compacted.session.id, lineage["summary"].as_str().unwrap())
        .await?;
    assert_eq!(stored.message.metadata, summary.metadata);
    for reference in lineage["inputs"].as_array().unwrap() {
        pipeline
            .session_manager
            .read_stored_message(&compacted.session.id, reference.as_str().unwrap())
            .await?;
    }
    assert!(compacted.events.iter().any(|event| matches!(event,
        crate::agents::AgentEvent::HistoryReplaced(history) if history.iter().any(|m|
            m.metadata.operation_note("compaction", "lineage") == Some(lineage))
    )));
    assert!(compacted
        .session
        .usage
        .total_tokens
        .is_some_and(|tokens| tokens < filled_usage));

    let first_manual = pipeline.run(["/compact"]).await?;
    let second_manual = pipeline.run(["/summarize"]).await?;
    assert!(second_manual
        .conversation()
        .iter()
        .filter(|message| message.is_agent_visible())
        .all(|message| message.id.is_some()));
    first_manual.assert_emitted("Compaction complete");
    let (replaced, stored) = first_manual.replaced_and_stored_ids();
    assert_eq!(replaced, stored);
    assert_eq!(first_manual.history_replacements(), 1);
    assert_eq!(second_manual.history_replacements(), 1);
    assert_eq!(
        first_manual
            .conversation()
            .iter()
            .filter_map(|m| m.metadata.operation_note("compaction", "lineage"))
            .next_back()
            .unwrap()["kind"],
        "manual"
    );

    let commands = second_manual
        .conversation()
        .messages()
        .iter()
        .filter(|message| matches!(message.as_concat_text().trim(), "/compact" | "/summarize"))
        .collect::<Vec<_>>();
    assert_eq!(commands.len(), 2);
    assert!(commands
        .iter()
        .all(|message| message.is_user_visible() && !message.is_agent_visible()));

    let continued = pipeline.run(["after manual compaction"]).await?;
    continued.assert_message(-1, Agent, "still working");

    pipeline.set_total_tokens(100).await;
    let cleared = pipeline.run(["/clear"]).await?;
    assert_eq!(cleared.history_replacements(), 1);
    assert_eq!(cleared.conversation().messages().len(), 2);
    let (replaced, stored) = cleared.replaced_and_stored_ids();
    assert_eq!(replaced, stored);
    assert!(cleared
        .conversation()
        .messages()
        .iter()
        .all(|message| message.is_user_visible() && !message.is_agent_visible()));
    assert_eq!(cleared.session.usage.total_tokens, Some(0));

    let (pipeline, _api) = test_pipeline().await?;
    pipeline.set_total_tokens(100).await;
    let machine =
        state_machine::StateMachine::new(Vec::new(), tokio_util::sync::CancellationToken::new());
    let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
    let emit = state_machine::Emitter::new(tx, tokio_util::sync::CancellationToken::new());
    let apply = async |mut effects: Vec<state_machine::GooseEffect>| -> Result<()> {
        let session = pipeline.session().await?;
        machine
            .apply(
                pipeline.session_manager.as_ref(),
                &session,
                &mut effects,
                &emit,
            )
            .await
    };

    let replacement = Conversation::new_unvalidated([
        Message::user().with_text("keep this"),
        Message::assistant().with_text("and this"),
    ]);
    apply(vec![replacement.into()]).await?;
    let recounted = pipeline.session().await?.usage.total_tokens;
    assert!(recounted.is_some_and(|tokens| tokens > 0 && tokens < 100));

    let replacement = Conversation::new_unvalidated([Message::user().with_text("new context")]);
    let usage = ProviderUsage::new(
        "scripted-model".to_string(),
        ProviderTokenUsage::new(Some(10), Some(5), Some(15)),
    );
    apply(vec![
        replacement.into(),
        state_machine::GooseEffect::RecordUsage(usage),
        Message::assistant()
            .with_text("response after replacement")
            .into(),
    ])
    .await?;

    let reloaded = pipeline.session().await?;
    assert_eq!(reloaded.usage.total_tokens, Some(15));
    assert_eq!(
        reloaded
            .conversation
            .and_then(|conversation| conversation.last().cloned())
            .and_then(|message| message.metadata.usage)
            .and_then(|usage| usage.total_tokens),
        Some(15)
    );

    Ok(())
}

#[tokio::test]
async fn tokenless_provider_compacts_estimated_context() -> Result<()> {
    let (pipeline, api) = pipeline::test_pipeline_with(ProviderFeatures {
        reports_usage: false,
        ..ProviderFeatures::default()
    })
    .await?;
    let pipeline = pipeline
        .with_model_config(
            goose_providers::model::ModelConfig::new("gpt-4.1").with_context_limit(Some(200)),
        )
        .await;
    let large_context = (0..500)
        .map(|index| format!("token-{index}"))
        .collect::<Vec<_>>()
        .join(" ");
    pipeline
        .seed([Message::user().with_text(large_context)])
        .await?;
    assert!(pipeline.session().await?.usage.total_tokens.is_none());

    api.on(SUMMARIZE_HISTORY).reply("summary");
    api.on("Your context was compacted")
        .reply("continued after estimated compaction");

    let compacted = pipeline.run(["continue"]).await?;
    compacted.assert_message(-1, Agent, "continued after estimated compaction");
    compacted.assert_emitted("Performing auto-compaction");
    assert_eq!(compacted.history_replacements(), 1);

    Ok(())
}

#[tokio::test]
async fn a_failed_compact_command_reports_the_error_and_keeps_working() -> Result<()> {
    let (pipeline, api) = test_pipeline().await?;
    api.on("do some work").reply("worked");
    api.on(SUMMARIZE_HISTORY).server_error("summarizer offline");
    let initial = pipeline.run(["do some work"]).await?;
    let duplicate_id = initial.conversation().messages()[0].id.clone().unwrap();

    let failed = pipeline
        .run_message(Message::user().with_id(duplicate_id).with_text("/compact"))
        .await?;
    assert_eq!(failed.history_replacements(), 0);
    failed.assert_message(-1, Error, "summarizer offline");
    assert!(failed.conversation().messages()[0].is_agent_visible());
    assert!(!failed
        .conversation()
        .iter()
        .find(|m| m.as_concat_text() == "/compact")
        .unwrap()
        .is_agent_visible());
    assert!(failed
        .conversation()
        .iter()
        .all(|m| m.metadata.operation_note("compaction", "lineage").is_none()));
    assert!(failed
        .conversation()
        .messages()
        .iter()
        .any(|message| message.as_concat_text() == "worked"));

    api.on("still there?").reply("still here");
    let recovered = pipeline.run(["still there?"]).await?;
    recovered.assert_message(-1, Agent, "still here");

    Ok(())
}

#[tokio::test]
async fn context_owning_provider_has_no_compaction_operation() -> Result<()> {
    let (pipeline, api) = pipeline::test_pipeline_with(ProviderFeatures {
        manages_own_context: true,
        ..ProviderFeatures::default()
    })
    .await?;
    api.on("continue").reply("continued");
    pipeline
        .set_total_tokens((pipeline.context_limit() as f64 * 0.81) as i64)
        .await;

    let continued = pipeline.run(["continue"]).await?;
    continued.assert_message(-1, Agent, "continued");
    assert_eq!(continued.history_replacements(), 0);
    assert_eq!(api.calls().len(), 1);

    for command in ["clear", "compact"] {
        let input = format!("/{command}");
        api.on(&input).reply(format!("provider handled /{command}"));
        let handled = pipeline.run([input.as_str()]).await?;
        handled.assert_message(-1, Agent, &format!("provider handled /{command}"));
        assert_eq!(handled.history_replacements(), 0);
    }
    assert_eq!(api.calls().len(), 3);

    Ok(())
}

#[tokio::test]
async fn text_that_looks_like_a_context_error_does_not_compact() -> Result<()> {
    let (pipeline, api) = test_pipeline().await?;
    api.on("false alarm")
        .reply("the provider said context length exceeded, but this is ordinary text");

    let false_alarm = pipeline.run(["false alarm"]).await?;
    false_alarm.assert_message(-1, Agent, "context length exceeded");
    assert_eq!(false_alarm.history_replacements(), 0);

    Ok(())
}

#[tokio::test]
async fn context_errors_compact_and_retry() -> Result<()> {
    let (pipeline, api) = test_pipeline().await?;
    api.on("overflow once").context_limit_error("too long");
    api.on(SUMMARIZE_HISTORY).reply("summary");
    api.on("Your context was compacted")
        .reply("recovered after compaction");

    let recovered = pipeline.run(["overflow once"]).await?;
    recovered.assert_message(-1, Agent, "recovered after compaction");
    assert_eq!(recovered.history_replacements(), 1);

    let calls = api.calls();
    assert_eq!(calls.len(), 3);
    let (summary, retry) = (&calls[1], &calls[2]);
    let usage = &recovered.session.usage;
    let output_tokens = "recovered after compaction".chars().count() as i64;
    assert_eq!(usage.input_tokens, Some(retry.input_tokens()));
    assert_eq!(usage.output_tokens, Some(output_tokens));
    assert_eq!(
        usage.total_tokens,
        Some(retry.input_tokens() + output_tokens)
    );
    assert_eq!(
        recovered.session.accumulated_usage.total_tokens,
        Some(
            summary.input_tokens() + "summary".len() as i64 + retry.input_tokens() + output_tokens
        )
    );

    api.on("Your context was compacted")
        .server_error("provider unavailable");
    api.on(SUMMARIZE_HISTORY).reply("summary");
    api.on("real error")
        .context_limit_error("too long")
        .times(1);
    let failed_after_compaction = pipeline.run(["real error"]).await?;
    assert_eq!(failed_after_compaction.history_replacements(), 1);
    assert_eq!(
        failed_after_compaction
            .conversation()
            .last()
            .and_then(Message::error_kind),
        Some(MessageErrorKind::Other)
    );

    api.on("try again").reply("recovered on the next turn");
    let recovered = pipeline.run(["try again"]).await?;
    recovered.assert_message(-1, Agent, "recovered on the next turn");

    Ok(())
}

#[tokio::test]
async fn a_failed_compaction_reports_the_provider_error_kind() -> Result<()> {
    let (pipeline, api) = test_pipeline().await?;
    api.on("overflow").context_limit_error("too long");
    api.on(SUMMARIZE_HISTORY).http_error(401);

    let failed = pipeline.run(["overflow"]).await?;

    assert_eq!(failed.history_replacements(), 0);
    assert_eq!(api.call_count(), 2);
    assert_eq!(
        failed.emitted_error_kinds(),
        [
            MessageErrorKind::ContextLengthExceeded,
            MessageErrorKind::Authentication
        ]
    );
    Ok(())
}

#[tokio::test]
async fn a_failed_compaction_without_a_provider_error_reports_other() -> Result<()> {
    let (pipeline, api) = test_pipeline().await?;
    api.on("overflow").context_limit_error("too long");
    api.on(SUMMARIZE_HISTORY)
        .context_limit_error("still too long");

    let failed = pipeline.run(["overflow"]).await?;

    assert_eq!(failed.history_replacements(), 0);
    assert_eq!(api.call_count(), 2);
    assert_eq!(
        failed.emitted_error_kinds(),
        [
            MessageErrorKind::ContextLengthExceeded,
            MessageErrorKind::Other
        ]
    );
    Ok(())
}

#[tokio::test]
async fn repeated_context_errors_stop_compacting() -> Result<()> {
    let (pipeline, api) = test_pipeline().await?;
    api.on("keep overflowing").context_limit_error("too long");
    api.on(SUMMARIZE_HISTORY).reply("summary");
    api.on("Your context was compacted")
        .context_limit_error("too long");

    let mut kickoff = Message::user().with_text("keep overflowing");
    kickoff.created = 1;
    let capped = pipeline.run_message(kickoff).await?;

    assert_eq!(capped.history_replacements(), MAX_CONTEXT_ERROR_COMPACTIONS);
    assert_eq!(api.call_count(), 1 + 2 * MAX_CONTEXT_ERROR_COMPACTIONS);
    assert_eq!(
        capped.conversation().last().and_then(Message::error_kind),
        Some(MessageErrorKind::ContextLengthExceeded)
    );

    Ok(())
}

#[tokio::test]
async fn tool_pairs_are_compacted_only_after_the_current_turn() -> Result<()> {
    let (pipeline, api) = test_pipeline().await?;
    let cutoff = compute_tool_call_cutoff(pipeline.context_limit(), pipeline::COMPACTION_THRESHOLD);
    let boundary = cutoff + TOOLCALL_SUMMARIZATION_BATCH_SIZE;

    api.on("do a lot of work").call(ADD, value(1));
    api.on("result:").call(ADD, value(1));
    api.on(format!("result: {}", boundary - 1))
        .reply("first batch done");
    api.on("reach the boundary").call(ADD, value(1));
    api.on(format!("result: {boundary}"))
        .reply("at the boundary");
    api.on("cross the boundary").call(ADD, value(1));
    api.on(format!("result: {}", boundary + 1))
        .reply("all work done");
    api.on_system(SUMMARIZE_TOOL_PAIR)
        .reply("summary of the pair");
    api.on("carry on").reply("carried on");

    let current_turn = pipeline
        .run([
            "do a lot of work",
            "reach the boundary",
            "cross the boundary",
        ])
        .await?;
    current_turn.assert_message(-1, Agent, "all work done");
    assert_eq!(
        current_turn
            .conversation()
            .messages()
            .iter()
            .filter(|message| message.is_agent_visible() && message.is_tool_call())
            .count(),
        boundary + 1
    );
    assert!(!current_turn
        .conversation()
        .messages()
        .iter()
        .any(|message| message.as_concat_text() == "summary of the pair"));

    let calls_before = api.call_count();
    let next_turn = pipeline.run(["carry on"]).await?;
    next_turn.assert_message(-1, Agent, "carried on");

    // The batch is one provider call per pair plus the turn's own inference. A
    // pair whose summary call fails is left alone, so check that every call was
    // made before reading the counts it produced.
    assert_eq!(
        api.call_count() - calls_before,
        TOOLCALL_SUMMARIZATION_BATCH_SIZE + 1,
        "expected a summary request per pair"
    );
    let summaries = next_turn
        .conversation()
        .messages()
        .iter()
        .filter(|message| {
            message.as_concat_text() == "summary of the pair"
                && message.is_agent_visible()
                && !message.is_user_visible()
        })
        .count();
    let visible_tool_calls = next_turn
        .conversation()
        .messages()
        .iter()
        .filter(|message| message.is_agent_visible() && message.is_tool_call())
        .count();
    assert_eq!(
        (summaries, visible_tool_calls),
        (
            TOOLCALL_SUMMARIZATION_BATCH_SIZE,
            boundary + 1 - TOOLCALL_SUMMARIZATION_BATCH_SIZE
        ),
        "summaries and the tool calls they replaced disagree"
    );

    Ok(())
}

#[tokio::test]
async fn parallel_and_failed_tool_pairs_are_compacted_as_complete_messages() -> Result<()> {
    let (pipeline, api) = test_pipeline().await?;
    let cutoff = compute_tool_call_cutoff(pipeline.context_limit(), pipeline::COMPACTION_THRESHOLD);
    let calls_per_message = 2;
    let batches = 2;
    let summarized_messages = batches * TOOLCALL_SUMMARIZATION_BATCH_SIZE / calls_per_message;
    let pairs =
        (cutoff + batches * TOOLCALL_SUMMARIZATION_BATCH_SIZE).div_ceil(calls_per_message) + 1;

    api.on_system(SUMMARIZE_TOOL_PAIR).reply("pair summary");
    api.on("carry on").reply("done");

    pipeline
        .seed([
            Message::user().with_text("old work"),
            Message::assistant()
                .with_id("reused")
                .with_text("unrelated alias"),
        ])
        .await?;
    for n in 0..pairs {
        let ids = [format!("call_{n}a"), format!("call_{n}b")];
        let mut request = Message::assistant().with_id("reused");
        let mut response = Message::user().with_id("reused");
        for id in &ids {
            request = request.with_tool_request(
                id.clone(),
                Ok(CallToolRequestParams::new(ADD).with_arguments(serde_json::Map::new())),
            );
            let result = if n == 0 {
                CallToolResult::error(vec![ContentBlock::text("failed calculation")])
            } else {
                CallToolResult::success(vec![ContentBlock::text("result")])
            };
            response.add_tool_response_with_metadata(id.clone(), Ok(result), None);
        }
        pipeline.seed([request, response]).await?;
    }

    let references = pipeline.session().await?.stored_message_references.unwrap();
    for reference in &references[2..4] {
        sqlx::query("UPDATE messages SET message_id = NULL WHERE session_id = ? AND id = ?")
            .bind(&pipeline.session_id)
            .bind(reference)
            .execute(pipeline.session_manager.storage().pool().await?)
            .await?;
    }
    let before = pipeline.session().await?.conversation.unwrap();
    pipeline
        .send(&Message::user().with_text("carry on"))
        .await?;
    let events = pipeline::run_machine(&pipeline).await?;
    assert!(!events
        .iter()
        .any(|event| matches!(event, crate::agents::AgentEvent::HistoryReplaced(_))));
    let session = pipeline.session().await?;
    let persisted = session.conversation.as_ref().unwrap();
    assert_eq!(persisted.last().unwrap().as_concat_text(), "done");
    assert_eq!(api.call_count(), summarized_messages + 1);

    assert!(persisted.messages()[1].is_agent_visible());
    for (index, original) in before.iter().enumerate() {
        assert_eq!(persisted.messages()[index].id, original.id);
        assert_eq!(persisted.messages()[index].content, original.content);
        if index >= 2 {
            assert_eq!(
                persisted.messages()[index].is_agent_visible(),
                (index - 2) / 2 >= summarized_messages
            );
        }
    }
    for (group, summary) in persisted
        .iter()
        .filter(|m| m.as_concat_text() == "pair summary")
        .enumerate()
    {
        assert!(summary.is_compaction_summary());
        let lineage = summary
            .metadata
            .operation_note("compaction", "lineage")
            .unwrap();
        assert_eq!(lineage["kind"], "toolPair");
        assert_eq!(
            lineage["inputs"],
            serde_json::json!(references[2 + group * 2..4 + group * 2]
                .iter()
                .map(i64::to_string)
                .collect::<Vec<_>>())
        );
        let stored = pipeline
            .session_manager
            .read_stored_message(&pipeline.session_id, lineage["summary"].as_str().unwrap())
            .await?;
        assert_eq!(stored.message, *summary);
    }
    assert_eq!(
        persisted
            .messages()
            .iter()
            .filter(|message| {
                message.as_concat_text() == "pair summary"
                    && message.is_agent_visible()
                    && !message.is_user_visible()
            })
            .count(),
        summarized_messages
    );
    let failed_pair = persisted
        .messages()
        .iter()
        .filter(|message| {
            message.get_tool_request_ids().contains("call_0a")
                || message.get_tool_response_ids().contains("call_0a")
        })
        .collect::<Vec<_>>();
    assert_eq!(failed_pair.len(), 2);
    assert!(failed_pair
        .iter()
        .all(|message| message.is_user_visible() && !message.is_agent_visible()));
    for message in persisted
        .messages()
        .iter()
        .filter(|message| message.is_tool_response())
    {
        let response_ids = message.get_tool_response_ids();
        let paired_visibility = persisted
            .messages()
            .iter()
            .find(|request| {
                request
                    .get_tool_request_ids()
                    .intersection(&response_ids)
                    .next()
                    .is_some()
            })
            .map(Message::is_agent_visible);
        assert_eq!(paired_visibility, Some(message.is_agent_visible()));
    }

    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancelling_a_later_pair_preserves_the_completed_group_once() -> Result<()> {
    use super::dummy_api::ResponseGate;
    use std::time::Duration;
    use tokio_util::sync::CancellationToken;

    struct Release(ResponseGate, CancellationToken);
    impl Drop for Release {
        fn drop(&mut self) {
            self.1.cancel();
            self.0.release();
        }
    }
    let (pipeline, api) = test_pipeline().await?;
    let cutoff = compute_tool_call_cutoff(pipeline.context_limit(), pipeline::COMPACTION_THRESHOLD);
    let mut kickoff = Message::user().with_text("old work");
    kickoff.created = 1;
    pipeline.seed([kickoff]).await?;
    for n in 0..cutoff + TOOLCALL_SUMMARIZATION_BATCH_SIZE + 1 {
        let id = format!("call_{n}");
        let mut request =
            Message::assistant().with_tool_request(id.clone(), Ok(CallToolRequestParams::new(ADD)));
        request.created = 2 + n as i64;
        let mut response = Message::user().with_tool_response(
            id,
            Ok(CallToolResult::success(vec![ContentBlock::text(format!(
                "group-{n}-response"
            ))])),
        );
        response.created = request.created;
        pipeline.seed([request, response]).await?;
    }
    let mut newer = Message::user().with_text("newer history");
    newer.created += 1000;
    let latest = newer.created;
    pipeline.seed([newer]).await?;
    let before = pipeline.session().await?;
    let references = before.stored_message_references.as_ref().unwrap();
    api.on_system(SUMMARIZE_TOOL_PAIR)
        .reply("completed first group");
    let gate = api
        .on("group-1-response")
        .hold_reply("interrupted second group");
    let cancel = CancellationToken::new();
    let _release = Release(gate.clone(), cancel.clone());
    let cancel_second = async {
        gate.entered().await;
        cancel.cancel();
    };
    let (result, ()) = tokio::time::timeout(Duration::from_secs(15), async {
        tokio::join!(
            pipeline.run_with_cancel("carry on", cancel.clone()),
            cancel_second
        )
    })
    .await?;
    let result = result?;
    // Keep the second native response blocked until cancellation finalization settles.
    gate.release();
    assert_eq!(api.call_count(), 2);
    assert_eq!(pipeline.calculator_total(), 0);
    assert_eq!(result.history_replacements(), 0);
    let summary = result
        .conversation()
        .iter()
        .find(|m| m.is_compaction_summary())
        .unwrap();
    assert_eq!(summary.as_concat_text(), "completed first group");
    assert_eq!(summary.created, latest);
    let lineage = summary
        .metadata
        .operation_note("compaction", "lineage")
        .unwrap();
    assert_eq!(lineage["kind"], "toolPair");
    assert_eq!(
        lineage["inputs"],
        serde_json::json!(references[1..3]
            .iter()
            .map(i64::to_string)
            .collect::<Vec<_>>())
    );
    for (index, original) in before.conversation.as_ref().unwrap().iter().enumerate() {
        let actual = &result.conversation().messages()[index];
        assert_eq!(actual.content, original.content);
        assert_eq!(actual.is_agent_visible(), !matches!(index, 1 | 2));
    }
    let resumed = pipeline.resume_cancelled().await?;
    let summaries = resumed
        .conversation()
        .iter()
        .filter(|m| m.is_compaction_summary())
        .collect::<Vec<_>>();
    assert_eq!(summaries, vec![summary]);
    assert_eq!(api.call_count(), 2);
    assert!(!resumed
        .conversation()
        .iter()
        .any(|m| m.as_concat_text() == "interrupted second group"));
    Ok(())
}

#[tokio::test]
async fn a_small_model_compacts_a_large_tool_result_out_of_the_conversation() -> Result<()> {
    let (pipeline, api) = test_pipeline().await?;
    let pipeline = pipeline.with_model("gpt-3.5-turbo").await;
    let large_result = "x".repeat(2_000);

    let request = Message::assistant().with_tool_request(
        "large-result",
        Ok(CallToolRequestParams::new(ADD).with_arguments(serde_json::Map::new())),
    );
    let mut response = Message::user();
    response.add_tool_response_with_metadata(
        "large-result",
        Ok(CallToolResult::success(vec![ContentBlock::text(
            large_result.clone(),
        )])),
        None,
    );
    pipeline
        .seed([Message::user().with_text("old work"), request, response])
        .await?;
    let filled_usage = (pipeline.context_limit() as f64 * 0.85) as i64;
    pipeline.set_total_tokens(filled_usage).await;

    api.on(SUMMARIZE_HISTORY).reply("large work summarized");
    api.on("Your context was compacted").reply("continued");

    let compacted = pipeline.run(["continue"]).await?;
    compacted.assert_message(-1, Agent, "continued");
    assert_eq!(compacted.history_replacements(), 1);
    assert!(compacted
        .session
        .usage
        .total_tokens
        .is_some_and(|tokens| tokens < filled_usage));

    let summarization = api
        .calls()
        .into_iter()
        .find(|call| call.input_contains(SUMMARIZE_HISTORY))
        .expect("summarization request");
    assert!(summarization.system_contains(&large_result));
    assert!(!api.calls().last().unwrap().input_contains(&large_result));
    assert!(!compacted
        .conversation()
        .agent_visible_messages()
        .iter()
        .any(|message| message.as_concat_text().contains(&large_result)));

    Ok(())
}

mod paused_management_compaction {
    use super::super::dummy_api::ResponseGate;
    use super::*;
    use crate::agents::{ContextCompactionError, SessionConfig, StateMachineServices};
    use crate::conversation::message::{MessageMetadata, TOOL_META_EXTERNAL_DISPATCH_KEY};
    use crate::session::{CompactionFailure, SessionType};
    use futures::TryStreamExt;
    use goose_sdk_types::custom_requests::SessionControlPhase;
    use std::sync::Arc;
    use std::time::Duration;

    async fn paused(pipeline: &pipeline::TestPipeline) -> Result<Arc<StateMachineServices>> {
        let services = pipeline.services().await.clone();
        services.touch_session(&pipeline.session_id).await;
        services.control_pause(&pipeline.session_id)?;
        Ok(services)
    }

    struct Release(ResponseGate);
    impl Drop for Release {
        fn drop(&mut self) {
            self.0.release();
        }
    }

    #[tokio::test]
    async fn management_compacts_an_empty_stored_session_without_starting_tools() -> Result<()> {
        let (pipeline, api) = test_pipeline().await?;
        assert!(pipeline.session().await?.conversation.unwrap().is_empty());
        let services = paused(&pipeline).await?;
        api.on(SUMMARIZE_HISTORY).reply("empty-context summary");

        let receipt = services
            .compact_stored_context(pipeline.session_id.clone())
            .await?;

        assert!(receipt.input_references.is_empty());
        let summary = pipeline
            .session_manager
            .read_stored_message(&pipeline.session_id, &receipt.reference)
            .await?;
        assert!(summary.message.is_compaction_summary());
        assert_eq!(summary.message.as_concat_text(), "empty-context summary");
        let lineage = summary
            .message
            .metadata
            .operation_note("compaction", "lineage")
            .unwrap();
        assert_eq!(lineage["kind"], "management");
        assert_eq!(lineage["inputs"], serde_json::json!([]));
        assert_eq!(lineage["summary"], receipt.reference);
        assert_eq!(
            services.control_status(&pipeline.session_id)?.phase,
            SessionControlPhase::Paused
        );
        assert_eq!(pipeline.calculator_total(), 0);
        assert_eq!(api.call_count(), 1);
        Ok(())
    }

    #[tokio::test]
    async fn management_compaction_preserves_native_layout_and_bills_independently() -> Result<()> {
        let (pipeline, api) = test_pipeline().await?;
        pipeline
            .seed([
                Message::user().with_text("current management task"),
                Message::assistant().with_text("completed work"),
                Message::user()
                    .with_text("retained turn context")
                    .with_metadata(MessageMetadata::agent_only().with_turn_context()),
            ])
            .await?;
        let before = pipeline.session().await?;
        let references = before.stored_message_references.as_ref().unwrap();
        let services = paused(&pipeline).await?;
        api.on(SUMMARIZE_HISTORY).reply("management summary");

        let receipt = services
            .compact_stored_context(pipeline.session_id.clone())
            .await?;

        assert_eq!(api.call_count(), 1);
        assert_eq!(
            receipt.input_references,
            references[..2]
                .iter()
                .map(i64::to_string)
                .collect::<Vec<_>>()
        );
        let stored = pipeline
            .session_manager
            .read_stored_message(&pipeline.session_id, &receipt.reference)
            .await?;
        assert_eq!(stored.message.as_concat_text(), "management summary");
        let lineage = stored
            .message
            .metadata
            .operation_note("compaction", "lineage")
            .unwrap();
        assert_eq!(lineage["kind"], "management");
        assert_eq!(lineage["summary"], receipt.reference);
        assert_eq!(
            lineage["inputs"],
            serde_json::json!(receipt.input_references)
        );
        let after = pipeline.session().await?;
        assert_eq!(
            &after.stored_message_references.as_ref().unwrap()[..references.len()],
            references
        );
        let messages = after.conversation.as_ref().unwrap();
        for (old, actual) in before
            .conversation
            .as_ref()
            .unwrap()
            .iter()
            .zip(messages.iter())
        {
            assert_eq!(actual.id, old.id);
            assert_eq!(actual.content, old.content);
            assert!(!actual.is_agent_visible());
        }
        assert!(messages
            .iter()
            .skip(references.len())
            .all(|message| message.id.is_some()));
        assert!(messages.iter().any(|message| message.is_agent_visible()
            && message.as_concat_text() == "current management task"));
        assert!(messages
            .iter()
            .any(|message| message.is_agent_visible() && message.is_turn_context()));
        assert!(messages.iter().any(|message| message.is_agent_visible()
            && message
                .as_concat_text()
                .contains("Your context was compacted")));
        assert_eq!(
            after.accumulated_usage.input_tokens,
            Some(api.calls()[0].input_tokens())
        );
        assert_eq!(
            after.accumulated_usage.output_tokens,
            Some("management summary".chars().count() as i64)
        );
        assert_eq!(
            after.usage.total_tokens,
            Some(crate::context_mgmt::count_context_tokens(messages.messages()).await?)
        );
        assert_eq!(after.usage.input_tokens, after.usage.total_tokens);
        assert_eq!(after.usage.output_tokens, None);
        assert_eq!(
            services.control_status(&pipeline.session_id)?.phase,
            SessionControlPhase::Paused
        );

        services.control_resume(&pipeline.session_id)?;
        api.on("continue managed work")
            .reply("continued managed work");
        services
            .reply(
                Message::user().with_text("continue managed work"),
                SessionConfig {
                    id: pipeline.session_id.clone(),
                    schedule_id: None,
                    max_turns: Some(3),
                },
                None,
            )
            .await?
            .try_collect::<Vec<_>>()
            .await?;
        assert!(api
            .calls()
            .last()
            .unwrap()
            .input_contains("management summary"));
        assert!(pipeline
            .session()
            .await?
            .conversation
            .unwrap()
            .iter()
            .any(|message| message.as_concat_text() == "continued managed work"));
        Ok(())
    }

    #[tokio::test]
    async fn management_pending_tools_use_native_scope_and_exclude_external_observations(
    ) -> Result<()> {
        for (kickoff, external) in [(false, false), (true, false), (false, true)] {
            let (pipeline, api) = test_pipeline().await?;
            if kickoff {
                pipeline
                    .seed([Message::user().with_text("native scope")])
                    .await?;
            }
            pipeline
                .seed([Message::assistant().with_tool_request_with_metadata(
                    "pending",
                    Ok(CallToolRequestParams::new(ADD)),
                    None,
                    external.then(|| serde_json::json!({ TOOL_META_EXTERNAL_DISPATCH_KEY: true })),
                )])
                .await?;
            let before = pipeline.session().await?;
            let services = paused(&pipeline).await?;
            api.on(SUMMARIZE_HISTORY)
                .reply("external observation summarized");
            let result = services
                .compact_stored_context(pipeline.session_id.clone())
                .await;
            if external {
                result?;
                assert_eq!(api.call_count(), 1);
            } else {
                assert!(matches!(
                    result.unwrap_err().downcast_ref(),
                    Some(ContextCompactionError::PendingTools)
                ));
                assert_eq!(api.call_count(), 0);
                let after = pipeline.session().await?;
                assert_eq!(after.conversation, before.conversation);
                assert_eq!(
                    after.stored_message_references,
                    before.stored_message_references
                );
            }
            assert_eq!(pipeline.calculator_total(), 0);
            services.control_resume(&pipeline.session_id)?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn management_refuses_provider_owned_context_before_inference() -> Result<()> {
        let (pipeline, api) = pipeline::test_pipeline_with(ProviderFeatures {
            manages_own_context: true,
            ..ProviderFeatures::default()
        })
        .await?;
        pipeline
            .seed([Message::user().with_text("provider-owned history")])
            .await?;
        let services = paused(&pipeline).await?;
        let error = services
            .compact_stored_context(pipeline.session_id.clone())
            .await
            .unwrap_err();
        assert!(matches!(
            error.downcast_ref(),
            Some(ContextCompactionError::ProviderContext)
        ));
        assert_eq!(api.call_count(), 0);
        services.control_resume(&pipeline.session_id)?;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn admitted_management_compaction_finishes_after_observer_loss() -> Result<()> {
        let (pipeline, api) = test_pipeline().await?;
        pipeline
            .seed([Message::user().with_text("observer task")])
            .await?;
        let services = paused(&pipeline).await?;
        let gate = api.on(SUMMARIZE_HISTORY).hold_reply("observer summary");
        let _release = Release(gate.clone());
        let observer = tokio::spawn({
            let services = services.clone();
            let id = pipeline.session_id.clone();
            async move { services.compact_stored_context(id).await }
        });
        tokio::time::timeout(Duration::from_secs(15), gate.entered()).await?;
        assert_eq!(
            services.control_status(&pipeline.session_id)?.phase,
            SessionControlPhase::Pausing
        );
        assert!(services.control_resume(&pipeline.session_id).is_err());
        observer.abort();
        assert!(observer.await.unwrap_err().is_cancelled());
        let close = services.release_session(&pipeline.session_id);
        tokio::pin!(close);
        assert!(futures::poll!(close.as_mut()).is_pending());
        gate.release();
        tokio::time::timeout(Duration::from_secs(15), close).await?;
        let after = pipeline.session().await?;
        let summary = after
            .conversation
            .as_ref()
            .unwrap()
            .iter()
            .find(|message| message.is_compaction_summary())
            .unwrap();
        assert_eq!(summary.as_concat_text(), "observer summary");
        assert!(summary
            .metadata
            .operation_note("compaction", "lineage")
            .is_some());
        assert_eq!(api.call_count(), 1);
        let status = services.control_status(&pipeline.session_id)?;
        assert_eq!(status.phase, SessionControlPhase::Paused);
        assert!(status.detail.is_none());
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn native_cancellation_settles_after_admitted_management_compaction() -> Result<()> {
        let (pipeline, api) = test_pipeline().await?;
        let services = pipeline.services().await.clone();
        let ordinary = api
            .on("cancelled original task")
            .hold_reply("admitted ordinary response");
        let summary = api
            .on(SUMMARIZE_HISTORY)
            .hold_reply("summary before cancellation");
        let _ordinary_release = Release(ordinary.clone());
        let _summary_release = Release(summary.clone());
        let cancel = tokio_util::sync::CancellationToken::new();
        let _cancel_on_drop = cancel.clone().drop_guard();
        let original = tokio::spawn({
            let services = services.clone();
            let id = pipeline.session_id.clone();
            let cancel = cancel.clone();
            async move {
                services
                    .reply(
                        Message::user().with_text("cancelled original task"),
                        SessionConfig {
                            id,
                            schedule_id: None,
                            max_turns: Some(3),
                        },
                        Some(cancel),
                    )
                    .await?
                    .try_collect::<Vec<_>>()
                    .await
            }
        });
        tokio::pin!(original);
        tokio::time::timeout(Duration::from_secs(15), ordinary.entered()).await?;
        services.control_pause(&pipeline.session_id)?;
        ordinary.release();
        tokio::time::timeout(Duration::from_secs(15), async {
            while services.control_status(&pipeline.session_id)?.phase
                != SessionControlPhase::Paused
            {
                tokio::task::yield_now().await;
            }
            Ok::<_, anyhow::Error>(())
        })
        .await??;
        let compact = tokio::spawn({
            let services = services.clone();
            let id = pipeline.session_id.clone();
            async move { services.compact_stored_context(id).await }
        });
        tokio::time::timeout(Duration::from_secs(15), summary.entered()).await?;

        cancel.cancel();
        assert!(futures::poll!(original.as_mut()).is_pending());
        summary.release();
        let receipt = tokio::time::timeout(Duration::from_secs(15), compact).await???;
        tokio::time::timeout(Duration::from_secs(15), original).await???;

        let stored = pipeline
            .session_manager
            .read_stored_message(&pipeline.session_id, &receipt.reference)
            .await?;
        assert_eq!(
            stored.message.as_concat_text(),
            "summary before cancellation"
        );
        assert_eq!(
            stored
                .message
                .metadata
                .operation_note("compaction", "lineage")
                .unwrap()["summary"],
            receipt.reference
        );
        let after = pipeline.session().await?;
        assert_eq!(
            after
                .conversation
                .unwrap()
                .iter()
                .filter(|message| message.as_concat_text() == "admitted ordinary response")
                .count(),
            1
        );
        assert_eq!(api.call_count(), 2);
        assert_eq!(pipeline.calculator_total(), 0);
        let status = services.control_status(&pipeline.session_id)?;
        assert_eq!(status.phase, SessionControlPhase::Paused);
        assert!(status.detail.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn management_checks_pending_delegates_before_the_latest_kickoff() -> Result<()> {
        let (pipeline, api) = test_pipeline().await?;
        let child = pipeline
            .session_manager
            .create_session(
                pipeline.working_dir().to_path_buf(),
                "queued child".into(),
                SessionType::SubAgent,
                crate::config::GooseMode::Auto,
            )
            .await?;
        pipeline
            .session_manager
            .update(&child.id)
            .parent_session_id(Some(pipeline.session_id.clone()))
            .apply()
            .await?;
        let result = CallToolResult::success(vec![]).with_meta(Some(rmcp::model::MetaObject(
            serde_json::json!({"foreground_subagent": true, "subagent_session_id": child.id})
                .as_object()
                .unwrap()
                .clone(),
        )));
        pipeline
            .seed([
                Message::user().with_text("earlier native kickoff"),
                Message::user().with_tool_response("delegate", Ok(result)),
                Message::user().with_text("newer native kickoff"),
            ])
            .await?;
        let services = paused(&pipeline).await?;
        let error = services
            .compact_stored_context(pipeline.session_id.clone())
            .await
            .unwrap_err();
        assert!(matches!(
            error.downcast_ref(),
            Some(ContextCompactionError::PendingDelegates)
        ));
        assert_eq!(api.call_count(), 0);
        assert!(pipeline
            .session_manager
            .get_session(&child.id, true)
            .await?
            .conversation
            .unwrap()
            .is_empty());
        services.control_resume(&pipeline.session_id)?;
        Ok(())
    }

    #[tokio::test]
    async fn management_confirmed_rollback_keeps_pause_healthy_and_retains_billing() -> Result<()> {
        let (pipeline, api) = test_pipeline().await?;
        pipeline
            .seed([Message::user().with_text("rollback task")])
            .await?;
        let before = pipeline.session().await?;
        let services = paused(&pipeline).await?;
        let pool = pipeline.session_manager.storage().pool().await?;
        sqlx::query("CREATE TRIGGER refuse_compaction_insert BEFORE INSERT ON messages BEGIN SELECT RAISE(ABORT, 'summary publication refused'); END").execute(pool).await?;
        api.on(SUMMARIZE_HISTORY).reply("rolled-back summary");

        let error = services
            .compact_stored_context(pipeline.session_id.clone())
            .await
            .unwrap_err();

        assert!(matches!(
            error.downcast_ref(),
            Some(CompactionFailure::NotCommitted(_))
        ));
        let after = pipeline.session().await?;
        assert_eq!(after.conversation, before.conversation);
        assert_eq!(
            after.stored_message_references,
            before.stored_message_references
        );
        assert_eq!(after.usage, before.usage);
        assert_eq!(
            after.accumulated_usage.output_tokens,
            Some("rolled-back summary".chars().count() as i64)
        );
        let status = services.control_status(&pipeline.session_id)?;
        assert_eq!(status.phase, SessionControlPhase::Paused);
        assert!(status.detail.is_none());
        services.control_resume(&pipeline.session_id)?;
        assert_eq!(api.call_count(), 1);
        Ok(())
    }

    #[tokio::test]
    async fn management_unknown_publication_preserves_history_and_latches_incomplete() -> Result<()>
    {
        let (pipeline, api) = test_pipeline().await?;
        pipeline
            .seed([Message::user().with_text("commit failure task")])
            .await?;
        pipeline
            .session_manager
            .update(&pipeline.session_id)
            .usage(ProviderTokenUsage::new(Some(9_000), None, Some(9_000)))
            .apply()
            .await?;
        let before = pipeline.session().await?;
        let services = paused(&pipeline).await?;
        let pool = pipeline.session_manager.storage().pool().await?;
        sqlx::query("CREATE TABLE compaction_commit_failure (parent TEXT REFERENCES sessions(id) DEFERRABLE INITIALLY DEFERRED)").execute(pool).await?;
        sqlx::query("CREATE TRIGGER fail_compaction_commit AFTER UPDATE OF total_tokens ON sessions WHEN NEW.total_tokens IS NOT OLD.total_tokens BEGIN INSERT INTO compaction_commit_failure VALUES ('absent'); END").execute(pool).await?;
        api.on(SUMMARIZE_HISTORY).reply("uncommitted summary");

        let error = services
            .compact_stored_context(pipeline.session_id.clone())
            .await
            .unwrap_err();

        assert!(matches!(
            error.downcast_ref(),
            Some(CompactionFailure::Unsettled { .. })
        ));
        let after = pipeline.session().await?;
        assert_eq!(after.conversation, before.conversation);
        assert_eq!(
            after.stored_message_references,
            before.stored_message_references
        );
        assert_eq!(after.usage, before.usage);
        assert_eq!(
            after.accumulated_usage.output_tokens,
            Some("uncommitted summary".chars().count() as i64)
        );
        assert!(services
            .control_status(&pipeline.session_id)?
            .detail
            .is_some());
        assert!(services.control_resume(&pipeline.session_id).is_err());
        assert_eq!(api.call_count(), 1);
        Ok(())
    }
}
