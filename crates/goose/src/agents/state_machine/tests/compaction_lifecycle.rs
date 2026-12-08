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
    use crate::acp::server::{
        serve, AcpBuiltinSelection, AcpConnection, AcpConnectionOptions, LiveVoiceService,
    };
    use crate::agents::{
        ContextCompactionError, SessionConfig, StateMachineServices, SummaryAlgorithm,
    };
    use crate::conversation::message::{
        MessageContent, MessageMetadata, TOOL_META_EXTERNAL_DISPATCH_KEY,
    };
    use crate::session::{CompactionFailure, SessionType};
    use futures::TryStreamExt;
    use goose_sdk_types::custom_requests::SessionControlPhase;
    use serde_json::{json, Value};
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, DuplexStream, Lines};
    use tokio_util::compat::{TokioAsyncReadCompatExt, TokioAsyncWriteCompatExt};
    use tokio_util::task::AbortOnDropHandle;

    type AcpOutput = Lines<BufReader<DuplexStream>>;

    async fn send_acp(
        input: &mut DuplexStream,
        id: u64,
        method: &str,
        params: Value,
    ) -> Result<()> {
        let request = json!({"jsonrpc":"2.0", "id":id, "method":method, "params":params});
        input.write_all(format!("{request}\n").as_bytes()).await?;
        Ok(())
    }

    async fn next_acp(output: &mut AcpOutput) -> Result<Value> {
        let line = tokio::time::timeout(Duration::from_secs(15), output.next_line())
            .await??
            .ok_or_else(|| anyhow::anyhow!("ACP output closed"))?;
        Ok(serde_json::from_str(&line)?)
    }

    async fn acp_response(output: &mut AcpOutput, id: u64) -> Result<(Value, Vec<Value>)> {
        let mut updates = Vec::new();
        loop {
            let message = next_acp(output).await?;
            if message["id"] == id {
                return Ok((message, updates));
            }
            updates.push(message);
        }
    }

    async fn start_acp(
        pipeline: &pipeline::TestPipeline,
    ) -> Result<(DuplexStream, AcpOutput, AbortOnDropHandle<Result<()>>)> {
        let services = pipeline.services().await.clone();
        let live_voice = Arc::new(LiveVoiceService::from_config(services.runtime.runs.clone()));
        let connection = Arc::new(
            AcpConnection::new(AcpConnectionOptions {
                provider_factory: Arc::new(|_| {
                    Box::pin(async { anyhow::bail!("pipeline provider is already selected") })
                }),
                builtin_selection: AcpBuiltinSelection::default(),
                platform_tools_enabled: true,
                config_dir: pipeline.session().await?.working_dir,
                services,
                additional_source_roots: Vec::new(),
                session_cwd: None,
                live_voice,
            })
            .await?,
        );
        let (mut input, server_input) = tokio::io::duplex(64 * 1024);
        let (server_output, output) = tokio::io::duplex(64 * 1024);
        let serving = AbortOnDropHandle::new(tokio::spawn(serve(
            connection,
            server_input.compat(),
            server_output.compat_write(),
        )));
        let mut output = BufReader::new(output).lines();
        send_acp(
            &mut input,
            1,
            "initialize",
            json!({"protocolVersion":1, "clientCapabilities":{}}),
        )
        .await?;
        let (response, _) = acp_response(&mut output, 1).await?;
        anyhow::ensure!(response.get("error").is_none(), "{response}");
        Ok((input, output, serving))
    }

    async fn load_acp(
        pipeline: &pipeline::TestPipeline,
        input: &mut DuplexStream,
        output: &mut AcpOutput,
    ) -> Result<()> {
        send_acp(
            input,
            2,
            "session/load",
            json!({"sessionId":pipeline.session_id,
                "cwd":pipeline.session().await?.working_dir, "mcpServers":[]}),
        )
        .await?;
        let (response, mut updates) = acp_response(output, 2).await?;
        anyhow::ensure!(response.get("error").is_none(), "{response}");
        while !updates.iter().any(|message| {
            message["params"]["sessionId"] == pipeline.session_id
                && message["params"]["update"]["sessionUpdate"] == "available_commands_update"
        }) {
            updates.push(next_acp(output).await?);
        }
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn acp_load_uses_the_pipeline_provider_and_persists_its_reply() -> Result<()> {
        let (pipeline, api) = test_pipeline().await?;
        let gate = api
            .on("ACP foundation prompt")
            .hold_reply("ACP foundation reply");
        let _release = Release(gate.clone());
        let (mut input, mut output, serving) = start_acp(&pipeline).await?;
        let result: Result<()> = async {
            load_acp(&pipeline, &mut input, &mut output).await?;
            send_acp(
                &mut input,
                3,
                "session/prompt",
                json!({"sessionId":pipeline.session_id,
                    "prompt":[{"type":"text", "text":"ACP foundation prompt"}]}),
            )
            .await?;
            tokio::time::timeout(Duration::from_secs(15), gate.entered()).await?;
            assert_eq!(api.call_count(), 1);
            gate.release();
            let (response, updates) = acp_response(&mut output, 3).await?;
            assert_eq!(response["result"]["stopReason"], "end_turn", "{response}");
            let text: String = updates
                .iter()
                .filter(|message| {
                    message["params"]["update"]["sessionUpdate"] == "agent_message_chunk"
                })
                .filter_map(|message| message["params"]["update"]["content"]["text"].as_str())
                .collect();
            assert_eq!(text, "ACP foundation reply");
            let session = pipeline.session().await?;
            let conversation = session.conversation.unwrap();
            for text in ["ACP foundation prompt", "ACP foundation reply"] {
                assert_eq!(
                    conversation
                        .messages()
                        .iter()
                        .filter(|message| message.as_concat_text() == text)
                        .count(),
                    1
                );
            }
            assert_eq!(api.call_count(), 1);
            Ok(())
        }
        .await;
        gate.release();
        let shutdown = input.shutdown().await;
        let served = tokio::time::timeout(Duration::from_secs(15), serving).await;
        result?;
        shutdown?;
        served???;
        Ok(())
    }

    async fn prompt_acp(
        input: &mut DuplexStream,
        id: u64,
        session_id: &str,
        text: &str,
    ) -> Result<()> {
        send_acp(
            input,
            id,
            "session/prompt",
            json!({"sessionId":session_id,
            "prompt":[{"type":"text", "text":text}]}),
        )
        .await
    }

    fn run_updates(updates: &[Value]) -> Vec<Value> {
        updates
            .iter()
            .filter_map(|message| {
                message["params"]["update"]["_meta"]["goose"]
                    .get("activeRunId")
                    .cloned()
            })
            .collect()
    }

    #[tokio::test]
    async fn acp_cancellation_settles_an_acknowledged_response_breakpoint() -> Result<()> {
        let (pipeline, api) = test_pipeline().await?;
        let services = pipeline.services().await.clone();
        api.on("cancel the held response")
            .calls([("held-call", ADD, value(11))]);
        let (mut input, mut output, serving) = start_acp(&pipeline).await?;
        let result: Result<()> = async {
            load_acp(&pipeline, &mut input, &mut output).await?;
            send_acp(
                &mut input, 3,
                "_goose/unstable/session/control/response_breakpoint",
                json!({"sessionId":pipeline.session_id, "enabled":true}),
            ).await?;
            let (armed, _) = acp_response(&mut output, 3).await?;
            assert_eq!(armed["result"]["pauseAfterResponse"], true, "{armed}");
            prompt_acp(&mut input, 4, &pipeline.session_id, "cancel the held response").await?;
            let held = tokio::time::timeout(Duration::from_secs(15), async {
                loop {
                    let status = services.control_status(&pipeline.session_id)?;
                    if status.phase == SessionControlPhase::Paused && status.response_references.is_some() {
                        break Ok::<_, anyhow::Error>(status);
                    }
                    tokio::task::yield_now().await;
                }
            }).await??;
            let run_id = held.active_run_id.unwrap();
            let references = held.response_references.unwrap();
            assert!(!references.is_empty());
            let mut offered = false;
            for reference in &references {
                offered |= pipeline.session_manager.read_stored_message(&pipeline.session_id, reference).await?.message.is_tool_call();
            }
            assert!(offered);
            assert_eq!(pipeline.calculator_total(), 0);
            let notification = json!({"jsonrpc":"2.0", "method":"session/cancel", "params":{"sessionId":pipeline.session_id}});
            input.write_all(format!("{notification}\n").as_bytes()).await?;
            let (cancelled, updates) = acp_response(&mut output, 4).await?;
            assert_eq!(cancelled["result"]["stopReason"], "cancelled", "{cancelled}");
            assert_eq!(run_updates(&updates), vec![json!(run_id), Value::Null]);
            let status = services.control_status(&pipeline.session_id)?;
            assert_eq!(status.phase, SessionControlPhase::Paused);
            assert!(status.pause_after_response);
            assert!(status.active_run_id.is_none());
            assert!(status.response_references.is_none());
            assert!(status.detail.is_none());
            let history = pipeline.session().await?.conversation.unwrap();
            let interrupted = history.iter().flat_map(|message| &message.content).find_map(|content| match content {
                MessageContent::ToolResponse(response) if response.id == "held-call" => Some(response),
                _ => None,
            }).expect("native cancellation persists the unexecuted call's outcome");
            assert_eq!(interrupted.tool_result.as_ref().unwrap().is_error, Some(true));
            assert_eq!(pipeline.calculator_total(), 0);
            assert_eq!(api.call_count(), 1);
            Ok(())
        }.await;
        services.runtime.runs.cancel_agent_run(&pipeline.session_id);
        let shutdown = input.shutdown().await;
        let served = tokio::time::timeout(Duration::from_secs(15), serving).await;
        result?;
        shutdown?;
        served???;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn acp_prompt_refuses_during_management_compaction_and_recalculation() -> Result<()> {
        use super::super::hooks_lifecycle::{HookTestEnv, RECORD_AND_ALLOW_SCRIPT};
        for recalculating in [false, true] {
            let hooks = HookTestEnv::new("UserPromptSubmit", RECORD_AND_ALLOW_SCRIPT);
            let (pipeline, api) = test_pipeline().await?;
            let pipeline = pipeline.with_hook_manager(hooks.hook_manager());
            pipeline
                .seed([Message::user().with_text("management source")])
                .await?;
            let target = if recalculating {
                Some(marked_target(&pipeline, "original summary").await?)
            } else {
                None
            };
            let inputs =
                vec![pipeline.session().await?.stored_message_references.unwrap()[0].to_string()];
            let (mut input, mut output, serving) = start_acp(&pipeline).await?;
            let services = pipeline.services().await.clone();
            let gate = api.on(SUMMARIZE_HISTORY).hold_reply("managed summary");
            let _release = Release(gate.clone());
            let mut management = None;
            let result: Result<()> = async {
                load_acp(&pipeline, &mut input, &mut output).await?;
                services.control_pause(&pipeline.session_id)?;
                management = Some(AbortOnDropHandle::new(tokio::spawn({
                    let services = services.clone();
                    let id = pipeline.session_id.clone();
                    async move {
                        if let Some(target) = target {
                            services
                                .recalculate_stored_summary(
                                    id,
                                    target,
                                    inputs,
                                    Some(SummaryAlgorithm::Conversation),
                                )
                                .await
                        } else {
                            services.compact_stored_context(id).await
                        }
                    }
                })));
                tokio::time::timeout(Duration::from_secs(15), gate.entered()).await?;
                let before = pipeline.session().await?;
                prompt_acp(&mut input, 3, &pipeline.session_id, "retry ordinary input").await?;
                let (rejected, updates) = acp_response(&mut output, 3).await?;
                assert_eq!(
                    rejected["error"]["code"],
                    json!(agent_client_protocol::ErrorCode::InvalidRequest),
                    "{rejected}"
                );
                assert!(run_updates(&updates).is_empty());
                let after = pipeline.session().await?;
                assert_eq!(after.conversation, before.conversation);
                assert_eq!(
                    after.stored_message_references,
                    before.stored_message_references
                );
                assert!(hooks.payloads().is_empty());
                assert_eq!(api.call_count(), 1);
                assert!(services.control_resume(&pipeline.session_id).is_err());
                gate.release();
                let receipt =
                    tokio::time::timeout(Duration::from_secs(15), management.take().unwrap())
                        .await???;
                assert!(pipeline
                    .session_manager
                    .read_stored_message(&pipeline.session_id, &receipt.reference)
                    .await?
                    .message
                    .is_compaction_summary());
                assert_eq!(
                    services.control_status(&pipeline.session_id)?.phase,
                    SessionControlPhase::Paused
                );
                services.control_resume(&pipeline.session_id)?;
                api.on("retry ordinary input").reply("retried once");
                prompt_acp(&mut input, 4, &pipeline.session_id, "retry ordinary input").await?;
                let (retried, _) = acp_response(&mut output, 4).await?;
                assert_eq!(retried["result"]["stopReason"], "end_turn", "{retried}");
                let messages = pipeline.session().await?.conversation.unwrap();
                assert_eq!(
                    messages
                        .iter()
                        .filter(|message| message.as_concat_text() == "retry ordinary input")
                        .count(),
                    1
                );
                assert_eq!(messages.last().unwrap().as_concat_text(), "retried once");
                assert_eq!(hooks.payloads().len(), 1);
                assert_eq!(api.call_count(), 2);
                Ok(())
            }
            .await;
            gate.release();
            if let Some(management) = management {
                let _ = tokio::time::timeout(Duration::from_secs(15), management).await;
            }
            let shutdown = input.shutdown().await;
            let served = tokio::time::timeout(Duration::from_secs(15), serving).await;
            result?;
            shutdown?;
            served???;
        }
        Ok(())
    }

    #[tokio::test]
    async fn acp_prompt_refuses_while_edit_waits_for_storage() -> Result<()> {
        use super::super::hooks_lifecycle::{HookTestEnv, RECORD_AND_ALLOW_SCRIPT};
        use crate::session::context_edit::{ContextInstructions, StoredContextEdit};
        let hooks = HookTestEnv::new("UserPromptSubmit", RECORD_AND_ALLOW_SCRIPT);
        let (pipeline, api) = test_pipeline().await?;
        let pipeline = pipeline.with_hook_manager(hooks.hook_manager());
        let services = pipeline.services().await.clone();
        let (mut input, mut output, serving) = start_acp(&pipeline).await?;
        let mut held = Vec::new();
        let mut editing = None;
        let result: Result<()> = async {
            load_acp(&pipeline, &mut input, &mut output).await?;
            services.control_pause(&pipeline.session_id)?;
            let pool = services.session_manager.storage().pool().await?;
            for _ in 0..pool.options().get_max_connections() {
                held.push(pool.acquire().await?);
            }
            editing = Some(AbortOnDropHandle::new(tokio::spawn({
                let services = services.clone();
                let id = pipeline.session_id.clone();
                async move {
                    services
                        .edit_stored_context(
                            id,
                            StoredContextEdit {
                                operations: vec![],
                                instructions: Some(ContextInstructions {
                                    system_prompt_override: Some("edited while paused".into()),
                                    system_prompt_extras: vec![],
                                }),
                            },
                        )
                        .await
                }
            })));
            tokio::time::timeout(Duration::from_secs(15), async {
                while services
                    .control_status(&pipeline.session_id)
                    .unwrap()
                    .detail
                    .as_deref()
                    != Some("context edit in progress")
                {
                    tokio::task::yield_now().await;
                }
            })
            .await?;
            prompt_acp(&mut input, 3, &pipeline.session_id, "blocked edit input").await?;
            let (rejected, updates) = acp_response(&mut output, 3).await?;
            assert_eq!(
                rejected["error"]["code"],
                json!(agent_client_protocol::ErrorCode::InvalidRequest),
                "{rejected}"
            );
            assert!(run_updates(&updates).is_empty());
            assert!(hooks.payloads().is_empty());
            assert_eq!(api.call_count(), 0);
            assert!(services.control_resume(&pipeline.session_id).is_err());
            held.clear();
            let receipt =
                tokio::time::timeout(Duration::from_secs(15), editing.take().unwrap()).await???;
            assert!(receipt.results.is_empty());
            let session = pipeline.session().await?;
            assert_eq!(
                session.system_prompt_override.as_deref(),
                Some("edited while paused")
            );
            assert!(session.conversation.unwrap().is_empty());
            assert_eq!(
                services.control_status(&pipeline.session_id)?.phase,
                SessionControlPhase::Paused
            );
            services.control_resume(&pipeline.session_id)?;
            Ok(())
        }
        .await;
        held.clear();
        if let Some(editing) = editing {
            let _ = tokio::time::timeout(Duration::from_secs(15), editing).await;
        }
        let shutdown = input.shutdown().await;
        let served = tokio::time::timeout(Duration::from_secs(15), serving).await;
        result?;
        shutdown?;
        served???;
        Ok(())
    }

    #[tokio::test]
    async fn acp_preparation_late_pause_and_prompt_first_close_settle_cleanly() -> Result<()> {
        use super::super::hooks_lifecycle::{HookTestEnv, RECORD_AND_ALLOW_SCRIPT};
        for close in [false, true] {
            let hooks = HookTestEnv::new("UserPromptSubmit", RECORD_AND_ALLOW_SCRIPT);
            let (pipeline, api) = test_pipeline().await?;
            let pipeline = pipeline.with_hook_manager(hooks.hook_manager());
            let (mut input, mut output, serving) = start_acp(&pipeline).await?;
            let services = pipeline.services().await.clone();
            let result: Result<()> = async {
                load_acp(&pipeline, &mut input, &mut output).await?;
                let control = services.runtime.control(&pipeline.session_id).unwrap();
                let lifetime = services.runtime.lock_lifetime(&pipeline.session_id).await;
                prompt_acp(&mut input, 3, &pipeline.session_id, "unprepared input").await?;
                tokio::time::timeout(Duration::from_secs(15), async {
                    while !control.is_busy() {
                        tokio::task::yield_now().await;
                    }
                })
                .await?;
                if close {
                    send_acp(
                        &mut input,
                        4,
                        "session/close",
                        json!({"sessionId":pipeline.session_id}),
                    )
                    .await?;
                    prompt_acp(&mut input, 5, &pipeline.session_id, "closed probe").await?;
                    let (probe, updates) = acp_response(&mut output, 5).await?;
                    assert_eq!(
                        probe["error"]["code"],
                        json!(agent_client_protocol::ErrorCode::ResourceNotFound),
                        "{probe}"
                    );
                    assert!(run_updates(&updates).is_empty());
                } else {
                    services.control_pause(&pipeline.session_id)?;
                    assert_eq!(
                        services.control_status(&pipeline.session_id)?.phase,
                        SessionControlPhase::Pausing
                    );
                }
                drop(lifetime);
                let (rejected, updates) = acp_response(&mut output, 3).await?;
                assert_eq!(
                    rejected["error"]["code"],
                    json!(if close {
                        agent_client_protocol::ErrorCode::ResourceNotFound
                    } else {
                        agent_client_protocol::ErrorCode::InvalidRequest
                    }),
                    "{rejected}"
                );
                if close {
                    let closed =
                        if let Some(response) = updates.iter().find(|message| message["id"] == 4) {
                            response.clone()
                        } else {
                            acp_response(&mut output, 4).await?.0
                        };
                    assert!(closed.get("error").is_none(), "{closed}");
                    assert!(run_updates(&updates).is_empty());
                    assert!(control
                        .snapshot(&pipeline.session_id, None)
                        .detail
                        .is_none());
                } else {
                    let indicators = run_updates(&updates);
                    assert_eq!(indicators.len(), 2);
                    assert!(indicators[0].is_string());
                    assert!(indicators[1].is_null());
                    assert_eq!(
                        services.control_status(&pipeline.session_id)?.phase,
                        SessionControlPhase::Paused
                    );
                    services.control_resume(&pipeline.session_id)?;
                }
                assert!(pipeline.session().await?.conversation.unwrap().is_empty());
                assert!(hooks.payloads().is_empty());
                assert_eq!(api.call_count(), 0);
                Ok(())
            }
            .await;
            let shutdown = input.shutdown().await;
            let served = tokio::time::timeout(Duration::from_secs(15), serving).await;
            result?;
            shutdown?;
            served???;
        }
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn acp_duplicate_and_live_exclusion_preserve_incumbent_ownership() -> Result<()> {
        let (pipeline, api) = test_pipeline().await?;
        let services = pipeline.services().await.clone();
        let gate = api
            .on("original ACP input")
            .hold_reply("original ACP completed");
        let _release = Release(gate.clone());
        let (mut input, mut output, serving) = start_acp(&pipeline).await?;
        let result: Result<()> = async {
            load_acp(&pipeline, &mut input, &mut output).await?;
            prompt_acp(&mut input, 3, &pipeline.session_id, "original ACP input").await?;
            tokio::time::timeout(Duration::from_secs(15), gate.entered()).await?;
            let incumbent = services
                .runtime
                .runs
                .agent_run_id(&pipeline.session_id)
                .unwrap();
            prompt_acp(&mut input, 4, &pipeline.session_id, "duplicate ACP input").await?;
            let (rejected, updates) = acp_response(&mut output, 4).await?;
            assert_eq!(
                rejected["error"]["code"],
                json!(agent_client_protocol::ErrorCode::InvalidParams),
                "{rejected}"
            );
            assert!(rejected["error"]["data"]
                .as_str()
                .unwrap()
                .contains(&incumbent));
            assert!(run_updates(&updates)
                .iter()
                .all(|run| run == &json!(incumbent)));
            assert_eq!(
                services
                    .runtime
                    .runs
                    .agent_run_id(&pipeline.session_id)
                    .as_deref(),
                Some(incumbent.as_str())
            );
            assert!(services
                .control_status(&pipeline.session_id)?
                .detail
                .is_none());
            gate.release();
            let (original, updates) = acp_response(&mut output, 3).await?;
            assert_eq!(original["result"]["stopReason"], "end_turn", "{original}");
            assert!(run_updates(&updates).last().is_some_and(Value::is_null));
            let before = pipeline.session().await?;
            assert!(!before
                .conversation
                .as_ref()
                .unwrap()
                .iter()
                .any(|message| message.as_concat_text() == "duplicate ACP input"));
            assert!(services.runtime.runs.start_live(&pipeline.session_id));
            prompt_acp(&mut input, 5, &pipeline.session_id, "live excluded input").await?;
            let (rejected, updates) = acp_response(&mut output, 5).await?;
            assert_eq!(
                rejected["error"]["code"],
                json!(agent_client_protocol::ErrorCode::InvalidParams),
                "{rejected}"
            );
            assert_eq!(
                rejected["error"]["data"],
                "session already has an active Live run"
            );
            assert!(run_updates(&updates).is_empty());
            assert!(services.runtime.runs.live_active(&pipeline.session_id));
            assert!(services
                .runtime
                .runs
                .agent_run_id(&pipeline.session_id)
                .is_none());
            assert_eq!(pipeline.session().await?.conversation, before.conversation);
            assert!(services
                .control_status(&pipeline.session_id)?
                .detail
                .is_none());
            assert_eq!(api.call_count(), 1);
            Ok(())
        }
        .await;
        gate.release();
        services.runtime.runs.finish_live(&pipeline.session_id);
        let shutdown = input.shutdown().await;
        let served = tokio::time::timeout(Duration::from_secs(15), serving).await;
        result?;
        shutdown?;
        served???;
        Ok(())
    }

    #[tokio::test]
    async fn acp_lazy_activation_error_is_settled_and_invalid_ids_create_no_control() -> Result<()>
    {
        use super::super::hooks_lifecycle::{HookTestEnv, RECORD_AND_ALLOW_SCRIPT};
        use crate::session::{EnabledExtensionsState, ExtensionState};
        let hooks = HookTestEnv::new("UserPromptSubmit", RECORD_AND_ALLOW_SCRIPT);
        let (pipeline, api) = test_pipeline().await?;
        let pipeline = pipeline.with_hook_manager(hooks.hook_manager());
        let (mut input, mut output, serving) = start_acp(&pipeline).await?;
        let services = pipeline.services().await.clone();
        let result: Result<()> = async {
            prompt_acp(&mut input, 3, "missing-session", "missing input").await?;
            let (missing, updates) = acp_response(&mut output, 3).await?;
            assert_eq!(
                missing["error"]["code"],
                json!(agent_client_protocol::ErrorCode::ResourceNotFound),
                "{missing}"
            );
            assert!(run_updates(&updates).is_empty());
            assert!(services.runtime.control("missing-session").is_none());
            let original = pipeline.session().await?.extension_data;
            let mut data = original.clone();
            let duplicate: crate::agents::extension::ExtensionConfig =
                serde_json::from_value(json!({"type":"streamable_http",
                "name":"duplicate", "uri":"http://127.0.0.1:1/never-connect"}))?;
            EnabledExtensionsState::new(vec![duplicate.clone(), duplicate])
                .to_extension_data(&mut data)?;
            pipeline
                .session_manager
                .update(&pipeline.session_id)
                .extension_data(data)
                .apply()
                .await?;
            let producer = services
                .current_tools(&pipeline.session_id)
                .await
                .err()
                .expect("native duplicate key validation");
            prompt_acp(
                &mut input,
                4,
                &pipeline.session_id,
                "failed activation input",
            )
            .await?;
            let (failed, updates) = acp_response(&mut output, 4).await?;
            assert_eq!(
                failed["error"]["code"],
                json!(agent_client_protocol::ErrorCode::InternalError),
                "{failed}"
            );
            assert_eq!(failed["error"]["data"], producer.to_string());
            assert!(run_updates(&updates).is_empty());
            assert!(services
                .runtime
                .runs
                .agent_run_id(&pipeline.session_id)
                .is_none());
            assert!(pipeline.session().await?.conversation.unwrap().is_empty());
            assert_eq!(api.call_count(), 0);
            assert!(hooks.payloads().is_empty());
            let control = services.runtime.control(&pipeline.session_id).unwrap();
            control.request_pause(|| false)?;
            assert_eq!(
                control.snapshot(&pipeline.session_id, None).phase,
                SessionControlPhase::Paused
            );
            control.resume()?;
            pipeline
                .session_manager
                .update(&pipeline.session_id)
                .extension_data(original)
                .apply()
                .await?;
            api.on("corrected ACP input").reply("corrected ACP reply");
            prompt_acp(&mut input, 5, &pipeline.session_id, "corrected ACP input").await?;
            let (corrected, _) = acp_response(&mut output, 5).await?;
            assert_eq!(corrected["result"]["stopReason"], "end_turn", "{corrected}");
            assert_eq!(
                pipeline
                    .session()
                    .await?
                    .conversation
                    .unwrap()
                    .last()
                    .unwrap()
                    .as_concat_text(),
                "corrected ACP reply"
            );
            assert_eq!(api.call_count(), 1);
            assert_eq!(hooks.payloads().len(), 1);
            Ok(())
        }
        .await;
        let shutdown = input.shutdown().await;
        let served = tokio::time::timeout(Duration::from_secs(15), serving).await;
        result?;
        shutdown?;
        served???;
        Ok(())
    }

    async fn paused(pipeline: &pipeline::TestPipeline) -> Result<Arc<StateMachineServices>> {
        let services = pipeline.services().await.clone();
        services.touch_session(&pipeline.session_id).await;
        services.control_pause(&pipeline.session_id)?;
        Ok(services)
    }

    async fn marked_target(pipeline: &pipeline::TestPipeline, text: &str) -> Result<String> {
        pipeline
            .seed([Message::user()
                .with_text(text)
                .with_metadata(MessageMetadata::agent_only().with_compaction_summary())])
            .await?;
        Ok(pipeline
            .session()
            .await?
            .stored_message_references
            .unwrap()
            .last()
            .unwrap()
            .to_string())
    }

    struct Release(ResponseGate);
    impl Drop for Release {
        fn drop(&mut self) {
            self.0.release();
        }
    }

    #[tokio::test]
    async fn native_unsigned_thinking_summary_recalculates_without_explicit_type() -> Result<()> {
        let (pipeline, api) = test_pipeline().await?;
        pipeline
            .seed([Message::user().with_text("native summary source")])
            .await?;
        let services = paused(&pipeline).await?;
        api.on(SUMMARIZE_HISTORY)
            .reasoning("initial unsigned thinking")
            .reply("native summary");
        let compacted = services
            .compact_stored_context(pipeline.session_id.clone())
            .await?;
        let original = pipeline
            .session_manager
            .read_stored_message(&pipeline.session_id, &compacted.reference)
            .await?;
        assert!(original
            .message
            .content
            .iter()
            .any(|content| matches!(content,
                MessageContent::Thinking(thinking) if thinking.signature.is_empty()
            )));
        let sources = pipeline.session().await?;
        let generated = r#"{"current_work":"replacement summary"}"#;
        let rendered = goose_context_management::StructuredSummary::parse(generated)
            .unwrap()
            .render()?;
        api.on(SUMMARIZE_HISTORY)
            .reasoning("recalculated unsigned thinking")
            .reply(generated);
        let receipt = services
            .recalculate_stored_summary(
                pipeline.session_id.clone(),
                compacted.reference.clone(),
                compacted.input_references.clone(),
                None,
            )
            .await?;
        assert_eq!(receipt.reference, compacted.reference);
        assert_eq!(receipt.input_references, compacted.input_references);
        let replaced = pipeline
            .session_manager
            .read_stored_message(&pipeline.session_id, &receipt.reference)
            .await?;
        assert_eq!(
            (
                replaced.order,
                &replaced.message.id,
                replaced.message.created,
                replaced.message.role
            ),
            (
                original.order,
                &original.message.id,
                original.message.created,
                original.message.role
            )
        );
        assert!(
            matches!(replaced.message.content.as_slice(), [MessageContent::Text(text)] if text.text == rendered)
        );
        assert_eq!(
            replaced
                .message
                .metadata
                .operation_note("compaction", "lineage")
                .unwrap()["kind"],
            "management"
        );
        let after = pipeline.session().await?;
        assert_eq!(
            after.conversation.as_ref().unwrap().messages()[0],
            sources.conversation.as_ref().unwrap().messages()[0]
        );
        assert_eq!(
            after.stored_message_references,
            sources.stored_message_references
        );
        assert_eq!(api.call_count(), 2);
        assert_eq!(
            after.accumulated_usage.output_tokens,
            Some(
                ("initial unsigned thinking".len()
                    + "native summary".len()
                    + "recalculated unsigned thinking".len()
                    + generated.len()) as i64
            )
        );

        api.on(SUMMARIZE_HISTORY)
            .reply("summary of the selected summary");
        let self_input = services
            .recalculate_stored_summary(
                pipeline.session_id.clone(),
                receipt.reference.clone(),
                vec![receipt.reference.clone()],
                None,
            )
            .await?;
        assert_eq!(self_input.reference, receipt.reference);
        assert_eq!(self_input.input_references, [receipt.reference]);
        assert!(api.calls()[2].system_contains("replacement summary"));
        assert_eq!(pipeline.calculator_total(), 0);
        assert_eq!(
            services.control_status(&pipeline.session_id)?.phase,
            SessionControlPhase::Paused
        );
        Ok(())
    }

    #[tokio::test]
    async fn recalculation_refuses_structured_output_with_a_tool_request_after_billing(
    ) -> Result<()> {
        let (pipeline, api) = test_pipeline().await?;
        pipeline
            .seed([Message::user().with_text("recalculation source")])
            .await?;
        let reference = marked_target(&pipeline, "unchanged summary").await?;
        let before = pipeline.session().await?;
        let inputs = vec![before.stored_message_references.as_ref().unwrap()[0].to_string()];
        let services = paused(&pipeline).await?;
        let generated = r#"{"current_work":"candidate summary"}"#;
        let reasoning = "unsigned summary reasoning";
        let arguments = value(99);
        api.on(SUMMARIZE_HISTORY)
            .reasoning(reasoning)
            .reply(generated)
            .unadvertised_call(ADD, arguments.clone());

        let error = services
            .recalculate_stored_summary(
                pipeline.session_id.clone(),
                reference,
                inputs,
                Some(SummaryAlgorithm::Conversation),
            )
            .await
            .unwrap_err();
        assert!(error
            .to_string()
            .contains("one nonempty generated text block"));
        let after = pipeline.session().await?;
        assert_eq!(after.conversation, before.conversation);
        assert_eq!(
            after.stored_message_references,
            before.stored_message_references
        );
        assert_eq!(after.usage, before.usage);
        assert_eq!(
            after.accumulated_usage.output_tokens,
            Some(
                (reasoning.len() + generated.len() + ADD.len() + arguments.to_string().len())
                    as i64
            )
        );
        assert_eq!(api.call_count(), 1);
        assert_eq!(pipeline.calculator_total(), 0);
        let status = services.control_status(&pipeline.session_id)?;
        assert_eq!(status.phase, SessionControlPhase::Paused);
        assert!(status.detail.is_none());
        services.control_resume(&pipeline.session_id)?;
        Ok(())
    }

    #[tokio::test]
    async fn recalculation_refuses_initially_empty_effective_sources_without_inference(
    ) -> Result<()> {
        use rmcp::model::{Annotations, Role, TextContent};
        for case in 0..3 {
            let (pipeline, api) = test_pipeline().await?;
            let source = match case {
                1 => Message::user()
                    .with_text("turn context only")
                    .with_metadata(MessageMetadata::agent_only().with_turn_context()),
                2 => Message::user().with_content(MessageContent::Text(
                    TextContent::new("user audience only")
                        .with_annotations(Annotations::default().with_audience(vec![Role::User])),
                )),
                _ => Message::user().with_text("unselected source"),
            };
            pipeline.seed([source]).await?;
            let reference = marked_target(&pipeline, "unchanged summary").await?;
            let before = pipeline.session().await?;
            let inputs = if case == 0 {
                vec![]
            } else {
                vec![before.stored_message_references.as_ref().unwrap()[0].to_string()]
            };
            let services = paused(&pipeline).await?;
            api.on(SUMMARIZE_HISTORY).reply("must not infer");
            let error = services
                .recalculate_stored_summary(
                    pipeline.session_id.clone(),
                    reference,
                    inputs,
                    Some(SummaryAlgorithm::Conversation),
                )
                .await
                .unwrap_err();
            assert!(matches!(
                error.downcast_ref(),
                Some(ContextCompactionError::Sources(_))
            ));
            let after = pipeline.session().await?;
            assert_eq!(after.conversation, before.conversation);
            assert_eq!(
                after.stored_message_references,
                before.stored_message_references
            );
            assert_eq!(after.usage, before.usage);
            assert_eq!(after.accumulated_usage, before.accumulated_usage);
            assert_eq!(api.call_count(), 0);
            let status = services.control_status(&pipeline.session_id)?;
            assert_eq!(status.phase, SessionControlPhase::Paused);
            assert!(status.detail.is_none());
            services.control_resume(&pipeline.session_id)?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn recalculation_refuses_retry_removing_all_selected_inputs_after_billing() -> Result<()>
    {
        let (pipeline, api) = test_pipeline().await?;
        pipeline
            .seed(
                [("first", "first-result"), ("second", "second-result")].map(|(id, text)| {
                    Message::user()
                        .with_tool_response(
                            id,
                            Ok(CallToolResult::success(vec![ContentBlock::text(text)])),
                        )
                        .with_metadata(MessageMetadata::user_only())
                }),
            )
            .await?;
        let reference = marked_target(&pipeline, "unchanged summary").await?;
        let before = pipeline.session().await?;
        let inputs = before.stored_message_references.as_ref().unwrap()[..2]
            .iter()
            .map(i64::to_string)
            .collect();
        let services = paused(&pipeline).await?;
        api.on(SUMMARIZE_HISTORY).reply("uninstallable summary");
        api.on(SUMMARIZE_HISTORY)
            .context_limit_error("reduce selected tool results")
            .times(4);

        let error = services
            .recalculate_stored_summary(
                pipeline.session_id.clone(),
                reference,
                inputs,
                Some(SummaryAlgorithm::Conversation),
            )
            .await
            .unwrap_err();
        assert!(matches!(
            error.downcast_ref(),
            Some(ContextCompactionError::Sources(_))
        ));
        let calls = api.calls();
        assert_eq!(calls.len(), 5);
        assert!(calls[0].system_contains("first-result"));
        assert!(calls[0].system_contains("second-result"));
        let completed = calls.last().unwrap();
        assert!(!completed.system_contains("first-result"));
        assert!(!completed.system_contains("second-result"));
        let after = pipeline.session().await?;
        assert_eq!(after.conversation, before.conversation);
        assert_eq!(
            after.stored_message_references,
            before.stored_message_references
        );
        assert_eq!(after.usage, before.usage);
        assert_eq!(
            after.accumulated_usage.input_tokens,
            Some(completed.input_tokens())
        );
        assert_eq!(
            after.accumulated_usage.output_tokens,
            Some("uninstallable summary".len() as i64)
        );
        assert_eq!(pipeline.calculator_total(), 0);
        let status = services.control_status(&pipeline.session_id)?;
        assert_eq!(status.phase, SessionControlPhase::Paused);
        assert!(status.detail.is_none());
        services.control_resume(&pipeline.session_id)?;
        Ok(())
    }

    #[tokio::test]
    async fn recalculation_uses_ordered_archived_sources_and_successful_retry_inputs() -> Result<()>
    {
        let (pipeline, api) = test_pipeline().await?;
        let archived = MessageMetadata::user_only();
        let response = |id, text| {
            Message::user()
                .with_tool_response(
                    id,
                    Ok(CallToolResult::success(vec![ContentBlock::text(text)])),
                )
                .with_metadata(archived.clone())
        };
        pipeline
            .seed([
                Message::user()
                    .with_text("source start")
                    .with_metadata(archived.clone()),
                response("first", "first-result"),
                Message::user()
                    .with_text("excluded turn context")
                    .with_metadata(archived.clone().with_turn_context()),
                response("second", "second-result"),
                Message::assistant()
                    .with_text("source end")
                    .with_metadata(archived),
            ])
            .await?;
        let reference = marked_target(&pipeline, "original summary").await?;
        let before = pipeline.session().await?;
        let refs = before
            .stored_message_references
            .as_ref()
            .unwrap()
            .iter()
            .map(i64::to_string)
            .collect::<Vec<_>>();
        let target = pipeline
            .session_manager
            .read_stored_message(&pipeline.session_id, &reference)
            .await?;
        let services = paused(&pipeline).await?;
        api.on(SUMMARIZE_HISTORY).reply("recalculated summary");
        api.on_system("first-result")
            .context_limit_error("retry source reduction")
            .times(1);
        let receipt = services
            .recalculate_stored_summary(
                pipeline.session_id.clone(),
                reference.clone(),
                vec![
                    refs[4].clone(),
                    refs[1].clone(),
                    refs[2].clone(),
                    refs[3].clone(),
                    refs[0].clone(),
                ],
                Some(SummaryAlgorithm::Conversation),
            )
            .await?;
        assert_eq!(receipt.reference, reference);
        assert_eq!(
            receipt.input_references,
            [refs[4].clone(), refs[3].clone(), refs[0].clone()]
        );
        let calls = api.calls();
        assert_eq!(calls.len(), 2);
        assert!(calls[0].system_contains("first-result"));
        assert!(!calls[1].system_contains("first-result"));
        assert!(calls[1].system_contains("second-result"));
        assert!(!calls[1].system_contains("excluded turn context"));
        let system = calls[1]
            .messages()
            .iter()
            .find(|message| message["role"] == "system" || message["role"] == "developer")
            .unwrap()
            .to_string();
        assert!(system.find("source end").unwrap() < system.find("second-result").unwrap());
        assert!(system.find("second-result").unwrap() < system.find("source start").unwrap());
        let after = pipeline.session().await?;
        assert_eq!(
            after.stored_message_references,
            before.stored_message_references
        );
        assert_eq!(
            &after.conversation.as_ref().unwrap().messages()[..5],
            &before.conversation.as_ref().unwrap().messages()[..5]
        );
        let stored = pipeline
            .session_manager
            .read_stored_message(&pipeline.session_id, &reference)
            .await?;
        assert_eq!(
            (stored.order, stored.message.id, stored.message.created),
            (target.order, target.message.id, target.message.created)
        );
        assert_eq!(
            stored
                .message
                .metadata
                .operation_note("compaction", "lineage")
                .unwrap()["inputs"],
            serde_json::json!(receipt.input_references)
        );
        assert_eq!(
            after.usage.total_tokens,
            Some(
                crate::context_mgmt::count_context_tokens(
                    after.conversation.as_ref().unwrap().messages()
                )
                .await?
            )
        );
        assert_eq!(
            after.accumulated_usage.output_tokens,
            Some("recalculated summary".len() as i64)
        );
        assert_eq!(
            services.control_status(&pipeline.session_id)?.phase,
            SessionControlPhase::Paused
        );
        services.control_resume(&pipeline.session_id)?;
        api.on("continue recalculated task")
            .reply("continued recalculated task");
        services
            .reply(
                Message::user().with_text("continue recalculated task"),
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
            .input_contains("recalculated summary"));
        assert_eq!(pipeline.calculator_total(), 0);
        Ok(())
    }

    #[tokio::test]
    async fn recalculation_pairs_keep_complete_siblings_with_empty_projected_results() -> Result<()>
    {
        use rmcp::model::{Annotations, Role, TextContent};
        for complete in [true, false] {
            let (pipeline, api) = test_pipeline().await?;
            let requests = Message::assistant()
                .with_tool_request("a", Ok(CallToolRequestParams::new(ADD)))
                .with_tool_request("b", Ok(CallToolRequestParams::new(ADD)))
                .with_metadata(MessageMetadata::user_only());
            let result = || {
                Ok(CallToolResult::success(vec![ContentBlock::Text(
                    TextContent::new("hidden-only-result")
                        .with_annotations(Annotations::default().with_audience(vec![Role::User])),
                )]))
            };
            let mut responses = Message::user().with_tool_response("a", result());
            if complete {
                responses = responses.with_tool_response("b", result());
            }
            pipeline
                .seed([
                    requests,
                    responses.with_metadata(MessageMetadata::user_only()),
                ])
                .await?;
            let reference = marked_target(&pipeline, "original pair summary").await?;
            let before = pipeline.session().await?;
            let inputs = before.stored_message_references.as_ref().unwrap()[..2]
                .iter()
                .map(i64::to_string)
                .collect::<Vec<_>>();
            let services = paused(&pipeline).await?;
            api.on_system(SUMMARIZE_TOOL_PAIR)
                .reasoning("unsigned pair thinking")
                .reply("recalculated pair");
            let result = services
                .recalculate_stored_summary(
                    pipeline.session_id.clone(),
                    reference.clone(),
                    inputs.clone(),
                    Some(SummaryAlgorithm::ToolPair),
                )
                .await;
            if complete {
                assert_eq!(result?.input_references, inputs);
                assert_eq!(api.call_count(), 1);
                assert!(api.calls()[0].input_contains("tool_response: [non-text content]"));
                assert!(!api.calls()[0].input_contains("hidden-only-result"));
                let stored = pipeline
                    .session_manager
                    .read_stored_message(&pipeline.session_id, &reference)
                    .await?;
                assert_eq!(stored.message.as_concat_text(), "recalculated pair");
                assert!(matches!(
                    stored.message.content.as_slice(),
                    [MessageContent::Text(_)]
                ));
                assert_eq!(
                    pipeline.session().await?.accumulated_usage.output_tokens,
                    Some(("unsigned pair thinking".len() + "recalculated pair".len()) as i64)
                );
                assert_eq!(
                    stored
                        .message
                        .metadata
                        .operation_note("compaction", "lineage")
                        .unwrap()["kind"],
                    "toolPair"
                );
                assert_eq!(
                    &pipeline.session().await?.conversation.unwrap().messages()[..2],
                    &before.conversation.unwrap().messages()[..2]
                );
            } else {
                assert!(matches!(
                    result.unwrap_err().downcast_ref(),
                    Some(ContextCompactionError::Sources(_))
                ));
                assert_eq!(api.call_count(), 0);
            }
            assert_eq!(pipeline.calculator_total(), 0);
            services.control_resume(&pipeline.session_id)?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn recalculation_bills_completed_invalid_output_and_rolled_back_publication() -> Result<()>
    {
        for (invalid_output, algorithm) in [
            (true, SummaryAlgorithm::Conversation),
            (false, SummaryAlgorithm::Conversation),
            (true, SummaryAlgorithm::ToolPair),
        ] {
            let (pipeline, api) = test_pipeline().await?;
            let (sources, prompt) = match algorithm {
                SummaryAlgorithm::Conversation => (
                    vec![Message::user().with_text("recalculation source")],
                    SUMMARIZE_HISTORY,
                ),
                SummaryAlgorithm::ToolPair => (
                    vec![
                        Message::assistant()
                            .with_tool_request("pair", Ok(CallToolRequestParams::new(ADD))),
                        Message::user().with_tool_response(
                            "pair",
                            Ok(CallToolResult::success(vec![ContentBlock::text("result")])),
                        ),
                    ],
                    SUMMARIZE_TOOL_PAIR,
                ),
            };
            let source_count = sources.len();
            for source in sources {
                pipeline.seed([source]).await?;
            }
            let reference = marked_target(&pipeline, "unchanged summary").await?;
            let before = pipeline.session().await?;
            let inputs = before.stored_message_references.as_ref().unwrap()[..source_count]
                .iter()
                .map(i64::to_string)
                .collect();
            let services = paused(&pipeline).await?;
            let response = match algorithm {
                SummaryAlgorithm::Conversation => api.on(prompt),
                SummaryAlgorithm::ToolPair => api.on_system(prompt),
            };
            if invalid_output {
                response.unadvertised_call("unsupported-summary-tool", serde_json::json!({}));
            } else {
                let pool = pipeline.session_manager.storage().pool().await?;
                sqlx::query("CREATE TRIGGER refuse_recalculation BEFORE UPDATE OF content_json ON messages BEGIN SELECT RAISE(ABORT, 'recalculation publication refused'); END").execute(pool).await?;
                response.reply("candidate summary");
            }
            let error = services
                .recalculate_stored_summary(
                    pipeline.session_id.clone(),
                    reference,
                    inputs,
                    Some(algorithm),
                )
                .await
                .unwrap_err();
            if invalid_output {
                assert!(error
                    .to_string()
                    .contains("one nonempty generated text block"));
            } else {
                assert!(matches!(
                    error.downcast_ref(),
                    Some(CompactionFailure::NotCommitted(_))
                ));
            }
            let after = pipeline.session().await?;
            assert_eq!(after.conversation, before.conversation);
            assert_eq!(
                after.stored_message_references,
                before.stored_message_references
            );
            assert_eq!(after.usage, before.usage);
            assert_eq!(
                after.accumulated_usage.output_tokens,
                Some(
                    (if invalid_output {
                        "unsupported-summary-tool".len() + "{}".len()
                    } else {
                        "candidate summary".len()
                    }) as i64
                )
            );
            assert_eq!(api.call_count(), 1);
            let status = services.control_status(&pipeline.session_id)?;
            assert_eq!(status.phase, SessionControlPhase::Paused);
            assert!(status.detail.is_none());
            services.control_resume(&pipeline.session_id)?;
            assert_eq!(pipeline.calculator_total(), 0);
        }
        Ok(())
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
        let reference = marked_target(&pipeline, "provider-owned summary").await?;
        let error = services
            .recalculate_stored_summary(
                pipeline.session_id.clone(),
                reference,
                vec![],
                Some(SummaryAlgorithm::Conversation),
            )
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
        observer_loss(false).await?;
        observer_loss(true).await
    }

    async fn observer_loss(recalculating: bool) -> Result<()> {
        let (pipeline, api) = test_pipeline().await?;
        pipeline
            .seed([Message::user().with_text("observer task")])
            .await?;
        let target = if recalculating {
            Some(marked_target(&pipeline, "original summary").await?)
        } else {
            None
        };
        let inputs =
            vec![pipeline.session().await?.stored_message_references.unwrap()[0].to_string()];
        let services = paused(&pipeline).await?;
        let gate = api.on(SUMMARIZE_HISTORY).hold_reply("observer summary");
        let _release = Release(gate.clone());
        let observer = tokio::spawn({
            let services = services.clone();
            let id = pipeline.session_id.clone();
            async move {
                if let Some(reference) = target {
                    services
                        .recalculate_stored_summary(
                            id,
                            reference,
                            inputs,
                            Some(SummaryAlgorithm::Conversation),
                        )
                        .await
                } else {
                    services.compact_stored_context(id).await
                }
            }
        });
        tokio::time::timeout(Duration::from_secs(15), gate.entered()).await?;
        assert_eq!(
            services.control_status(&pipeline.session_id)?.phase,
            SessionControlPhase::Pausing
        );
        assert_eq!(
            services
                .control_status(&pipeline.session_id)?
                .detail
                .as_deref(),
            Some(if recalculating {
                "summary recalculation in progress"
            } else {
                "context compaction in progress"
            })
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
        cancellation_settlement(false).await?;
        cancellation_settlement(true).await
    }

    async fn cancellation_settlement(recalculating: bool) -> Result<()> {
        let (pipeline, api) = test_pipeline().await?;
        let target = if recalculating {
            Some(marked_target(&pipeline, "original summary").await?)
        } else {
            None
        };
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
        let inputs = pipeline
            .session()
            .await?
            .stored_message_references
            .unwrap()
            .into_iter()
            .map(|id| id.to_string())
            .filter(|reference| Some(reference) != target.as_ref())
            .collect();
        let compact = tokio::spawn({
            let services = services.clone();
            let id = pipeline.session_id.clone();
            async move {
                if let Some(reference) = target {
                    services
                        .recalculate_stored_summary(
                            id,
                            reference,
                            inputs,
                            Some(SummaryAlgorithm::Conversation),
                        )
                        .await
                } else {
                    services.compact_stored_context(id).await
                }
            }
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
        unknown_publication(false).await?;
        unknown_publication(true).await
    }

    async fn unknown_publication(recalculating: bool) -> Result<()> {
        let (pipeline, api) = test_pipeline().await?;
        pipeline
            .seed([Message::user().with_text("commit failure task")])
            .await?;
        let target = if recalculating {
            Some(marked_target(&pipeline, "unchanged summary").await?)
        } else {
            None
        };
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

        let result = if let Some(reference) = target {
            services
                .recalculate_stored_summary(
                    pipeline.session_id.clone(),
                    reference,
                    vec![before.stored_message_references.as_ref().unwrap()[0].to_string()],
                    Some(SummaryAlgorithm::Conversation),
                )
                .await
        } else {
            services
                .compact_stored_context(pipeline.session_id.clone())
                .await
        };
        let error = result.unwrap_err();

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
        assert_eq!(
            services
                .control_status(&pipeline.session_id)?
                .detail
                .as_deref(),
            Some(if recalculating {
                "summary recalculation settlement incomplete"
            } else {
                "context compaction settlement incomplete"
            })
        );
        assert!(services.control_resume(&pipeline.session_id).is_err());
        assert_eq!(api.call_count(), 1);
        Ok(())
    }
}
