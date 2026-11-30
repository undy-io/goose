//! Replaces one batch of old tool request and response pairs with compact summaries.

use std::sync::Arc;

use anyhow::Result;
use async_trait::async_trait;
use tracing_futures::Instrument;

use crate::agents::state_machine::ops_llm::chat_span;
use crate::agents::state_machine::{
    applied, messages_since_kickoff, not_applicable, Emitter, GooseEffect, Operation,
    OperationResult,
};
use crate::context_mgmt::{summarize_tool_pair, tool_ids_to_summarize, tool_pair_indices};
use crate::conversation::message::MessageContent;
use crate::conversation::Conversation;
use crate::providers::base::Provider;
use crate::session::{CompactionKind, CompactionWrite, Session};
use goose_providers::model::ModelConfig;

pub struct ToolPairCompactionOperation {
    provider: Arc<dyn Provider>,
    model_config: ModelConfig,
    cutoff: usize,
    enabled: bool,
    output: std::sync::Mutex<Vec<GooseEffect>>,
}

impl ToolPairCompactionOperation {
    pub fn new(
        provider: Arc<dyn Provider>,
        model_config: ModelConfig,
        cutoff: usize,
        enabled: bool,
    ) -> Self {
        Self {
            provider,
            model_config,
            cutoff,
            enabled,
            output: std::sync::Mutex::default(),
        }
    }

    fn take_output(&self) -> Vec<GooseEffect> {
        std::mem::take(&mut *self.output.lock().unwrap())
    }
}

#[async_trait]
impl Operation<Session, GooseEffect> for ToolPairCompactionOperation {
    fn name(&self) -> &'static str {
        "tool_pair_compaction"
    }

    async fn finalize_cancellation(
        &self,
        _session: &Session,
        _conversation: &Conversation,
        _emit: &Emitter,
    ) -> Vec<GooseEffect> {
        self.take_output()
    }

    async fn run(
        &self,
        session: &Session,
        conversation: &Conversation,
        _emit: &Emitter,
    ) -> Result<OperationResult<GooseEffect>> {
        if !self.enabled {
            return not_applicable();
        }

        let protected = messages_since_kickoff(conversation)?
            .iter()
            .flat_map(|message| &message.content)
            .filter(|content| matches!(content, MessageContent::ToolRequest(_)))
            .count();
        let tool_ids = tool_ids_to_summarize(conversation, self.cutoff, protected);
        if tool_ids.is_empty() {
            return not_applicable();
        }
        let references = session.stored_message_references(conversation)?;
        let mut hidden_messages: std::collections::HashSet<i64> = Default::default();
        for tool_id in tool_ids {
            let positions = tool_pair_indices(conversation, &tool_id);
            let pair: Vec<_> = positions
                .iter()
                .map(|&index| conversation.messages()[index].clone())
                .collect();
            if pair.len() != 2 {
                tracing::warn!(
                    "Expected a tool request/response pair for '{tool_id}', found {} messages",
                    pair.len()
                );
                continue;
            }

            // A message can carry several tool calls (parallel requests, and
            // the execution op batches a turn's responses into one message).
            // Hiding is per message, so the pair is summarized as a group: the
            // summary formats both messages wholesale, covering every sibling
            // call — which then must not be summarized (or hidden) again.
            if positions
                .iter()
                .any(|&index| hidden_messages.contains(&references[index]))
            {
                continue;
            }
            let request_ids: std::collections::HashSet<&str> = pair
                .iter()
                .flat_map(|message| message.get_tool_request_ids())
                .collect();
            let response_ids: std::collections::HashSet<&str> = pair
                .iter()
                .flat_map(|message| message.get_tool_response_ids())
                .collect();
            if request_ids != response_ids {
                tracing::warn!(
                    "Tool pair for '{tool_id}' has siblings answered elsewhere; skipping"
                );
                continue;
            }

            let span = chat_span(
                self.provider.as_ref(),
                &self.model_config,
                &session.id,
                "tool_pair_compaction",
            );
            let (summary, input_indices) = match summarize_tool_pair(
                self.provider.as_ref(),
                &self.model_config,
                &session.id,
                &pair,
                &tool_id,
            )
            .instrument(span.clone())
            .await
            {
                Ok(summary) => summary,
                Err(e) => {
                    span.record("error.type", "tool_pair_compaction_error");
                    tracing::warn!("Failed to summarize tool pair: {e}");
                    continue;
                }
            };

            // Keep completed groups self-contained before another await. Native
            // cancellation finalization persists this buffer without reselecting.
            let original_references: Vec<_> =
                positions.iter().map(|&index| references[index]).collect();
            let input_references = input_indices
                .iter()
                .map(|&index| original_references[index])
                .collect();
            hidden_messages.extend(&original_references);
            let mut messages = pair;
            for message in &mut messages {
                message.metadata.agent_visible = false;
            }
            let summary_index = messages.len();
            messages.push(summary);
            self.output
                .lock()
                .unwrap()
                .push(GooseEffect::CompactToolPair(CompactionWrite {
                    conversation: Conversation::new_unvalidated(messages),
                    original_references,
                    input_references,
                    summary_index,
                    kind: CompactionKind::ToolPair,
                }));
        }

        let effects = self.take_output();
        if effects.is_empty() {
            not_applicable()
        } else {
            applied(effects)
        }
    }
}
