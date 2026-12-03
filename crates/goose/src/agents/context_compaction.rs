use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use anyhow::{anyhow, Result};
use goose_agent::subagent::pending_subagent_session_ids;
use goose_agent::tool_call_state::has_open_tool_calls;
use goose_providers::conversation::token_usage::Usage;
use tokio::sync::oneshot;

use super::session_control::PausedMutationKind;
use super::state_machine::messages_since_kickoff;
use super::subagent_handler::ForegroundSubagentRunner;
use super::StateMachineServices;
use crate::context_mgmt::compact_messages;
use crate::conversation::message::{Message, MessageUsage};
use crate::providers::canonical_cost::enrich_usage_cost;
use crate::session::{
    CompactionFailure, CompactionKind, CompactionWrite, StoredContextCompactionOutcome,
};

mod recalculation;
pub(crate) use recalculation::RecalculationError;
pub use recalculation::SummaryAlgorithm;
use recalculation::SummaryTarget;

enum CompactionOperation {
    Compact,
    Recalculate {
        reference: String,
        inputs: Vec<String>,
        algorithm: Option<SummaryAlgorithm>,
    },
}

impl CompactionOperation {
    fn kind(&self) -> PausedMutationKind {
        match self {
            Self::Compact => PausedMutationKind::Compact,
            Self::Recalculate { .. } => PausedMutationKind::Recalculate,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ContextCompactionError {
    #[error(transparent)]
    Control(anyhow::Error),
    #[error("context compaction requires all internal tool requests to be answered")]
    PendingTools,
    #[error("context compaction requires foreground delegates to finish")]
    PendingDelegates,
    #[error("the selected provider manages its own effective context")]
    ProviderContext,
    #[error("invalid summary sources: {0}")]
    Sources(String),
}

impl StateMachineServices {
    /// Unstable native operation. Requires live ownership and an acknowledged pause.
    pub async fn compact_stored_context(
        self: &Arc<Self>,
        session_id: String,
    ) -> Result<StoredContextCompactionOutcome> {
        self.start_compaction(session_id, CompactionOperation::Compact)
            .await
    }

    /// Unstable native operation. Replaces only a selected stored summary while paused.
    pub async fn recalculate_stored_summary(
        self: &Arc<Self>,
        session_id: String,
        reference: String,
        input_references: Vec<String>,
        summary_type: Option<SummaryAlgorithm>,
    ) -> Result<StoredContextCompactionOutcome> {
        self.start_compaction(
            session_id,
            CompactionOperation::Recalculate {
                reference,
                inputs: input_references,
                algorithm: summary_type,
            },
        )
        .await
    }

    async fn start_compaction(
        self: &Arc<Self>,
        session_id: String,
        operation: CompactionOperation,
    ) -> Result<StoredContextCompactionOutcome> {
        let (sender, receiver) = oneshot::channel();
        let services = self.clone();
        tokio::spawn(async move {
            services
                .context_compaction_task(session_id, operation, sender)
                .await
        });
        receiver
            .await
            .map_err(|_| anyhow!("context compaction task ended before reporting settlement"))?
    }

    async fn context_compaction_task(
        self: Arc<Self>,
        session_id: String,
        operation: CompactionOperation,
        mut sender: oneshot::Sender<Result<StoredContextCompactionOutcome>>,
    ) {
        let _lifetime = tokio::select! {
            _ = sender.closed() => return,
            guard = self.runtime.lock_lifetime(&session_id) => guard,
        };
        if let Err(error) = self.runtime.with_owned_control(&session_id, |_| Ok(())) {
            let _ = sender.send(Err(ContextCompactionError::Control(error).into()));
            return;
        }
        let confirmations = self.runtime.confirmations.session(&session_id);
        let _submission = tokio::select! {
            _ = sender.closed() => return,
            guard = confirmations.confirmation_submission_lock.lock() => guard,
        };
        let kind = operation.kind();
        let reservation = self.runtime.with_owned_control(&session_id, |control| {
            control.try_mutation(kind, || !sender.is_closed())
        });
        let reservation = match reservation {
            Ok(Some(guard)) => guard,
            Ok(None) => return,
            Err(error) => {
                let _ = sender.send(Err(ContextCompactionError::Control(error).into()));
                return;
            }
        };
        let result = match operation {
            CompactionOperation::Compact => self.prepare_and_compact(&session_id).await,
            CompactionOperation::Recalculate {
                reference,
                inputs,
                algorithm,
            } => {
                self.prepare_and_recalculate(&session_id, &reference, &inputs, algorithm)
                    .await
            }
        };
        if matches!(
            result.as_ref().err().and_then(|e| e.downcast_ref()),
            Some(CompactionFailure::Unsettled { .. })
        ) {
            reservation.fail(&format!("{} settlement incomplete", kind.description()));
        } else {
            reservation.complete();
        }
        let _ = sender.send(result);
    }

    async fn prepare_and_compact(
        self: &Arc<Self>,
        session_id: &str,
    ) -> Result<StoredContextCompactionOutcome> {
        let session = self.session_manager.get_session(session_id, true).await?;
        let conversation = session
            .conversation
            .as_ref()
            .ok_or_else(|| anyhow!("session conversation not loaded"))?;
        let original_references = session.stored_message_references(conversation)?.to_vec();
        let scope = messages_since_kickoff(conversation).unwrap_or(conversation.messages());
        if has_open_tool_calls(scope) {
            return Err(ContextCompactionError::PendingTools.into());
        }
        let runner = ForegroundSubagentRunner::new(self.clone());
        if !pending_subagent_session_ids(&runner, &session, conversation).is_empty() {
            return Err(ContextCompactionError::PendingDelegates.into());
        }
        let provider = self.provider(session_id).await?;
        let model = self.effective_model_config_for_session(session_id).await?;
        if provider.manages_own_context() {
            return Err(ContextCompactionError::ProviderContext.into());
        }
        let result =
            compact_messages(provider.as_ref(), &model, session_id, conversation, false).await?;
        let mut write = CompactionWrite {
            input_references: result
                .input_indices
                .iter()
                .map(|&i| original_references[i])
                .collect(),
            original_references,
            conversation: result.conversation,
            summary_index: result.summary_index,
            kind: CompactionKind::Management,
        };
        write.ensure_output_message_ids();
        let mut usage = result.usage;
        enrich_usage_cost(session.provider_name.as_deref(), &mut usage);
        self.session_manager
            .record_usage_metrics(
                session_id,
                session.schedule_id,
                session.usage,
                &usage.model,
                &MessageUsage::from_provider_usage(&usage, true),
            )
            .await?;
        Ok(self
            .session_manager
            .save_managed_compaction(
                session_id,
                &mut write,
                Usage::new(
                    Some(result.retained_context_tokens),
                    None,
                    Some(result.retained_context_tokens),
                ),
            )
            .await?)
    }

    async fn prepare_and_recalculate(
        self: &Arc<Self>,
        session_id: &str,
        reference: &str,
        input_references: &[String],
        algorithm: Option<SummaryAlgorithm>,
    ) -> Result<StoredContextCompactionOutcome> {
        use crate::context_mgmt::{
            count_context_tokens, summarize_projected_tool_pair, ConversationSummaryInputs,
        };
        use crate::session::recalculation::RecalculationWrite;

        let read = self
            .session_manager
            .read_recalculation_context(session_id, reference, input_references)
            .await?;
        let target_id: i64 = read.target.reference.parse()?;
        let target = SummaryTarget::prepare(
            &read.target.message,
            &read.raw_target_metadata,
            target_id,
            algorithm,
        )?;
        let provider = self.provider(session_id).await?;
        let model = self.effective_model_config_for_session(session_id).await?;
        if provider.manages_own_context() {
            return Err(ContextCompactionError::ProviderContext.into());
        }
        let sources = read
            .inputs
            .iter()
            .map(|stored| stored.message.clone())
            .collect::<Vec<_>>();
        // Native structured rendering can discard blocks; retain eligibility without
        // refusing a completed call before its billable usage has been recorded.
        let raw_output_valid = AtomicBool::new(true);
        let observe_output = |message: &Message| {
            raw_output_valid.store(
                SummaryTarget::generated_text(message).is_some(),
                Ordering::Relaxed,
            );
        };
        let (summary, mut usage, indices) = match target.algorithm {
            SummaryAlgorithm::Conversation => {
                let inputs = ConversationSummaryInputs::new(&sources, true);
                if inputs.is_empty() {
                    return Err(ContextCompactionError::Sources(
                        "conversation recalculation requires at least one projected source message"
                            .into(),
                    )
                    .into());
                }
                inputs
                    .summarize(provider.as_ref(), &model, session_id, Some(&observe_output))
                    .await?
            }
            SummaryAlgorithm::ToolPair => {
                let projected = project_recalculation_pair(&sources)?;
                let (summary, usage) = summarize_projected_tool_pair(
                    provider.as_ref(),
                    &model,
                    session_id,
                    &projected,
                )
                .await?;
                (summary, usage, vec![0, 1])
            }
        };
        enrich_usage_cost(read.session.provider_name.as_deref(), &mut usage);
        self.session_manager
            .record_usage_metrics(
                session_id,
                read.session.schedule_id,
                read.session.usage,
                &usage.model,
                &MessageUsage::from_provider_usage(&usage, true),
            )
            .await?;
        if !raw_output_valid.load(Ordering::Relaxed) {
            return Err(RecalculationError::GeneratedOutput.into());
        }
        if target.algorithm == SummaryAlgorithm::Conversation && indices.is_empty() {
            return Err(ContextCompactionError::Sources(
                "retry filtering removed all selected conversation sources; choose different sources"
                    .into(),
            )
            .into());
        }
        let content = target.rebuild(&summary)?;
        let inputs = indices
            .into_iter()
            .map(|index| read.inputs[index].reference.parse::<i64>())
            .collect::<Result<Vec<_>, _>>()?;
        let metadata = target.lineage_metadata(read.raw_target_metadata, target_id, &inputs)?;
        let candidate = read
            .visible_context
            .into_iter()
            .map(|(id, mut message)| {
                if id == target_id {
                    message.content = content.clone();
                }
                message
            })
            .collect::<Vec<_>>();
        let retained = count_context_tokens(&candidate).await?;
        Ok(self
            .session_manager
            .save_recalculated_summary(
                session_id,
                &RecalculationWrite {
                    reference: target_id,
                    content,
                    metadata,
                    input_references: inputs,
                },
                Usage::new(Some(retained), None, Some(retained)),
            )
            .await?)
    }
}

fn project_recalculation_pair(
    messages: &[crate::conversation::message::Message],
) -> Result<Vec<crate::conversation::message::Message>> {
    use crate::conversation::message::MessageContent;
    use std::collections::HashSet;
    let projected = messages
        .iter()
        .filter(|message| !message.is_turn_context())
        .map(|message| message.agent_visible_content())
        .filter(|message| !message.content.is_empty())
        .collect::<Vec<_>>();
    let mut requests = HashSet::new();
    let mut responses = HashSet::new();
    for content in projected.iter().flat_map(|message| &message.content) {
        match content {
            MessageContent::ToolRequest(request) => {
                requests.insert(request.id.as_str());
            }
            MessageContent::ToolResponse(response) => {
                responses.insert(response.id.as_str());
            }
            _ => {}
        }
    }
    if messages.len() != 2 || projected.len() != 2 || requests.is_empty() || requests != responses {
        return Err(ContextCompactionError::Sources("tool-pair recalculation requires two whole messages with matching nonempty projected request/response IDs".into()).into());
    }
    Ok(projected)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agents::{GoosePlatform, StateMachineServicesConfig};
    use crate::config::{permission::PermissionManager, GooseMode};
    use crate::conversation::message::Message;
    use crate::session::{SessionManager, SessionType};
    use rmcp::model::{CallToolResult, ContentBlock, MetaObject};

    async fn fixture() -> (tempfile::TempDir, Arc<StateMachineServices>, String) {
        let root = tempfile::tempdir().unwrap();
        let manager = Arc::new(SessionManager::new(root.path().to_owned()));
        let session = manager
            .create_session(
                root.path().to_owned(),
                "compact ownership".into(),
                SessionType::User,
                GooseMode::Auto,
            )
            .await
            .unwrap();
        let services = StateMachineServices::with_config(StateMachineServicesConfig::new(
            manager,
            PermissionManager::instance(),
            None,
            true,
            GoosePlatform::GooseCli,
        ));
        services.touch_session(&session.id).await;
        services.control_pause(&session.id).unwrap();
        (root, services, session.id)
    }

    #[tokio::test]
    async fn admission_loss_and_preparation_failure_leave_pause_healthy() {
        let (_root, services, id) = fixture().await;
        let lifetime = services.runtime.lock_lifetime(&id).await;
        let (sender, receiver) = oneshot::channel();
        let task = services.clone().context_compaction_task(
            id.clone(),
            CompactionOperation::Compact,
            sender,
        );
        tokio::pin!(task);
        assert!(futures::poll!(task.as_mut()).is_pending());
        drop(receiver);
        task.await;
        drop(lifetime);
        // Empty context is eligible, but this fixture deliberately has no selected provider.
        assert!(services.compact_stored_context(id.clone()).await.is_err());
        assert!(services.control_status(&id).unwrap().detail.is_none());
        services.control_resume(&id).unwrap();
        assert!(services
            .compact_stored_context(id.clone())
            .await
            .unwrap_err()
            .downcast_ref::<ContextCompactionError>()
            .is_some());
        assert!(services.control_status(&id).unwrap().detail.is_none());
        assert!(services
            .compact_stored_context("unowned".into())
            .await
            .is_err());
        assert!(services.control_status("unowned").is_err());
    }

    #[tokio::test]
    async fn pending_native_delegate_refuses_without_provider_or_child_activation() {
        let (_root, services, id) = fixture().await;
        let result = CallToolResult::success(vec![ContentBlock::text("created")]).with_meta(Some(
            MetaObject(
                serde_json::json!({
                    "foreground_subagent": true, "subagent_session_id": "not-loaded"
                })
                .as_object()
                .unwrap()
                .clone(),
            ),
        ));
        services
            .session_manager
            .add_message(
                &id,
                &Message::user().with_tool_response("delegate", Ok(result)),
            )
            .await
            .unwrap();
        let error = services
            .compact_stored_context(id.clone())
            .await
            .unwrap_err();
        assert!(matches!(
            error.downcast_ref(),
            Some(ContextCompactionError::PendingDelegates)
        ));
        assert!(services.control_status("not-loaded").is_err());
        assert!(services.control_status(&id).unwrap().detail.is_none());
        services.control_resume(&id).unwrap();
    }

    #[tokio::test]
    async fn dropped_reserved_owner_latches_incomplete_without_losing_prior_reason() {
        let (_root, services, id) = fixture().await;
        let pool = services.session_manager.storage().pool().await.unwrap();
        let mut held = Vec::new();
        for _ in 0..pool.options().get_max_connections() {
            held.push(pool.acquire().await.unwrap());
        }
        let (sender, _receiver) = oneshot::channel();
        let task = tokio::spawn(services.clone().context_compaction_task(
            id.clone(),
            CompactionOperation::Compact,
            sender,
        ));
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while services.control_status(&id).unwrap().detail.as_deref()
                != Some("context compaction in progress")
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(services.control_resume(&id).is_err());
        services
            .runtime
            .control(&id)
            .unwrap()
            .mark_incomplete("earlier independent failure");
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        drop(held);
        assert_eq!(
            services.control_status(&id).unwrap().detail.as_deref(),
            Some("earlier independent failure")
        );
        assert!(services.control_resume(&id).is_err());
    }
}
