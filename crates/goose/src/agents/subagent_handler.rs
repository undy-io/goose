use super::session_control::AdmittedWork;
use crate::{
    agents::{
        final_output_tool::FinalOutputTool, state_machine::messages_since_kickoff, AgentEvent,
        SessionConfig, StateMachineServices,
    },
    conversation::message::{ActionRequiredData, Message, MessageContent},
    prompt_template::render_template,
    session::extension_data::{EnabledExtensionsState, ExtensionState},
    session::{Session, SessionManager, SessionType},
};
use anyhow::{anyhow, Result};
use futures::stream::BoxStream;
use futures::StreamExt;
use goose_agent::subagent::{SubagentOutcome, SubagentUpdate};
#[expect(deprecated)]
use rmcp::model::{
    LoggingLevel, LoggingMessageNotificationParam, Notification, ServerNotification,
};
use serde::Serialize;
use std::future::Future;
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tokio_util::task::AbortOnDropHandle;
use tracing::Instrument;

#[derive(Serialize)]
pub struct SubagentPromptContext {
    pub max_turns: usize,
    pub tool_count: usize,
    pub available_tools: String,
}

pub(crate) async fn prepare_subagent(
    services: &StateMachineServices,
    session: &Session,
) -> Result<SessionConfig> {
    let session_id = &session.id;
    if session.session_type != SessionType::SubAgent {
        return Err(anyhow!("Session {session_id} is not a subagent"));
    }
    let recipe = session
        .recipe
        .as_ref()
        .ok_or_else(|| anyhow!("Subagent {session_id} has no saved recipe"))?;
    let max_turns = recipe
        .settings
        .as_ref()
        .and_then(|settings| settings.max_turns)
        .ok_or_else(|| anyhow!("Subagent {session_id} has no saved turn limit"))?;
    let provider_name = session
        .provider_name
        .as_deref()
        .ok_or_else(|| anyhow!("Subagent {session_id} has no saved provider"))?;
    let model_config = session
        .model_config
        .as_ref()
        .ok_or_else(|| anyhow!("Subagent {session_id} has no saved model"))?;
    session
        .extension_data
        .get_extension_state(
            EnabledExtensionsState::EXTENSION_NAME,
            EnabledExtensionsState::VERSION,
        )
        .ok_or_else(|| anyhow!("Subagent {session_id} has no saved extension selection"))?;

    services
        .switch_provider(session_id, provider_name, model_config.clone())
        .await?;

    let subagent_prompt = build_subagent_prompt(services, max_turns, session_id).await?;
    services
        .session_manager
        .update(session_id)
        .system_prompt_override(Some(subagent_prompt))
        .apply()
        .await?;
    Ok(SessionConfig {
        id: session_id.to_string(),
        schedule_id: None,
        max_turns: Some(max_turns as u32),
    })
}

#[derive(Clone)]
pub(crate) struct ForegroundSubagentRunner {
    services: Arc<StateMachineServices>,
}

impl ForegroundSubagentRunner {
    pub(crate) fn new(services: Arc<StateMachineServices>) -> Self {
        Self { services }
    }

    fn session_manager(&self) -> &SessionManager {
        &self.services.session_manager
    }

    pub(crate) async fn load(&self, subagent_id: &str) -> Result<Session> {
        self.session_manager().get_session(subagent_id, true).await
    }

    pub(crate) fn spawn(
        &self,
        subagent: Session,
        cancel: CancellationToken,
        tool_call_id: Option<String>,
    ) -> BoxStream<'static, SubagentUpdate> {
        let (to_parent, from_subagent) = mpsc::unbounded_channel();
        let parent_id = subagent
            .parent_session_id
            .as_deref()
            .expect("foreground child has a validated parent");
        let settlement = self
            .services
            .runtime
            .ensure_control(parent_id)
            .track_settlement();
        spawn_run(
            self.clone()
                .run(subagent, cancel.clone(), tool_call_id, to_parent),
            from_subagent,
            cancel,
            settlement,
        )
    }

    async fn run_to_end(
        &self,
        subagent: &Session,
        cancel: CancellationToken,
        tool_call_id: Option<&str>,
        to_parent: &mpsc::UnboundedSender<SubagentUpdate>,
    ) -> Result<()> {
        let parent_id = subagent
            .parent_session_id
            .as_deref()
            .ok_or_else(|| anyhow!("Subagent {} has no parent", subagent.id))?;
        let session_config = prepare_subagent(&self.services, subagent).await?;
        let mut events = self
            .services
            .run_subagent_turn(session_config, cancel)
            .await?;
        while let Some(event) = events.next().await {
            if let AgentEvent::Message(message) = event? {
                forward_tool_requests(&message, &subagent.id, tool_call_id, to_parent);
                if asks_for_a_decision(&message) {
                    let _ = to_parent.send(SubagentUpdate::ToParent(forwarded(
                        message,
                        parent_id,
                        &subagent.id,
                        self.session_manager(),
                    )));
                }
            }
        }
        Ok(())
    }

    async fn run(
        self,
        subagent: Session,
        cancel: CancellationToken,
        tool_call_id: Option<String>,
        to_parent: mpsc::UnboundedSender<SubagentUpdate>,
    ) -> SubagentOutcome {
        let ending = SubagentEnding {
            services: Arc::clone(&self.services),
            subagent_id: subagent.id.clone(),
            ended: false,
        };
        let run_result = self
            .run_to_end(
                &subagent,
                cancel.clone(),
                tool_call_id.as_deref(),
                &to_parent,
            )
            .await;
        ending.end().await;
        let stopped = cancel.is_cancelled();
        let subagent = match self.session_manager().get_session(&subagent.id, true).await {
            Ok(subagent) => subagent,
            Err(error) => return SubagentOutcome::Failed(error.to_string()),
        };
        let conversation = subagent.conversation.as_ref();
        let latest_turn = conversation
            .and_then(|conversation| messages_since_kickoff(conversation).ok())
            .unwrap_or_default();
        if let Some(output) = FinalOutputTool::successful_output(latest_turn) {
            return SubagentOutcome::Completed(output);
        }
        if stopped {
            return SubagentOutcome::Cancelled;
        }
        if let Err(error) = run_result {
            return SubagentOutcome::Failed(error.to_string());
        }
        SubagentOutcome::Failed(failure_reason(latest_turn))
    }
}

fn spawn_run(
    run: impl Future<Output = SubagentOutcome> + Send + 'static,
    mut from_subagent: mpsc::UnboundedReceiver<SubagentUpdate>,
    cancel: CancellationToken,
    settlement: AdmittedWork,
) -> BoxStream<'static, SubagentUpdate> {
    let task = SubagentTask {
        task: Some(AbortOnDropHandle::new(tokio::spawn(
            async move {
                let outcome = run.await;
                settlement.complete();
                outcome
            }
            .in_current_span(),
        ))),
        cancel,
    };
    Box::pin(async_stream::stream! {
        let mut task = task;
        while let Some(update) = from_subagent.recv().await {
            yield update;
        }
        let outcome = task.task.as_mut().unwrap().await;
        drop(task.task.take());
        let outcome = match outcome {
            Ok(outcome) => outcome,
            Err(error) => {
                yield SubagentUpdate::IncompleteSettlement;
                SubagentOutcome::Failed(error.to_string())
            }
        };
        yield SubagentUpdate::Finished(outcome);
    })
}

struct SubagentTask {
    task: Option<AbortOnDropHandle<SubagentOutcome>>,
    cancel: CancellationToken,
}

impl Drop for SubagentTask {
    fn drop(&mut self) {
        // Native cancellation may release the observer before child finalization.
        // Let that existing cancelled task settle; its parent lease remains held.
        if self.cancel.is_cancelled() {
            if let Some(task) = self.task.take() {
                drop(task.detach());
            }
        }
    }
}

/// Aborting the parent's turn drops a running subagent's task, so the session is also ended
/// from `Drop`.
struct SubagentEnding {
    services: Arc<StateMachineServices>,
    subagent_id: String,
    ended: bool,
}

impl SubagentEnding {
    async fn end(mut self) {
        end_subagent(&self.services, &self.subagent_id).await;
        self.ended = true;
    }
}

impl Drop for SubagentEnding {
    fn drop(&mut self) {
        if self.ended {
            return;
        }
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let services = Arc::clone(&self.services);
        let subagent_id = std::mem::take(&mut self.subagent_id);
        runtime.spawn(async move { end_subagent(&services, &subagent_id).await });
    }
}

async fn end_subagent(services: &StateMachineServices, subagent_id: &str) {
    services.release_session(subagent_id).await;
    services
        .emit_hook(crate::hooks::HookEvent::SessionEnd, subagent_id)
        .await;
}

fn forwarded(
    mut message: Message,
    parent_id: &str,
    subagent_id: &str,
    session_manager: &SessionManager,
) -> Message {
    for content in &mut message.content {
        if let MessageContent::ActionRequired(action) = content {
            if let ActionRequiredData::ToolConfirmation { id, .. }
            | ActionRequiredData::Elicitation { id, .. } = &mut action.data
            {
                *id = session_manager
                    .action_required()
                    .forward(parent_id, subagent_id, id);
            }
        }
    }
    message
}

fn asks_for_a_decision(message: &Message) -> bool {
    message.content.iter().any(|content| {
        matches!(
            content,
            MessageContent::ActionRequired(action)
                if matches!(
                    action.data,
                    ActionRequiredData::ToolConfirmation { .. }
                        | ActionRequiredData::Elicitation { .. }
                )
        )
    })
}

fn failure_reason(messages: &[Message]) -> String {
    let Some(last) = messages.last() else {
        return "stopped without final output".to_string();
    };
    if let Some(error) = last.error() {
        return error.message.clone();
    }
    if let Some(error) = last.error_kind() {
        return format!("{error:?}");
    }
    let last_text = last.as_concat_text();
    if last_text.is_empty() {
        "stopped without final output".to_string()
    } else {
        last_text
    }
}

pub const SUBAGENT_TOOL_REQUEST_TYPE: &str = "subagent_tool_request";

#[expect(deprecated)]
fn forward_tool_requests(
    message: &Message,
    subagent_id: &str,
    tool_call_id: Option<&str>,
    to_parent: &mpsc::UnboundedSender<SubagentUpdate>,
) {
    let Some(tool_call_id) = tool_call_id else {
        return;
    };
    for content in &message.content {
        let MessageContent::ToolRequest(request) = content else {
            continue;
        };
        let Ok(call) = &request.tool_call else {
            continue;
        };
        let notification = ServerNotification::LoggingMessageNotification(Notification::new(
            LoggingMessageNotificationParam::new(
                LoggingLevel::Info,
                serde_json::json!({
                    "type": SUBAGENT_TOOL_REQUEST_TYPE,
                    "subagent_id": subagent_id,
                    "tool_call": { "name": call.name, "arguments": call.arguments },
                }),
            )
            .with_logger(format!("subagent:{subagent_id}")),
        ));
        let _ = to_parent.send(SubagentUpdate::ToolNotification {
            tool_call_id: tool_call_id.to_owned(),
            notification,
        });
    }
}

async fn build_subagent_prompt(
    services: &StateMachineServices,
    max_turns: usize,
    session_id: &str,
) -> Result<String> {
    let mut tool_names: Vec<_> = services
        .list_tools(session_id, None)
        .await?
        .into_iter()
        .filter(super::reply_parts::is_tool_visible_to_model)
        .map(|t| t.name.to_string())
        .collect();
    tool_names.sort_unstable();
    render_template(
        "subagent_system.md",
        &SubagentPromptContext {
            max_turns,
            tool_count: tool_names.len(),
            available_tools: tool_names.join(", "),
        },
    )
    .map_err(|e| anyhow!("Failed to render subagent system prompt: {}", e))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use futures::{FutureExt, StreamExt};

    use super::{failure_reason, forward_tool_requests, spawn_run};
    use crate::agents::session_control::SessionControl;
    use crate::conversation::message::{Message, MessageErrorKind};
    use goose_agent::subagent::{SubagentOutcome, SubagentUpdate};
    use goose_sdk_types::custom_requests::SessionControlPhase;
    use tokio::sync::{mpsc, oneshot};
    use tokio_util::sync::CancellationToken;

    #[tokio::test]
    async fn dropping_a_started_run_aborts_its_task() {
        let (alive, aborted) = oneshot::channel::<()>();
        let (to_parent, from_subagent) = mpsc::unbounded_channel();
        let control = Arc::new(SessionControl::default());
        let run = spawn_run(
            async move {
                let _alive = alive;
                let _to_parent = to_parent;
                std::future::pending::<SubagentOutcome>().await
            },
            from_subagent,
            CancellationToken::new(),
            control.track_settlement(),
        );

        drop(run);

        let ended = tokio::time::timeout(Duration::from_secs(5), aborted).await;
        assert!(ended.expect("the task was not aborted").is_err());
        assert!(control.resume().is_err());
    }

    #[tokio::test]
    async fn cancelled_observer_drop_retains_settlement_until_the_existing_task_finishes() {
        let control = Arc::new(SessionControl::default());
        let cancel = CancellationToken::new();
        let (entered, started) = oneshot::channel();
        let (release, finish) = oneshot::channel();
        let (to_parent, from_subagent) = mpsc::unbounded_channel();
        let mut run = spawn_run(
            async move {
                drop(to_parent);
                entered.send(()).unwrap();
                finish.await.unwrap();
                SubagentOutcome::Failed("clean failure after cancellation".into())
            },
            from_subagent,
            cancel.clone(),
            control.track_settlement(),
        );
        tokio::time::timeout(Duration::from_secs(5), started)
            .await
            .unwrap()
            .unwrap();
        assert!(run.next().now_or_never().is_none());
        cancel.cancel();
        drop(run);
        control.request_pause(|| false).unwrap();
        assert_eq!(
            control.snapshot("parent", None).phase,
            SessionControlPhase::Pausing
        );
        release.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while control.snapshot("parent", None).phase != SessionControlPhase::Paused {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("existing cancelled task settled without its observer");
        assert!(control.snapshot("parent", None).detail.is_none());
        control.resume().unwrap();
    }

    #[tokio::test]
    async fn a_run_reports_what_it_forwarded_then_its_outcome() {
        let (to_parent, from_subagent) = mpsc::unbounded_channel();
        let run = spawn_run(
            async move {
                to_parent
                    .send(SubagentUpdate::ToParent(
                        Message::assistant().with_text("may I run cargo test?"),
                    ))
                    .unwrap();
                SubagentOutcome::Completed("done".to_string())
            },
            from_subagent,
            CancellationToken::new(),
            Arc::new(SessionControl::default()).track_settlement(),
        );

        let updates: Vec<_> = run.collect().await;

        assert!(matches!(
            updates.as_slice(),
            [
                SubagentUpdate::ToParent(_),
                SubagentUpdate::Finished(SubagentOutcome::Completed(_))
            ]
        ));
    }

    #[tokio::test]
    #[expect(deprecated)]
    async fn actual_tool_requests_forward_exact_activity_then_keep_the_final_outcome() {
        let message = Message::assistant()
            .with_text("I will inspect the file")
            .with_tool_request(
                "invalid-call",
                Err(rmcp::model::ErrorData::invalid_params("invalid call", None)),
            )
            .with_tool_request(
                "child-call",
                Ok(rmcp::model::CallToolRequestParams::new("hydra__inspect")
                    .with_arguments(rmcp::object!({"path": "/workbench/file", "offset": 7}))),
            );
        let original = message.clone();
        let (to_parent, from_subagent) = mpsc::unbounded_channel();
        forward_tool_requests(&message, "child", None, &to_parent);
        assert_eq!(message, original);
        let run = spawn_run(
            async move {
                forward_tool_requests(&message, "child", Some("delegate-call"), &to_parent);
                SubagentOutcome::Completed("done".to_string())
            },
            from_subagent,
            CancellationToken::new(),
            Arc::new(SessionControl::default()).track_settlement(),
        );
        let updates: Vec<_> = run.collect().await;
        let [SubagentUpdate::ToolNotification {
            tool_call_id,
            notification,
        }, SubagentUpdate::Finished(SubagentOutcome::Completed(output))] = updates.as_slice()
        else {
            panic!("activity must remain transient and preserve final delivery")
        };
        assert_eq!(tool_call_id, "delegate-call");
        assert_eq!(output, "done");
        let rmcp::model::ServerNotification::LoggingMessageNotification(notification) =
            notification
        else {
            panic!("expected the established activity notification")
        };
        assert_eq!(
            notification.params.logger.as_deref(),
            Some("subagent:child")
        );
        assert_eq!(
            notification.params.data,
            serde_json::json!({
                "type": "subagent_tool_request", "subagent_id": "child",
                "tool_call": { "name": "hydra__inspect", "arguments": {"path": "/workbench/file", "offset": 7} },
            })
        );
    }

    #[tokio::test]
    async fn a_panicking_run_is_reported_as_failed() {
        let (to_parent, from_subagent) = mpsc::unbounded_channel::<SubagentUpdate>();
        let control = Arc::new(SessionControl::default());
        let run = spawn_run(
            async move {
                let _to_parent = to_parent;
                panic!("subagent crashed")
            },
            from_subagent,
            CancellationToken::new(),
            control.track_settlement(),
        );

        let updates: Vec<_> = run.collect().await;

        assert!(matches!(
            updates.as_slice(),
            [
                SubagentUpdate::IncompleteSettlement,
                SubagentUpdate::Finished(SubagentOutcome::Failed(_))
            ]
        ));
        assert!(control.resume().is_err());
    }

    #[test]
    fn failure_reason_describes_how_the_subagent_stopped() {
        let cases = [
            (vec![], "stopped without final output".to_string()),
            (
                vec![Message::assistant().with_text("")],
                "stopped without final output".to_string(),
            ),
            (
                vec![Message::assistant().with_text("I gave up")],
                "I gave up".to_string(),
            ),
            (
                vec![Message::assistant()
                    .with_error(MessageErrorKind::ResourceExhausted, "turn budget exhausted")],
                "turn budget exhausted".to_string(),
            ),
        ];
        for (messages, expected) in cases {
            assert_eq!(failure_reason(&messages), expected);
        }
    }
}
