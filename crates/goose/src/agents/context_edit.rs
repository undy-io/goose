use std::sync::Arc;

use anyhow::{anyhow, Result};
use tokio::sync::oneshot;

use super::session_control::PausedMutationKind;
use super::StateMachineServices;
use crate::session::context_edit::{EditFailure, StoredContextEdit, StoredContextEditOutcome};

#[derive(Debug, thiserror::Error)]
#[error(transparent)]
pub struct ContextEditControlError(anyhow::Error);

impl StateMachineServices {
    pub async fn edit_stored_context(
        self: &Arc<Self>,
        session_id: String,
        edit: StoredContextEdit,
    ) -> Result<StoredContextEditOutcome> {
        let (sender, receiver) = oneshot::channel();
        let services = Arc::clone(self);
        tokio::spawn(async move {
            services.context_edit_task(session_id, edit, sender).await;
        });
        receiver
            .await
            .map_err(|_| anyhow!("context edit task ended before reporting settlement"))?
    }

    async fn context_edit_task(
        self: Arc<Self>,
        session_id: String,
        edit: StoredContextEdit,
        mut sender: oneshot::Sender<Result<StoredContextEditOutcome>>,
    ) {
        let _lifetime = tokio::select! {
            _ = sender.closed() => return,
            guard = self.runtime.lock_lifetime(&session_id) => guard,
        };
        if let Err(error) = self.runtime.with_owned_control(&session_id, |_| Ok(())) {
            let _ = sender.send(Err(ContextEditControlError(error).into()));
            return;
        }
        let confirmations = self.runtime.confirmations.session(&session_id);
        let _submission = tokio::select! {
            _ = sender.closed() => return,
            guard = confirmations.confirmation_submission_lock.lock() => guard,
        };
        let reservation = self.runtime.with_owned_control(&session_id, |control| {
            control.try_mutation(PausedMutationKind::Edit, || !sender.is_closed())
        });
        let reservation = match reservation {
            Ok(Some(reservation)) => reservation,
            Ok(None) => return,
            Err(error) => {
                let _ = sender.send(Err(ContextEditControlError(error).into()));
                return;
            }
        };
        let result = match self
            .session_manager
            .edit_stored_context(&session_id, edit)
            .await
        {
            Ok(outcome) => {
                confirmations.retire_confirmations(outcome.retire_confirmation_ids());
                reservation.complete();
                Ok(outcome)
            }
            Err(error @ EditFailure::NotCommitted(_)) => {
                reservation.complete();
                Err(error.into())
            }
            Err(error @ EditFailure::Unsettled { .. }) => {
                reservation.fail("context edit settlement incomplete");
                Err(error.into())
            }
        };
        let _ = sender.send(result);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agents::tool_confirmation_coordinator::ConfirmationAnswer;
    use crate::agents::{GoosePlatform, StateMachineServicesConfig};
    use crate::config::{permission::PermissionManager, GooseMode};
    use crate::conversation::message::Message;
    use crate::permission::Permission;
    use crate::session::context_edit::{
        ContextEditOperation, ContextInstructions, EditableMessage,
    };
    use crate::session::{SessionManager, SessionType};
    use goose_agent::tool_approval::confirmation_response_message;
    use goose_sdk_types::custom_requests::SessionControlPhase;
    use rmcp::model::CallToolRequestParams;
    use std::time::Duration;

    fn instructions(text: &str) -> StoredContextEdit {
        StoredContextEdit {
            operations: vec![],
            instructions: Some(ContextInstructions {
                system_prompt_override: Some(text.into()),
                system_prompt_extras: vec![],
            }),
        }
    }

    async fn fixture() -> (tempfile::TempDir, Arc<StateMachineServices>, String) {
        let root = tempfile::tempdir().unwrap();
        let manager = Arc::new(SessionManager::new(root.path().to_owned()));
        let session = manager
            .create_session(
                root.path().to_owned(),
                "edit ownership".into(),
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

    async fn observed(mut condition: impl FnMut() -> bool) {
        tokio::time::timeout(Duration::from_secs(10), async {
            while !condition() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn an_admitted_edit_settles_after_its_observer_disappears() {
        let (_root, services, id) = fixture().await;
        for message in [
            Message::user().with_text("kickoff"),
            Message::assistant()
                .with_tool_request("retired", Ok(CallToolRequestParams::new("tool"))),
            Message::assistant().with_action_required(
                "retired",
                "tool".into(),
                Default::default(),
                None,
            ),
            confirmation_response_message("retired", Permission::AllowOnce),
        ] {
            services
                .session_manager
                .add_message(&id, &message)
                .await
                .unwrap();
        }
        let rows = services
            .session_manager
            .list_stored_messages(&id, None, 10)
            .await
            .unwrap()
            .messages;
        let changed = Message::assistant()
            .with_tool_request("retired", Ok(CallToolRequestParams::new("different")));
        let edit = StoredContextEdit {
            operations: vec![
                ContextEditOperation::Replace {
                    reference: rows[1].reference.clone(),
                    message: EditableMessage {
                        role: changed.role,
                        content: changed.content,
                        user_visible: true,
                        agent_visible: true,
                    },
                },
                ContextEditOperation::Remove {
                    reference: rows[2].reference.clone(),
                },
                ContextEditOperation::Remove {
                    reference: rows[3].reference.clone(),
                },
            ],
            ..instructions("committed")
        };
        let confirmations = services.runtime.confirmations.session(&id);
        for request in ["retired", "retained"] {
            confirmations.register_request(request.into());
            confirmations
                .record_answer(
                    request,
                    ConfirmationAnswer::StateMachine(Permission::AllowOnce),
                )
                .unwrap();
        }
        let pool = services.session_manager.storage().pool().await.unwrap();
        let mut held = Vec::new();
        for _ in 0..pool.options().get_max_connections() {
            held.push(pool.acquire().await.unwrap());
        }
        let observer = tokio::spawn({
            let services = services.clone();
            let id = id.clone();
            async move { services.edit_stored_context(id, edit).await }
        });
        observed(|| {
            services.control_status(&id).unwrap().detail.as_deref()
                == Some("context edit in progress")
        })
        .await;
        assert!(services.control_resume(&id).is_err());
        observer.abort();
        assert!(observer.await.unwrap_err().is_cancelled());
        let close = services.release_session(&id);
        tokio::pin!(close);
        assert!(futures::poll!(close.as_mut()).is_pending());
        drop(held);
        close.await;
        observed(|| services.control_status(&id).unwrap().phase == SessionControlPhase::Paused)
            .await;
        let stored = services
            .session_manager
            .read_stored_instructions(&id)
            .await
            .unwrap();
        assert_eq!(stored.system_prompt_override.as_deref(), Some("committed"));
        assert!(services.control_status(&id).unwrap().detail.is_none());
        assert!(!confirmations.contains_request("retired"));
        assert!(confirmations.answer("retained").is_some());
    }

    #[tokio::test]
    async fn lost_observation_before_admission_and_unowned_sessions_do_not_mutate() {
        let (_root, services, id) = fixture().await;
        let (sender, receiver) = oneshot::channel();
        let lifetime = services.runtime.lock_lifetime(&id).await;
        let task =
            services
                .clone()
                .context_edit_task(id.clone(), instructions("discarded"), sender);
        tokio::pin!(task);
        assert!(futures::poll!(task.as_mut()).is_pending());
        drop(receiver);
        task.await;
        drop(lifetime);
        assert!(services
            .session_manager
            .read_stored_instructions(&id)
            .await
            .unwrap()
            .system_prompt_override
            .is_none());
        assert!(services.control_status(&id).unwrap().detail.is_none());
        let error = services
            .edit_stored_context("missing".into(), instructions("discarded"))
            .await
            .unwrap_err();
        assert!(error.downcast_ref::<ContextEditControlError>().is_some());
        assert!(services.runtime.control("missing").is_none());
    }

    #[tokio::test]
    async fn rolled_back_storage_errors_keep_their_type_and_allow_resume() {
        let (_root, services, id) = fixture().await;
        let edit = StoredContextEdit {
            operations: vec![ContextEditOperation::Remove {
                reference: "999999".into(),
            }],
            instructions: None,
        };
        let error = services
            .edit_stored_context(id.clone(), edit)
            .await
            .unwrap_err();
        assert!(matches!(
            error.downcast_ref::<EditFailure>(),
            Some(EditFailure::NotCommitted(_))
        ));
        assert!(error.downcast_ref::<ContextEditControlError>().is_none());
        assert!(services.control_status(&id).unwrap().detail.is_none());
        services.control_resume(&id).unwrap();
    }

    #[tokio::test]
    async fn an_uncertain_commit_preserves_failure_and_refuses_resume() {
        let (_root, services, id) = fixture().await;
        let pool = services.session_manager.storage().pool().await.unwrap();
        sqlx::query("CREATE TABLE commit_failure (parent TEXT REFERENCES sessions(id) DEFERRABLE INITIALLY DEFERRED)").execute(pool).await.unwrap();
        sqlx::query("CREATE TRIGGER fail_commit AFTER UPDATE ON sessions BEGIN INSERT INTO commit_failure VALUES ('absent'); END").execute(pool).await.unwrap();
        let error = services
            .edit_stored_context(id.clone(), instructions("uncommitted"))
            .await
            .unwrap_err();
        assert!(matches!(
            error.downcast_ref::<EditFailure>(),
            Some(EditFailure::Unsettled { cleanup: None, .. })
        ));
        let status = services.control_status(&id).unwrap();
        assert_eq!(status.phase, SessionControlPhase::Pausing);
        assert!(status
            .detail
            .unwrap()
            .contains("context edit settlement incomplete"));
        assert!(services.control_resume(&id).is_err());
        assert!(services
            .session_manager
            .read_stored_instructions(&id)
            .await
            .unwrap()
            .system_prompt_override
            .is_none());
    }

    #[tokio::test]
    async fn competing_edits_serialize_and_revalidate_the_same_pause() {
        let (_root, services, id) = fixture().await;
        let pool = services.session_manager.storage().pool().await.unwrap();
        let mut held = Vec::new();
        for _ in 0..pool.options().get_max_connections() {
            held.push(pool.acquire().await.unwrap());
        }
        let first = tokio::spawn({
            let services = services.clone();
            let id = id.clone();
            async move {
                services
                    .edit_stored_context(id, instructions("first"))
                    .await
            }
        });
        observed(|| {
            services.control_status(&id).unwrap().detail.as_deref()
                == Some("context edit in progress")
        })
        .await;
        let second = services.edit_stored_context(id.clone(), instructions("second"));
        tokio::pin!(second);
        assert!(futures::poll!(second.as_mut()).is_pending());
        drop(held);
        first.await.unwrap().unwrap();
        second.await.unwrap();
        assert_eq!(
            services
                .session_manager
                .read_stored_instructions(&id)
                .await
                .unwrap()
                .system_prompt_override
                .as_deref(),
            Some("second")
        );
        let status = services.control_status(&id).unwrap();
        assert_eq!(status.phase, SessionControlPhase::Paused);
        assert!(status.detail.is_none());
    }
}
