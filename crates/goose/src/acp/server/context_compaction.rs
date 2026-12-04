use super::*;
use crate::agents::{ContextCompactionError, RecalculationError, SummaryAlgorithm};
use crate::session::recalculation::RecalculationStorageError;
use crate::session::session_manager::StoredContextError;
use crate::session::CompactionFailure;

fn compaction_error(error: anyhow::Error, session_id: &str) -> agent_client_protocol::Error {
    use agent_client_protocol::Error;

    let primary = match error.downcast_ref::<CompactionFailure>() {
        Some(CompactionFailure::Unsettled { source, cleanup }) => {
            let mut data = serde_json::json!({
                "message": "context compaction settlement is unknown",
                "cause": format!("{source:#}"),
            });
            if let Some(cleanup) = cleanup {
                data["cleanupCause"] = cleanup.to_string().into();
            }
            return Error::internal_error().data(data);
        }
        Some(CompactionFailure::NotCommitted(primary)) => primary,
        None => &error,
    };
    match primary.downcast_ref::<StoredContextError>() {
        Some(StoredContextError::InvalidReference) => {
            return Error::invalid_params().data(primary.to_string());
        }
        Some(StoredContextError::SessionNotFound) => {
            return Error::resource_not_found(Some(session_id.to_owned()));
        }
        Some(StoredContextError::MessageNotFound) => return Error::resource_not_found(None),
        _ => {}
    }
    match primary.downcast_ref::<RecalculationStorageError>() {
        Some(RecalculationStorageError::InvalidInputs(_)) => {
            return Error::invalid_params().data(primary.to_string());
        }
        Some(RecalculationStorageError::MissingReference(reference)) => {
            return Error::resource_not_found(Some(reference.clone()));
        }
        None => {}
    }
    if primary.is::<ContextCompactionError>()
        || matches!(
            primary.downcast_ref::<RecalculationError>(),
            Some(RecalculationError::Target(_))
        )
    {
        return Error::invalid_request().data(primary.to_string());
    }
    Error::internal_error().data(format!("{error:#}"))
}

pub(super) async fn compact_stored_context(
    services: &Arc<StateMachineServices>,
    req: StoredContextCompactRequest,
) -> Result<StoredContextCompactionResponse, agent_client_protocol::Error> {
    let outcome = services
        .compact_stored_context(req.session_id.clone())
        .await
        .map_err(|error| compaction_error(error, &req.session_id))?;
    Ok(StoredContextCompactionResponse {
        session_id: req.session_id,
        reference: outcome.reference,
        input_references: outcome.input_references,
    })
}

pub(super) async fn recalculate_stored_summary(
    services: &Arc<StateMachineServices>,
    req: StoredContextRecalculateRequest,
) -> Result<StoredContextCompactionResponse, agent_client_protocol::Error> {
    let algorithm = req.summary_type.map(|kind| match kind {
        StoredContextSummaryType::Conversation => SummaryAlgorithm::Conversation,
        StoredContextSummaryType::ToolPair => SummaryAlgorithm::ToolPair,
    });
    let outcome = services
        .recalculate_stored_summary(
            req.session_id.clone(),
            req.reference,
            req.input_references,
            algorithm,
        )
        .await
        .map_err(|error| compaction_error(error, &req.session_id))?;
    Ok(StoredContextCompactionResponse {
        session_id: req.session_id,
        reference: outcome.reference,
        input_references: outcome.input_references,
    })
}

impl AcpConnection {
    pub(super) async fn on_compact_stored_context(
        &self,
        req: StoredContextCompactRequest,
    ) -> Result<StoredContextCompactionResponse, agent_client_protocol::Error> {
        compact_stored_context(&self.services, req).await
    }

    pub(super) async fn on_recalculate_stored_summary(
        &self,
        req: StoredContextRecalculateRequest,
    ) -> Result<StoredContextCompactionResponse, agent_client_protocol::Error> {
        recalculate_stored_summary(&self.services, req).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use agent_client_protocol::{Error, ErrorCode};
    use serde_json::json;

    #[test]
    fn expected_errors_preserve_category_and_native_resource_data() {
        for settled in [false, true] {
            for (source, expected) in [
                (
                    anyhow::Error::new(StoredContextError::InvalidReference),
                    Error::invalid_params(),
                ),
                (
                    RecalculationStorageError::InvalidInputs("17".into()).into(),
                    Error::invalid_params(),
                ),
                (
                    anyhow::Error::new(StoredContextError::SessionNotFound)
                        .context("Session not found"),
                    Error::resource_not_found(Some("session".into())),
                ),
                (
                    RecalculationStorageError::MissingReference("17".into()).into(),
                    Error::resource_not_found(Some("17".into())),
                ),
                (
                    StoredContextError::MessageNotFound.into(),
                    Error::resource_not_found(None),
                ),
            ] {
                let source = if settled {
                    CompactionFailure::NotCommitted(source).into()
                } else {
                    source
                };
                let actual = compaction_error(source, "session");
                assert_eq!(actual.code, expected.code);
                if expected.code == ErrorCode::ResourceNotFound {
                    assert_eq!(actual.data, expected.data);
                } else {
                    assert!(actual.data.is_some());
                }
            }
        }
    }

    #[test]
    fn native_refusals_differ_from_internal_failures() {
        for source in [
            anyhow::Error::new(ContextCompactionError::PendingTools),
            ContextCompactionError::Sources("no projected sources".into()).into(),
            RecalculationError::Target("unsupported layout".into()).into(),
        ] {
            assert_eq!(
                compaction_error(source, "session").code,
                ErrorCode::InvalidRequest
            );
        }
        let generated = compaction_error(RecalculationError::GeneratedOutput.into(), "session");
        assert_eq!(generated.code, ErrorCode::InternalError);
        let source = anyhow::anyhow!("native storage failed").context("publication failed");
        let internal = compaction_error(CompactionFailure::NotCommitted(source).into(), "session");
        assert_eq!(internal.code, ErrorCode::InternalError);
        let diagnostic = internal.data.as_ref().unwrap().as_str().unwrap();
        for expected in [
            "context compaction was not committed",
            "publication failed",
            "native storage failed",
        ] {
            assert!(diagnostic.contains(expected), "{diagnostic}");
        }
    }

    #[test]
    fn unknown_settlement_cannot_be_downgraded_and_retains_independent_diagnostics() {
        for source in [
            anyhow::Error::new(StoredContextError::InvalidReference),
            RecalculationStorageError::MissingReference("17".into()).into(),
        ] {
            let source = source.context("rollback unconfirmed");
            let cause = format!("{source:#}");
            let cleanup = sqlx::Error::Protocol("owned cleanup failed".into());
            let cleanup_cause = cleanup.to_string();
            let error = compaction_error(
                CompactionFailure::Unsettled {
                    source,
                    cleanup: Some(cleanup),
                }
                .into(),
                "session",
            );
            assert_eq!(error.code, ErrorCode::InternalError);
            assert_eq!(
                error.data,
                Some(json!({
                    "message": "context compaction settlement is unknown",
                    "cause": cause,
                    "cleanupCause": cleanup_cause,
                }))
            );
        }
        let error = compaction_error(
            CompactionFailure::Unsettled {
                source: anyhow::anyhow!("commit failed"),
                cleanup: None,
            }
            .into(),
            "session",
        );
        assert_eq!(
            error.data,
            Some(json!({
                "message": "context compaction settlement is unknown",
                "cause": "commit failed",
            }))
        );
    }
}
