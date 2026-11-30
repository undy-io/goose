use super::*;
use crate::session::session_manager::{StoredContextError, StoredMessage};

fn inspection_error(
    error: anyhow::Error,
    session_id: &str,
    reference: Option<&str>,
) -> agent_client_protocol::Error {
    match error.downcast_ref::<StoredContextError>() {
        Some(StoredContextError::InvalidReference | StoredContextError::InvalidLimit) => {
            agent_client_protocol::Error::invalid_params().data(error.to_string())
        }
        Some(StoredContextError::SessionNotFound) => {
            agent_client_protocol::Error::resource_not_found(Some(session_id.to_owned()))
        }
        Some(StoredContextError::MessageNotFound) => {
            agent_client_protocol::Error::resource_not_found(reference.map(str::to_owned))
        }
        None => agent_client_protocol::Error::internal_error().data(error.to_string()),
    }
}

fn describe_content(content: &MessageContent) -> StoredContextContentDescriptor {
    let (kind, id, tool_name, action_type) = match content {
        MessageContent::Text(_) => ("text", None, None, None),
        MessageContent::Image(_) => ("image", None, None, None),
        MessageContent::Document(_) => ("document", None, None, None),
        MessageContent::Thinking(_) => ("thinking", None, None, None),
        MessageContent::RedactedThinking(_) => ("redactedThinking", None, None, None),
        MessageContent::SystemNotification(_) => ("systemNotification", None, None, None),
        MessageContent::Error(_) => ("error", None, None, None),
        MessageContent::ToolRequest(request) => (
            "toolRequest",
            Some(request.id.as_str()),
            request
                .tool_call
                .as_ref()
                .ok()
                .map(|call| call.name.as_ref()),
            None,
        ),
        MessageContent::ToolResponse(response) => {
            ("toolResponse", Some(response.id.as_str()), None, None)
        }
        MessageContent::ToolConfirmationRequest(request) => (
            "toolConfirmationRequest",
            Some(request.id.as_str()),
            Some(request.tool_name.as_str()),
            None,
        ),
        MessageContent::ActionRequired(action) => {
            let (id, name, kind) = match &action.data {
                ActionRequiredData::ToolConfirmation { id, tool_name, .. } => {
                    (id, Some(tool_name.as_str()), "toolConfirmation")
                }
                ActionRequiredData::Elicitation { id, .. } => (id, None, "elicitation"),
                ActionRequiredData::ElicitationResponse { id, .. } => {
                    (id, None, "elicitationResponse")
                }
                ActionRequiredData::ToolConfirmationResponse { id, .. } => {
                    (id, None, "toolConfirmationResponse")
                }
            };
            ("actionRequired", Some(id.as_str()), name, Some(kind))
        }
    };
    StoredContextContentDescriptor {
        kind: kind.to_owned(),
        id: id.map(str::to_owned),
        tool_name: tool_name.map(str::to_owned),
        action_type: action_type.map(str::to_owned),
    }
}

fn describe_message(stored: StoredMessage) -> StoredContextMessageMetadata {
    let compaction_summary = crate::context_mgmt::is_compaction_summary(&stored.message);
    let message = stored.message;
    StoredContextMessageMetadata {
        reference: stored.reference,
        order: stored.order,
        message_id: message.id,
        role: match message.role {
            Role::User => "user",
            Role::Assistant => "assistant",
        }
        .to_owned(),
        created: message.created,
        user_visible: message.metadata.user_visible,
        agent_visible: message.metadata.agent_visible,
        steer: message.metadata.steer,
        turn_context: message.metadata.turn_context,
        output_token_limit_reached: message.metadata.output_token_limit_reached,
        compaction_summary,
        content: message.content.iter().map(describe_content).collect(),
    }
}

impl AcpConnection {
    pub(super) async fn on_list_stored_context_messages(
        &self,
        req: StoredContextMessagesListRequest,
    ) -> Result<StoredContextMessagesListResponse, agent_client_protocol::Error> {
        let page = self
            .services
            .session_manager
            .list_stored_messages(
                &req.session_id,
                req.after.as_deref(),
                req.limit.unwrap_or(50),
            )
            .await
            .map_err(|error| inspection_error(error, &req.session_id, req.after.as_deref()))?;
        Ok(StoredContextMessagesListResponse {
            session_id: req.session_id,
            messages: page.messages.into_iter().map(describe_message).collect(),
            next_cursor: page.next_cursor,
        })
    }

    pub(super) async fn on_read_stored_context_message(
        &self,
        req: StoredContextMessageReadRequest,
    ) -> Result<StoredContextMessageReadResponse, agent_client_protocol::Error> {
        let stored = self
            .services
            .session_manager
            .read_stored_message(&req.session_id, &req.reference)
            .await
            .map_err(|error| inspection_error(error, &req.session_id, Some(&req.reference)))?;
        Ok(StoredContextMessageReadResponse {
            session_id: req.session_id,
            reference: stored.reference,
            order: stored.order,
            message: serde_json::to_value(stored.message).internal_err()?,
        })
    }

    pub(super) async fn on_read_stored_context_instructions(
        &self,
        req: StoredContextInstructionsReadRequest,
    ) -> Result<StoredContextInstructionsReadResponse, agent_client_protocol::Error> {
        let stored = self
            .services
            .session_manager
            .read_stored_instructions(&req.session_id)
            .await
            .map_err(|error| inspection_error(error, &req.session_id, None))?;
        Ok(StoredContextInstructionsReadResponse {
            session_id: req.session_id,
            system_prompt_override: stored.system_prompt_override,
            system_prompt_extras: stored
                .system_prompt_extras
                .into_iter()
                .map(|(key, text)| StoredContextInstructionExtra { key, text })
                .collect(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::conversation::message::InferenceMetadata;
    use agent_client_protocol::ErrorCode;
    use rmcp::model::CallToolResult;
    use serde_json::json;

    async fn fixture() -> (tempfile::TempDir, AcpConnection, String) {
        let root = tempfile::tempdir().unwrap();
        let services = StateMachineServices::with_config(acp_services_config(
            Arc::new(SessionManager::new(root.path().to_owned())),
            root.path().to_owned(),
            true,
            GoosePlatform::GooseCli,
        ));
        let session = services
            .session_manager
            .create_session(
                root.path().to_owned(),
                "Inspection".into(),
                SessionType::Acp,
                GooseMode::Auto,
            )
            .await
            .unwrap();
        let live_voice = Arc::new(LiveVoiceService::from_config(services.runtime.runs.clone()));
        let connection = AcpConnection::new(AcpConnectionOptions {
            provider_factory: Arc::new(|_| {
                Box::pin(async { anyhow::bail!("inspection activated provider") })
            }),
            builtin_selection: AcpBuiltinSelection::default(),
            platform_tools_enabled: false,
            config_dir: root.path().to_owned(),
            services,
            additional_source_roots: vec![],
            session_cwd: None,
            live_voice,
        })
        .await
        .unwrap();
        (root, connection, session.id)
    }

    #[tokio::test]
    async fn metadata_excludes_bodies_and_explicit_read_preserves_native_message() {
        let (_root, connection, session_id) = fixture().await;
        let secret = "private-context-value\u{e0041}";
        let mut message = Message::new(
            Role::Assistant,
            1234,
            vec![
                MessageContent::text(secret),
                MessageContent::thinking(secret, secret),
                MessageContent::tool_request(
                    "call",
                    Ok(serde_json::from_value(json!({
                        "name": "inspect", "arguments": {"secret": secret}
                    }))
                    .unwrap()),
                ),
                MessageContent::tool_request(
                    "invalid",
                    Err(rmcp::model::ErrorData::internal_error(secret, None)),
                ),
                MessageContent::tool_response(
                    "call",
                    Ok(CallToolResult::success(vec![
                        rmcp::model::ContentBlock::text(secret),
                    ])),
                ),
                MessageContent::action_required(
                    "approval",
                    "confirm".into(),
                    serde_json::from_value(json!({"secret": secret})).unwrap(),
                    Some(secret.into()),
                ),
                MessageContent::action_required_elicitation(
                    "form",
                    secret.into(),
                    json!({"description": secret}),
                ),
            ],
        )
        .with_visibility(false, false);
        message.metadata.steer = true;
        message.metadata.turn_context = true;
        message.metadata.output_token_limit_reached = true;
        message.metadata.compaction_summary = true;
        message.metadata.operation_logs.push(secret.into());
        message
            .metadata
            .set_operation_note("test", "secret", json!(secret));
        message.metadata.inference = Some(InferenceMetadata {
            provider: "test".into(),
            requested_model: "test-model".into(),
            resolved_model: None,
            provider_session_id: Some(secret.into()),
        });
        let manager = &connection.services.session_manager;
        manager.add_message(&session_id, &message).await.unwrap();
        sqlx::query("UPDATE messages SET message_id = NULL WHERE session_id = ?")
            .bind(&session_id)
            .execute(manager.storage().pool().await.unwrap())
            .await
            .unwrap();
        let listed = connection
            .on_list_stored_context_messages(StoredContextMessagesListRequest {
                session_id: session_id.clone(),
                ..Default::default()
            })
            .await
            .unwrap();
        let item = &listed.messages[0];
        assert!(!item.user_visible && !item.agent_visible);
        assert!(
            item.steer
                && item.turn_context
                && item.output_token_limit_reached
                && item.compaction_summary
        );
        let list_json = serde_json::to_value(&listed).unwrap();
        assert!(!list_json.to_string().contains(secret));
        assert_eq!(
            list_json["messages"][0].get("messageId"),
            Some(&json!(null))
        );
        assert_eq!(
            list_json["messages"][0]["content"],
            json!([
                {"kind":"text"}, {"kind":"thinking"},
                {"kind":"toolRequest", "id":"call", "toolName":"inspect"},
                {"kind":"toolRequest", "id":"invalid"},
                {"kind":"toolResponse", "id":"call"},
                {"kind":"actionRequired", "id":"approval", "toolName":"confirm", "actionType":"toolConfirmation"},
                {"kind":"actionRequired", "id":"form", "actionType":"elicitation"}
            ])
        );
        let native = manager
            .read_stored_message(&session_id, &item.reference)
            .await
            .unwrap();
        let body = connection
            .on_read_stored_context_message(StoredContextMessageReadRequest {
                session_id: session_id.clone(),
                reference: item.reference.clone(),
            })
            .await
            .unwrap();
        assert_eq!(body.reference, native.reference);
        assert_eq!(body.order, native.order);
        assert_eq!(body.message, serde_json::to_value(native.message).unwrap());
        assert!(body.message.to_string().contains(secret));

        let loaded = manager.get_session(&session_id, true).await.unwrap();
        let references = loaded.stored_message_references.unwrap();
        let mut summary = Message::user()
            .with_text(secret)
            .with_visibility(false, true);
        summary.metadata.compaction_summary = true;
        let mut conversation = loaded.conversation.unwrap();
        conversation.messages_mut()[0].metadata.agent_visible = false;
        conversation.messages_mut().push(summary);
        let mut write = crate::session::CompactionWrite {
            conversation,
            original_references: references.clone(),
            input_references: references,
            summary_index: 1,
            kind: crate::session::CompactionKind::ToolPair,
        };
        manager
            .save_compaction(&session_id, &mut write)
            .await
            .unwrap();
        let listed = connection
            .on_list_stored_context_messages(StoredContextMessagesListRequest {
                session_id: session_id.clone(),
                ..Default::default()
            })
            .await
            .unwrap();
        let summary = &listed.messages[1];
        assert!(summary.compaction_summary);
        let listing = serde_json::to_string(&listed).unwrap();
        assert!(!listing.contains(secret) && !listing.contains("lineage"));
        let body = connection
            .on_read_stored_context_message(StoredContextMessageReadRequest {
                session_id,
                reference: summary.reference.clone(),
            })
            .await
            .unwrap();
        assert_eq!(
            body.message,
            serde_json::to_value(&write.conversation.messages()[1]).unwrap()
        );
        assert_eq!(
            body.message["metadata"]["operations"]["compaction"]["lineage"]["summary"],
            summary.reference
        );
    }

    #[test]
    fn expected_storage_errors_preserve_categories_and_resource_identity() {
        for error in [
            StoredContextError::InvalidLimit,
            StoredContextError::InvalidReference,
        ] {
            assert_eq!(
                inspection_error(error.into(), "session", Some("17")).code,
                ErrorCode::InvalidParams
            );
        }
        for (error, uri) in [
            (StoredContextError::SessionNotFound, "session"),
            (StoredContextError::MessageNotFound, "17"),
        ] {
            let error = inspection_error(error.into(), "session", Some("17"));
            assert_eq!(error.code, ErrorCode::ResourceNotFound);
            assert_eq!(error.data, Some(json!({"uri": uri})));
        }
        let error = inspection_error(anyhow::anyhow!("decoding failed"), "session", None);
        assert_eq!(error.code, ErrorCode::InternalError);
        assert_eq!(error.data, Some(json!("decoding failed")));
    }

    #[tokio::test]
    async fn dropping_pending_inspection_does_not_poison_execution_control() {
        let (_root, connection, session_id) = fixture().await;
        connection
            .services
            .attach_session(
                &session_id,
                connection.connection_id,
                Attachment {
                    client: ClientContext::new(&GoosePlatform::GooseCli, None),
                    session_names: None,
                },
            )
            .await;
        let pool = connection
            .services
            .session_manager
            .storage()
            .pool()
            .await
            .unwrap();
        let mut held = Vec::new();
        for _ in 0..pool.options().get_max_connections() {
            held.push(pool.acquire().await.unwrap());
        }
        let mut pending = Box::pin(connection.on_list_stored_context_messages(
            StoredContextMessagesListRequest {
                session_id: session_id.clone(),
                ..Default::default()
            },
        ));
        assert!(futures::poll!(pending.as_mut()).is_pending());
        drop(pending);
        let paused = connection
            .on_session_control_pause(SessionControlPauseRequest {
                session_id: session_id.clone(),
            })
            .unwrap();
        assert_eq!(paused.phase, SessionControlPhase::Paused);
        assert!(paused.detail.is_none());
        let resumed = connection
            .on_session_control_resume(SessionControlResumeRequest {
                session_id: session_id.clone(),
            })
            .unwrap();
        assert_eq!(resumed.phase, SessionControlPhase::Running);
        assert!(resumed.detail.is_none());
        drop(held);
        let result = connection
            .on_list_stored_context_messages(StoredContextMessagesListRequest {
                session_id,
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(result.messages.is_empty());
    }
}
