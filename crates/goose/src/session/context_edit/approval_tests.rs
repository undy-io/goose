use super::*;
use crate::config::GooseMode;
use crate::permission::Permission;
use crate::session::SessionType;
use goose_agent::tool_approval::confirmation_response_message;
use goose_agent::tool_call_state::{request_executable, EXECUTABLE_KEY};
use rmcp::model::{CallToolRequestParams, CallToolResult};
use serde_json::json;

struct Store {
    _dir: tempfile::TempDir,
    manager: SessionManager,
    session: String,
    refs: Vec<String>,
}

impl Store {
    async fn new(messages: Vec<Message>) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let manager = SessionManager::new(dir.path().to_owned());
        let session = manager
            .create_session(
                dir.path().to_owned(),
                "approval edit".into(),
                SessionType::User,
                GooseMode::default(),
            )
            .await
            .unwrap();
        for message in messages {
            manager.add_message(&session.id, &message).await.unwrap();
        }
        let refs = manager
            .list_stored_messages(&session.id, None, 100)
            .await
            .unwrap()
            .messages
            .into_iter()
            .map(|row| row.reference)
            .collect();
        Self {
            _dir: dir,
            manager,
            session: session.id,
            refs,
        }
    }

    async fn read(&self, index: usize) -> Message {
        self.manager
            .read_stored_message(&self.session, &self.refs[index])
            .await
            .unwrap()
            .message
    }

    async fn edit(
        &self,
        operations: Vec<ContextEditOperation>,
    ) -> Result<StoredContextEditOutcome, EditFailure> {
        self.manager
            .edit_stored_context(
                &self.session,
                StoredContextEdit {
                    operations,
                    instructions: None,
                },
            )
            .await
    }

    fn remove(&self, index: usize) -> ContextEditOperation {
        ContextEditOperation::Remove {
            reference: self.refs[index].clone(),
        }
    }

    fn replace(&self, index: usize, message: Message) -> ContextEditOperation {
        ContextEditOperation::Replace {
            reference: self.refs[index].clone(),
            message: editable(message),
        }
    }

    fn shift(&self, index: usize, before: Option<usize>) -> ContextEditOperation {
        ContextEditOperation::Move {
            reference: self.refs[index].clone(),
            before: before.map(|i| self.refs[i].clone()),
        }
    }
}

fn editable(message: Message) -> EditableMessage {
    let user_visible = message.is_user_visible();
    let agent_visible = message.is_agent_visible();
    EditableMessage {
        role: message.role,
        user_visible,
        agent_visible,
        content: message.content,
    }
}

fn call(id: &str, name: &str, executable: Option<bool>) -> Message {
    let meta = executable.map(|value| json!({EXECUTABLE_KEY: value}));
    Message::assistant().with_tool_request_with_metadata(
        id,
        Ok(CallToolRequestParams::new(name.to_owned())),
        None,
        meta,
    )
}

fn prompt(id: &str) -> Message {
    Message::assistant().with_action_required(id, "tool".into(), Default::default(), None)
}

fn answer(id: &str, permission: Permission) -> Message {
    confirmation_response_message(id, permission)
}

fn result(id: &str) -> Message {
    Message::user().with_tool_response(id, Ok(CallToolResult::success(vec![])))
}

fn decision(message: &Message, block: usize) -> Option<bool> {
    request_executable(message.content[block].as_tool_request().unwrap())
}

fn stale(result: Result<StoredContextEditOutcome, EditFailure>) -> Vec<StaleApproval> {
    match result {
        Err(EditFailure::NotCommitted(EditError::StaleApprovals(records))) => records,
        other => panic!("expected stale approvals, got {other:?}"),
    }
}

fn stale_refs(result: Result<StoredContextEditOutcome, EditFailure>) -> Vec<String> {
    stale(result)
        .into_iter()
        .map(|record| record.reference.unwrap())
        .collect()
}

#[tokio::test]
async fn changed_or_role_changed_answered_call_requires_all_approval_records_removed() {
    for role_change in [false, true] {
        let store = Store::new(vec![
            Message::user().with_text("kickoff"),
            call("call", "tool", Some(true)),
            prompt("call"),
            answer("call", Permission::AllowOnce),
            result("call"),
        ])
        .await;
        let original = store.read(1).await;
        let mut changed = call(
            "call",
            if role_change { "tool" } else { "changed" },
            Some(true),
        );
        if role_change {
            changed.role = Role::User;
        }
        let records = stale(store.edit(vec![store.replace(1, changed.clone())]).await);
        assert_eq!(
            records
                .iter()
                .map(|row| row.reference.as_ref().unwrap())
                .collect::<Vec<_>>(),
            vec![&store.refs[2], &store.refs[3]]
        );
        assert!(records
            .iter()
            .all(|row| row.tool_call_id == "call" && row.operation_index.is_none()));
        assert_eq!(store.read(1).await, original);
        let records = stale(
            store
                .edit(vec![store.replace(1, changed.clone()), store.remove(3)])
                .await,
        );
        assert_eq!(records[0].reference.as_ref(), Some(&store.refs[2]));
        let outcome = store
            .edit(vec![
                store.replace(1, changed),
                store.remove(2),
                store.remove(3),
            ])
            .await
            .unwrap();
        assert_eq!(outcome.retire_confirmation_ids(), ["call"]);
        assert_eq!(decision(&store.read(1).await, 0), None);
        assert_eq!(store.read(4).await.content, result("call").content);
    }
}

#[tokio::test]
async fn explicit_artifact_retirement_clears_true_and_false_without_rebinding_ban() {
    for executable in [true, false] {
        let store = Store::new(vec![
            Message::user().with_text("kickoff"),
            call("call", "tool", Some(executable)),
            prompt("call"),
            answer("call", Permission::AllowOnce),
            result("call"),
        ])
        .await;
        let outcome = store.edit(vec![store.remove(3)]).await.unwrap();
        assert_eq!(outcome.retire_confirmation_ids(), ["call"]);
        assert_eq!(decision(&store.read(1).await, 0), None);
        assert_eq!(store.read(2).await.content, prompt("call").content);
        assert_eq!(store.read(4).await.content, result("call").content);
    }
    let store = Store::new(vec![
        call("call", "tool", Some(true)),
        prompt("call"),
        answer("call", Permission::AllowOnce),
    ])
    .await;
    store
        .edit(vec![store.replace(2, answer("call", Permission::DenyOnce))])
        .await
        .unwrap();
    assert_eq!(decision(&store.read(0).await, 0), None);
    assert_eq!(store.read(1).await.content, prompt("call").content);
}

#[tokio::test]
async fn retained_requests_follow_occurrences_and_ignore_caller_execution_keys() {
    let mut requests = call("allow", "tool", Some(true));
    requests
        .content
        .extend(call("block", "tool", Some(false)).content);
    let store = Store::new(vec![
        Message::user().with_text("old"),
        requests,
        Message::user().with_text("current"),
    ])
    .await;
    let outcome = store.edit(vec![store.shift(1, None)]).await.unwrap();
    assert_eq!(outcome.retire_confirmation_ids(), ["allow", "block"]);
    let moved = store.read(1).await;
    assert_eq!(
        (decision(&moved, 0), decision(&moved, 1)),
        (Some(true), Some(false))
    );
    let mut shifted = Message::assistant().with_text("before");
    shifted
        .content
        .extend(call("block", "tool", Some(true)).content);
    shifted = shifted.with_text("middle");
    shifted
        .content
        .extend(call("allow", "tool", Some(false)).content);
    store.edit(vec![store.replace(1, shifted)]).await.unwrap();
    let shifted = store.read(1).await;
    assert_eq!(
        (decision(&shifted, 1), decision(&shifted, 3)),
        (Some(false), Some(true))
    );
    let outcome = store
        .edit(vec![ContextEditOperation::Insert {
            before: None,
            message: editable(call("new", "tool", Some(true))),
        }])
        .await
        .unwrap();
    let inserted = store
        .manager
        .read_stored_message(&store.session, &outcome.results[0])
        .await
        .unwrap()
        .message;
    assert_eq!(decision(&inserted, 0), None);
}

#[tokio::test]
async fn retirement_does_not_reset_historical_duplicate_outside_native_domains() {
    let store = Store::new(vec![
        Message::user().with_text("old"),
        call("call", "tool", Some(true)),
        prompt("call"),
        answer("call", Permission::AllowOnce),
        Message::user().with_text("current"),
        call("call", "tool", Some(false)),
        prompt("call"),
        answer("call", Permission::AllowOnce),
        result("call"),
    ])
    .await;
    let historical = store.read(1).await;
    let outcome = store.edit(vec![store.remove(7)]).await.unwrap();
    assert_eq!(outcome.retire_confirmation_ids(), ["call"]);
    assert_eq!(store.read(1).await, historical);
    assert_eq!(decision(&store.read(5).await, 0), None);
    assert_eq!(store.read(2).await.content, prompt("call").content);
}

#[tokio::test]
async fn newly_exposed_unchecked_call_needs_cleanup_but_checked_replay_keeps_decision() {
    for executable in [None, Some(true)] {
        let store = Store::new(vec![
            Message::user().with_text("kickoff"),
            call("call", "tool", executable),
            prompt("call"),
            answer("call", Permission::AllowOnce),
            result("call"),
        ])
        .await;
        let edit = store.edit(vec![store.remove(4)]).await;
        if executable.is_none() {
            let records = stale(edit);
            assert_eq!(records.len(), 2);
            assert_eq!(records[0].reference.as_ref(), Some(&store.refs[2]));
            assert_eq!(store.read(4).await.content, result("call").content);
            store
                .edit(vec![store.remove(4), store.remove(2), store.remove(3)])
                .await
                .unwrap();
        } else {
            assert!(edit.unwrap().retire_confirmation_ids().is_empty());
        }
        assert_eq!(decision(&store.read(1).await, 0), executable);
    }
}

#[test_case::test_case(false; "blocked decision")]
#[test_case::test_case(true; "allowed decision")]
#[tokio::test]
async fn sequential_edits_check_exposure_after_answer_retirement(executable: bool) {
    let store = Store::new(vec![
        Message::user().with_text("old"),
        call("call", "old_tool", Some(true)),
        prompt("call"),
        answer("call", Permission::AlwaysAllow),
        result("call"),
        Message::user().with_text("current"),
        call("call", "current_tool", Some(executable)),
        prompt("call"),
        answer("call", Permission::DenyOnce),
        Message::user().with_tool_response(
            "call",
            Ok(CallToolResult::error(vec![
                rmcp::model::ContentBlock::text("declined"),
            ])),
        ),
    ])
    .await;
    store
        .edit(vec![store.remove(5), store.remove(1), store.remove(4)])
        .await
        .unwrap();
    let before = store
        .manager
        .get_session(&store.session, true)
        .await
        .unwrap();
    let reopen = || vec![store.remove(8), store.remove(9)];
    assert_eq!(
        stale_refs(store.edit(reopen()).await),
        vec![
            store.refs[2].clone(),
            store.refs[3].clone(),
            store.refs[7].clone(),
        ]
    );
    let after = store
        .manager
        .get_session(&store.session, true)
        .await
        .unwrap();
    assert_eq!(after.conversation, before.conversation);
    assert_eq!(
        after.stored_message_references,
        before.stored_message_references
    );
    assert_eq!(decision(&store.read(6).await, 0), Some(executable));
    let mut corrected = reopen();
    corrected.extend([store.remove(2), store.remove(3), store.remove(7)]);
    let receipt = store.edit(corrected).await.unwrap();
    assert_eq!(receipt.retire_confirmation_ids(), ["call"]);
    assert_eq!(decision(&store.read(6).await, 0), None);
}

#[tokio::test]
async fn native_scope_selection_skips_tool_response_candidates_and_supports_no_kickoff() {
    for kickoff in [
        Some(Message::user().with_text("visible")),
        Some(
            Message::user()
                .with_text("agent only")
                .with_visibility(false, true),
        ),
        None,
    ] {
        let mut messages: Vec<_> = kickoff.into_iter().collect();
        let call_index = messages.len();
        messages.extend([
            call("call", "tool", Some(false)),
            prompt("call"),
            answer("call", Permission::AllowOnce),
            result("call"),
        ]);
        let store = Store::new(messages).await;
        let outcome = store
            .edit(vec![store.remove(call_index + 2)])
            .await
            .unwrap();
        assert_eq!(outcome.retire_confirmation_ids(), ["call"]);
        assert_eq!(decision(&store.read(call_index).await, 0), None);
        assert_eq!(
            store.read(call_index + 1).await.content,
            prompt("call").content
        );
        assert_eq!(
            store.read(call_index + 3).await.content,
            result("call").content
        );
    }
}

#[tokio::test]
async fn same_domain_approval_reorder_retires_cache_but_preserves_decision() {
    let store = Store::new(vec![
        Message::user().with_text("kickoff"),
        call("call", "tool", Some(true)),
        prompt("call"),
        answer("call", Permission::AllowOnce),
        answer("call", Permission::DenyOnce),
    ])
    .await;
    let outcome = store.edit(vec![store.shift(3, None)]).await.unwrap();
    assert_eq!(outcome.retire_confirmation_ids(), ["call"]);
    assert_eq!(decision(&store.read(1).await, 0), Some(true));
    assert_eq!(
        store.read(3).await.content,
        answer("call", Permission::AllowOnce).content
    );
}

#[tokio::test]
async fn entering_history_rejects_only_stale_records_and_preserves_current_prompt() {
    for executable in [None, Some(false)] {
        let store = Store::new(vec![
            Message::user().with_text("old"),
            call("call", "old_tool", Some(true)),
            prompt("call"),
            answer("call", Permission::AllowOnce),
            result("call"),
            Message::user().with_text("current"),
            call("call", "current_tool", executable),
            prompt("call"),
        ])
        .await;
        let merge = || vec![store.remove(5), store.remove(1), store.remove(4)];
        let records = stale_refs(store.edit(merge()).await);
        assert_eq!(records, vec![store.refs[2].clone(), store.refs[3].clone()]);
        assert_eq!(decision(&store.read(6).await, 0), executable);
        assert_eq!(store.read(5).await.as_concat_text(), "current");
        assert_eq!(
            store.read(1).await.content,
            call("call", "old_tool", Some(true)).content
        );
        let mut cleanup = merge();
        cleanup.extend([store.remove(2), store.remove(3)]);
        let outcome = store.edit(cleanup).await.unwrap();
        assert!(outcome.retire_confirmation_ids().is_empty());
        assert_eq!(decision(&store.read(6).await, 0), executable);
        assert_eq!(store.read(7).await.content, prompt("call").content);
    }
}

#[tokio::test]
async fn entering_false_request_requires_cleanup_after_answer_retirement() {
    let store = Store::new(vec![
        Message::user().with_text("old"),
        call("call", "tool", Some(false)),
        prompt("call"),
        Message::user().with_text("current"),
        answer("call", Permission::AllowOnce),
    ])
    .await;
    let carry = || vec![store.shift(1, None), store.shift(2, None)];
    assert_eq!(
        stale_refs(store.edit(carry()).await),
        vec![store.refs[4].clone()]
    );
    assert_eq!(decision(&store.read(1).await, 0), Some(false));
    let cleanup = || {
        let mut operations = carry();
        operations.push(store.remove(4));
        operations
    };
    assert_eq!(
        stale_refs(store.edit(cleanup()).await),
        vec![store.refs[2].clone()]
    );
    assert_eq!(decision(&store.read(1).await, 0), Some(false));
    assert_eq!(
        store.read(4).await.content,
        answer("call", Permission::AllowOnce).content
    );
    let mut cleanup = cleanup();
    cleanup.push(store.remove(2));
    let outcome = store.edit(cleanup).await.unwrap();
    assert_eq!(outcome.retire_confirmation_ids(), ["call"]);
    assert_eq!(decision(&store.read(1).await, 0), None);
    assert!(store
        .manager
        .read_stored_message(&store.session, &store.refs[2])
        .await
        .is_err());

    let carried = Store::new(vec![
        Message::user().with_text("old"),
        call("call", "tool", Some(false)),
        prompt("call"),
        answer("call", Permission::AllowOnce),
        Message::user().with_text("current"),
    ])
    .await;
    carried
        .edit(vec![
            carried.shift(1, None),
            carried.shift(2, None),
            carried.shift(3, None),
        ])
        .await
        .unwrap();
    assert_eq!(decision(&carried.read(1).await, 0), Some(false));
    assert_eq!(
        carried.read(3).await.content,
        answer("call", Permission::AllowOnce).content
    );
}

#[tokio::test]
async fn explicit_revocation_is_applied_before_checking_incoming_history() {
    let store = Store::new(vec![
        Message::user().with_text("old"),
        prompt("call"),
        answer("call", Permission::AllowOnce),
        Message::user().with_text("current"),
        call("call", "tool", Some(true)),
        prompt("call"),
        answer("call", Permission::AllowOnce),
    ])
    .await;
    let revoke = || vec![store.remove(3), store.remove(6)];
    assert_eq!(
        stale_refs(store.edit(revoke()).await),
        vec![store.refs[1].clone(), store.refs[2].clone()]
    );
    assert_eq!(decision(&store.read(4).await, 0), Some(true));
    assert_eq!(
        store.read(6).await.content,
        answer("call", Permission::AllowOnce).content
    );
    let mut cleanup = revoke();
    cleanup.extend([store.remove(1), store.remove(2)]);
    let outcome = store.edit(cleanup).await.unwrap();
    assert_eq!(outcome.retire_confirmation_ids(), ["call"]);
    assert_eq!(decision(&store.read(4).await, 0), None);
    assert_eq!(store.read(5).await.content, prompt("call").content);
}

#[tokio::test]
async fn incoming_history_preserves_authorized_answered_error_and_external_exemptions() {
    for mode in 0..4 {
        let mut current = call("call", "tool", (mode == 0).then_some(true));
        let MessageContent::ToolRequest(request) = &mut current.content[0] else {
            unreachable!()
        };
        if mode == 1 {
            request.tool_call = Err(rmcp::model::ErrorData::invalid_params("invalid call", None));
        } else if mode == 2 {
            request.tool_meta = Some(json!({"goose.external_dispatch":true}));
        }
        let mut messages = vec![
            Message::user().with_text("old"),
            prompt("call"),
            answer("call", Permission::AllowOnce),
            Message::user().with_text("current"),
            current,
        ];
        if mode == 3 {
            messages.push(result("call"));
        }
        let store = Store::new(messages).await;
        let outcome = store.edit(vec![store.remove(3)]).await.unwrap();
        assert_eq!(outcome.retire_confirmation_ids(), ["call"]);
        assert_eq!(
            decision(&store.read(4).await, 0),
            (mode == 0).then_some(true)
        );
        assert_eq!(
            store.read(2).await.content,
            answer("call", Permission::AllowOnce).content
        );
    }
}

#[tokio::test]
async fn explicit_authored_approvals_remain_allowed_but_identical_replacement_is_retained() {
    let store = Store::new(vec![
        Message::user().with_text("old"),
        answer("call", Permission::AllowOnce),
        Message::user().with_text("current"),
        call("call", "tool", None),
        prompt("call"),
    ])
    .await;
    assert_eq!(
        stale_refs(
            store
                .edit(vec![
                    store.remove(2),
                    store.replace(1, answer("call", Permission::AllowOnce))
                ])
                .await
        ),
        vec![store.refs[1].clone()]
    );
    store
        .edit(vec![
            store.remove(2),
            store.replace(1, answer("call", Permission::DenyOnce)),
        ])
        .await
        .unwrap();
    assert_eq!(decision(&store.read(3).await, 0), None);
    assert_eq!(
        store.read(1).await.content,
        answer("call", Permission::DenyOnce).content
    );
    store
        .edit(vec![ContextEditOperation::Insert {
            before: None,
            message: editable(answer("call", Permission::AllowOnce)),
        }])
        .await
        .unwrap();
    assert_eq!(decision(&store.read(3).await, 0), None);
    assert_eq!(store.read(4).await.content, prompt("call").content);
}
