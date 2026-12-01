use super::*;
use crate::{
    config::GooseMode,
    session::session_manager::{StoredInstructions, StoredMessage},
    session::SessionType,
};
use serde_json::{json, Value};

struct Fixture {
    _dir: tempfile::TempDir,
    sm: SessionManager,
    id: String,
}

impl Fixture {
    async fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let sm = SessionManager::new(dir.path().to_owned());
        let session = sm
            .create_session(
                dir.path().to_owned(),
                "edit".into(),
                SessionType::User,
                GooseMode::default(),
            )
            .await
            .unwrap();
        for message in [
            Message::user().with_text("kickoff"),
            Message::assistant().with_text("first"),
            Message::assistant().with_text("second"),
        ] {
            sm.add_message(&session.id, &message).await.unwrap();
        }
        Self {
            _dir: dir,
            sm,
            id: session.id,
        }
    }
    async fn rows(&self) -> Vec<StoredMessage> {
        self.sm
            .list_stored_messages(&self.id, None, 100)
            .await
            .unwrap()
            .messages
    }
    async fn pool(&self) -> SqlitePool {
        self.sm.storage().pool().await.unwrap().clone()
    }
    async fn batch(
        &self,
        edit: StoredContextEdit,
    ) -> Result<StoredContextEditOutcome, EditFailure> {
        self.run(&self.id, edit).await
    }
    async fn run(
        &self,
        session: &str,
        edit: StoredContextEdit,
    ) -> Result<StoredContextEditOutcome, EditFailure> {
        self.sm.edit_stored_context(session, edit).await
    }
    async fn ops(
        &self,
        operations: Vec<ContextEditOperation>,
    ) -> Result<StoredContextEditOutcome, EditFailure> {
        self.batch(StoredContextEdit {
            operations,
            instructions: None,
        })
        .await
    }
    async fn instructions(&self) -> StoredInstructions {
        self.sm.read_stored_instructions(&self.id).await.unwrap()
    }
}

fn message(text: &str) -> EditableMessage {
    EditableMessage {
        role: Role::Assistant,
        content: vec![MessageContent::text(text)],
        user_visible: true,
        agent_visible: true,
    }
}

fn instructions(override_text: Option<&str>, extras: &[(&str, &str)]) -> ContextInstructions {
    ContextInstructions {
        system_prompt_override: override_text.map(str::to_owned),
        system_prompt_extras: extras
            .iter()
            .map(|(key, text)| ContextInstructionExtra {
                key: (*key).into(),
                text: (*text).into(),
            })
            .collect(),
    }
}

#[tokio::test]
async fn context_edit_rolls_back_and_preserves_retained_identity() {
    let f = Fixture::new().await;
    let before = f.rows().await;
    let pool = f.pool().await;
    sqlx::query("CREATE TRIGGER refuse_context_edit BEFORE UPDATE ON sessions BEGIN SELECT RAISE(ABORT, 'fixture'); END").execute(&pool).await.unwrap();
    let result = f
        .batch(StoredContextEdit {
            operations: vec![
                ContextEditOperation::Remove {
                    reference: before[2].reference.clone(),
                },
                ContextEditOperation::Replace {
                    reference: before[1].reference.clone(),
                    message: message("edited"),
                },
            ],
            instructions: Some(instructions(Some("new"), &[])),
        })
        .await;
    assert!(matches!(
        result,
        Err(EditFailure::NotCommitted(EditError::Storage(_)))
    ));
    let after = f.rows().await;
    assert_eq!(after.len(), before.len());
    for (old, new) in before.iter().zip(after) {
        assert_eq!(old.reference, new.reference);
        assert_eq!(old.message, new.message);
    }
    assert!(f.instructions().await.system_prompt_override.is_none());
}

#[tokio::test]
async fn sequential_operations_preserve_occurrences_and_native_metadata() {
    let f = Fixture::new().await;
    f.sm.add_message(&f.id, &Message::assistant().with_text("remove"))
        .await
        .unwrap();
    let rows = f.rows().await;
    let refs: Vec<_> = rows.iter().map(|row| row.reference.clone()).collect();
    let pool = f.pool().await;
    let metadata = json!({"userVisible":true,"agentVisible":true,"opaque":{"number":1},"operations":{"compaction":{"lineage":{"inputReferences":[refs[3]],"kind":"manual"}}}}).to_string();
    sqlx::query("UPDATE messages SET message_id = 'duplicate', timestamp = '2001-01-01 00:00:00' WHERE session_id = ?").bind(&f.id).execute(&pool).await.unwrap();
    sqlx::query(
        "UPDATE messages SET message_id = NULL, created_timestamp = 4102444800 WHERE id = ?",
    )
    .bind(&refs[2])
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query("UPDATE messages SET metadata_json = ? WHERE id = ?")
        .bind(&metadata)
        .bind(&refs[1])
        .execute(&pool)
        .await
        .unwrap();
    let identities: Vec<(i64, Option<String>, i64, String)> = sqlx::query_as("SELECT id, message_id, created_timestamp, timestamp FROM messages WHERE session_id = ? ORDER BY message_order, id").bind(&f.id).fetch_all(&pool).await.unwrap();
    let receipt = f
        .ops(vec![
            ContextEditOperation::Insert {
                before: Some(refs[1].clone()),
                message: message("inserted"),
            },
            ContextEditOperation::Insert {
                before: Some(refs[1].clone()),
                message: message("inserted next"),
            },
            ContextEditOperation::Move {
                reference: refs[2].clone(),
                before: Some(refs[1].clone()),
            },
            ContextEditOperation::Replace {
                reference: refs[1].clone(),
                message: message("edited"),
            },
            ContextEditOperation::Move {
                reference: format!("000{}", refs[1]),
                before: Some(refs[1].clone()),
            },
            ContextEditOperation::Remove {
                reference: refs[3].clone(),
            },
            ContextEditOperation::Insert {
                before: None,
                message: message("last"),
            },
        ])
        .await
        .unwrap();
    assert_eq!(
        &receipt.results[2..6],
        &[
            refs[2].clone(),
            refs[1].clone(),
            refs[1].clone(),
            refs[3].clone()
        ]
    );
    let final_rows = f.rows().await;
    let expected = vec![
        refs[0].clone(),
        receipt.results[0].clone(),
        receipt.results[1].clone(),
        refs[2].clone(),
        refs[1].clone(),
        receipt.results[6].clone(),
    ];
    assert_eq!(
        final_rows
            .iter()
            .map(|row| row.reference.clone())
            .collect::<Vec<_>>(),
        expected
    );
    assert_eq!(
        final_rows.iter().map(|row| row.order).collect::<Vec<_>>(),
        vec![0, 1, 2, 3, 4, 5]
    );
    for identity in identities.iter().take(3) {
        let current: (i64, Option<String>, i64, String) = sqlx::query_as(
            "SELECT id, message_id, created_timestamp, timestamp FROM messages WHERE id = ?",
        )
        .bind(identity.0)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(&current, identity);
    }
    let raw: String = sqlx::query_scalar("SELECT metadata_json FROM messages WHERE id = ?")
        .bind(&refs[1])
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(raw, metadata);
    assert_eq!(
        final_rows[4].message.content,
        vec![MessageContent::text("edited")]
    );
    for index in [1, 2, 5] {
        assert!(final_rows[index]
            .message
            .id
            .as_deref()
            .unwrap()
            .starts_with("msg_"));
        assert!(final_rows[index].message.created >= 4102444800);
    }
    f.sm.add_message(&f.id, &Message::assistant().with_text("native append"))
        .await
        .unwrap();
    let appended = f.rows().await;
    assert_eq!(appended.last().unwrap().order, 6);
    assert!(appended.last().unwrap().message.created >= 4102444800);
    assert_eq!(
        appended[..6]
            .iter()
            .map(|row| row.reference.clone())
            .collect::<Vec<_>>(),
        expected
    );
}

#[tokio::test]
async fn instructions_replace_both_fields_atomically_in_order() {
    let f = Fixture::new().await;
    f.batch(StoredContextEdit {
        operations: vec![],
        instructions: Some(instructions(Some(""), &[("z", "last"), ("a", "first")])),
    })
    .await
    .unwrap();
    let stored = f.instructions().await;
    assert_eq!(stored.system_prompt_override.as_deref(), Some(""));
    let keys: Vec<_> = stored
        .system_prompt_extras
        .keys()
        .map(String::as_str)
        .collect();
    assert_eq!(keys, vec!["z", "a"]);
    let before = f.rows().await;
    let duplicate = f
        .batch(StoredContextEdit {
            operations: vec![ContextEditOperation::Remove {
                reference: before[1].reference.clone(),
            }],
            instructions: Some(instructions(None, &[("x", "1"), ("x", "2")])),
        })
        .await;
    assert!(matches!(
        duplicate,
        Err(EditFailure::NotCommitted(
            EditError::DuplicateInstructionKey
        ))
    ));
    assert_eq!(f.rows().await.len(), before.len());
    assert_eq!(
        f.instructions().await.system_prompt_override.as_deref(),
        Some("")
    );
    f.ops(vec![ContextEditOperation::Replace {
        reference: before[1].reference.clone(),
        message: message("only body"),
    }])
    .await
    .unwrap();
    assert_eq!(
        f.instructions().await.system_prompt_extras,
        stored.system_prompt_extras
    );
    f.batch(StoredContextEdit {
        operations: vec![],
        instructions: Some(instructions(None, &[])),
    })
    .await
    .unwrap();
    let cleared = f.instructions().await;
    assert!(cleared.system_prompt_override.is_none() && cleared.system_prompt_extras.is_empty());
    assert!(matches!(
        f.ops(vec![]).await,
        Err(EditFailure::NotCommitted(EditError::EmptyBatch))
    ));
}

#[tokio::test]
async fn invalid_targets_and_sequential_retirement_do_not_write() {
    let f = Fixture::new().await;
    let rows = f.rows().await;
    for reference in ["0", "-1", "x", "9223372036854775808"] {
        assert!(matches!(
            f.ops(vec![ContextEditOperation::Remove {
                reference: reference.into()
            }])
            .await,
            Err(EditFailure::NotCommitted(EditError::InvalidReference))
        ));
    }
    let other_session =
        f.sm.create_session(
            f._dir.path().to_owned(),
            "other".into(),
            SessionType::User,
            GooseMode::default(),
        )
        .await
        .unwrap();
    let wrong = f
        .run(
            &other_session.id,
            StoredContextEdit {
                operations: vec![ContextEditOperation::Remove {
                    reference: rows[0].reference.clone(),
                }],
                instructions: None,
            },
        )
        .await;
    assert!(matches!(
        wrong,
        Err(EditFailure::NotCommitted(EditError::MessageNotFound(_)))
    ));
    for operations in [
        vec![
            ContextEditOperation::Remove {
                reference: rows[1].reference.clone(),
            },
            ContextEditOperation::Replace {
                reference: rows[1].reference.clone(),
                message: message("lost"),
            },
        ],
        vec![ContextEditOperation::Insert {
            before: Some("9223372036854775807".into()),
            message: message("lost"),
        }],
    ] {
        assert!(matches!(
            f.ops(operations).await,
            Err(EditFailure::NotCommitted(EditError::MessageNotFound(_)))
        ));
    }
    assert_eq!(f.rows().await.len(), rows.len());
    let missing = f
        .run(
            "absent",
            StoredContextEdit {
                operations: vec![ContextEditOperation::Remove {
                    reference: rows[0].reference.clone(),
                }],
                instructions: None,
            },
        )
        .await;
    assert!(matches!(
        missing,
        Err(EditFailure::NotCommitted(EditError::SessionNotFound))
    ));
}

#[tokio::test]
async fn archived_bodies_are_not_decoded_for_ordering_or_instructions() {
    for role in ["assistant", "unsupported"] {
        let f = Fixture::new().await;
        f.sm.add_message(&f.id, &Message::user().with_text("current"))
            .await
            .unwrap();
        let rows = f.rows().await;
        let pool = f.pool().await;
        sqlx::query(
            "UPDATE messages SET role = ?, content_json = 'secret invalid body' WHERE id = ?",
        )
        .bind(role)
        .bind(&rows[1].reference)
        .execute(&pool)
        .await
        .unwrap();
        f.batch(StoredContextEdit {
            operations: vec![],
            instructions: Some(instructions(None, &[])),
        })
        .await
        .unwrap();
        f.ops(vec![ContextEditOperation::Move {
            reference: rows[1].reference.clone(),
            before: Some(rows[0].reference.clone()),
        }])
        .await
        .unwrap();
        let unchanged: (String, String) =
            sqlx::query_as("SELECT role, content_json FROM messages WHERE id = ?")
                .bind(&rows[1].reference)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(unchanged, (role.into(), "secret invalid body".into()));
        let error = f
            .ops(vec![ContextEditOperation::Remove {
                reference: rows[1].reference.clone(),
            }])
            .await
            .unwrap_err();
        assert!(
            matches!(&error, EditFailure::NotCommitted(EditError::StoredMessage {reference,..}) if reference == &rows[1].reference)
        );
        assert!(!error.to_string().contains("secret"));
    }
}

#[tokio::test]
async fn visibility_changes_patch_valid_metadata_and_refuse_unsafe_patches() {
    let f = Fixture::new().await;
    let reference = f.rows().await[1].reference.clone();
    let pool = f.pool().await;
    let valid = json!({"userVisible":true,"agentVisible":true,"opaque":[1,null],"operations":{"compaction":{"lineage":{"inputReferences":["123"]}}}}).to_string();
    for raw in [
        None,
        Some("null"),
        Some(valid.as_str()),
        Some("broken"),
        Some("[]"),
        Some("{\"inference\":false}"),
    ] {
        sqlx::query("UPDATE messages SET metadata_json = ? WHERE id = ?")
            .bind(raw)
            .bind(&reference)
            .execute(&pool)
            .await
            .unwrap();
        f.ops(vec![ContextEditOperation::Replace {
            reference: reference.clone(),
            message: message("unchanged flags"),
        }])
        .await
        .unwrap();
        let preserved: Option<String> =
            sqlx::query_scalar("SELECT metadata_json FROM messages WHERE id = ?")
                .bind(&reference)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(preserved.as_deref(), raw);
        let mut changed = message("changed flags");
        changed.user_visible = false;
        let result = f
            .ops(vec![ContextEditOperation::Replace {
                reference: reference.clone(),
                message: changed,
            }])
            .await;
        if matches!(raw, None | Some("null")) || raw == Some(valid.as_str()) {
            result.unwrap();
            let patched: String =
                sqlx::query_scalar("SELECT metadata_json FROM messages WHERE id = ?")
                    .bind(&reference)
                    .fetch_one(&pool)
                    .await
                    .unwrap();
            let patched: Value = serde_json::from_str(&patched).unwrap();
            assert_eq!(patched["userVisible"], false);
            assert_eq!(patched["agentVisible"], true);
            if raw == Some(valid.as_str()) {
                let mut expected: Value = serde_json::from_str(&valid).unwrap();
                expected["userVisible"] = json!(false);
                assert_eq!(patched, expected);
            }
        } else {
            assert!(matches!(
                result,
                Err(EditFailure::NotCommitted(EditError::StoredMetadata(_)))
            ));
            let stored = f.sm.read_stored_message(&f.id, &reference).await.unwrap();
            assert_eq!(
                stored.message.content,
                vec![MessageContent::text("unchanged flags")]
            );
            let preserved: Option<String> =
                sqlx::query_scalar("SELECT metadata_json FROM messages WHERE id = ?")
                    .bind(&reference)
                    .fetch_one(&pool)
                    .await
                    .unwrap();
            assert_eq!(preserved.as_deref(), raw);
        }
    }
}

#[tokio::test]
async fn deferred_commit_failure_is_unsettled_and_connection_is_retired() {
    let f = Fixture::new().await;
    let pool = f.pool().await;
    let foreign_keys: i64 = sqlx::query_scalar("PRAGMA foreign_keys")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(foreign_keys, 1);
    sqlx::query("CREATE TABLE commit_failure (parent TEXT REFERENCES sessions(id) DEFERRABLE INITIALLY DEFERRED)").execute(&pool).await.unwrap();
    sqlx::query("CREATE TRIGGER fail_commit AFTER UPDATE ON sessions BEGIN INSERT INTO commit_failure VALUES ('absent'); END").execute(&pool).await.unwrap();
    let result = f
        .batch(StoredContextEdit {
            operations: vec![],
            instructions: Some(instructions(Some("uncommitted"), &[])),
        })
        .await;
    assert!(matches!(
        result,
        Err(EditFailure::Unsettled { cleanup: None, .. })
    ));
    assert!(f.instructions().await.system_prompt_override.is_none());
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM commit_failure")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(count, 0);
    assert_eq!(f.rows().await.len(), 3);
}
