use super::session_manager::{role_to_string, StoredContextError};
use super::SessionManager;
use crate::conversation::message::MessageMetadata;
use crate::conversation::Conversation;
use goose_providers::conversation::token_usage::Usage;
use serde::Serialize;
use sqlx::Connection;

#[derive(Debug, Clone, Copy, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum CompactionKind {
    Proactive,
    Reactive,
    Manual,
    ToolPair,
    Management,
}

#[derive(Debug)]
pub struct StoredContextCompactionOutcome {
    pub reference: String,
    pub input_references: Vec<String>,
}

#[derive(Debug, thiserror::Error)]
pub enum CompactionFailure {
    #[error("context compaction was not committed: {0}")]
    NotCommitted(#[source] anyhow::Error),
    #[error("context compaction settlement is unknown")]
    Unsettled {
        #[source]
        source: anyhow::Error,
        cleanup: Option<sqlx::Error>,
    },
}

#[derive(Debug, Clone)]
pub struct CompactionWrite {
    pub conversation: Conversation,
    pub original_references: Vec<i64>,
    pub input_references: Vec<i64>,
    pub summary_index: usize,
    pub kind: CompactionKind,
}

impl CompactionWrite {
    pub(super) fn validate_output(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.original_references.len() <= self.summary_index
                && self.summary_index < self.conversation.len(),
            "compaction summary must be a new output"
        );
        Ok(())
    }

    pub(crate) fn ensure_output_message_ids(&mut self) {
        for message in &mut self.conversation.messages_mut()[self.original_references.len()..] {
            if message.id.is_none() {
                message.id = Some(format!("msg_{}", uuid::Uuid::new_v4()));
            }
        }
    }
}

impl SessionManager {
    /// The caller retains its paused mutation reservation through storage settlement.
    pub(crate) async fn save_managed_compaction(
        &self,
        session_id: &str,
        write: &mut CompactionWrite,
        prepared_usage: Usage,
    ) -> Result<StoredContextCompactionOutcome, CompactionFailure> {
        write
            .validate_output()
            .map_err(CompactionFailure::NotCommitted)?;
        let pool = self
            .storage()
            .pool()
            .await
            .map_err(CompactionFailure::NotCommitted)?;
        let mut connection = pool
            .acquire()
            .await
            .map_err(|error| CompactionFailure::NotCommitted(error.into()))?;
        let mut tx = connection
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(|error| CompactionFailure::NotCommitted(error.into()))?;
        let mut result = match apply_compaction(&mut tx, session_id, write, Some(prepared_usage))
            .await
        {
            Ok((reference, metadata, created)) => {
                let receipt = StoredContextCompactionOutcome {
                    reference: reference.to_string(),
                    input_references: write.input_references.iter().map(i64::to_string).collect(),
                };
                tx.commit()
                    .await
                    .map(|()| (receipt, metadata, created))
                    .map_err(|error| CompactionFailure::Unsettled {
                        source: error.into(),
                        cleanup: None,
                    })
            }
            Err(error) => match tx.rollback().await {
                Ok(()) => Err(CompactionFailure::NotCommitted(error)),
                Err(rollback) => Err(CompactionFailure::Unsettled {
                    source: anyhow::Error::new(rollback).context(error),
                    cleanup: None,
                }),
            },
        };
        if let Err(CompactionFailure::Unsettled { cleanup, .. }) = &mut result {
            *cleanup = connection.close().await.err();
        }
        let (receipt, metadata, created) = result?;
        let summary = &mut write.conversation.messages_mut()[write.summary_index];
        summary.metadata = metadata;
        summary.created = created;
        Ok(receipt)
    }
}

pub(crate) fn clear_compaction_lineage(metadata: &mut MessageMetadata) {
    let Some(operations) = metadata.operations.as_mut() else {
        return;
    };
    let Some(notes) = operations.get_mut("compaction") else {
        return;
    };
    notes.remove("lineage");
    if notes.is_empty() {
        operations.remove("compaction");
    }
    if operations.is_empty() {
        metadata.operations = None;
    }
}

pub(super) async fn apply_compaction(
    conn: &mut sqlx::SqliteConnection,
    session_id: &str,
    write: &CompactionWrite,
    prepared_usage: Option<Usage>,
) -> anyhow::Result<(i64, MessageMetadata, i64)> {
    let tool_pair = matches!(write.kind, CompactionKind::ToolPair);
    let original_count = write.original_references.len();
    let answered = super::durable_tool_metadata::answered_tool_ids(write.conversation.messages());
    for ((message, answered), reference) in write
        .conversation
        .messages()
        .iter()
        .zip(&answered)
        .zip(&write.original_references)
    {
        let stored_metadata: Option<Option<String>> = sqlx::query_scalar(
            "SELECT metadata_json FROM messages WHERE session_id = ? AND id = ?",
        )
        .bind(session_id)
        .bind(reference)
        .fetch_optional(&mut *conn)
        .await?;
        let mut metadata = stored_metadata
            .ok_or(StoredContextError::MessageNotFound)?
            .and_then(|json| serde_json::from_str::<MessageMetadata>(&json).ok())
            .unwrap_or_default();
        metadata.agent_visible = message.metadata.agent_visible;
        if !tool_pair && !super::durable_tool_metadata::retains_advertised_tools(message, answered)
        {
            super::durable_tool_metadata::clear_advertised_tools(&mut metadata);
        }
        sqlx::query("UPDATE messages SET metadata_json = ? WHERE id = ?")
            .bind(serde_json::to_string(&metadata)?)
            .bind(reference)
            .execute(&mut *conn)
            .await?;
    }
    let mut next_order: i64 = sqlx::query_scalar(
        "SELECT COALESCE(MAX(message_order), -1) + 1 FROM messages WHERE session_id = ?",
    )
    .bind(session_id)
    .fetch_one(&mut *conn)
    .await?;
    let mut latest = if tool_pair {
        sqlx::query_scalar::<_, Option<i64>>(
            "SELECT MAX(created_timestamp) FROM messages WHERE session_id = ?",
        )
        .bind(session_id)
        .fetch_one(&mut *conn)
        .await?
    } else {
        None
    };
    let mut committed_summary = None;
    for (index, (message, answered)) in write
        .conversation
        .messages()
        .iter()
        .zip(&answered)
        .enumerate()
        .skip(original_count)
    {
        let mut metadata = super::durable_tool_metadata::metadata_for_storage(message, answered);
        let created = message.created.max(latest.unwrap_or(message.created));
        let inserted = sqlx::query(
            "INSERT INTO messages (message_id, session_id, role, content_json, created_timestamp, metadata_json, message_order) VALUES (?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(&message.id).bind(session_id).bind(role_to_string(&message.role))
        .bind(serde_json::to_string(&message.content)?).bind(created)
        .bind(serde_json::to_string(&metadata)?).bind(next_order)
        .execute(&mut *conn).await?;
        if index == write.summary_index {
            let reference = inserted.last_insert_rowid();
            metadata.set_operation_note(
                "compaction",
                "lineage",
                serde_json::json!({
                    "kind": write.kind,
                    "inputs": write.input_references.iter().map(i64::to_string).collect::<Vec<_>>(),
                    "summary": reference.to_string(),
                }),
            );
            sqlx::query("UPDATE messages SET metadata_json = ? WHERE id = ?")
                .bind(serde_json::to_string(&metadata)?)
                .bind(reference)
                .execute(&mut *conn)
                .await?;
            committed_summary = Some((reference, metadata, created));
        }
        if tool_pair {
            latest = Some(created);
        }
        next_order += 1;
    }
    update_compaction_usage(conn, session_id, prepared_usage).await?;
    Ok(committed_summary.unwrap())
}

pub(super) async fn update_compaction_usage(
    conn: &mut sqlx::SqliteConnection,
    session_id: &str,
    prepared_usage: Option<Usage>,
) -> anyhow::Result<()> {
    if let Some(usage) = prepared_usage {
        sqlx::query("UPDATE sessions SET total_tokens = ?, input_tokens = ?, output_tokens = ?, cache_read_tokens = ?, cache_write_tokens = ?, updated_at = datetime('now') WHERE id = ?")
            .bind(usage.total_tokens).bind(usage.input_tokens).bind(usage.output_tokens)
            .bind(usage.cache_read_input_tokens).bind(usage.cache_write_input_tokens)
            .bind(session_id).execute(&mut *conn).await?;
    } else {
        sqlx::query("UPDATE sessions SET updated_at = datetime('now') WHERE id = ?")
            .bind(session_id)
            .execute(&mut *conn)
            .await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::GooseMode;
    use crate::conversation::message::Message;
    use crate::session::SessionType;
    use tempfile::TempDir;

    async fn fixture() -> (TempDir, SessionManager, String, CompactionWrite) {
        let root = TempDir::new().unwrap();
        let manager = SessionManager::new(root.path().to_owned());
        let id = manager
            .create_session(
                root.path().to_owned(),
                "managed compaction".into(),
                SessionType::User,
                GooseMode::default(),
            )
            .await
            .unwrap()
            .id;
        manager
            .add_message(&id, &Message::user().with_text("original"))
            .await
            .unwrap();
        sqlx::query("UPDATE messages SET message_id = NULL WHERE session_id = ?")
            .bind(&id)
            .execute(manager.storage().pool().await.unwrap())
            .await
            .unwrap();
        let loaded = manager.get_session(&id, true).await.unwrap();
        let references = loaded.stored_message_references.unwrap();
        let mut conversation = loaded.conversation.unwrap();
        conversation.messages_mut()[0].metadata.agent_visible = false;
        conversation.push(
            Message::user()
                .with_text("summary")
                .with_metadata(MessageMetadata::agent_only().with_compaction_summary()),
        );
        let mut write = CompactionWrite {
            conversation,
            original_references: references.clone(),
            input_references: references,
            summary_index: 1,
            kind: CompactionKind::Management,
        };
        write.ensure_output_message_ids();
        (root, manager, id, write)
    }

    #[tokio::test]
    async fn managed_publication_rolls_back_usage_and_history_then_commits_a_receipt() {
        let (_root, manager, id, mut write) = fixture().await;
        let original_usage = Usage::new(Some(30), Some(10), Some(40));
        manager
            .update(&id)
            .usage(original_usage)
            .apply()
            .await
            .unwrap();
        let prepared = Usage {
            input_tokens: Some(7),
            output_tokens: Some(2),
            total_tokens: Some(9),
            cache_read_input_tokens: Some(3),
            cache_write_input_tokens: Some(1),
        };
        let pool = manager.storage().pool().await.unwrap();
        sqlx::query("CREATE TRIGGER refuse_publication BEFORE UPDATE ON sessions BEGIN SELECT RAISE(FAIL, 'owned usage publication failure'); END")
            .execute(pool).await.unwrap();
        let before = write.conversation.clone();
        let failure = manager
            .save_managed_compaction(&id, &mut write, prepared)
            .await
            .unwrap_err();
        assert!(
            matches!(&failure, CompactionFailure::NotCommitted(error) if error.to_string().contains("owned usage publication failure"))
        );
        assert_eq!(write.conversation.messages(), before.messages());
        let unchanged = manager.get_session(&id, true).await.unwrap();
        assert_eq!(unchanged.usage, original_usage);
        let messages = unchanged.conversation.unwrap();
        assert_eq!(messages.len(), 1);
        assert!(messages.messages()[0].is_agent_visible());
        sqlx::query("DROP TRIGGER refuse_publication")
            .execute(pool)
            .await
            .unwrap();

        let receipt = manager
            .save_managed_compaction(&id, &mut write, prepared)
            .await
            .unwrap();
        assert_eq!(
            receipt.input_references,
            write
                .input_references
                .iter()
                .map(i64::to_string)
                .collect::<Vec<_>>()
        );
        let stored = manager
            .read_stored_message(&id, &receipt.reference)
            .await
            .unwrap();
        assert_eq!(stored.message, write.conversation.messages()[1]);
        assert_eq!(
            stored
                .message
                .metadata
                .operation_note("compaction", "lineage"),
            Some(&serde_json::json!({
                "kind": "management", "inputs": receipt.input_references, "summary": receipt.reference,
            }))
        );
        let committed = manager.get_session(&id, true).await.unwrap();
        assert_eq!(committed.usage, prepared);
        assert_eq!(
            committed.stored_message_references.unwrap()[0],
            write.original_references[0]
        );
        assert!(committed.conversation.unwrap().messages()[0].id.is_none());
    }

    #[tokio::test]
    async fn a_deferred_commit_error_remains_unsettled_without_mutating_the_effect() {
        let (_root, manager, id, mut write) = fixture().await;
        let pool = manager.storage().pool().await.unwrap();
        sqlx::query("CREATE TABLE commit_failure (parent TEXT REFERENCES sessions(id) DEFERRABLE INITIALLY DEFERRED)").execute(pool).await.unwrap();
        sqlx::query("CREATE TRIGGER fail_commit AFTER UPDATE ON sessions BEGIN INSERT INTO commit_failure VALUES ('absent'); END").execute(pool).await.unwrap();
        let before = write.conversation.clone();
        let failure = manager
            .save_managed_compaction(&id, &mut write, Usage::new(Some(5), None, Some(5)))
            .await
            .unwrap_err();
        assert!(matches!(
            failure,
            CompactionFailure::Unsettled { cleanup: None, .. }
        ));
        assert_eq!(write.conversation.messages(), before.messages());
        let unchanged = manager.get_session(&id, true).await.unwrap();
        assert_eq!(unchanged.usage, Usage::default());
        let messages = unchanged.conversation.unwrap();
        assert_eq!(messages.len(), 1);
        assert!(messages.messages()[0].is_agent_visible());
    }
}
