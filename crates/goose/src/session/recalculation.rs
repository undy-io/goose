use std::collections::{HashMap, HashSet};

use anyhow::{Context, Result};
use goose_providers::conversation::token_usage::Usage;
use serde_json::Value;
use sqlx::Connection;

use super::compaction::{
    update_compaction_usage, CompactionFailure, StoredContextCompactionOutcome,
};
use super::session_manager::{
    parse_message_reference, Session, SessionManager, StoredContextError, StoredMessage,
    StoredMessageRow,
};
use crate::conversation::message::{Message, MessageContent, MessageMetadata};

#[derive(Debug, thiserror::Error)]
pub(crate) enum RecalculationStorageError {
    #[error("summary input references must be distinct: {0}")]
    InvalidInputs(String),
    #[error("message occurrence not found in session: {0}")]
    MissingReference(String),
}

pub(crate) struct RecalculationRead {
    pub session: Session,
    pub target: StoredMessage,
    pub raw_target_metadata: Value,
    pub inputs: Vec<StoredMessage>,
    pub visible_context: Vec<(i64, Message)>,
}

pub(crate) struct RecalculationWrite {
    pub reference: i64,
    pub content: Vec<MessageContent>,
    pub metadata: Value,
    pub input_references: Vec<i64>,
}

impl SessionManager {
    pub(crate) async fn read_recalculation_context(
        &self,
        session_id: &str,
        reference: &str,
        input_references: &[String],
    ) -> Result<RecalculationRead> {
        let target_id = parse_message_reference(reference)?;
        let inputs = input_references
            .iter()
            .map(|reference| parse_message_reference(reference))
            .collect::<Result<Vec<_>>>()?;
        let mut required = HashSet::new();
        for id in &inputs {
            if !required.insert(*id) {
                return Err(RecalculationStorageError::InvalidInputs(id.to_string()).into());
            }
        }
        required.insert(target_id);
        let mut tx = self.storage().pool().await?.begin().await?;
        let session = sqlx::query_as::<_, Session>("SELECT * FROM sessions WHERE id = ?")
            .bind(session_id)
            .fetch_optional(&mut *tx)
            .await?
            .ok_or(StoredContextError::SessionNotFound)?;
        let rows = sqlx::query_as::<_, StoredMessageRow>(
            "SELECT id, message_order, role, content_json, created_timestamp, metadata_json, message_id \
             FROM messages WHERE session_id = ? ORDER BY message_order, id",
        )
        .bind(session_id)
        .fetch_all(&mut *tx)
        .await?;
        let target_row = rows
            .iter()
            .find(|row| row.id == target_id)
            .ok_or_else(|| RecalculationStorageError::MissingReference(target_id.to_string()))?;
        let raw_target_metadata = target_row
            .metadata_json
            .as_deref()
            .map(serde_json::from_str::<Value>)
            .transpose()
            .with_context(|| format!("invalid metadata for stored summary {target_id}"))?
            .unwrap_or(Value::Null);
        if !raw_target_metadata.is_null() {
            anyhow::ensure!(
                raw_target_metadata.is_object(),
                "invalid metadata for stored summary {target_id}"
            );
            serde_json::from_value::<MessageMetadata>(raw_target_metadata.clone())
                .with_context(|| format!("invalid metadata for stored summary {target_id}"))?;
        }
        let mut decoded = HashMap::new();
        let mut visible_context = Vec::new();
        for row in rows {
            let selected = required.contains(&row.id);
            let metadata: MessageMetadata = row
                .metadata_json
                .as_deref()
                .and_then(|raw| serde_json::from_str(raw).ok())
                .unwrap_or_default();
            if !selected
                && (!metadata.agent_visible || !matches!(row.role.as_str(), "user" | "assistant"))
            {
                continue;
            }
            let id = row.id;
            let message = row.into_stored()?;
            if message.message.is_agent_visible() {
                visible_context.push((id, message.message.clone()));
            }
            if selected {
                decoded.insert(id, message);
            }
        }
        let mut take = |id: &i64| {
            decoded.get(id).cloned().ok_or_else(|| {
                anyhow::Error::from(RecalculationStorageError::MissingReference(id.to_string()))
            })
        };
        let target = take(&target_id)?;
        let inputs = inputs.iter().map(&mut take).collect::<Result<_>>()?;
        tx.commit().await?;
        Ok(RecalculationRead {
            session,
            target,
            raw_target_metadata,
            inputs,
            visible_context,
        })
    }

    /// The caller owns the paused mutation reservation until publication settles.
    pub(crate) async fn save_recalculated_summary(
        &self,
        session_id: &str,
        write: &RecalculationWrite,
        prepared_usage: Usage,
    ) -> Result<StoredContextCompactionOutcome, CompactionFailure> {
        let content = serde_json::to_string(&write.content)
            .map_err(|error| CompactionFailure::NotCommitted(error.into()))?;
        let metadata = serde_json::to_string(&write.metadata)
            .map_err(|error| CompactionFailure::NotCommitted(error.into()))?;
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
        let applied: Result<_> = async {
            let updated = sqlx::query("UPDATE messages SET content_json = ?, metadata_json = ? WHERE session_id = ? AND id = ?")
                .bind(content).bind(metadata).bind(session_id).bind(write.reference)
                .execute(&mut *tx).await?;
            if updated.rows_affected() != 1 {
                return Err(RecalculationStorageError::MissingReference(write.reference.to_string()).into());
            }
            update_compaction_usage(&mut tx, session_id, Some(prepared_usage)).await?;
            Ok(StoredContextCompactionOutcome {
                reference: write.reference.to_string(),
                input_references: write.input_references.iter().map(i64::to_string).collect(),
            })
        }.await;
        let mut result =
            match applied {
                Ok(receipt) => tx.commit().await.map(|()| receipt).map_err(|error| {
                    CompactionFailure::Unsettled {
                        source: error.into(),
                        cleanup: None,
                    }
                }),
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
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::GooseMode;
    use crate::session::SessionType;

    #[tokio::test]
    async fn selected_reads_and_in_place_publication_preserve_occurrences_and_settlement() {
        let root = tempfile::tempdir().unwrap();
        let manager = SessionManager::new(root.path().to_owned());
        let id = manager
            .create_session(
                root.path().to_owned(),
                "recalculation".into(),
                SessionType::User,
                GooseMode::default(),
            )
            .await
            .unwrap()
            .id;
        for text in ["first", "archived", "summary", "last"] {
            manager
                .add_message(&id, &Message::user().with_text(text))
                .await
                .unwrap();
        }
        let page = manager.list_stored_messages(&id, None, 100).await.unwrap();
        let refs: Vec<_> = page
            .messages
            .iter()
            .map(|message| message.reference.clone())
            .collect();
        let pool = manager.storage().pool().await.unwrap();
        sqlx::query("UPDATE messages SET content_json = 'unreadable archive', metadata_json = '{\"userVisible\":false,\"agentVisible\":false}' WHERE id = ?")
            .bind(&refs[1]).execute(pool).await.unwrap();
        let raw = serde_json::json!({"userVisible":false,"agentVisible":true,
            "compactionSummary":true,"future":"keep",
            "operations":{"other":{"note":42},"compaction":{"lineage":{
                "kind":"manual","inputs":[refs[0]],"summary":refs[2],"unknown":"keep"}}}});
        sqlx::query("UPDATE messages SET metadata_json = ?, message_id = NULL WHERE id = ?")
            .bind(raw.to_string())
            .bind(&refs[2])
            .execute(pool)
            .await
            .unwrap();
        type Identity = (i64, Option<String>, String, i64, i64, String);
        let identity_sql = "SELECT id, message_id, role, message_order, created_timestamp, timestamp FROM messages WHERE id = ?";
        let identity: Identity = sqlx::query_as(identity_sql)
            .bind(&refs[2])
            .fetch_one(pool)
            .await
            .unwrap();
        let sources_sql = "SELECT id, content_json, metadata_json FROM messages WHERE session_id = ? AND id != ? ORDER BY id";
        let sources: Vec<(i64, String, Option<String>)> = sqlx::query_as(sources_sql)
            .bind(&id)
            .bind(&refs[2])
            .fetch_all(pool)
            .await
            .unwrap();
        let selected = manager
            .read_recalculation_context(&id, &refs[2], &[refs[3].clone(), refs[0].clone()])
            .await
            .unwrap();
        assert_eq!(selected.session.id, id);
        assert_eq!(selected.target.reference, refs[2]);
        assert_eq!(selected.raw_target_metadata, raw);
        assert_eq!(
            selected
                .inputs
                .iter()
                .map(|message| message.message.as_concat_text())
                .collect::<Vec<_>>(),
            ["last", "first"]
        );
        assert_eq!(selected.visible_context.len(), 3);
        let duplicate = manager
            .read_recalculation_context(&id, &refs[2], &[refs[0].clone(), format!("+{}", refs[0])])
            .await
            .err()
            .unwrap();
        assert!(matches!(
            duplicate.downcast_ref(),
            Some(RecalculationStorageError::InvalidInputs(_))
        ));
        assert!(manager
            .read_recalculation_context(&id, &refs[2], &["9223372036854775807".into()])
            .await
            .is_err());
        assert!(manager
            .read_recalculation_context(&id, &refs[1], &[])
            .await
            .is_err());

        let mut metadata = raw.clone();
        metadata["operations"]["compaction"]["lineage"]["inputs"] =
            serde_json::json!([refs[3], refs[0]]);
        let write = RecalculationWrite {
            reference: refs[2].parse().unwrap(),
            content: Message::assistant().with_text("new summary").content,
            metadata: metadata.clone(),
            input_references: vec![refs[3].parse().unwrap(), refs[0].parse().unwrap()],
        };
        let usage = Usage::new(Some(7), None, Some(7));
        sqlx::query("CREATE TRIGGER refuse_summary BEFORE UPDATE ON sessions BEGIN SELECT RAISE(FAIL, 'summary publication refused'); END").execute(pool).await.unwrap();
        let failure = manager
            .save_recalculated_summary(&id, &write, usage)
            .await
            .unwrap_err();
        assert!(matches!(failure, CompactionFailure::NotCommitted(_)));
        assert_eq!(
            manager
                .read_stored_message(&id, &refs[2])
                .await
                .unwrap()
                .message
                .as_concat_text(),
            "summary"
        );
        assert_eq!(
            manager.get_session(&id, false).await.unwrap().usage,
            Usage::default()
        );
        sqlx::query("DROP TRIGGER refuse_summary")
            .execute(pool)
            .await
            .unwrap();
        let receipt = manager
            .save_recalculated_summary(&id, &write, usage)
            .await
            .unwrap();
        assert_eq!(receipt.reference, refs[2]);
        assert_eq!(receipt.input_references, [refs[3].clone(), refs[0].clone()]);
        assert_eq!(
            sqlx::query_as::<_, Identity>(identity_sql)
                .bind(&refs[2])
                .fetch_one(pool)
                .await
                .unwrap(),
            identity
        );
        assert_eq!(
            sqlx::query_as::<_, (i64, String, Option<String>)>(sources_sql)
                .bind(&id)
                .bind(&refs[2])
                .fetch_all(pool)
                .await
                .unwrap(),
            sources
        );
        let persisted: String =
            sqlx::query_scalar("SELECT metadata_json FROM messages WHERE id = ?")
                .bind(&refs[2])
                .fetch_one(pool)
                .await
                .unwrap();
        assert_eq!(serde_json::from_str::<Value>(&persisted).unwrap(), metadata);
        assert_eq!(manager.get_session(&id, false).await.unwrap().usage, usage);
        sqlx::query("CREATE TABLE deferred_summary (parent TEXT REFERENCES sessions(id) DEFERRABLE INITIALLY DEFERRED)").execute(pool).await.unwrap();
        sqlx::query("CREATE TRIGGER fail_summary_commit AFTER UPDATE ON sessions BEGIN INSERT INTO deferred_summary VALUES ('absent'); END").execute(pool).await.unwrap();
        assert!(matches!(
            manager
                .save_recalculated_summary(&id, &write, usage)
                .await
                .unwrap_err(),
            CompactionFailure::Unsettled { .. }
        ));
    }
}
