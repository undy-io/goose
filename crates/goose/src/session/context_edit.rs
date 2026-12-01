use std::collections::{HashMap, HashSet};

use chrono::Utc;
use indexmap::IndexMap;
use rmcp::model::Role;
use sqlx::{Connection, SqliteConnection, SqlitePool};

use super::session_manager::{parse_message_reference, role_to_string, SessionManager};
use crate::conversation::message::{Message, MessageContent, MessageMetadata};

mod approvals;

#[derive(Debug)]
pub struct StoredContextEdit {
    pub operations: Vec<ContextEditOperation>,
    pub instructions: Option<ContextInstructions>,
}

#[derive(Debug)]
pub enum ContextEditOperation {
    Insert {
        before: Option<String>,
        message: EditableMessage,
    },
    Replace {
        reference: String,
        message: EditableMessage,
    },
    Remove {
        reference: String,
    },
    Move {
        reference: String,
        before: Option<String>,
    },
}

#[derive(Debug)]
pub struct EditableMessage {
    pub role: Role,
    pub content: Vec<MessageContent>,
    pub user_visible: bool,
    pub agent_visible: bool,
}

#[derive(Debug)]
pub struct ContextInstructions {
    pub system_prompt_override: Option<String>,
    pub system_prompt_extras: Vec<ContextInstructionExtra>,
}

#[derive(Debug)]
pub struct ContextInstructionExtra {
    pub key: String,
    pub text: String,
}

#[derive(Debug)]
pub struct StoredContextEditOutcome {
    pub results: Vec<String>,
    retire_confirmation_ids: Vec<String>,
}

impl StoredContextEditOutcome {
    pub fn retire_confirmation_ids(&self) -> &[String] {
        &self.retire_confirmation_ids
    }
}

#[derive(Debug)]
pub struct StaleApproval {
    pub reference: Option<String>,
    pub operation_index: Option<usize>,
    pub tool_call_id: String,
}

#[derive(Debug, thiserror::Error)]
pub enum EditError {
    #[error("context edit requires operations or instructions")]
    EmptyBatch,
    #[error("message reference must be a positive 64-bit integer")]
    InvalidReference,
    #[error("session not found")]
    SessionNotFound,
    #[error("message occurrence not found in session: {0}")]
    MessageNotFound(String),
    #[error("instruction extra keys must be unique")]
    DuplicateInstructionKey,
    #[error("could not decode stored message occurrence {reference}")]
    StoredMessage {
        reference: String,
        #[source]
        source: anyhow::Error,
    },
    #[error("could not update metadata for stored message occurrence {0}")]
    StoredMetadata(String),
    #[error("stale approval records must be removed")]
    StaleApprovals(Vec<StaleApproval>),
    #[error("context storage failed")]
    Storage(#[from] sqlx::Error),
    #[error("could not encode native context")]
    Encoding(#[from] serde_json::Error),
    #[error("context storage unavailable")]
    Unavailable(#[source] anyhow::Error),
}

#[derive(Debug, thiserror::Error)]
pub enum EditFailure {
    #[error("context edit was not committed: {0}")]
    NotCommitted(#[source] EditError),
    #[error("context edit settlement is unknown")]
    Unsettled {
        #[source]
        source: anyhow::Error,
        cleanup: Option<sqlx::Error>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(super) enum RowId {
    Stored(i64),
    Inserted(usize),
}

impl RowId {
    pub(super) fn approval(self, tool_call_id: &str) -> StaleApproval {
        StaleApproval {
            reference: match self {
                Self::Stored(id) => Some(id.to_string()),
                _ => None,
            },
            operation_index: match self {
                Self::Inserted(index) => Some(index),
                _ => None,
            },
            tool_call_id: tool_call_id.to_owned(),
        }
    }
}

#[derive(Clone)]
pub(super) struct EditRow {
    pub id: RowId,
    pub message: Message,
    pub materialized: bool,
    pub content_changed: bool,
}

impl EditRow {
    pub(super) async fn materialize(
        &mut self,
        conn: &mut SqliteConnection,
        session_id: &str,
        cache: &mut HashMap<i64, Vec<MessageContent>>,
    ) -> Result<(), EditError> {
        if self.materialized {
            return Ok(());
        }
        let RowId::Stored(id) = self.id else {
            unreachable!("inserted rows have content")
        };
        if let std::collections::hash_map::Entry::Vacant(entry) = cache.entry(id) {
            let (role, json): (String, String) = sqlx::query_as(
                "SELECT role, content_json FROM messages WHERE session_id = ? AND id = ?",
            )
            .bind(session_id)
            .bind(id)
            .fetch_optional(conn)
            .await?
            .ok_or_else(|| EditError::MessageNotFound(id.to_string()))?;
            if !matches!(role.as_str(), "user" | "assistant") {
                return Err(EditError::StoredMessage {
                    reference: id.to_string(),
                    source: anyhow::anyhow!("unsupported native role"),
                });
            }
            entry.insert(serde_json::from_str(&json).map_err(|source| {
                EditError::StoredMessage {
                    reference: id.to_string(),
                    source: anyhow::Error::new(source),
                }
            })?);
        }
        self.message.content = cache[&id].clone();
        self.materialized = true;
        Ok(())
    }
}

impl SessionManager {
    /// Native storage primitive. Managed callers must retain the paused mutation reservation
    /// through commit and retirement of the returned live confirmation IDs.
    pub async fn edit_stored_context(
        &self,
        session_id: &str,
        edit: StoredContextEdit,
    ) -> Result<StoredContextEditOutcome, EditFailure> {
        if edit.operations.is_empty() && edit.instructions.is_none() {
            return Err(EditFailure::NotCommitted(EditError::EmptyBatch));
        }
        let pool = self
            .storage()
            .pool()
            .await
            .map_err(|error| EditFailure::NotCommitted(EditError::Unavailable(error)))?;
        edit_transaction(pool, session_id, edit).await
    }
}

async fn edit_transaction(
    pool: &SqlitePool,
    session_id: &str,
    edit: StoredContextEdit,
) -> Result<StoredContextEditOutcome, EditFailure> {
    let mut connection = pool
        .acquire()
        .await
        .map_err(|error| EditFailure::NotCommitted(EditError::Storage(error)))?;
    let mut tx = connection
        .begin_with("BEGIN IMMEDIATE")
        .await
        .map_err(|error| EditFailure::NotCommitted(EditError::Storage(error)))?;
    let mut result = match apply(&mut tx, session_id, edit).await {
        Ok(result) => tx
            .commit()
            .await
            .map(|()| result)
            .map_err(|error| EditFailure::Unsettled {
                source: error.into(),
                cleanup: None,
            }),
        Err(error) => match tx.rollback().await {
            Ok(()) => Err(EditFailure::NotCommitted(error)),
            Err(rollback) => Err(EditFailure::Unsettled {
                source: anyhow::Error::new(rollback).context(error),
                cleanup: None,
            }),
        },
    };
    if let Err(EditFailure::Unsettled { cleanup, .. }) = &mut result {
        *cleanup = connection.close().await.err();
    }
    result
}

fn position(rows: &[EditRow], reference: &str) -> Result<usize, EditError> {
    let id = parse_message_reference(reference).map_err(|_| EditError::InvalidReference)?;
    rows.iter()
        .position(|row| row.id == RowId::Stored(id))
        .ok_or_else(|| EditError::MessageNotFound(id.to_string()))
}

fn metadata_json(
    raw: Option<&String>,
    original: &MessageMetadata,
    final_metadata: &MessageMetadata,
    id: i64,
) -> Result<Option<String>, EditError> {
    if (original.user_visible, original.agent_visible)
        == (final_metadata.user_visible, final_metadata.agent_visible)
    {
        return Ok(raw.cloned());
    }
    let mut value = match raw {
        None => serde_json::to_value(MessageMetadata::default())?,
        Some(json) => {
            serde_json::from_str(json).map_err(|_| EditError::StoredMetadata(id.to_string()))?
        }
    };
    if value.is_null() {
        value = serde_json::to_value(MessageMetadata::default())?;
    }
    let object = value
        .as_object_mut()
        .ok_or_else(|| EditError::StoredMetadata(id.to_string()))?;
    object.insert("userVisible".into(), final_metadata.user_visible.into());
    object.insert("agentVisible".into(), final_metadata.agent_visible.into());
    serde_json::from_value::<MessageMetadata>(value.clone())
        .map_err(|_| EditError::StoredMetadata(id.to_string()))?;
    Ok(Some(value.to_string()))
}

async fn apply(
    conn: &mut SqliteConnection,
    session_id: &str,
    edit: StoredContextEdit,
) -> Result<StoredContextEditOutcome, EditError> {
    let exists: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM sessions WHERE id = ?)")
        .bind(session_id)
        .fetch_one(&mut *conn)
        .await?;
    if !exists {
        return Err(EditError::SessionNotFound);
    }
    let mut before = Vec::new();
    let mut raw_metadata = HashMap::new();
    if !edit.operations.is_empty() {
        let headers = sqlx::query_as::<_, (i64, Option<String>, String, i64, Option<String>)>(
            "SELECT id, message_id, role, created_timestamp, metadata_json FROM messages WHERE session_id = ? ORDER BY message_order, id")
            .bind(session_id).fetch_all(&mut *conn).await?;
        for (id, message_id, role, created, raw) in headers {
            let role = if role == "user" {
                Role::User
            } else {
                Role::Assistant
            };
            let mut message = Message::new(role, created, Vec::new());
            message.id = message_id;
            message.metadata = raw
                .as_deref()
                .and_then(|json| serde_json::from_str(json).ok())
                .unwrap_or_default();
            raw_metadata.insert(id, raw);
            before.push(EditRow {
                id: RowId::Stored(id),
                message,
                materialized: false,
                content_changed: false,
            });
        }
    }
    let mut after = before.clone();
    let mut results = Vec::new();
    for (index, operation) in edit.operations.into_iter().enumerate() {
        let result = match operation {
            ContextEditOperation::Insert { before, message } => {
                let at = before
                    .as_deref()
                    .map(|reference| position(&after, reference))
                    .transpose()?
                    .unwrap_or(after.len());
                let created = Utc::now().timestamp().max(
                    after
                        .iter()
                        .map(|row| row.message.created)
                        .max()
                        .unwrap_or(i64::MIN),
                );
                let mut native = Message::new(message.role, created, message.content);
                native.id = Some(format!("msg_{session_id}_{}", uuid::Uuid::new_v4()));
                native.metadata.user_visible = message.user_visible;
                native.metadata.agent_visible = message.agent_visible;
                let id = RowId::Inserted(index);
                after.insert(
                    at,
                    EditRow {
                        id,
                        message: native,
                        materialized: true,
                        content_changed: true,
                    },
                );
                id
            }
            ContextEditOperation::Replace { reference, message } => {
                let at = position(&after, &reference)?;
                let row = &mut after[at];
                row.message.role = message.role;
                row.message.content = message.content;
                row.message.metadata.user_visible = message.user_visible;
                row.message.metadata.agent_visible = message.agent_visible;
                row.materialized = true;
                row.content_changed = true;
                row.id
            }
            ContextEditOperation::Remove { reference } => {
                after.remove(position(&after, &reference)?).id
            }
            ContextEditOperation::Move { reference, before } => {
                let from = position(&after, &reference)?;
                let same = before
                    .as_deref()
                    .map(|reference| position(&after, reference))
                    .transpose()?
                    == Some(from);
                let row = after.remove(from);
                let at = if same {
                    from
                } else {
                    before
                        .as_deref()
                        .map(|reference| position(&after, reference))
                        .transpose()?
                        .unwrap_or(after.len())
                };
                let id = row.id;
                after.insert(at, row);
                id
            }
        };
        results.push(result);
    }
    let mut cache = HashMap::new();
    let analysis = if results.is_empty() {
        None
    } else {
        Some(approvals::analyze(conn, session_id, &mut before, &mut after, &mut cache).await?)
    };
    let mut extras = IndexMap::new();
    if let Some(instructions) = &edit.instructions {
        for extra in &instructions.system_prompt_extras {
            if extras.insert(&extra.key, &extra.text).is_some() {
                return Err(EditError::DuplicateInstructionKey);
            }
        }
    }
    let retained: HashSet<_> = after.iter().map(|row| row.id).collect();
    for row in &before {
        if !retained.contains(&row.id) {
            let RowId::Stored(id) = row.id else {
                unreachable!()
            };
            sqlx::query("DELETE FROM messages WHERE session_id = ? AND id = ?")
                .bind(session_id)
                .bind(id)
                .execute(&mut *conn)
                .await?;
        }
    }
    let mut inserted = HashMap::new();
    for (order, row) in after.iter().enumerate() {
        match row.id {
            RowId::Stored(id) if row.content_changed => {
                let original = before
                    .iter()
                    .find(|original| original.id == row.id)
                    .unwrap();
                let metadata = metadata_json(
                    raw_metadata[&id].as_ref(),
                    &original.message.metadata,
                    &row.message.metadata,
                    id,
                )?;
                sqlx::query("UPDATE messages SET role = ?, content_json = ?, metadata_json = ?, message_order = ? WHERE session_id = ? AND id = ?")
                    .bind(role_to_string(&row.message.role)).bind(serde_json::to_string(&row.message.content)?)
                    .bind(metadata).bind(order as i64).bind(session_id).bind(id).execute(&mut *conn).await?;
            }
            RowId::Stored(id) => {
                sqlx::query(
                    "UPDATE messages SET message_order = ? WHERE session_id = ? AND id = ?",
                )
                .bind(order as i64)
                .bind(session_id)
                .bind(id)
                .execute(&mut *conn)
                .await?;
            }
            RowId::Inserted(index) => {
                let result = sqlx::query("INSERT INTO messages (message_id, session_id, role, content_json, created_timestamp, metadata_json, message_order) VALUES (?, ?, ?, ?, ?, ?, ?)")
                    .bind(&row.message.id).bind(session_id).bind(role_to_string(&row.message.role))
                    .bind(serde_json::to_string(&row.message.content)?).bind(row.message.created)
                    .bind(serde_json::to_string(&row.message.metadata)?).bind(order as i64).execute(&mut *conn).await?;
                inserted.insert(index, result.last_insert_rowid());
            }
        }
    }
    if let Some(instructions) = &edit.instructions {
        sqlx::query("UPDATE sessions SET system_prompt_override = ?, system_prompt_extras_json = ? WHERE id = ?")
            .bind(&instructions.system_prompt_override).bind(serde_json::to_string(&extras)?).bind(session_id).execute(&mut *conn).await?;
    }
    sqlx::query("UPDATE sessions SET updated_at = datetime('now') WHERE id = ?")
        .bind(session_id)
        .execute(conn)
        .await?;
    let mut retire_confirmation_ids: Vec<_> = analysis
        .into_iter()
        .flat_map(|analysis| analysis.retire_confirmation_ids)
        .collect();
    retire_confirmation_ids.sort();
    Ok(StoredContextEditOutcome {
        results: results
            .into_iter()
            .map(|id| {
                match id {
                    RowId::Stored(id) => id,
                    RowId::Inserted(index) => inserted[&index],
                }
                .to_string()
            })
            .collect(),
        retire_confirmation_ids,
    })
}

#[cfg(test)]
mod approval_tests;
#[cfg(test)]
mod tests;
