use std::collections::{HashMap, HashSet};

use goose_agent::tool_call_state::{request_executable, EXECUTABLE_KEY};
use serde_json::Value;
use sqlx::SqliteConnection;

use super::{EditError, EditRow};
use crate::agents::state_machine::{active_turn_messages, messages_since_kickoff};
use crate::conversation::message::{ActionRequiredData, MessageContent, ToolRequest};
use crate::conversation::Conversation;

pub(super) struct ApprovalAnalysis {
    pub retire_confirmation_ids: HashSet<String>,
}

#[derive(Clone, Copy)]
struct Scopes {
    execution: Option<usize>,
    confirmation: usize,
}

impl Scopes {
    fn membership(self, row: usize) -> u8 {
        u8::from(self.execution.is_some_and(|start| row >= start))
            | (u8::from(row >= self.confirmation) << 1)
    }
}

async fn scopes(
    conn: &mut SqliteConnection,
    session: &str,
    rows: &mut [EditRow],
    cache: &mut HashMap<i64, Vec<MessageContent>>,
) -> Result<Scopes, EditError> {
    let mut projection = Conversation::new_unvalidated(rows.iter().map(|row| row.message.clone()));
    loop {
        let execution = messages_since_kickoff(&projection)
            .ok()
            .map(|messages| rows.len() - messages.len());
        let confirmation = rows.len() - active_turn_messages(&projection).len();
        let mut loaded = false;
        for index in execution.into_iter().chain([confirmation]) {
            if index < rows.len() && !rows[index].materialized {
                rows[index].materialize(conn, session, cache).await?;
                projection.messages_mut()[index] = rows[index].message.clone();
                loaded = true;
            }
        }
        if !loaded {
            return Ok(Scopes {
                execution,
                confirmation,
            });
        }
    }
}

#[derive(Clone)]
struct Block<T> {
    row: usize,
    content: usize,
    value: T,
}

fn blocks<T: Clone>(rows: &[EditRow], select: fn(&MessageContent) -> Option<&T>) -> Vec<Block<T>> {
    let mut result = Vec::new();
    for (row, entry) in rows.iter().enumerate() {
        for (content, block) in entry.message.content.iter().enumerate() {
            if let Some(value) = select(block) {
                result.push(Block {
                    row,
                    content,
                    value: value.clone(),
                });
            }
        }
    }
    result
}

fn approval_id(data: &ActionRequiredData) -> Option<&str> {
    match data {
        ActionRequiredData::ToolConfirmation { id, .. }
        | ActionRequiredData::ToolConfirmationResponse { id, .. } => Some(id),
        _ => None,
    }
}

fn approvals(rows: &[EditRow]) -> Vec<Block<ActionRequiredData>> {
    blocks(rows, |block| match block {
        MessageContent::ActionRequired(action) if approval_id(&action.data).is_some() => {
            Some(&action.data)
        }
        _ => None,
    })
}

fn without_execution(mut request: ToolRequest) -> ToolRequest {
    if let Some(Value::Object(meta)) = &mut request.tool_meta {
        meta.remove(EXECUTABLE_KEY);
        if meta.is_empty() {
            request.tool_meta = None;
        }
    }
    request
}

fn execution_value(request: &ToolRequest) -> Option<Value> {
    request.tool_meta.as_ref()?.get(EXECUTABLE_KEY).cloned()
}

fn set_execution(rows: &mut [EditRow], block: &mut Block<ToolRequest>, value: Option<Value>) {
    if execution_value(&block.value) == value {
        return;
    }
    let row = &mut rows[block.row];
    let MessageContent::ToolRequest(request) = &mut row.message.content[block.content] else {
        unreachable!()
    };
    match value {
        Some(value) => {
            request
                .tool_meta
                .get_or_insert_with(|| Value::Object(Default::default()))
                .as_object_mut()
                .expect("matched request metadata is an object")
                .insert(EXECUTABLE_KEY.into(), value);
        }
        None => {
            if let Some(Value::Object(meta)) = &mut request.tool_meta {
                meta.remove(EXECUTABLE_KEY);
            }
        }
    }
    block.value = request.clone();
    row.content_changed = true;
}

fn answered(rows: &[EditRow], scope: Scopes) -> HashSet<String> {
    rows.iter()
        .enumerate()
        .filter(|(index, _)| scope.execution.is_some_and(|start| *index >= start))
        .flat_map(|(_, row)| {
            row.message
                .get_tool_response_ids()
                .into_iter()
                .map(str::to_owned)
        })
        .collect()
}

pub(super) async fn analyze(
    conn: &mut SqliteConnection,
    session: &str,
    before: &mut [EditRow],
    after: &mut [EditRow],
    cache: &mut HashMap<i64, Vec<MessageContent>>,
) -> Result<ApprovalAnalysis, EditError> {
    let old_indices: HashMap<_, _> = before
        .iter()
        .enumerate()
        .map(|(index, row)| (row.id, index))
        .collect();
    let new_ids: HashSet<_> = after.iter().map(|row| row.id).collect();
    let mut touched = HashSet::new();
    for row in after.iter() {
        if row.content_changed
            || old_indices
                .get(&row.id)
                .is_none_or(|&index| before[index].message.role != row.message.role)
        {
            touched.insert(row.id);
        }
    }
    touched.extend(
        before
            .iter()
            .filter(|row| !new_ids.contains(&row.id))
            .map(|row| row.id),
    );
    let structure_changed = before
        .iter()
        .map(|row| row.id)
        .ne(after.iter().map(|row| row.id))
        || after.iter().any(|row| {
            old_indices.get(&row.id).is_some_and(|&index| {
                let old = &before[index].message;
                old.role != row.message.role
                    || old.is_user_visible() != row.message.is_user_visible()
                    || old.is_agent_visible() != row.message.is_agent_visible()
            })
        });
    let mut control_changed = false;
    for rows in [&mut *before, &mut *after] {
        for row in rows.iter_mut().filter(|row| touched.contains(&row.id)) {
            row.materialize(conn, session, cache).await?;
            control_changed |= row.message.content.iter().any(|block| match block {
                MessageContent::ToolRequest(_) | MessageContent::ToolResponse(_) => true,
                MessageContent::ActionRequired(action) => approval_id(&action.data).is_some(),
                _ => false,
            });
        }
    }
    let mut retire_confirmation_ids = HashSet::new();
    if !structure_changed && !control_changed {
        return Ok(ApprovalAnalysis {
            retire_confirmation_ids,
        });
    }
    let old_scope = scopes(conn, session, before, cache).await?;
    let new_scope = scopes(conn, session, after, cache).await?;
    for (rows, scope) in [(&*before, old_scope), (&*after, new_scope)] {
        touched.extend(
            rows.iter()
                .enumerate()
                .filter_map(|(index, row)| (scope.membership(index) != 0).then_some(row.id)),
        );
    }
    for rows in [&mut *before, &mut *after] {
        for row in rows.iter_mut().filter(|row| touched.contains(&row.id)) {
            row.materialize(conn, session, cache).await?;
        }
    }
    let old_requests = blocks(before, MessageContent::as_tool_request);
    let mut new_requests = blocks(after, MessageContent::as_tool_request);
    let old_answered = answered(before, old_scope);
    let new_answered = answered(after, new_scope);
    let mut matched = HashSet::new();
    let mut require_absence = HashSet::new();
    let mut original_scope = HashMap::new();
    let mut unchanged_requests = HashSet::new();
    for request in &mut new_requests {
        let prior = old_requests.iter().enumerate().find(|(index, old)| {
            !matched.contains(index)
                && before[old.row].id == after[request.row].id
                && without_execution(old.value.clone()) == without_execution(request.value.clone())
        });
        let old_membership = prior.map_or(0, |(_, old)| old_scope.membership(old.row));
        let membership = new_scope.membership(request.row);
        let unchanged = prior.is_some_and(|(_, old)| {
            before[old.row].message.role == after[request.row].message.role
        });
        original_scope.insert((request.row, request.content), old_membership);
        if let Some((index, _)) = prior {
            matched.insert(index);
        }
        if unchanged {
            unchanged_requests.insert((request.row, request.content));
            let old = &prior.unwrap().1;
            set_execution(after, request, execution_value(&old.value));
        } else {
            set_execution(after, request, None);
            if membership | old_membership != 0 {
                require_absence.insert(request.value.id.clone());
            }
        }
        if membership != old_membership {
            retire_confirmation_ids.insert(request.value.id.clone());
        }
    }
    for (index, request) in old_requests.iter().enumerate() {
        if !matched.contains(&index) && old_scope.membership(request.row) != 0 {
            require_absence.insert(request.value.id.clone());
        }
    }
    let old_approvals = approvals(before);
    let new_approvals = approvals(after);
    let decisions = |approvals: &[Block<ActionRequiredData>], scope: Scopes| {
        approvals
            .iter()
            .filter_map(|approval| match &approval.value {
                ActionRequiredData::ToolConfirmationResponse { id, permission }
                    if scope.membership(approval.row) != 0 =>
                {
                    Some((id.clone(), permission.clone()))
                }
                _ => None,
            })
            .collect::<HashMap<_, _>>()
    };
    let old_decisions = decisions(&old_approvals, old_scope);
    let new_decisions = decisions(&new_approvals, new_scope);
    retire_confirmation_ids.extend(old_decisions.into_iter().filter_map(|(id, permission)| {
        (new_decisions.get(&id) != Some(&permission)).then_some(id)
    }));
    let mut matched = HashSet::new();
    let mut retired = HashSet::new();
    let mut retained_approval_scope = HashMap::new();
    for approval in &new_approvals {
        let prior = old_approvals.iter().enumerate().find(|(index, old)| {
            !matched.contains(index)
                && before[old.row].id == after[approval.row].id
                && old.value == approval.value
        });
        let old_membership = prior.map_or(0, |(_, old)| old_scope.membership(old.row));
        let membership = new_scope.membership(approval.row);
        if let Some((index, _)) = prior {
            matched.insert(index);
            retained_approval_scope.insert((approval.row, approval.content), old_membership & 1);
        }
        if prior.is_none() || membership != old_membership {
            if membership | old_membership != 0 {
                retire_confirmation_ids.insert(approval_id(&approval.value).unwrap().to_owned());
            }
            if old_membership != 0 {
                retired.insert(approval_id(&approval.value).unwrap().to_owned());
            }
        }
    }
    for (index, approval) in old_approvals.iter().enumerate() {
        if !matched.contains(&index) && old_scope.membership(approval.row) != 0 {
            let id = approval_id(&approval.value).unwrap().to_owned();
            retired.insert(id.clone());
            retire_confirmation_ids.insert(id);
        }
    }
    // Normalize retired decisions before checking newly exposed requests.
    for request in &mut new_requests {
        if retired.contains(&request.value.id)
            && (new_scope.membership(request.row) | original_scope[&(request.row, request.content)])
                != 0
        {
            set_execution(after, request, None);
        }
    }
    for request in &new_requests {
        let location = (request.row, request.content);
        let exposed = new_scope.membership(request.row) & 1 != 0
            && !new_answered.contains(&request.value.id)
            && (original_scope[&location] & 1 == 0 || old_answered.contains(&request.value.id));
        if unchanged_requests.contains(&location)
            && exposed
            && request_executable(&request.value).is_none()
            && !request.value.was_executed_externally()
        {
            require_absence.insert(request.value.id.clone());
        }
    }
    retire_confirmation_ids.extend(require_absence.iter().cloned());
    let unapproved = new_requests
        .iter()
        .filter(|request| {
            unchanged_requests.contains(&(request.row, request.content))
                && new_scope.membership(request.row) & 1 != 0
                && request.value.tool_call.is_ok()
                && !request.value.was_executed_externally()
                && !new_answered.contains(&request.value.id)
                && request_executable(&request.value) != Some(true)
        })
        .map(|request| {
            (
                request.value.id.as_str(),
                original_scope[&(request.row, request.content)] & 1,
            )
        })
        .collect::<Vec<_>>();
    let stale = new_approvals
        .iter()
        .filter(|approval| {
            let id = approval_id(&approval.value).unwrap();
            let membership = new_scope.membership(approval.row);
            (membership != 0 && require_absence.contains(id))
                || (membership & 1 != 0
                    && retained_approval_scope
                        .get(&(approval.row, approval.content))
                        .is_some_and(|old_scope| {
                            unapproved.iter().any(|(request_id, request_scope)| {
                                *request_id == id && request_scope != old_scope
                            })
                        }))
        })
        .map(|approval| {
            after[approval.row]
                .id
                .approval(approval_id(&approval.value).unwrap())
        })
        .collect::<Vec<_>>();
    if !stale.is_empty() {
        return Err(EditError::StaleApprovals(stale));
    }
    Ok(ApprovalAnalysis {
        retire_confirmation_ids,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::session::context_edit::RowId;
    use crate::{conversation::message::Message, permission::Permission};
    use goose_agent::tool_approval::confirmation_response_message;
    use rmcp::model::CallToolRequestParams;
    use sqlx::Connection;

    #[tokio::test]
    async fn retired_answer_resets_false_without_rejecting_retained_prompt() {
        let mut conn = SqliteConnection::connect("sqlite::memory:").await.unwrap();
        let mut before = [
            Message::assistant().with_tool_request_with_metadata(
                "call",
                Ok(CallToolRequestParams::new("tool")),
                None,
                Some(serde_json::json!({"goose.executable": false})),
            ),
            Message::assistant().with_action_required(
                "call",
                "tool".into(),
                Default::default(),
                None,
            ),
            confirmation_response_message("call", Permission::AllowOnce),
        ]
        .into_iter()
        .enumerate()
        .map(|(id, message)| EditRow {
            id: RowId::Stored(id as i64 + 1),
            message,
            materialized: true,
            content_changed: false,
        })
        .collect::<Vec<_>>();
        let mut after = before.clone();
        after.pop();
        let mut cache = HashMap::new();
        let analysis = analyze(&mut conn, "", &mut before, &mut after, &mut cache)
            .await
            .unwrap();
        assert!(analysis.retire_confirmation_ids.contains("call"));
        let request = after[0].message.content[0].as_tool_request().unwrap();
        assert_eq!(request_executable(request), None);
        assert_eq!(after[1].message.content, before[1].message.content);
    }
}
