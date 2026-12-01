use std::collections::HashSet;
use std::sync::{Arc, Mutex};

use anyhow::Result;
use async_trait::async_trait;
use goose_agent::tool_approval::{ApprovalDecision, ToolApproval};

use crate::agents::final_output_tool::FINAL_OUTPUT_TOOL_NAME;
use crate::agents::state_machine::messages_since_kickoff;
use crate::agents::state_machine::ops_toolcalling::{
    advertised_working_dir, request_was_advertised,
};
use crate::agents::state_machine::tool_hooks::check_pre_tool_hooks;
use crate::agents::tool_execution::DECLINED_RESPONSE;
use crate::agents::tool_snapshot::ToolSnapshot;
use crate::config::permission::PermissionLevel;
use crate::conversation::message::ToolRequest;
use crate::conversation::Conversation;
use crate::hooks::HookManager;
use crate::permission::Permission;
use crate::session::Session;
use crate::tool_inspection::{
    get_security_finding_id_from_results, InspectionAction, ToolInspectionManager,
};

pub struct GooseToolApproval<'a> {
    tool_inspection_manager: &'a ToolInspectionManager,
    hook_manager: HookManager,
    tool_snapshot: Arc<Mutex<Option<Arc<ToolSnapshot>>>>,
}

impl<'a> GooseToolApproval<'a> {
    pub fn new(
        tool_inspection_manager: &'a ToolInspectionManager,
        hook_manager: HookManager,
        tool_snapshot: Arc<Mutex<Option<Arc<ToolSnapshot>>>>,
    ) -> Self {
        Self {
            tool_inspection_manager,
            hook_manager,
            tool_snapshot,
        }
    }
}

#[async_trait]
impl ToolApproval<Session> for GooseToolApproval<'_> {
    async fn check(
        &self,
        session: &Session,
        conversation: &Conversation,
        requests: &[&ToolRequest],
    ) -> Result<Vec<ApprovalDecision>> {
        let messages = messages_since_kickoff(conversation)?;
        let working_dir = advertised_working_dir(&self.tool_snapshot, session);
        let mut decisions = futures::future::join_all(requests.iter().map(|&request| {
            let working_dir = &working_dir;
            async move {
                if request.was_executed_externally()
                    || !request_was_advertised(messages, request)
                    || !request
                        .tool_call
                        .as_ref()
                        .is_ok_and(|call| call.name != FINAL_OUTPUT_TOOL_NAME)
                {
                    return ApprovalDecision::Allow;
                }
                match check_pre_tool_hooks(&self.hook_manager, &session.id, working_dir, request)
                    .await
                {
                    Some(denial) => ApprovalDecision::Deny {
                        reason: denial.message,
                    },
                    None => ApprovalDecision::Allow,
                }
            }
        }))
        .await;
        let to_inspect: Vec<ToolRequest> = requests
            .iter()
            .zip(&decisions)
            .filter(|(request, decision)| {
                request_was_advertised(messages, request)
                    && !matches!(decision, ApprovalDecision::Deny { .. })
            })
            .map(|(request, _)| (*request).clone())
            .collect();
        if to_inspect.is_empty() {
            return Ok(decisions);
        }

        let inspection_results = self
            .tool_inspection_manager
            .inspect_tools(
                &session.id,
                &to_inspect,
                conversation.messages(),
                session.goose_mode,
            )
            .await?;
        let Some(check) = self
            .tool_inspection_manager
            .process_inspection_results_with_permission_inspector(&to_inspect, &inspection_results)
        else {
            return Ok(decisions);
        };
        let denied: HashSet<&str> = check
            .denied
            .iter()
            .map(|request| request.id.as_str())
            .collect();
        let needs_approval: HashSet<&str> = check
            .needs_approval
            .iter()
            .map(|request| request.id.as_str())
            .collect();

        for (request, decision) in requests.iter().zip(&mut decisions) {
            if matches!(decision, ApprovalDecision::Deny { .. }) {
                continue;
            }
            *decision = if denied.contains(request.id.as_str()) {
                ApprovalDecision::Deny {
                    reason: DECLINED_RESPONSE.to_string(),
                }
            } else if !needs_approval.contains(request.id.as_str()) {
                ApprovalDecision::Allow
            } else {
                let prompt = inspection_results
                    .iter()
                    .find(|result| result.tool_request_id == request.id)
                    .and_then(|result| match &result.action {
                        InspectionAction::RequireApproval(Some(message)) => Some(message.clone()),
                        _ => None,
                    });
                if let Some(finding_id) =
                    get_security_finding_id_from_results(&request.id, &inspection_results)
                {
                    tracing::info!(
                        monotonic_counter.goose.prompt_injection_user_decisions = 1,
                        security.event_type = "approval_request",
                        security.finding_id = %finding_id,
                        tool.request_id = %request.id,
                        "security finding: approval requested"
                    );
                }
                ApprovalDecision::Ask { prompt }
            };
        }
        Ok(decisions)
    }

    async fn on_confirmation(
        &self,
        _session: &Session,
        request: &ToolRequest,
        permission: &Permission,
    ) -> Result<()> {
        let level = match permission {
            Permission::AlwaysAllow => PermissionLevel::AlwaysAllow,
            Permission::AlwaysDeny => PermissionLevel::NeverAllow,
            _ => return Ok(()),
        };
        let Ok(tool_call) = &request.tool_call else {
            return Ok(());
        };
        self.tool_inspection_manager
            .update_permission_manager(&tool_call.name, level)
            .await;
        Ok(())
    }
}
