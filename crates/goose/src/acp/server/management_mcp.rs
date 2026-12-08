use super::{context_compaction, session_control, stored_context};
use crate::agents::StateMachineServices;
use goose_sdk_types::custom_requests::*;
use rmcp::{
    handler::server::{common::schema_for_input, router::tool::ToolRouter, wrapper::Parameters},
    model::{
        CallToolResult, Implementation, InitializeResult, JsonObject, ServerCapabilities,
        ServerConfig,
    },
    tool, tool_handler, tool_router, ServerHandler,
};
use serde::Serialize;
use serde_json::{json, Value};
use std::sync::Arc;

/// External management projection; never registered as a model extension.
#[derive(Clone)]
pub struct ManagementMcp {
    services: Arc<StateMachineServices>,
    tool_router: ToolRouter<Self>,
}

fn result<T: Serialize>(result: Result<T, agent_client_protocol::Error>) -> CallToolResult {
    match result.and_then(|response| {
        serde_json::to_value(response)
            .map_err(|error| agent_client_protocol::Error::internal_error().data(error.to_string()))
    }) {
        Ok(response) => CallToolResult::structured(response),
        Err(error) => CallToolResult::structured_error(json!({ "error": error })),
    }
}

#[tool_router]
impl ManagementMcp {
    pub fn new(services: Arc<StateMachineServices>) -> Self {
        Self {
            services,
            tool_router: Self::tool_router(),
        }
    }

    #[tool(description = "Read the control state of an already-owned native session.")]
    fn session_status(
        &self,
        Parameters(req): Parameters<SessionControlStatusRequest>,
    ) -> CallToolResult {
        result(session_control::session_control_status(&self.services, req))
    }

    #[tool(description = "Request cooperative pause; poll session_status for acknowledgement.")]
    fn session_pause(
        &self,
        Parameters(req): Parameters<SessionControlPauseRequest>,
    ) -> CallToolResult {
        result(session_control::session_control_pause(&self.services, req))
    }

    #[tool(description = "Resume a healthy paused session; idle resume starts no inference.")]
    fn session_resume(
        &self,
        Parameters(req): Parameters<SessionControlResumeRequest>,
    ) -> CallToolResult {
        result(session_control::session_control_resume(&self.services, req))
    }

    #[tool(description = "Enable or disable model-response breakpoints while idle or paused.")]
    fn session_set_response_breakpoint(
        &self,
        Parameters(req): Parameters<SessionControlResponseBreakpointRequest>,
    ) -> CallToolResult {
        result(session_control::session_control_response_breakpoint(
            &self.services,
            req,
        ))
    }

    #[tool(description = "List body-free metadata for stored message occurrences.")]
    async fn context_messages_list(
        &self,
        Parameters(req): Parameters<StoredContextMessagesListRequest>,
    ) -> CallToolResult {
        result(stored_context::list_stored_context_messages(&self.services, req).await)
    }

    #[tool(
        description = "Read one complete decoded native message by its stored occurrence reference."
    )]
    async fn context_message_read(
        &self,
        Parameters(req): Parameters<StoredContextMessageReadRequest>,
    ) -> CallToolResult {
        result(stored_context::read_stored_context_message(&self.services, req).await)
    }

    #[tool(
        description = "Read persisted instruction values, without assembling an effective prompt."
    )]
    async fn context_instructions_read(
        &self,
        Parameters(req): Parameters<StoredContextInstructionsReadRequest>,
    ) -> CallToolResult {
        result(stored_context::read_stored_context_instructions(&self.services, req).await)
    }

    #[tool(
        description = "Atomically edit an already-owned healthy acknowledged paused session.",
        input_schema = schema_for_input::<StoredContextEditRequest>().expect("context edit input schema")
    )]
    async fn context_edit(&self, arguments: JsonObject) -> CallToolResult {
        let request = stored_context::parse_edit_request(Value::Object(arguments));
        result(match request {
            Ok(req) => stored_context::edit_stored_context(&self.services, req).await,
            Err(error) => Err(error),
        })
    }

    #[tool(
        description = "Compact stored context while paused; billable summarization leaves execution paused."
    )]
    async fn context_compact(
        &self,
        Parameters(req): Parameters<StoredContextCompactRequest>,
    ) -> CallToolResult {
        result(context_compaction::compact_stored_context(&self.services, req).await)
    }

    #[tool(
        description = "Recalculate a recognized stored summary from selected occurrence references while paused."
    )]
    async fn context_recalculate(
        &self,
        Parameters(req): Parameters<StoredContextRecalculateRequest>,
    ) -> CallToolResult {
        result(context_compaction::recalculate_stored_summary(&self.services, req).await)
    }
}

#[tool_handler(router = self.tool_router)]
impl ServerHandler for ManagementMcp {
    fn get_info(&self) -> ServerConfig {
        InitializeResult::new(ServerCapabilities::builder().enable_tools().build())
            .with_server_info(Implementation::new(
                "goose-management",
                env!("CARGO_PKG_VERSION"),
            ))
    }
}
