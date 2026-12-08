use super::*;

pub(super) fn session_control_status(
    services: &Arc<StateMachineServices>,
    req: SessionControlStatusRequest,
) -> Result<SessionControlResponse, agent_client_protocol::Error> {
    services.control_status(&req.session_id).internal_err()
}

pub(super) fn session_control_pause(
    services: &Arc<StateMachineServices>,
    req: SessionControlPauseRequest,
) -> Result<SessionControlResponse, agent_client_protocol::Error> {
    services.control_pause(&req.session_id).internal_err()
}

pub(super) fn session_control_resume(
    services: &Arc<StateMachineServices>,
    req: SessionControlResumeRequest,
) -> Result<SessionControlResponse, agent_client_protocol::Error> {
    services.control_resume(&req.session_id).internal_err()
}

pub(super) fn session_control_response_breakpoint(
    services: &Arc<StateMachineServices>,
    req: SessionControlResponseBreakpointRequest,
) -> Result<SessionControlResponse, agent_client_protocol::Error> {
    services
        .control_response_breakpoint(&req.session_id, req.enabled)
        .internal_err()
}

impl AcpConnection {
    pub(super) fn on_session_control_status(
        &self,
        req: SessionControlStatusRequest,
    ) -> Result<SessionControlResponse, agent_client_protocol::Error> {
        session_control_status(&self.services, req)
    }

    pub(super) fn on_session_control_pause(
        &self,
        req: SessionControlPauseRequest,
    ) -> Result<SessionControlResponse, agent_client_protocol::Error> {
        session_control_pause(&self.services, req)
    }

    pub(super) fn on_session_control_resume(
        &self,
        req: SessionControlResumeRequest,
    ) -> Result<SessionControlResponse, agent_client_protocol::Error> {
        session_control_resume(&self.services, req)
    }

    pub(super) fn on_session_control_response_breakpoint(
        &self,
        req: SessionControlResponseBreakpointRequest,
    ) -> Result<SessionControlResponse, agent_client_protocol::Error> {
        session_control_response_breakpoint(&self.services, req)
    }
}
