use super::*;

impl AcpConnection {
    pub(super) fn on_session_control_status(
        &self,
        req: SessionControlStatusRequest,
    ) -> Result<SessionControlResponse, agent_client_protocol::Error> {
        self.services.control_status(&req.session_id).internal_err()
    }

    pub(super) fn on_session_control_pause(
        &self,
        req: SessionControlPauseRequest,
    ) -> Result<SessionControlResponse, agent_client_protocol::Error> {
        self.services.control_pause(&req.session_id).internal_err()
    }

    pub(super) fn on_session_control_resume(
        &self,
        req: SessionControlResumeRequest,
    ) -> Result<SessionControlResponse, agent_client_protocol::Error> {
        self.services.control_resume(&req.session_id).internal_err()
    }
}
