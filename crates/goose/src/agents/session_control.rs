use std::sync::{Arc, Mutex};

use anyhow::{anyhow, Result};
use goose_sdk_types::custom_requests::{SessionControlPhase, SessionControlResponse};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

pub(crate) const SESSION_RELEASED: &str = "session released; retry the operation";

#[derive(Debug, thiserror::Error)]
#[error("Session is paused for management; retry when normal execution is resumed.")]
pub(crate) struct OrdinaryPromptPaused;

#[derive(Clone, Copy)]
pub(crate) enum PausedMutationKind {
    Edit,
    Compact,
    Recalculate,
}

impl PausedMutationKind {
    pub(super) fn description(self) -> &'static str {
        match self {
            Self::Edit => "context edit",
            Self::Compact => "context compaction",
            Self::Recalculate => "summary recalculation",
        }
    }

    fn pause_requirement(self) -> &'static str {
        match self {
            Self::Edit => "context edits require an acknowledged pause",
            Self::Compact => "context compaction requires an acknowledged pause",
            Self::Recalculate => "summary recalculation requires an acknowledged pause",
        }
    }
}

#[derive(Default)]
struct State {
    retired: bool,
    pause_requested: bool,
    executing: bool,
    boundary: bool,
    admitted: usize,
    mutation: Option<PausedMutationKind>,
    incomplete: Option<String>,
    pause_after_response: bool,
    response_references: Option<Vec<i64>>,
    machine_supports_response_breakpoint: Option<bool>,
}

impl State {
    fn is_busy(&self) -> bool {
        self.pause_requested
            || self.pause_after_response
            || self.executing
            || self.admitted != 0
            || self.mutation.is_some()
            || self.incomplete.is_some()
    }
}

pub(crate) struct SessionControl {
    state: Mutex<State>,
    wake: Notify,
}

impl Default for SessionControl {
    fn default() -> Self {
        Self {
            state: Mutex::new(State {
                boundary: true,
                ..State::default()
            }),
            wake: Notify::new(),
        }
    }
}

impl SessionControl {
    pub(crate) fn snapshot(
        &self,
        session_id: &str,
        active_run_id: Option<String>,
    ) -> SessionControlResponse {
        let state = self.state.lock().expect("session control poisoned");
        let phase = if state.incomplete.is_some() || state.mutation.is_some() {
            SessionControlPhase::Pausing
        } else if !state.pause_requested {
            SessionControlPhase::Running
        } else if state.boundary && state.admitted == 0 {
            SessionControlPhase::Paused
        } else {
            SessionControlPhase::Pausing
        };
        SessionControlResponse {
            session_id: session_id.into(),
            phase,
            active_run_id,
            held_input: false,
            pause_after_response: state.pause_after_response,
            response_references: state
                .response_references
                .as_ref()
                .filter(|_| state.incomplete.is_none())
                .map(|references| references.iter().map(i64::to_string).collect()),
            detail: state.incomplete.clone().or_else(|| {
                state
                    .mutation
                    .map(|kind| format!("{} in progress", kind.description()))
            }),
        }
    }

    pub(crate) fn request_pause(&self, live_active: impl FnOnce() -> bool) -> Result<()> {
        let mut state = self.state.lock().expect("session control poisoned");
        if live_active() {
            return Err(anyhow!("cannot pause an active live voice interaction"));
        }
        state.pause_requested = true;
        Ok(())
    }

    pub(crate) fn resume(&self) -> Result<()> {
        let mut state = self.state.lock().expect("session control poisoned");
        Self::healthy(&state)?;
        if let Some(kind) = state.mutation {
            return Err(anyhow!("{} is in progress", kind.description()));
        }
        state.pause_requested = false;
        state.response_references = None;
        drop(state);
        self.wake.notify_waiters();
        Ok(())
    }

    pub(crate) fn with_running<T>(&self, action: impl FnOnce() -> T) -> Result<T> {
        let state = self.state.lock().expect("session control poisoned");
        Self::healthy(&state)?;
        if state.pause_requested {
            return Err(anyhow!("session is paused"));
        }
        if state.pause_after_response {
            return Err(anyhow!("model-response breakpoints are enabled"));
        }
        Ok(action())
    }

    pub(crate) fn set_response_breakpoint(
        &self,
        enabled: bool,
        native_busy: impl FnOnce() -> bool,
        live_active: impl FnOnce() -> bool,
    ) -> Result<()> {
        let mut state = self.state.lock().expect("session control poisoned");
        Self::healthy(&state)?;
        if live_active() {
            return Err(anyhow!(
                "cannot configure model-response breakpoints during live voice"
            ));
        }
        let idle =
            !state.executing && state.admitted == 0 && state.mutation.is_none() && !native_busy();
        let paused = state.pause_requested
            && state.boundary
            && state.admitted == 0
            && state.mutation.is_none();
        if !idle && !paused {
            return Err(anyhow!(
                "model-response breakpoints require an idle session or acknowledged pause"
            ));
        }
        if enabled && state.machine_supports_response_breakpoint == Some(false) {
            return Err(anyhow!(
                "model-response breakpoints are unavailable for providers managing their own context"
            ));
        }
        state.pause_after_response = enabled;
        Ok(())
    }

    pub(crate) fn is_pause_requested(&self) -> bool {
        self.state
            .lock()
            .expect("session control poisoned")
            .pause_requested
    }

    pub(crate) fn begin_settlement(&self, cancel: impl FnOnce()) {
        let mut state = self.state.lock().expect("session control poisoned");
        if state.executing {
            state.boundary = false;
        }
        cancel();
    }

    pub(crate) fn is_busy(&self) -> bool {
        self.state
            .lock()
            .expect("session control poisoned")
            .is_busy()
    }

    pub(crate) fn retire_if_idle(&self, externally_busy: impl FnOnce() -> bool) -> bool {
        let mut state = self.state.lock().expect("session control poisoned");
        if state.is_busy() || externally_busy() {
            return false;
        }
        state.retired = true;
        true
    }

    pub(crate) fn mark_incomplete(&self, detail: &str) {
        let mut state = self.state.lock().expect("session control poisoned");
        state.incomplete.get_or_insert_with(|| detail.into());
        drop(state);
        self.wake.notify_waiters();
    }

    fn healthy(state: &State) -> Result<()> {
        if state.retired {
            return Err(anyhow!(SESSION_RELEASED));
        }
        if let Some(detail) = &state.incomplete {
            return Err(anyhow!(
                "session settlement incomplete: {detail}; replace the harness before resuming"
            ));
        }
        Ok(())
    }

    pub(crate) fn check_health(&self) -> Result<()> {
        Self::healthy(&self.state.lock().expect("session control poisoned"))
    }

    pub(crate) fn try_admit_prompt(
        self: &Arc<Self>,
        cancel: &CancellationToken,
    ) -> Result<Option<AdmittedWork>> {
        let mut state = self.state.lock().expect("session control poisoned");
        Self::healthy(&state)?;
        if cancel.is_cancelled() {
            return Ok(None);
        }
        if state.pause_requested {
            return Err(OrdinaryPromptPaused.into());
        }
        state.admitted += 1;
        Ok(Some(AdmittedWork(Some(self.clone()))))
    }

    pub(crate) fn try_admit(self: &Arc<Self>) -> Result<AdmittedWork> {
        let mut state = self.state.lock().expect("session control poisoned");
        Self::healthy(&state)?;
        if state.pause_requested {
            return Err(anyhow!("session is paused"));
        }
        state.admitted += 1;
        Ok(AdmittedWork(Some(self.clone())))
    }

    pub(crate) fn try_mutation(
        self: &Arc<Self>,
        kind: PausedMutationKind,
        observer_live: impl FnOnce() -> bool,
    ) -> Result<Option<PausedMutationGuard>> {
        let mut state = self.state.lock().expect("session control poisoned");
        if !observer_live() {
            return Ok(None);
        }
        Self::healthy(&state)?;
        if let Some(active) = state.mutation {
            return Err(anyhow!("{} is in progress", active.description()));
        }
        if !state.pause_requested || !state.boundary || state.admitted != 0 {
            return Err(anyhow!(kind.pause_requirement()));
        }
        state.mutation = Some(kind);
        Ok(Some(PausedMutationGuard {
            control: Some(self.clone()),
            kind,
        }))
    }

    pub(crate) async fn terminal_settlement(self: &Arc<Self>) -> AdmittedWork {
        loop {
            let notified = self.wake.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let mut state = self.state.lock().expect("session control poisoned");
                state.boundary = false;
                if state.mutation.is_none() {
                    state.admitted += 1;
                    return AdmittedWork(Some(self.clone()));
                }
            }
            notified.await;
        }
    }

    // Tracks settlement of a child already admitted by the current scheduling pass.
    pub(crate) fn track_settlement(self: &Arc<Self>) -> AdmittedWork {
        self.state
            .lock()
            .expect("session control poisoned")
            .admitted += 1;
        AdmittedWork(Some(self.clone()))
    }

    pub(crate) async fn admit(
        self: &Arc<Self>,
        cancel: &CancellationToken,
    ) -> Result<Option<AdmittedWork>> {
        loop {
            let notified = self.wake.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let mut state = self.state.lock().expect("session control poisoned");
                Self::healthy(&state)?;
                if cancel.is_cancelled() {
                    return Ok(None);
                }
                if !state.pause_requested {
                    state.admitted += 1;
                    return Ok(Some(AdmittedWork(Some(self.clone()))));
                }
            }
            tokio::select! { _ = cancel.cancelled() => return Ok(None), _ = notified => {} }
        }
    }

    pub(crate) fn begin_execution(self: &Arc<Self>) -> ExecutionGuard {
        let mut state = self.state.lock().expect("session control poisoned");
        assert!(!state.executing, "session already has an execution owner");
        state.executing = true;
        state.boundary = false;
        ExecutionGuard(Some(self.clone()))
    }

    pub(crate) fn retain_on_forget(&self, native_active: impl FnOnce() -> bool) -> bool {
        let mut state = self.state.lock().expect("session control poisoned");
        if state.executing || state.admitted != 0 {
            state
                .incomplete
                .get_or_insert_with(|| "native session released before execution settled".into());
        }
        let retain = state.pause_requested
            || state.pause_after_response
            || state.mutation.is_some()
            || state.incomplete.is_some()
            || native_active();
        if !retain {
            state.retired = true;
        }
        drop(state);
        self.wake.notify_waiters();
        retain
    }
}

pub(crate) struct PausedMutationGuard {
    control: Option<Arc<SessionControl>>,
    kind: PausedMutationKind,
}

impl PausedMutationGuard {
    fn settle(&mut self, failure: Option<&str>) {
        if let Some(control) = self.control.take() {
            let mut state = control.state.lock().expect("session control poisoned");
            state.mutation = None;
            if let Some(detail) = failure {
                state.incomplete.get_or_insert_with(|| detail.into());
            }
            drop(state);
            control.wake.notify_waiters();
        }
    }

    pub(crate) fn complete(mut self) {
        self.settle(None);
    }

    pub(crate) fn fail(mut self, detail: &str) {
        self.settle(Some(detail));
    }
}

impl Drop for PausedMutationGuard {
    fn drop(&mut self) {
        self.settle(Some(&format!(
            "{} abandoned before settlement",
            self.kind.description()
        )));
    }
}

pub(crate) struct AdmittedWork(Option<Arc<SessionControl>>);
impl AdmittedWork {
    pub(crate) fn control(&self) -> &Arc<SessionControl> {
        self.0.as_ref().unwrap()
    }

    pub(crate) fn check<T>(&mut self, result: Result<T>) -> Result<T> {
        if result.is_err() {
            self.0
                .take()
                .unwrap()
                .state
                .lock()
                .expect("session control poisoned")
                .admitted -= 1;
        }
        result
    }
    pub(crate) fn complete(mut self) {
        self.0
            .take()
            .unwrap()
            .state
            .lock()
            .expect("session control poisoned")
            .admitted -= 1;
    }
}
impl Drop for AdmittedWork {
    fn drop(&mut self) {
        if let Some(control) = self.0.take() {
            let mut state = control.state.lock().expect("session control poisoned");
            state.admitted -= 1;
            state
                .incomplete
                .get_or_insert_with(|| "admitted work dropped before settlement".into());
            drop(state);
            control.wake.notify_waiters();
        }
    }
}

pub(crate) struct ExecutionGuard(Option<Arc<SessionControl>>);
impl ExecutionGuard {
    pub(crate) fn control(&self) -> &Arc<SessionControl> {
        self.0.as_ref().unwrap()
    }
    pub(crate) fn try_step(&self) -> Result<Option<AdmittedWork>> {
        let control = self.control();
        let mut state = control.state.lock().expect("session control poisoned");
        SessionControl::healthy(&state)?;
        if state.pause_requested {
            // The caller must drain owned outcomes before declaring a boundary.
            return Ok(None);
        }
        state.boundary = false;
        state.admitted += 1;
        Ok(Some(AdmittedWork(Some(control.clone()))))
    }
    pub(crate) fn boundary(&self, cancel: &CancellationToken) {
        let control = self.0.as_ref().unwrap();
        let mut state = control.state.lock().expect("session control poisoned");
        state.boundary = !cancel.is_cancelled();
    }
    pub(crate) fn preparation_boundary(&self, cancel: &CancellationToken) {
        let mut state = self
            .control()
            .state
            .lock()
            .expect("session control poisoned");
        state.machine_supports_response_breakpoint = None;
        state.boundary = !cancel.is_cancelled();
    }
    pub(crate) fn prepare_provider(
        &self,
        manages_own_context: bool,
        cancel: &CancellationToken,
    ) -> Result<()> {
        let mut state = self
            .control()
            .state
            .lock()
            .expect("session control poisoned");
        SessionControl::healthy(&state)?;
        state.machine_supports_response_breakpoint = Some(!manages_own_context);
        if state.pause_after_response && manages_own_context && !cancel.is_cancelled() {
            state.pause_requested = true;
            return Err(anyhow!(
                "model-response breakpoints are unavailable for providers managing their own context; disable the breakpoint or select another provider before resubmitting"
            ));
        }
        Ok(())
    }
    pub(crate) fn publish_response(
        &self,
        references: Vec<i64>,
        cancel: &CancellationToken,
    ) -> Result<()> {
        let mut state = self
            .control()
            .state
            .lock()
            .expect("session control poisoned");
        SessionControl::healthy(&state)?;
        if state.pause_after_response && !cancel.is_cancelled() {
            state.response_references = Some(references);
            state.pause_requested = true;
        }
        Ok(())
    }
    pub(crate) fn unsettled(&self) {
        self.0
            .as_ref()
            .unwrap()
            .state
            .lock()
            .expect("session control poisoned")
            .boundary = false;
    }
    pub(crate) fn complete(mut self) {
        let control = self.0.take().unwrap();
        let mut state = control.state.lock().expect("session control poisoned");
        state.executing = false;
        state.response_references = None;
        state.machine_supports_response_breakpoint = None;
        state.boundary = true;
    }
}
impl Drop for ExecutionGuard {
    fn drop(&mut self) {
        if let Some(control) = self.0.take() {
            let mut state = control.state.lock().expect("session control poisoned");
            state.executing = false;
            state.response_references = None;
            state.machine_supports_response_breakpoint = None;
            state.boundary = false;
            state
                .incomplete
                .get_or_insert_with(|| "execution dropped before settlement".into());
            drop(state);
            control.wake.notify_waiters();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn response_breakpoint_configuration_requires_idle_or_acknowledged_pause() {
        let control = Arc::new(SessionControl::default());
        let set = |enabled| control.set_response_breakpoint(enabled, || false, || false);
        set(true).unwrap();
        set(true).unwrap();
        assert!(control.is_busy());
        assert!(!control.retire_if_idle(|| false));
        assert!(control
            .with_running(|| panic!("armed voice reserved"))
            .is_err());
        assert!(control
            .set_response_breakpoint(true, || true, || false)
            .is_err());
        assert!(control
            .set_response_breakpoint(true, || false, || true)
            .is_err());
        let execution = control.begin_execution();
        assert!(set(false).is_err());
        let work = execution.try_step().unwrap().unwrap();
        control.request_pause(|| false).unwrap();
        execution.boundary(&CancellationToken::new());
        assert!(set(false).is_err());
        work.complete();
        set(false).unwrap();
        let edit = control
            .try_mutation(PausedMutationKind::Edit, || true)
            .unwrap()
            .unwrap();
        assert!(set(true).is_err());
        edit.complete();
        set(true).unwrap();
        execution.complete();
        control.mark_incomplete("earlier failure");
        assert!(set(false)
            .unwrap_err()
            .to_string()
            .contains("earlier failure"));
    }

    #[test]
    fn response_receipt_is_published_before_settlement_and_cleared_on_continuation() {
        let control = Arc::new(SessionControl::default());
        control
            .set_response_breakpoint(true, || false, || false)
            .unwrap();
        let cancel = CancellationToken::new();
        let execution = control.begin_execution();
        let work = execution.try_step().unwrap().unwrap();
        execution.publish_response(vec![11, 12], &cancel).unwrap();
        assert_eq!(
            control.snapshot("session", None).phase,
            SessionControlPhase::Pausing
        );
        work.complete();
        execution.boundary(&cancel);
        let status = control.snapshot("session", None);
        assert_eq!(status.phase, SessionControlPhase::Paused);
        assert_eq!(
            status.response_references,
            Some(vec!["11".into(), "12".into()])
        );
        let edit = control
            .try_mutation(PausedMutationKind::Edit, || true)
            .unwrap()
            .unwrap();
        assert!(control.resume().is_err());
        assert_eq!(
            control.snapshot("session", None).response_references,
            status.response_references
        );
        edit.complete();
        control
            .set_response_breakpoint(false, || true, || false)
            .unwrap();
        assert_eq!(
            control.snapshot("session", None).response_references,
            status.response_references
        );
        control.resume().unwrap();
        assert!(control
            .snapshot("session", None)
            .response_references
            .is_none());
        execution.publish_response(vec![13], &cancel).unwrap();
        assert!(!control.is_pause_requested());
        execution.boundary(&cancel);
        control.request_pause(|| false).unwrap();
        control
            .set_response_breakpoint(true, || true, || false)
            .unwrap();
        control.resume().unwrap();
        cancel.cancel();
        execution.publish_response(vec![14], &cancel).unwrap();
        assert!(!control.is_pause_requested());
        execution.complete();
    }

    #[test]
    fn response_breakpoint_capability_and_execution_cleanup_have_one_owner() {
        let control = Arc::new(SessionControl::default());
        let cancel = CancellationToken::new();
        let execution = control.begin_execution();
        execution.prepare_provider(true, &cancel).unwrap();
        control.request_pause(|| false).unwrap();
        execution.boundary(&cancel);
        assert!(control
            .set_response_breakpoint(true, || true, || false)
            .is_err());
        execution.preparation_boundary(&cancel);
        control
            .set_response_breakpoint(true, || true, || false)
            .unwrap();
        assert!(execution.prepare_provider(true, &cancel).is_err());
        cancel.cancel();
        execution.prepare_provider(true, &cancel).unwrap();
        execution.complete();
        let status = control.snapshot("session", None);
        assert_eq!(status.phase, SessionControlPhase::Paused);
        assert!(status.response_references.is_none());
        control
            .set_response_breakpoint(true, || false, || false)
            .unwrap();
        control.resume().unwrap();
        let execution = control.begin_execution();
        execution
            .publish_response(vec![15], &CancellationToken::new())
            .unwrap();
        control.mark_incomplete("first failure");
        assert!(control
            .snapshot("session", None)
            .response_references
            .is_none());
        drop(execution);
        assert_eq!(
            control.snapshot("session", None).detail.as_deref(),
            Some("first failure")
        );
    }

    #[test]
    fn ordinary_prompt_admission_orders_health_cancellation_and_pause() {
        let control = Arc::new(SessionControl::default());
        let cancelled = CancellationToken::new();
        cancelled.cancel();
        assert!(control.try_admit_prompt(&cancelled).unwrap().is_none());
        assert!(!control.is_busy());
        let work = control
            .try_admit_prompt(&CancellationToken::new())
            .unwrap()
            .unwrap();
        control.request_pause(|| false).unwrap();
        assert_eq!(
            control.snapshot("session", None).phase,
            SessionControlPhase::Pausing
        );
        control.check_health().unwrap();
        work.complete();
        assert_eq!(
            control.snapshot("session", None).phase,
            SessionControlPhase::Paused
        );
        assert!(control.try_admit_prompt(&cancelled).unwrap().is_none());
        assert!(control
            .try_admit_prompt(&CancellationToken::new())
            .err()
            .unwrap()
            .is::<OrdinaryPromptPaused>());
        control.mark_incomplete("earlier failure");
        let error = control.try_admit_prompt(&cancelled).err().unwrap();
        assert!(error.to_string().contains("earlier failure"));
        assert!(!error.is::<OrdinaryPromptPaused>());
        let retired = Arc::new(SessionControl::default());
        assert!(retired.retire_if_idle(|| false));
        assert_eq!(
            retired
                .try_admit_prompt(&cancelled)
                .err()
                .unwrap()
                .to_string(),
            SESSION_RELEASED
        );
    }

    #[test]
    fn retirement_and_admission_have_one_commitment_order() {
        let runtime = SessionRuntime::new(1);
        runtime.touch("session");
        let control = runtime.control("session").unwrap();
        let work = control.try_admit().unwrap();
        assert!(!control.retire_if_idle(|| false));
        work.complete();

        let (entered, entry) = std::sync::mpsc::channel();
        let (release, released) = std::sync::mpsc::channel();
        std::thread::scope(|scope| {
            let control = &control;
            let retiring = scope.spawn(move || {
                control.retire_if_idle(|| {
                    entered.send(()).unwrap();
                    released
                        .recv_timeout(std::time::Duration::from_secs(10))
                        .unwrap();
                    false
                })
            });
            entry
                .recv_timeout(std::time::Duration::from_secs(10))
                .unwrap();
            let admission = scope.spawn(move || {
                release.send(()).unwrap();
                control.try_admit()
            });
            assert!(retiring.join().unwrap());
            assert!(admission.join().unwrap().is_err());
        });
        assert!(control.resume().is_err());
        assert!(control
            .with_running(|| panic!("retired action ran"))
            .is_err());
    }

    #[test]
    fn management_pause_survives_concurrent_native_forget_and_reopen() {
        let runtime = super::super::session_runtime::SessionRuntime::new(1);
        runtime.touch("session");
        let (entered, entry) = std::sync::mpsc::channel();
        let (release, released) = std::sync::mpsc::channel();
        std::thread::scope(|scope| {
            let runtime = &runtime;
            let pause = scope.spawn(move || {
                runtime.with_owned_control("session", |control| {
                    entered.send(()).unwrap();
                    released
                        .recv_timeout(std::time::Duration::from_secs(10))
                        .unwrap();
                    control.request_pause(|| false)?;
                    Ok(control.snapshot("session", None))
                })
            });
            entry
                .recv_timeout(std::time::Duration::from_secs(10))
                .unwrap();
            let close = scope.spawn(move || {
                release.send(()).unwrap();
                runtime.forget("session");
                runtime.touch("session");
            });
            assert_eq!(
                pause.join().unwrap().unwrap().phase,
                SessionControlPhase::Paused
            );
            close.join().unwrap();
        });
        let state = runtime
            .with_owned_control("session", |control| Ok(control.snapshot("session", None)))
            .unwrap();
        assert_eq!(state.phase, SessionControlPhase::Paused);
    }
    use crate::agents::SessionRuntime;

    #[test]
    fn pause_requires_explicit_boundary_and_all_admitted_work() {
        let control = Arc::new(SessionControl::default());
        let execution = control.begin_execution();
        let work = execution.try_step().unwrap().unwrap();
        control.request_pause(|| false).unwrap();
        assert!(execution.try_step().unwrap().is_none());
        assert_eq!(
            control.snapshot("session", None).phase,
            SessionControlPhase::Pausing
        );
        execution.boundary(&CancellationToken::new());
        assert_eq!(
            control.snapshot("session", None).phase,
            SessionControlPhase::Pausing
        );
        work.complete();
        assert_eq!(
            control.snapshot("session", None).phase,
            SessionControlPhase::Paused
        );
        let cancel = CancellationToken::new();
        control.begin_settlement(|| cancel.cancel());
        execution.boundary(&cancel);
        assert_eq!(
            control.snapshot("session", None).phase,
            SessionControlPhase::Pausing
        );
        execution.complete();
        assert_eq!(
            control.snapshot("session", None).phase,
            SessionControlPhase::Paused
        );
        control.request_pause(|| false).unwrap();
        control.resume().unwrap();
        control.resume().unwrap();
        assert_eq!(
            control.snapshot("session", None).phase,
            SessionControlPhase::Running
        );
    }

    #[tokio::test]
    async fn cancellation_before_admission_does_not_block_resume() {
        let control = Arc::new(SessionControl::default());
        control.request_pause(|| false).unwrap();
        let cancelled = CancellationToken::new();
        cancelled.cancel();
        assert!(control.admit(&cancelled).await.unwrap().is_none());
        assert!(!control.snapshot("session", None).held_input);
        control.resume().unwrap();
        control.try_admit().unwrap().complete();
    }

    #[test]
    fn context_edit_requires_settled_pause_and_is_not_native_admitted_work() {
        let control = Arc::new(SessionControl::default());
        assert!(control
            .try_mutation(PausedMutationKind::Edit, || true)
            .is_err());
        let execution = control.begin_execution();
        let work = execution.try_step().unwrap().unwrap();
        control.request_pause(|| false).unwrap();
        assert!(control
            .try_mutation(PausedMutationKind::Edit, || true)
            .is_err());
        execution.boundary(&CancellationToken::new());
        assert!(control
            .try_mutation(PausedMutationKind::Edit, || true)
            .is_err());
        work.complete();
        let edit = control
            .try_mutation(PausedMutationKind::Edit, || true)
            .unwrap()
            .unwrap();
        let status = control.snapshot("session", None);
        assert_eq!(status.phase, SessionControlPhase::Pausing);
        assert_eq!(status.detail.as_deref(), Some("context edit in progress"));
        assert!(control.resume().is_err());
        assert!(control
            .try_mutation(PausedMutationKind::Edit, || true)
            .is_err());
        edit.complete();
        assert_eq!(
            control.snapshot("session", None).phase,
            SessionControlPhase::Paused
        );
        assert!(control.snapshot("session", None).detail.is_none());
        execution.complete();
        control.resume().unwrap();
    }

    #[test]
    fn edit_observation_is_checked_after_waiting_for_the_native_transition() {
        let control = Arc::new(SessionControl::default());
        let (sender, receiver) = tokio::sync::oneshot::channel::<()>();
        let (entered, entry) = std::sync::mpsc::channel();
        let (release, released) = std::sync::mpsc::channel();
        std::thread::scope(|scope| {
            let control = &control;
            let native = scope.spawn(move || {
                control
                    .request_pause(|| {
                        entered.send(()).unwrap();
                        released
                            .recv_timeout(std::time::Duration::from_secs(10))
                            .unwrap();
                        false
                    })
                    .unwrap();
            });
            entry
                .recv_timeout(std::time::Duration::from_secs(10))
                .unwrap();
            let edit = scope.spawn(move || {
                control.try_mutation(PausedMutationKind::Edit, || !sender.is_closed())
            });
            drop(receiver);
            release.send(()).unwrap();
            native.join().unwrap();
            assert!(edit.join().unwrap().unwrap().is_none());
        });
        let status = control.snapshot("session", None);
        assert_eq!(status.phase, SessionControlPhase::Paused);
        assert!(status.detail.is_none());
        control.resume().unwrap();
    }

    #[tokio::test]
    async fn cancellation_and_edit_have_one_native_settlement_order() {
        let control = Arc::new(SessionControl::default());
        let execution = control.begin_execution();
        control.request_pause(|| false).unwrap();
        execution.boundary(&CancellationToken::new());
        let edit = control
            .try_mutation(PausedMutationKind::Edit, || true)
            .unwrap()
            .unwrap();
        let cancel = CancellationToken::new();
        control.begin_settlement(|| cancel.cancel());
        {
            let abandoned = control.terminal_settlement();
            tokio::pin!(abandoned);
            assert!(futures::poll!(abandoned.as_mut()).is_pending());
        }
        let settlement = control.terminal_settlement();
        tokio::pin!(settlement);
        assert!(futures::poll!(settlement.as_mut()).is_pending());
        edit.complete();
        let settlement = settlement.await;
        assert!(control
            .try_mutation(PausedMutationKind::Edit, || true)
            .is_err());
        settlement.complete();
        execution.complete();
        assert!(control.snapshot("session", None).detail.is_none());
        control
            .try_mutation(PausedMutationKind::Edit, || true)
            .unwrap()
            .unwrap()
            .complete();
        control.resume().unwrap();

        let control = Arc::new(SessionControl::default());
        let execution = control.begin_execution();
        control.mark_incomplete("native settlement failed");
        control.terminal_settlement().await.complete();
        execution.complete();
        assert_eq!(
            control.snapshot("session", None).detail.as_deref(),
            Some("native settlement failed")
        );
        assert!(control.resume().is_err());
    }

    #[tokio::test]
    async fn compaction_blocks_resume_and_terminal_work_until_settled() {
        let control = Arc::new(SessionControl::default());
        let execution = control.begin_execution();
        control.request_pause(|| false).unwrap();
        execution.boundary(&CancellationToken::new());
        let reserve = || {
            control
                .try_mutation(PausedMutationKind::Compact, || true)
                .unwrap()
                .unwrap()
        };
        let compact = reserve();
        let status = control.snapshot("session", None);
        assert_eq!(status.phase, SessionControlPhase::Pausing);
        assert_eq!(
            status.detail.as_deref(),
            Some("context compaction in progress")
        );
        assert!(control.resume().is_err());
        assert!(control
            .try_mutation(PausedMutationKind::Edit, || true)
            .is_err());
        let terminal = control.terminal_settlement();
        tokio::pin!(terminal);
        assert!(futures::poll!(terminal.as_mut()).is_pending());
        compact.complete();
        terminal.await.complete();
        execution.complete();
        assert_eq!(
            control.snapshot("session", None).phase,
            SessionControlPhase::Paused
        );

        let compact = reserve();
        control.mark_incomplete("prior native failure");
        compact.fail("compaction failed");
        assert_eq!(
            control.snapshot("session", None).detail.as_deref(),
            Some("prior native failure")
        );
        assert!(control.resume().is_err());

        let control = Arc::new(SessionControl::default());
        control.request_pause(|| false).unwrap();
        drop(
            control
                .try_mutation(PausedMutationKind::Compact, || true)
                .unwrap()
                .unwrap(),
        );
        assert_eq!(
            control.snapshot("session", None).detail.as_deref(),
            Some("context compaction abandoned before settlement")
        );
        assert!(control.resume().is_err());
    }

    #[test]
    fn abandoned_edits_fail_closed_and_settled_edits_preserve_native_failure() {
        let control = Arc::new(SessionControl::default());
        control.request_pause(|| false).unwrap();
        drop(
            control
                .try_mutation(PausedMutationKind::Edit, || true)
                .unwrap()
                .unwrap(),
        );
        assert_eq!(
            control.snapshot("session", None).detail.as_deref(),
            Some("context edit abandoned before settlement")
        );
        assert!(control.resume().is_err());

        let control = Arc::new(SessionControl::default());
        control.request_pause(|| false).unwrap();
        let edit = control
            .try_mutation(PausedMutationKind::Edit, || true)
            .unwrap()
            .unwrap();
        control.mark_incomplete("native settlement failed");
        edit.complete();
        assert_eq!(
            control.snapshot("session", None).detail.as_deref(),
            Some("native settlement failed")
        );
        assert!(control.resume().is_err());
    }

    #[test]
    fn incomplete_settlement_survives_forget_and_reopening() {
        let runtime = SessionRuntime::new(1);
        assert!(runtime.control("missing").is_none());
        let control = runtime.ensure_control("session");
        let execution = control.begin_execution();
        runtime.forget("session");
        execution.complete();
        runtime.touch("session");
        let reopened = runtime.control("session").unwrap();
        assert!(Arc::ptr_eq(&control, &reopened));
        reopened.request_pause(|| false).unwrap();
        assert_eq!(
            reopened.snapshot("session", None).phase,
            SessionControlPhase::Pausing
        );
        assert!(reopened.snapshot("session", None).detail.is_some());
        assert!(reopened.resume().is_err());
    }

    #[test]
    fn dropped_work_blocks_execution_without_a_prior_pause() {
        let control = Arc::new(SessionControl::default());
        drop(control.try_admit().unwrap());
        assert_eq!(
            control.snapshot("session", None).phase,
            SessionControlPhase::Pausing
        );
        assert!(control.try_admit().is_err());
        assert!(control.resume().is_err());
    }
}
