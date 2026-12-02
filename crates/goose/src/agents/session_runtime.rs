use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use goose_agent::steer::SteerQueue;
use indexmap::IndexMap;
use tokio::sync::mpsc;

use super::active_run::ActiveRunRegistry;
use super::extension_manager::ClientContext;
use super::session_control::{SessionControl, SESSION_RELEASED};
use super::tool_confirmation_coordinator::ToolConfirmationCoordinator;
use crate::conversation::message::Message;
use crate::session::SessionNameUpdate;

/// A client connection that has a session open.
#[derive(Clone)]
pub struct Attachment {
    pub client: ClientContext,
    pub session_names: Option<mpsc::UnboundedSender<SessionNameUpdate>>,
}

/// Everything goose keeps for a live session besides its record: which connections have it
/// open, whether it is resident, its run, confirmations and pending steers.
pub struct SessionRuntime {
    max_sessions: usize,
    resident: Mutex<lru::LruCache<String, ()>>,
    /// Per session, in attach order; the last one is who the session currently talks to.
    attachments: Mutex<HashMap<String, IndexMap<u64, Attachment>>>,
    steer_queues: Mutex<HashMap<String, SteerQueue>>,
    lifetimes: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    controls: Mutex<HashMap<String, Arc<SessionControl>>>,
    pub(super) confirmations: ToolConfirmationCoordinator,
    pub runs: Arc<ActiveRunRegistry>,
}

impl SessionRuntime {
    pub(super) fn new(max_sessions: usize) -> Self {
        Self {
            max_sessions: max_sessions.max(1),
            resident: Mutex::new(lru::LruCache::unbounded()),
            attachments: Mutex::new(HashMap::new()),
            steer_queues: Mutex::new(HashMap::new()),
            lifetimes: Mutex::new(HashMap::new()),
            controls: Mutex::new(HashMap::new()),
            confirmations: ToolConfirmationCoordinator::new(),
            runs: Arc::new(ActiveRunRegistry::default()),
        }
    }

    /// Marks the session as in use and returns the sessions to release to stay within
    /// `max_sessions`: least recently used first, never `session_id` itself and never a
    /// busy one. When every other session is busy the limit is exceeded until a turn ends
    /// or another session is touched.
    pub(super) fn touch(&self, session_id: &str) -> Vec<String> {
        self.ensure_control(session_id);
        let mut resident = self.resident.lock().expect("session runtime poisoned");
        resident.put(session_id.to_string(), ());
        self.over_limit(&mut resident, Some(session_id))
    }

    pub(super) fn trim(&self) -> Vec<String> {
        let mut resident = self.resident.lock().expect("session runtime poisoned");
        self.over_limit(&mut resident, None)
    }

    fn over_limit(
        &self,
        resident: &mut lru::LruCache<String, ()>,
        keep: Option<&str>,
    ) -> Vec<String> {
        let excess = resident.len().saturating_sub(self.max_sessions);
        let evicted: Vec<String> = resident
            .iter()
            .rev()
            .map(|(id, ())| id.clone())
            .filter(|id| Some(id.as_str()) != keep && !self.is_busy(id))
            .take(excess)
            .collect();
        for id in &evicted {
            resident.pop(id);
        }
        evicted
    }

    /// Held while a session is attached or released, so a release never clears a session
    /// that was attached while it ran.
    pub(super) async fn lock_lifetime(&self, session_id: &str) -> LifetimeGuard<'_> {
        let lock = self
            .lifetimes
            .lock()
            .expect("session runtime poisoned")
            .entry(session_id.to_string())
            .or_default()
            .clone();
        LifetimeGuard {
            runtime: self,
            session_id: session_id.to_string(),
            _held: lock.lock_owned().await,
        }
    }

    pub(super) fn attach(&self, session_id: &str, connection: u64, attachment: Attachment) {
        self.ensure_control(session_id);
        let mut attachments = self.attachments.lock().expect("session runtime poisoned");
        let connections = attachments.entry(session_id.to_string()).or_default();
        connections.shift_remove(&connection);
        connections.insert(connection, attachment);
    }

    pub fn is_attached(&self, session_id: &str, connection: u64) -> bool {
        self.attachments
            .lock()
            .expect("session runtime poisoned")
            .get(session_id)
            .is_some_and(|connections| connections.contains_key(&connection))
    }

    pub fn is_open(&self, session_id: &str) -> bool {
        self.attachments
            .lock()
            .expect("session runtime poisoned")
            .contains_key(session_id)
    }

    /// Removes the connection from the session and returns who the session talks to now,
    /// `None` when no connection has it open any more.
    pub(super) fn detach(&self, session_id: &str, connection: u64) -> Option<Attachment> {
        let mut attachments = self.attachments.lock().expect("session runtime poisoned");
        let connections = attachments.get_mut(session_id)?;
        connections.shift_remove(&connection);
        let latest = connections.last().map(|(_, attachment)| attachment.clone());
        if latest.is_none() {
            attachments.remove(session_id);
        }
        latest
    }

    pub(super) fn sessions_for_connection(&self, connection: u64) -> Vec<String> {
        self.attachments
            .lock()
            .expect("session runtime poisoned")
            .iter()
            .filter(|(_, connections)| connections.contains_key(&connection))
            .map(|(session_id, _)| session_id.clone())
            .collect()
    }

    pub(super) fn session_names(
        &self,
        session_id: &str,
    ) -> Option<mpsc::UnboundedSender<SessionNameUpdate>> {
        self.attachments
            .lock()
            .expect("session runtime poisoned")
            .get(session_id)
            .and_then(|connections| connections.last())
            .and_then(|(_, attachment)| attachment.session_names.clone())
    }

    pub(super) fn steer_queue(&self, session_id: &str) -> SteerQueue {
        self.steer_queues
            .lock()
            .expect("session runtime poisoned")
            .entry(session_id.to_string())
            .or_default()
            .clone()
    }

    pub(super) async fn steer(&self, session_id: &str, message: Message) {
        self.steer_queue(session_id).lock().await.push_back(message);
    }

    pub(super) fn discard_pending_steers(&self, session_id: &str) {
        self.steer_queues
            .lock()
            .expect("session runtime poisoned")
            .remove(session_id);
    }

    /// Commits idle eviction atomically with management and admission. The caller holds
    /// the native lifetime lock through subsequent asynchronous resource cleanup.
    pub(super) fn evict_if_idle(&self, session_id: &str) -> bool {
        let mut resident = self.resident.lock().expect("session runtime poisoned");
        let mut controls = self.controls.lock().expect("session runtime poisoned");
        if resident.contains(session_id) {
            return false;
        }
        let native_busy =
            || self.confirmations.has_active_turn(session_id) || self.runs.is_active(session_id);
        let idle = controls.get(session_id).map_or_else(
            || !native_busy(),
            |control| control.retire_if_idle(native_busy),
        );
        if !idle {
            resident.put(session_id.to_string(), ());
            resident.demote(session_id);
            return false;
        }
        controls.remove(session_id);
        self.forget_state(session_id);
        true
    }

    /// A Live conversation runs without a turn, and a prompt registers its run before
    /// its turn starts.
    fn is_busy(&self, session_id: &str) -> bool {
        self.confirmations.has_active_turn(session_id)
            || self.runs.is_active(session_id)
            || self
                .control(session_id)
                .is_some_and(|control| control.is_busy())
    }

    pub(crate) fn control(&self, session_id: &str) -> Option<Arc<SessionControl>> {
        self.controls
            .lock()
            .expect("session runtime poisoned")
            .get(session_id)
            .cloned()
    }

    pub(crate) fn with_mapped_control<T>(
        &self,
        session_id: &str,
        action: impl FnOnce(&Arc<SessionControl>) -> T,
    ) -> Option<T> {
        let _resident = self.resident.lock().expect("session runtime poisoned");
        let controls = self.controls.lock().expect("session runtime poisoned");
        controls.get(session_id).map(action)
    }

    pub(crate) fn with_control_or_insert<T>(
        &self,
        session_id: &str,
        action: impl FnOnce(&Arc<SessionControl>) -> T,
    ) -> T {
        let _resident = self.resident.lock().expect("session runtime poisoned");
        let mut controls = self.controls.lock().expect("session runtime poisoned");
        action(controls.entry(session_id.into()).or_default())
    }

    pub(crate) fn with_attached_control<T>(
        &self,
        session_id: &str,
        connection: u64,
        action: impl FnOnce(&Arc<SessionControl>) -> anyhow::Result<T>,
    ) -> anyhow::Result<T> {
        self.with_mapped_control(session_id, |control| {
            anyhow::ensure!(self.is_attached(session_id, connection), SESSION_RELEASED);
            action(control)
        })
        .unwrap_or_else(|| Err(anyhow::anyhow!(SESSION_RELEASED)))
    }

    pub(crate) fn with_owned_control<T>(
        &self,
        session_id: &str,
        action: impl FnOnce(&Arc<SessionControl>) -> anyhow::Result<T>,
    ) -> anyhow::Result<T> {
        // Match LRU's lock order and keep lookup/action atomic with forget.
        let resident = self.resident.lock().expect("session runtime poisoned");
        let controls = self.controls.lock().expect("session runtime poisoned");
        let control = controls
            .get(session_id)
            .filter(|control| {
                resident.contains(session_id)
                    || self.is_open(session_id)
                    || self.runs.is_active(session_id)
                    || control.is_busy()
            })
            .ok_or_else(|| anyhow::anyhow!("session is not owned by the live runtime"))?;
        action(control)
    }

    pub(crate) fn ensure_control(&self, session_id: &str) -> Arc<SessionControl> {
        self.controls
            .lock()
            .expect("session runtime poisoned")
            .entry(session_id.into())
            .or_default()
            .clone()
    }

    /// Drops everything kept for the session and cancels its run.
    pub(super) fn forget(&self, session_id: &str) {
        let mut resident = self.resident.lock().expect("session runtime poisoned");
        let mut controls = self.controls.lock().expect("session runtime poisoned");
        if controls
            .get(session_id)
            .is_some_and(|control| !control.retain_on_forget(|| self.runs.is_active(session_id)))
        {
            controls.remove(session_id);
        }
        resident.pop(session_id);
        self.forget_state(session_id);
    }

    fn forget_state(&self, session_id: &str) {
        self.attachments
            .lock()
            .expect("session runtime poisoned")
            .remove(session_id);
        self.discard_pending_steers(session_id);
        self.confirmations.release(session_id);
        self.runs.cancel_agent_run(session_id);
    }
}

pub(super) struct LifetimeGuard<'a> {
    runtime: &'a SessionRuntime,
    session_id: String,
    _held: tokio::sync::OwnedMutexGuard<()>,
}

impl Drop for LifetimeGuard<'_> {
    fn drop(&mut self) {
        let mut lifetimes = self
            .runtime
            .lifetimes
            .lock()
            .expect("session runtime poisoned");
        // The map's reference and ours: nobody else is waiting.
        if lifetimes
            .get(&self.session_id)
            .is_some_and(|lock| Arc::strong_count(lock) == 2)
        {
            lifetimes.remove(&self.session_id);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agents::session_control::OrdinaryPromptPaused;
    use crate::agents::GoosePlatform;
    use crate::config::GooseMode;
    use crate::session::{SessionManager, SessionType};
    use tokio_util::sync::CancellationToken;

    #[test]
    fn attached_admission_refuses_lost_ownership_without_creating_state() {
        let runtime = SessionRuntime::new(1);
        for connection in [1, 2] {
            runtime.attach(
                "attached",
                connection,
                Attachment {
                    client: ClientContext::new(&GoosePlatform::GooseCli, None),
                    session_names: None,
                },
            );
        }
        let control = runtime.control("attached").unwrap();
        runtime.detach("attached", 1);
        assert!(runtime.is_attached("attached", 2));
        let admit = |connection| {
            runtime.with_attached_control("attached", connection, |current| {
                current.try_admit_prompt(&CancellationToken::new())
            })
        };
        assert_eq!(admit(1).err().unwrap().to_string(), SESSION_RELEASED);
        assert!(!control.is_busy());
        admit(2).unwrap().unwrap().complete();
        assert!(Arc::ptr_eq(&runtime.control("attached").unwrap(), &control));

        runtime.forget("attached");
        assert_eq!(admit(2).err().unwrap().to_string(), SESSION_RELEASED);
        assert!(runtime.control("attached").is_none());
        assert!(!runtime.is_open("attached"));
    }

    #[tokio::test]
    async fn prompt_acquisition_preserves_control_installed_after_validation() {
        let root = tempfile::tempdir().unwrap();
        let manager = SessionManager::new(root.path().to_owned());
        let session = manager
            .create_session(
                root.path().to_owned(),
                "validated".into(),
                SessionType::User,
                GooseMode::Auto,
            )
            .await
            .unwrap();
        let runtime = SessionRuntime::new(1);
        assert!(runtime.with_mapped_control(&session.id, |_| ()).is_none());
        let session = manager.get_session(&session.id, false).await.unwrap();
        let control = runtime.ensure_control(&session.id);
        control.request_pause(|| false).unwrap();
        let acquire = || {
            runtime.with_control_or_insert(&session.id, |current| {
                assert!(Arc::ptr_eq(current, &control));
                current.try_admit_prompt(&CancellationToken::new())
            })
        };
        assert!(acquire().err().unwrap().is::<OrdinaryPromptPaused>());
        control.mark_incomplete("earlier failure");
        assert!(acquire()
            .err()
            .unwrap()
            .to_string()
            .contains("earlier failure"));
        assert!(Arc::ptr_eq(
            &runtime.control(&session.id).unwrap(),
            &control
        ));
    }
}
