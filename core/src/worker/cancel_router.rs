//! Attempt cancel/stop routing and held-dispatch registry for a worker process.
//!
//! Tracks every attempt currently held on a child seat keyed by its 0.9.0
//! fence [`AttemptFenceKey`] (`task_run_id`, `claim_generation`). Routes stops
//! arriving from:
//! - PostgreSQL `LISTEN` notices on [`CANCEL_CHANNEL`] (`<task_run_id> <claim_generation>`
//!   or `<task_run_id> <claim_generation> <stop_cause_code>`).
//! - Recovery polling (`poll_attempt_stop_states`) triggered on listener gaps,
//!   overflows, malformed payloads, or explicit reconciliation ticks.

use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::broker::claims::{poll_attempt_stop_states, AttemptStopState};
use crate::broker::core_rows::StatementLog;
use crate::broker::error::BrokerError;
use crate::db::{CorePool, PayloadEvent, PayloadSubscription};
use crate::worker::executor::protocol::{
    BoundedText, CancelRunCause, ProcessId, RunLease, RunLeaseMs,
};
use crate::worker::runner_beats::{ChildKillHook, ChildKillOutcome, LeaseSink, SelfStopReason};

#[cfg(test)]
mod tests;

/// PostgreSQL `NOTIFY` channel for stop requests on running attempts.
pub const CANCEL_CHANNEL: &str = "horsies_task_cancel";

/// Maximum characters quoted from a malformed cancel notice payload.
pub const MAX_QUOTED_NOTICE_CHARS: usize = 120;

/// Maximum keys queried per `poll_attempt_stop_states` batch.
pub const MAX_STOP_STATE_POLL_BATCH: usize = 256;

/// Bounded preview of a rejected cancel notice payload.
pub type QuotedNotice = BoundedText<MAX_QUOTED_NOTICE_CHARS>;

/// Fencing key identifying one claimed/begun attempt held by this worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct AttemptFenceKey {
    pub task_run_id: Uuid,
    pub claim_generation: i64,
}

impl AttemptFenceKey {
    pub const fn new(task_run_id: Uuid, claim_generation: i64) -> Self {
        Self {
            task_run_id,
            claim_generation,
        }
    }
}

/// Why a held attempt must stop.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum StopCause {
    /// Operator task-run cancel (`horsies_attempt_queue.stop_cause = 3`).
    OperatorCancel,
    /// Owning workflow run is ending (`stop_cause = 4`).
    WorkflowEnding,
    /// Stopped by workflow code (`stop_cause = 6`).
    WorkflowStopSteps,
    /// Task run cancelled by another run (`stop_cause = 7`).
    RunCancel,
    /// Fence no longer belongs to this worker/generation.
    ClaimLost,
}

impl StopCause {
    /// Decodes `horsies_attempt_queue.stop_cause` (`3, 4, 6, 7`).
    pub const fn from_db_stop_cause(code: i16) -> Option<Self> {
        match code {
            3 => Some(Self::OperatorCancel),
            4 => Some(Self::WorkflowEnding),
            6 => Some(Self::WorkflowStopSteps),
            7 => Some(Self::RunCancel),
            _ => None,
        }
    }

    /// Encodes as `horsies_attempt_queue.stop_cause` when applicable (`None` for `ClaimLost`).
    pub const fn as_db_stop_cause(self) -> Option<i16> {
        match self {
            Self::OperatorCancel => Some(3),
            Self::WorkflowEnding => Some(4),
            Self::WorkflowStopSteps => Some(6),
            Self::RunCancel => Some(7),
            Self::ClaimLost => None,
        }
    }

    /// Maps this stop cause onto the Protocol v11 `cancel_run` frame cause.
    pub const fn as_cancel_run_cause(self) -> CancelRunCause {
        match self {
            Self::OperatorCancel => CancelRunCause::Operator,
            Self::WorkflowEnding => CancelRunCause::WorkflowEnding,
            Self::WorkflowStopSteps => CancelRunCause::WorkflowStopSteps,
            Self::RunCancel => CancelRunCause::RunCancel,
            Self::ClaimLost => CancelRunCause::ClaimLost,
        }
    }

    /// Whether this stop indicates a lost claim rather than a task/workflow cancel.
    pub const fn is_claim_lost(self) -> bool {
        matches!(self, Self::ClaimLost)
    }
}

/// Result of calling [`LiveDispatches::request_stop`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StopRouting {
    /// Stop was recorded and the seat's [`CancelBell`] was woken.
    Routed,
    /// A stop had already been recorded for this attempt.
    AlreadyRequested { existing: StopCause },
    /// No dispatch with this fence key is currently held.
    NotHeld,
}

/// Result of taking a pending stop request from a [`HeldDispatch`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StopTake {
    Requested(StopCause),
    NoRequest,
}

/// Returned by [`LiveDispatches::hold`] after the registry has closed fail-closed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("live dispatch registry is closed")]
pub struct RegistryClosed;

/// Wake-up bell shared between [`LiveDispatches`] and a slot watching for cancels.
#[derive(Debug, Clone, Default)]
pub struct CancelBell {
    notify: Arc<Notify>,
}

impl CancelBell {
    pub fn notify(&self) {
        self.notify.notify_one();
    }

    pub async fn notified(&self) {
        self.notify.notified().await;
    }

    /// Alias matching slot event-loop naming.
    pub async fn rung(&self) {
        self.notified().await;
    }
}

/// Optional child-process control hook attached to a held dispatch so the
/// liveness beat writer and watchdog can forward seat leases and kill children.
pub trait HeldChildControl: Send + Sync {
    /// Forwards an updated seat-occupant lease to the child's lease line.
    fn update_seat_lease(&self, lease: Option<Duration>);
    /// Sends SIGKILL (or equivalent) to the child during fail-closed self-stop.
    fn kill_for_self_stop(&self) -> bool;
    /// Optional OS process id of the child hosting this seat occupant.
    fn pid(&self) -> Option<ProcessId> {
        None
    }
}

struct DispatchEntry {
    bell: CancelBell,
    stop: Option<StopCause>,
    taken: bool,
    child: Option<Arc<dyn HeldChildControl>>,
}

#[derive(Default)]
struct LiveDispatchesState {
    closed: bool,
    current_lease: Option<Duration>,
    entries: HashMap<AttemptFenceKey, DispatchEntry>,
}

/// Thread-safe registry of attempts currently held on worker child seats.
#[derive(Clone, Default)]
pub struct LiveDispatches {
    inner: Arc<Mutex<LiveDispatchesState>>,
}

impl std::fmt::Debug for LiveDispatches {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let guard = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        f.debug_struct("LiveDispatches")
            .field("closed", &guard.closed)
            .field("held_count", &guard.entries.len())
            .finish()
    }
}

impl LiveDispatches {
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers `key` as held on a child seat, returning an RAII [`HeldDispatch`]
    /// guard that unregisters on drop.
    pub fn hold(
        &self,
        key: AttemptFenceKey,
        bell: CancelBell,
        child: Option<Arc<dyn HeldChildControl>>,
    ) -> Result<HeldDispatch, RegistryClosed> {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if guard.closed {
            return Err(RegistryClosed);
        }
        guard.entries.insert(
            key,
            DispatchEntry {
                bell,
                stop: None,
                taken: false,
                child,
            },
        );
        Ok(HeldDispatch {
            key,
            live: self.clone(),
        })
    }

    /// Routes a stop cause to the held dispatch matching `key`.
    pub fn request_stop(&self, key: AttemptFenceKey, cause: StopCause) -> StopRouting {
        let bell_to_wake = {
            let mut guard = self
                .inner
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let Some(entry) = guard.entries.get_mut(&key) else {
                return StopRouting::NotHeld;
            };
            if let Some(existing) = entry.stop {
                return StopRouting::AlreadyRequested { existing };
            }
            entry.stop = Some(cause);
            entry.bell.clone()
        };
        bell_to_wake.notify();
        StopRouting::Routed
    }

    /// Returns all held attempt fence keys that do not yet have a stop recorded.
    pub fn unstopped_keys(&self) -> Vec<AttemptFenceKey> {
        let guard = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard
            .entries
            .iter()
            .filter_map(|(&key, entry)| entry.stop.is_none().then_some(key))
            .collect()
    }

    /// Returns the number of currently held dispatches.
    pub fn len(&self) -> usize {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .entries
            .len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Closes the registry fail-closed so no new dispatch can be held.
    pub fn close(&self) {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.closed = true;
    }

    /// Updates the current seat-occupant run lease (forwarded to every held child
    /// and stamped onto newly sent run frames).
    pub fn set_run_lease(&self, lease: Option<Duration>) {
        self.on_lease_updated(lease);
    }

    /// Enables seat-occupant run lease enforcement with `window` from now.
    pub fn enforce_run_leases_from_now(&self, window: Duration) {
        self.set_run_lease(Some(window));
    }

    /// Returns all currently held task run ids (sorted for deterministic inspection).
    pub fn held_task_ids(&self) -> Vec<Uuid> {
        let guard = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut ids: Vec<Uuid> = guard.entries.keys().map(|key| key.task_run_id).collect();
        ids.sort();
        ids
    }

    /// Returns the distinct OS process ids of children currently holding dispatches.
    pub fn held_child_pids(&self) -> Vec<ProcessId> {
        let guard = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut pids: Vec<ProcessId> = guard
            .entries
            .values()
            .filter_map(|entry| entry.child.as_ref().and_then(|c| c.pid()))
            .collect();
        pids.sort();
        pids.dedup();
        pids
    }

    /// Reads the current [`RunLease`] to stamp onto a newly dispatched run frame.
    pub fn current_run_lease(&self) -> RunLease {
        let lease = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .current_lease;
        duration_to_run_lease(lease)
    }

    fn take_stop(&self, key: AttemptFenceKey) -> StopTake {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let Some(entry) = guard.entries.get_mut(&key) else {
            return StopTake::NoRequest;
        };
        if entry.taken {
            return StopTake::NoRequest;
        }
        if let Some(cause) = entry.stop {
            entry.taken = true;
            StopTake::Requested(cause)
        } else {
            StopTake::NoRequest
        }
    }

    fn release(&self, key: AttemptFenceKey) {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.entries.remove(&key);
    }
}

impl LeaseSink for LiveDispatches {
    fn on_lease_updated(&self, lease: Option<Duration>) {
        let controls: Vec<Arc<dyn HeldChildControl>> = {
            let mut guard = self
                .inner
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            guard.current_lease = lease;
            guard
                .entries
                .values()
                .filter_map(|entry| entry.child.clone())
                .collect()
        };
        for control in controls {
            control.update_seat_lease(lease);
        }
    }
}

/// Converts an optional remaining seat-occupant lease duration into a protocol
/// [`RunLease`] value.
pub fn duration_to_run_lease(lease: Option<Duration>) -> RunLease {
    let Some(duration) = lease else {
        return RunLease::NotEnforced;
    };
    let ms = u64::try_from(duration.as_millis())
        .unwrap_or(u64::MAX)
        .max(1);
    match RunLeaseMs::new(ms) {
        Some(remaining_ms) => RunLease::Until { remaining_ms },
        None => RunLease::NotEnforced,
    }
}

impl ChildKillHook for LiveDispatches {
    fn kill_held_children(
        &self,
        _reason: &SelfStopReason,
        _kill_wait: Duration,
    ) -> ChildKillOutcome {
        let controls: Vec<Arc<dyn HeldChildControl>> = {
            let mut guard = self
                .inner
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            guard.closed = true;
            guard
                .entries
                .values()
                .filter_map(|entry| entry.child.clone())
                .collect()
        };
        let mut killed = 0usize;
        for control in controls {
            if control.kill_for_self_stop() {
                killed += 1;
            }
        }
        ChildKillOutcome::AllExited { killed }
    }
}

/// RAII guard for one held dispatch in [`LiveDispatches`].
pub struct HeldDispatch {
    key: AttemptFenceKey,
    live: LiveDispatches,
}

impl HeldDispatch {
    pub const fn key(&self) -> AttemptFenceKey {
        self.key
    }

    /// Takes a newly routed stop cause once (returns [`StopTake::NoRequest`] thereafter).
    pub fn take_stop(&self) -> StopTake {
        self.live.take_stop(self.key)
    }

    /// Returns the current seat-occupant run lease to carry in the run frame.
    pub fn run_lease(&self) -> RunLease {
        self.live.current_run_lease()
    }
}

impl Drop for HeldDispatch {
    fn drop(&mut self) {
        self.live.release(self.key);
    }
}

// ---------------------------------------------------------------------------
// Cancel notice parsing & polling router
// ---------------------------------------------------------------------------

/// Parsed payload from [`CANCEL_CHANNEL`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CancelNotice {
    pub key: AttemptFenceKey,
    pub cause: StopCause,
}

/// Why a payload on [`CANCEL_CHANNEL`] failed to parse.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum NoticeRefused {
    #[error("cancel notice '{payload}' must have 2 or 3 space-separated fields")]
    BadFieldCount { payload: QuotedNotice },
    #[error("task_run_id in cancel notice '{payload}' is not a valid UUID")]
    TaskIdInvalid { payload: QuotedNotice },
    #[error("claim_generation in cancel notice '{payload}' is not a positive i64")]
    ClaimGenerationInvalid { payload: QuotedNotice },
    #[error("stop_cause in cancel notice '{payload}' is not a known stop cause code (3, 4, 6, 7)")]
    StopCauseInvalid { payload: QuotedNotice },
}

/// Parses `<task_run_id> <claim_generation>` or
/// `<task_run_id> <claim_generation> <stop_cause_code>`.
pub fn parse_cancel_notice(payload: &str) -> Result<CancelNotice, NoticeRefused> {
    let quoted = || QuotedNotice::cut(payload);
    let mut parts = payload.split(' ');
    let Some(id_str) = parts.next() else {
        return Err(NoticeRefused::BadFieldCount { payload: quoted() });
    };
    let Some(gen_str) = parts.next() else {
        return Err(NoticeRefused::BadFieldCount { payload: quoted() });
    };
    let cause_opt = parts.next();
    if parts.next().is_some() {
        return Err(NoticeRefused::BadFieldCount { payload: quoted() });
    }

    let task_run_id =
        Uuid::parse_str(id_str).map_err(|_| NoticeRefused::TaskIdInvalid { payload: quoted() })?;
    let claim_generation: i64 = gen_str
        .parse()
        .map_err(|_| NoticeRefused::ClaimGenerationInvalid { payload: quoted() })?;
    if claim_generation <= 0 {
        return Err(NoticeRefused::ClaimGenerationInvalid { payload: quoted() });
    }

    let cause = match cause_opt {
        None => StopCause::OperatorCancel,
        Some(code_str) => {
            let code: i16 = code_str
                .parse()
                .map_err(|_| NoticeRefused::StopCauseInvalid { payload: quoted() })?;
            StopCause::from_db_stop_cause(code)
                .ok_or_else(|| NoticeRefused::StopCauseInvalid { payload: quoted() })?
        }
    };

    Ok(CancelNotice {
        key: AttemptFenceKey::new(task_run_id, claim_generation),
        cause,
    })
}

/// Action derived from one polled [`AttemptStopState`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StopPollAction {
    Nothing,
    Stop(StopCause),
}

/// Maps a polled [`AttemptStopState`] to a cancel-router action.
pub fn action_of(state: AttemptStopState) -> StopPollAction {
    match state {
        AttemptStopState::Running | AttemptStopState::ClaimedNotBegun => StopPollAction::Nothing,
        AttemptStopState::StopRequested(facts) => {
            let cause = StopCause::from_db_stop_cause(facts.stop_cause)
                .unwrap_or(StopCause::OperatorCancel);
            StopPollAction::Stop(cause)
        }
        AttemptStopState::ClaimLost => StopPollAction::Stop(StopCause::ClaimLost),
    }
}

/// Abstraction over database stop-state polling for testability.
pub trait AttemptStopPoller: Send + Sync {
    fn poll_stop_states(
        &self,
        keys: &[AttemptFenceKey],
    ) -> impl Future<Output = Result<HashMap<AttemptFenceKey, AttemptStopState>, BrokerError>> + Send;
}

/// Production [`AttemptStopPoller`] backed by [`CorePool`] and [`poll_attempt_stop_states`].
pub(crate) struct PoolAttemptStopPoller {
    pub(crate) pool: Arc<CorePool>,
    pub(crate) log: StatementLog,
    pub(crate) worker_id: i32,
}

impl AttemptStopPoller for PoolAttemptStopPoller {
    async fn poll_stop_states(
        &self,
        keys: &[AttemptFenceKey],
    ) -> Result<HashMap<AttemptFenceKey, AttemptStopState>, BrokerError> {
        let raw_keys: Vec<(Uuid, i64)> = keys
            .iter()
            .map(|k| (k.task_run_id, k.claim_generation))
            .collect();
        let polled =
            poll_attempt_stop_states(&self.pool, self.log, self.worker_id, &raw_keys).await?;
        Ok(polled
            .into_iter()
            .map(|((id, gen), st)| (AttemptFenceKey::new(id, gen), st))
            .collect())
    }
}

/// Reconciles all unstopped held dispatches against `poller` in bounded batches.
pub async fn reconcile_held_dispatches<P: AttemptStopPoller>(
    live: &LiveDispatches,
    poller: &P,
) -> Result<usize, BrokerError> {
    let keys = live.unstopped_keys();
    let mut routed = 0usize;
    for chunk in keys.chunks(MAX_STOP_STATE_POLL_BATCH) {
        let states = poller.poll_stop_states(chunk).await?;
        for &key in chunk {
            let state = states
                .get(&key)
                .copied()
                .unwrap_or(AttemptStopState::ClaimLost);
            if let StopPollAction::Stop(cause) = action_of(state) {
                if matches!(live.request_stop(key, cause), StopRouting::Routed) {
                    routed += 1;
                }
            }
        }
    }
    Ok(routed)
}

/// Spawns the cancel router task listening to `subscription` until `stop` triggers.
pub fn spawn_cancel_router<P: AttemptStopPoller + 'static>(
    subscription: PayloadSubscription,
    live: LiveDispatches,
    poller: Arc<P>,
    stop: CancellationToken,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            let event = tokio::select! {
                biased;
                () = stop.cancelled() => break,
                ev = subscription.recv() => ev,
            };

            match event {
                PayloadEvent::Payload(payload) => match parse_cancel_notice(&payload) {
                    Ok(notice) => {
                        let _ = live.request_stop(notice.key, notice.cause);
                    }
                    Err(refusal) => {
                        tracing::warn!(
                            error = %refusal,
                            "malformed cancel notice received ({refusal}); reconciling held dispatches"
                        );
                        if let Err(err) = reconcile_held_dispatches(&live, poller.as_ref()).await {
                            tracing::warn!(error = %err, "cancel router reconciliation poll failed: {err}");
                        }
                    }
                },
                PayloadEvent::Gap | PayloadEvent::Overflowed => {
                    if let Err(err) = reconcile_held_dispatches(&live, poller.as_ref()).await {
                        tracing::warn!(
                            error = %err,
                            "cancel router gap/overflow reconciliation poll failed: {err}"
                        );
                    }
                }
                PayloadEvent::Stopped => break,
            }
        }
    })
}

// ---------------------------------------------------------------------------
// Held workflow wake-up registry & control signal routing
// ---------------------------------------------------------------------------

/// PostgreSQL `NOTIFY` channel for wake-up linger/cancel routing.
pub const WAKE_UP_SIGNAL_CHANNEL: &str = "horsies_wake_up_signal";

/// Fencing key identifying one claimed/begun workflow wake-up held on a child seat.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct WakeUpFenceKey {
    pub workflow_run_id: Uuid,
    pub claim_generation: i64,
}

impl WakeUpFenceKey {
    pub const fn new(workflow_run_id: Uuid, claim_generation: i64) -> Self {
        Self {
            workflow_run_id,
            claim_generation,
        }
    }
}

/// Control signal routed from the worker parent to a held wake-up seat.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WakeUpSignal {
    /// New inbox/change work arrived while the wake-up is lingering.
    LingerWake,
    /// Preempt linger immediately so another due wake-up can use this seat.
    SuspendLingerNow,
    /// Stop the wake-up immediately for `cause`.
    Cancel(StopCause),
}

/// Result of calling [`LiveWakeUps::route_signal`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WakeUpSignalRouting {
    Routed,
    NotHeld,
}

struct WakeUpEntry {
    bell: CancelBell,
    pending_signal: Option<WakeUpSignal>,
    child: Option<Arc<dyn HeldChildControl>>,
}

#[derive(Default)]
struct LiveWakeUpsState {
    closed: bool,
    current_lease: Option<Duration>,
    entries: HashMap<WakeUpFenceKey, WakeUpEntry>,
}

/// Thread-safe registry of workflow wake-ups currently held on worker child seats.
///
/// Implements [`LeaseSink`] and [`ChildKillHook`] so worker beat liveness leases
/// and fail-closed self-stop protect wake-up children identically to task children,
/// and exposes [`LiveWakeUps::held_keys`] for post-reconnect reconciliation.
#[derive(Clone, Default)]
pub struct LiveWakeUps {
    inner: Arc<Mutex<LiveWakeUpsState>>,
}

impl std::fmt::Debug for LiveWakeUps {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let guard = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        f.debug_struct("LiveWakeUps")
            .field("closed", &guard.closed)
            .field("held_count", &guard.entries.len())
            .finish()
    }
}

impl LiveWakeUps {
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers `key` as held on a child wake-up seat, returning an RAII
    /// [`HeldWakeUp`] guard that unregisters on drop.
    pub fn hold(
        &self,
        key: WakeUpFenceKey,
        bell: CancelBell,
        child: Option<Arc<dyn HeldChildControl>>,
    ) -> Result<HeldWakeUp, RegistryClosed> {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if guard.closed {
            return Err(RegistryClosed);
        }
        guard.entries.insert(
            key,
            WakeUpEntry {
                bell,
                pending_signal: None,
                child,
            },
        );
        Ok(HeldWakeUp {
            key,
            live: self.clone(),
        })
    }

    /// Routes a [`WakeUpSignal`] to the held wake-up matching `key`.
    ///
    /// A `Cancel` signal always supersedes a pending linger signal.
    pub fn route_signal(&self, key: WakeUpFenceKey, signal: WakeUpSignal) -> WakeUpSignalRouting {
        let bell_to_wake = {
            let mut guard = self
                .inner
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let Some(entry) = guard.entries.get_mut(&key) else {
                return WakeUpSignalRouting::NotHeld;
            };
            match (entry.pending_signal, signal) {
                (
                    Some(WakeUpSignal::Cancel(_)),
                    WakeUpSignal::LingerWake | WakeUpSignal::SuspendLingerNow,
                ) => {
                    // Cancel already pending; do not downgrade it.
                }
                _ => {
                    entry.pending_signal = Some(signal);
                }
            }
            entry.bell.clone()
        };
        bell_to_wake.notify();
        WakeUpSignalRouting::Routed
    }

    /// Broadcasts `SuspendLingerNow` to every currently held wake-up so waiting
    /// work preempts any lingering seats promptly.
    pub fn preempt_all_lingering(&self) -> usize {
        let bells: Vec<CancelBell> = {
            let mut guard = self
                .inner
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let mut out = Vec::new();
            for entry in guard.entries.values_mut() {
                if !matches!(entry.pending_signal, Some(WakeUpSignal::Cancel(_))) {
                    entry.pending_signal = Some(WakeUpSignal::SuspendLingerNow);
                    out.push(entry.bell.clone());
                }
            }
            out
        };
        let count = bells.len();
        for bell in bells {
            bell.notify();
        }
        count
    }

    /// Returns the set of `(workflow_run_id, claim_generation)` currently hosted
    /// locally, ready to pass to `reconcile_worker_claimed_wake_ups` on reconnect.
    pub fn held_keys(&self) -> std::collections::HashSet<(Uuid, i64)> {
        let guard = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard
            .entries
            .keys()
            .map(|k| (k.workflow_run_id, k.claim_generation))
            .collect()
    }

    pub fn len(&self) -> usize {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .entries
            .len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn close(&self) {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.closed = true;
    }

    pub fn current_run_lease(&self) -> RunLease {
        let lease = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .current_lease;
        duration_to_run_lease(lease)
    }

    fn take_signal(&self, key: WakeUpFenceKey) -> Option<WakeUpSignal> {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard
            .entries
            .get_mut(&key)
            .and_then(|entry| entry.pending_signal.take())
    }

    fn release(&self, key: WakeUpFenceKey) {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.entries.remove(&key);
    }
}

impl LeaseSink for LiveWakeUps {
    fn on_lease_updated(&self, lease: Option<Duration>) {
        let controls: Vec<Arc<dyn HeldChildControl>> = {
            let mut guard = self
                .inner
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            guard.current_lease = lease;
            guard
                .entries
                .values()
                .filter_map(|entry| entry.child.clone())
                .collect()
        };
        for control in controls {
            control.update_seat_lease(lease);
        }
    }
}

impl ChildKillHook for LiveWakeUps {
    fn kill_held_children(
        &self,
        _reason: &SelfStopReason,
        _kill_wait: Duration,
    ) -> ChildKillOutcome {
        let controls: Vec<Arc<dyn HeldChildControl>> = {
            let mut guard = self
                .inner
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            guard.closed = true;
            guard
                .entries
                .values()
                .filter_map(|entry| entry.child.clone())
                .collect()
        };
        let mut killed = 0usize;
        for control in controls {
            if control.kill_for_self_stop() {
                killed += 1;
            }
        }
        ChildKillOutcome::AllExited { killed }
    }
}

/// RAII guard for one held workflow wake-up in [`LiveWakeUps`].
pub struct HeldWakeUp {
    key: WakeUpFenceKey,
    live: LiveWakeUps,
}

impl HeldWakeUp {
    pub const fn key(&self) -> WakeUpFenceKey {
        self.key
    }

    pub fn take_signal(&self) -> Option<WakeUpSignal> {
        self.live.take_signal(self.key)
    }

    pub fn run_lease(&self) -> RunLease {
        self.live.current_run_lease()
    }
}

impl Drop for HeldWakeUp {
    fn drop(&mut self) {
        self.live.release(self.key);
    }
}
