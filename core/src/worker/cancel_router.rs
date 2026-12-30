//! Attempt cancel/stop routing and held-dispatch registry for a worker process.
//!
//! Tracks every attempt currently held on a child seat keyed by its 0.9.0
//! fence [`AttemptFenceKey`] (`task_run_id`, `claim_generation`). Routes stops
//! arriving from:
//! - PostgreSQL `LISTEN` notices on [`CANCEL_CHANNEL`] (`<task_run_id> <claim_generation>`
//!   or `<task_run_id> <claim_generation> <stop_cause_code>`).
//! - The stop poll (`poll_attempt_stop_states`, by key) at a reconnect of the
//!   listener, at an overflow of the notice queue, at a notice that cannot be
//!   read, and after each committed beat ([`BeatBell`]): a stop notice is sent
//!   after its commit and can be lost, so a stop reaches its body within one
//!   beat interval with no notice.

use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::worker::executor::protocol::{
    CancelRunCause, ProcessId, RunLease, RunLeaseMicros, MAX_RUN_LEASE_MICROS,
};
use crate::worker::executor::supervisor::Admission;
use crate::worker::runner_beats::{ChildKillHook, ChildKillOutcome, LeaseSink, SelfStopReason};
use perennial_core_db::db::{CorePool, PayloadEvent, PayloadSubscription};
use perennial_core_model::core::bounded_values::BoundedText;
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::core::task::AttemptStopCause;
use perennial_core_store::broker::claims::{poll_attempt_stop_states, AttemptStopState};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::process_listener::CANCEL_CHANNEL;

#[cfg(test)]
mod router_tests;
#[cfg(test)]
mod tests;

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
    /// Operator task-run cancel (`perennial_attempt_queue.stop_cause = 3`).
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
    /// The stop cause of a stored attempt stop cause. Pure.
    pub const fn of_attempt_stop(cause: AttemptStopCause) -> Self {
        match cause {
            AttemptStopCause::TaskRunCancel => Self::OperatorCancel,
            AttemptStopCause::WorkflowRunEnding => Self::WorkflowEnding,
            AttemptStopCause::StoppedByWorkflowCode => Self::WorkflowStopSteps,
            AttemptStopCause::TaskRunCancelByRun => Self::RunCancel,
        }
    }

    /// Decodes `perennial_attempt_queue.stop_cause` (`3, 4, 6, 7`).
    pub const fn from_db_stop_cause(code: i16) -> Option<Self> {
        match code {
            3 => Some(Self::OperatorCancel),
            4 => Some(Self::WorkflowEnding),
            6 => Some(Self::WorkflowStopSteps),
            7 => Some(Self::RunCancel),
            _ => None,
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

/// The seat occupant lease that the beats of the worker gave last. A frame
/// to a child carries the time that the lease has left when the frame is
/// sent, so the lease of the child never reaches past the self-stop window
/// of the worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SeatLease {
    /// No beat runs beside the registry: nothing bounds its children.
    #[default]
    NotGiven,
    /// `left` was left at `at`, on the monotonic clock of the worker.
    Given { at: Instant, left: Duration },
}

impl SeatLease {
    /// The lease with `left` left now; a lease that ended (`None`) has no time
    /// left.
    pub fn given_now(left: Option<Duration>) -> Self {
        Self::Given {
            at: Instant::now(),
            left: left.unwrap_or(Duration::ZERO),
        }
    }

    /// The lease of a frame that is sent at `now`: the time that is left, cut
    /// to whole microseconds and to the bound of the frame. A child that
    /// holds an occupant ends itself at a lease of zero. Pure.
    pub fn run_lease_at(self, now: Instant) -> RunLease {
        let Self::Given { at, left } = self else {
            return RunLease::NotEnforced;
        };
        let left = left.saturating_sub(now.saturating_duration_since(at));
        let micros = u64::try_from(left.as_micros())
            .unwrap_or(u64::MAX)
            .min(MAX_RUN_LEASE_MICROS);
        match RunLeaseMicros::new(micros) {
            Some(remaining_micros) => RunLease::Until { remaining_micros },
            None => panic!("the lease of {micros} microseconds is cut to the bound of its frame"),
        }
    }
}

/// Optional child-process control hook attached to a held dispatch so the
/// liveness beat writer and watchdog can forward seat leases and kill children.
pub trait HeldChildControl: Send + Sync {
    /// Forwards an updated seat-occupant lease to the child's lease line.
    fn update_seat_lease(&self, lease: SeatLease);
    /// Sends SIGKILL (or equivalent) to the child during fail-closed self-stop.
    fn kill_for_self_stop(&self) -> bool;
    /// Optional OS process id of the child hosting this seat occupant.
    #[cfg(any(test, feature = "test-support"))]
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
    current_lease: SeatLease,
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
    #[cfg(any(test, feature = "test-support"))]
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns the number of currently held dispatches.
    #[cfg(any(test, feature = "test-support"))]
    pub fn len(&self) -> usize {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .entries
            .len()
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Updates the current seat-occupant run lease (forwarded to every held child
    /// and stamped onto newly sent run frames).
    #[cfg(any(test, feature = "test-support"))]
    pub fn set_run_lease(&self, lease: Option<Duration>) {
        self.on_lease_updated(lease);
    }

    /// Enables seat-occupant run lease enforcement with `window` from now.
    #[cfg(any(test, feature = "test-support"))]
    pub fn enforce_run_leases_from_now(&self, window: Duration) {
        self.set_run_lease(Some(window));
    }

    /// Returns all currently held task run ids (sorted for deterministic inspection).
    #[cfg(any(test, feature = "test-support"))]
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
    #[cfg(any(test, feature = "test-support"))]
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
            admission: AdmissionHold::NotAdmitted,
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

    /// The lease of a run frame that is sent now ([`SeatLease::run_lease_at`]).
    pub fn current_run_lease(&self) -> RunLease {
        let lease = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .current_lease;
        lease.run_lease_at(Instant::now())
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
        let lease = SeatLease::given_now(lease);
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

/// Whether the calls of a held dispatch run in the parent.
enum AdmissionHold {
    /// The slot admitted no calls for this dispatch.
    NotAdmitted,
    /// The calls of the run run while the dispatch is held: the admission
    /// ends when the dispatch is released.
    Admitted(Admission),
}

/// RAII guard for one held dispatch in [`LiveDispatches`].
pub struct HeldDispatch {
    key: AttemptFenceKey,
    live: LiveDispatches,
    admission: AdmissionHold,
}

impl HeldDispatch {
    /// This dispatch, whose attempt calls run in the parent while it is held.
    pub fn with_admission(mut self, admission: Admission) -> Self {
        self.admission = AdmissionHold::Admitted(admission);
        self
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
            StopPollAction::Stop(StopCause::of_attempt_stop(facts.stop_cause))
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

/// Rung by the beat writer after each committed beat. The stop notice
/// router polls the stop states of its held attempts once per ring; rings
/// that come while it polls count as one.
#[derive(Debug, Clone, Default)]
pub struct BeatBell {
    notify: Arc<Notify>,
}

impl BeatBell {
    pub fn new() -> Self {
        Self::default()
    }

    /// Rings the bell: one stop poll is due.
    pub fn ring(&self) {
        self.notify.notify_one();
    }

    async fn rung(&self) {
        self.notify.notified().await;
    }
}

/// The seat occupants that the children of a worker hold: the dispatched
/// attempts and the wake-ups. The beats renew the lease of both; a
/// self-stop kills the children of both.
#[derive(Clone, Default)]
pub struct HeldOccupants {
    pub attempts: LiveDispatches,
    pub wake_ups: LiveWakeUps,
}

impl HeldOccupants {
    /// Gives both registries a lease with `left` left now, and forwards it to
    /// every held child. The boot gives the self-stop window of the worker
    /// before the first beat commits, so no frame goes out with no lease.
    pub fn give_lease(&self, left: Option<Duration>) {
        self.attempts.on_lease_updated(left);
        self.wake_ups.on_lease_updated(left);
    }
}

impl ChildKillHook for HeldOccupants {
    fn kill_held_children(&self, reason: &SelfStopReason, kill_wait: Duration) -> ChildKillOutcome {
        let attempts = self.attempts.kill_held_children(reason, kill_wait);
        let wake_ups = self.wake_ups.kill_held_children(reason, kill_wait);
        joined_kill_outcome(attempts, wake_ups)
    }
}

/// One kill outcome of two registries: the kills of both, and the children
/// of either whose exit was not seen. Pure.
fn joined_kill_outcome(first: ChildKillOutcome, second: ChildKillOutcome) -> ChildKillOutcome {
    let counts = |outcome: ChildKillOutcome| match outcome {
        ChildKillOutcome::AllExited { killed } => (killed, 0),
        ChildKillOutcome::ExitNotSeen { killed, not_seen } => (killed, not_seen),
    };
    let (first_killed, first_not_seen) = counts(first);
    let (second_killed, second_not_seen) = counts(second);
    let killed = first_killed.saturating_add(second_killed);
    match first_not_seen.saturating_add(second_not_seen) {
        0 => ChildKillOutcome::AllExited { killed },
        not_seen => ChildKillOutcome::ExitNotSeen { killed, not_seen },
    }
}

/// What the beat writer of a worker does for its held occupants after each
/// committed beat: it gives the children of its attempts and of its
/// wake-ups the new seat lease, then rings the stop poll of the router, so
/// a stop request whose notice was lost reaches its body within one beat
/// interval (`T_beat`).
pub struct HeldOccupantsAfterBeat {
    held: HeldOccupants,
    bell: BeatBell,
}

impl HeldOccupantsAfterBeat {
    pub fn new(held: HeldOccupants, bell: BeatBell) -> Self {
        Self { held, bell }
    }
}

impl LeaseSink for HeldOccupantsAfterBeat {
    fn on_lease_updated(&self, lease: Option<Duration>) {
        self.held.give_lease(lease);
        self.bell.ring();
    }
}

/// What made the router poll the stop states of its held attempts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StopPollTrigger {
    /// The listener reconnected: stop notices may have been lost.
    Reconnect,
    /// The beat writer committed a beat (the bound `T_beat` of a lost
    /// notice).
    Beat,
    /// The notice queue overflowed and dropped notices.
    Overflow,
    /// A notice could not be read.
    UnreadableNotice,
}

/// The stops that the router routed to held attempts, counted by what
/// found each: a stop notice, or the stop poll and its trigger.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StopRoutes {
    pub by_notice: u64,
    pub at_reconnect: u64,
    pub after_beat: u64,
    pub after_overflow: u64,
    pub after_unreadable_notice: u64,
}

impl StopRoutes {
    /// Counts `routed` stops that a poll of `trigger` found.
    fn add_polled(&mut self, trigger: StopPollTrigger, routed: usize) {
        let routed = u64::try_from(routed).unwrap_or(u64::MAX);
        let count = match trigger {
            StopPollTrigger::Reconnect => &mut self.at_reconnect,
            StopPollTrigger::Beat => &mut self.after_beat,
            StopPollTrigger::Overflow => &mut self.after_overflow,
            StopPollTrigger::UnreadableNotice => &mut self.after_unreadable_notice,
        };
        *count = count.saturating_add(routed);
    }
}

/// What the router does next.
enum RouterEvent {
    Stop,
    Notice(PayloadEvent),
    BeatRung,
}

/// The routing state of the router task.
struct StopRouter<P> {
    live: LiveDispatches,
    poller: Arc<P>,
    routes: StopRoutes,
}

impl<P: AttemptStopPoller> StopRouter<P> {
    /// Polls the stop states of every held attempt that has no stop yet and
    /// routes each stop it finds. A failed poll is logged; the next trigger
    /// polls again.
    async fn poll(&mut self, trigger: StopPollTrigger) {
        match reconcile_held_dispatches(&self.live, self.poller.as_ref()).await {
            Ok(routed) => self.routes.add_polled(trigger, routed),
            Err(error) => tracing::warn!(
                %error,
                trigger = ?trigger,
                "the stop poll of the held attempts failed ({error}); the next beat polls again"
            ),
        }
    }

    /// Routes the stop that a notice names, or polls when the notice cannot
    /// be read or notices may have been lost. Returns how the notice source
    /// goes on.
    async fn on_notice(&mut self, event: PayloadEvent) -> NoticeSourceStep {
        match event {
            PayloadEvent::Payload(payload) => match parse_cancel_notice(&payload) {
                Ok(notice) => {
                    if let StopRouting::Routed = self.live.request_stop(notice.key, notice.cause) {
                        self.routes.by_notice = self.routes.by_notice.saturating_add(1);
                    }
                }
                Err(refusal) => {
                    tracing::warn!(
                        error = %refusal,
                        "a stop notice could not be read ({refusal}); the held attempts are polled"
                    );
                    self.poll(StopPollTrigger::UnreadableNotice).await;
                }
            },
            PayloadEvent::Gap => self.poll(StopPollTrigger::Reconnect).await,
            PayloadEvent::Overflowed => self.poll(StopPollTrigger::Overflow).await,
            PayloadEvent::Stopped => return NoticeSourceStep::ListenerStopped,
        }
        NoticeSourceStep::Listening
    }
}

/// Whether the notice source still listens after one notice event.
enum NoticeSourceStep {
    Listening,
    ListenerStopped,
}

/// The next event of the router: the stop first, then a notice, then a
/// beat ring.
async fn next_router_event(
    notices: &PayloadSubscription,
    beats: &BeatBell,
    stop: &CancellationToken,
) -> RouterEvent {
    tokio::select! {
        biased;
        () = stop.cancelled() => RouterEvent::Stop,
        event = notices.recv() => RouterEvent::Notice(event),
        () = beats.rung() => RouterEvent::BeatRung,
    }
}

/// Spawns the stop notice router: until `stop` it routes the stop that each
/// notice of `subscription` names to its held attempt in `live`, and polls
/// the stop states of the held attempts through `poller` at a reconnect of
/// the listener, at an overflow or an unreadable notice, and at each ring of
/// `beats` (after each committed beat). The task returns the stops it
/// routed at `stop`, or when the listener stopped: a router with no
/// listener ends, and the worker that serves reports its death.
pub fn spawn_cancel_router<P: AttemptStopPoller + 'static>(
    subscription: PayloadSubscription,
    live: LiveDispatches,
    poller: Arc<P>,
    beats: BeatBell,
    stop: CancellationToken,
) -> JoinHandle<StopRoutes> {
    tokio::spawn(async move {
        let mut router = StopRouter {
            live,
            poller,
            routes: StopRoutes::default(),
        };
        let notices = subscription;
        loop {
            match next_router_event(&notices, &beats, &stop).await {
                RouterEvent::Stop => break,
                RouterEvent::BeatRung => router.poll(StopPollTrigger::Beat).await,
                RouterEvent::Notice(event) => match router.on_notice(event).await {
                    NoticeSourceStep::Listening => {}
                    NoticeSourceStep::ListenerStopped => {
                        tracing::error!(
                            "the listener of the stop notices stopped; the stop notice router \
                             ends"
                        );
                        break;
                    }
                },
            }
        }
        router.routes
    })
}

// ---------------------------------------------------------------------------
// Held workflow wake-up registry & control signal routing
// ---------------------------------------------------------------------------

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

/// Linger signal routed from the worker parent to a held wake-up seat. The
/// stop of a running wake-up is not a signal: the worker's stop is sent by
/// the slot itself, and a command reaches the wake-up at its next record
/// call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WakeUpSignal {
    /// New inbox work (an awaited end, a signal, a command) arrived for the
    /// run: a lingering wake-up runs on in the same wake-up.
    LingerWake,
    /// An attempt of the same budget waits on this worker for a seat: a
    /// lingering wake-up suspends at once.
    SuspendLingerNow,
}

impl WakeUpSignal {
    /// The signal that waits after `signal` came to a held wake-up whose
    /// pending signal is `pending`: a suspend-now outranks a wake. Pure.
    const fn merged(pending: Option<Self>, signal: Self) -> Self {
        match (pending, signal) {
            (Some(Self::SuspendLingerNow), _) | (_, Self::SuspendLingerNow) => {
                Self::SuspendLingerNow
            }
            (None | Some(Self::LingerWake), Self::LingerWake) => Self::LingerWake,
        }
    }
}

/// Result of calling [`LiveWakeUps::route_signal`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WakeUpSignalRouting {
    Routed,
    NotHeld,
}

struct WakeUpEntry {
    /// The budget of the seat that holds the wake-up.
    budget: ExecutionMode,
    bell: CancelBell,
    pending_signal: Option<WakeUpSignal>,
    child: Option<Arc<dyn HeldChildControl>>,
}

enum RunKeys {
    One(WakeUpFenceKey),
    Many(Vec<WakeUpFenceKey>),
}

#[derive(Default)]
struct LiveWakeUpsState {
    closed: bool,
    current_lease: SeatLease,
    entries: HashMap<WakeUpFenceKey, WakeUpEntry>,
    /// Secondary index by `workflow_run_id` so `wake_run` is O(1) without
    /// scanning all held wake-ups under the mutex.
    by_run: HashMap<Uuid, RunKeys>,
}

/// Thread-safe registry of workflow wake-ups currently held on worker child seats.
///
/// Implements [`LeaseSink`] and [`ChildKillHook`] so worker beat liveness leases
/// and fail-closed self-stop protect wake-up children identically to task children,
/// and holds the begun wake-ups of the children for the lease beats.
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
    /// Registers `key` as held on a child wake-up seat of the budget
    /// `budget`, returning an RAII [`HeldWakeUp`] guard that unregisters on
    /// drop.
    pub fn hold(
        &self,
        budget: ExecutionMode,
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
        if guard
            .entries
            .insert(
                key,
                WakeUpEntry {
                    budget,
                    bell,
                    pending_signal: None,
                    child,
                },
            )
            .is_none()
        {
            match guard.by_run.entry(key.workflow_run_id) {
                std::collections::hash_map::Entry::Vacant(slot) => {
                    slot.insert(RunKeys::One(key));
                }
                std::collections::hash_map::Entry::Occupied(mut slot) => match slot.get_mut() {
                    RunKeys::One(existing) => {
                        let first = *existing;
                        *slot.get_mut() = RunKeys::Many(vec![first, key]);
                    }
                    RunKeys::Many(keys) => keys.push(key),
                },
            }
        }
        Ok(HeldWakeUp {
            key,
            live: self.clone(),
        })
    }

    /// Routes a [`WakeUpSignal`] to the held wake-up matching `key`. A
    /// pending suspend-now is never downgraded to a wake.
    #[cfg(any(test, feature = "test-support"))]
    pub fn route_signal(&self, key: WakeUpFenceKey, signal: WakeUpSignal) -> WakeUpSignalRouting {
        let bell = {
            let mut guard = self
                .inner
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            guard.entries.get_mut(&key).map(|entry| {
                entry.pending_signal = Some(WakeUpSignal::merged(entry.pending_signal, signal));
                entry.bell.clone()
            })
        };
        match bell {
            Some(bell) => {
                bell.notify();
                WakeUpSignalRouting::Routed
            }
            None => WakeUpSignalRouting::NotHeld,
        }
    }

    /// Routes a linger wake to the held wake-up of `workflow_run_id`, at
    /// whatever generation this worker holds it: the notice of an armed
    /// claimed entry names the run only, and a worker holds at most one
    /// wake-up of a run.
    pub fn wake_run(&self, workflow_run_id: Uuid) -> WakeUpSignalRouting {
        enum FoundBells {
            None,
            One(CancelBell),
            Many(Vec<CancelBell>),
        }
        let found = {
            let mut guard = self
                .inner
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let LiveWakeUpsState {
                entries, by_run, ..
            } = &mut *guard;
            match by_run.get(&workflow_run_id) {
                None => FoundBells::None,
                Some(&RunKeys::One(key)) => match entries.get_mut(&key) {
                    Some(entry) => {
                        entry.pending_signal = Some(WakeUpSignal::merged(
                            entry.pending_signal,
                            WakeUpSignal::LingerWake,
                        ));
                        FoundBells::One(entry.bell.clone())
                    }
                    None => FoundBells::None,
                },
                Some(RunKeys::Many(keys)) => {
                    let mut bells = Vec::with_capacity(keys.len());
                    for key in keys {
                        if let Some(entry) = entries.get_mut(key) {
                            entry.pending_signal = Some(WakeUpSignal::merged(
                                entry.pending_signal,
                                WakeUpSignal::LingerWake,
                            ));
                            bells.push(entry.bell.clone());
                        }
                    }
                    if bells.is_empty() {
                        FoundBells::None
                    } else {
                        FoundBells::Many(bells)
                    }
                }
            }
        };
        match found {
            FoundBells::None => WakeUpSignalRouting::NotHeld,
            FoundBells::One(bell) => {
                bell.notify();
                WakeUpSignalRouting::Routed
            }
            FoundBells::Many(bells) => {
                for bell in bells {
                    bell.notify();
                }
                WakeUpSignalRouting::Routed
            }
        }
    }

    /// Routes a linger wake to every held wake-up: notices may have been
    /// lost (a reconnect of the listener, an overflow of its queue), so each
    /// lingering wake-up reads its inbox again. Returns how many it woke.
    pub fn wake_all(&self) -> usize {
        self.signal_all(|_| true, WakeUpSignal::LingerWake)
    }

    /// Whether this worker currently holds any wake-up on a seat of `budget`.
    pub fn has_of(&self, budget: ExecutionMode) -> bool {
        let guard = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.entries.values().any(|entry| entry.budget == budget)
    }

    /// Routes `SuspendLingerNow` to every held wake-up of the budget
    /// `budget`: an attempt of that budget waits on this worker for a seat,
    /// so a lingering wake-up suspends at once and frees its seat, and a
    /// running one does not linger at its next suspend. Returns how many it
    /// signalled.
    pub fn preempt_lingering_of(&self, budget: ExecutionMode) -> usize {
        self.signal_all(|held| held == budget, WakeUpSignal::SuspendLingerNow)
    }

    /// Routes `signal` to every held wake-up whose budget `matches`;
    /// returns how many.
    fn signal_all(&self, matches: impl Fn(ExecutionMode) -> bool, signal: WakeUpSignal) -> usize {
        let bells = self.pend(|budget, _| matches(budget), signal);
        let count = bells.len();
        for bell in bells {
            bell.notify();
        }
        count
    }

    /// Merges `signal` into the pending signal of each held wake-up whose
    /// budget and key `matches`, and gives their bells.
    fn pend(
        &self,
        matches: impl Fn(ExecutionMode, WakeUpFenceKey) -> bool,
        signal: WakeUpSignal,
    ) -> Vec<CancelBell> {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard
            .entries
            .iter_mut()
            .filter(|(key, entry)| matches(entry.budget, **key))
            .map(|(_, entry)| {
                entry.pending_signal = Some(WakeUpSignal::merged(entry.pending_signal, signal));
                entry.bell.clone()
            })
            .collect()
    }

    /// Returns the set of `(workflow_run_id, claim_generation)` currently hosted
    /// locally, ready to pass to `reconcile_worker_claimed_wake_ups` on reconnect.
    /// The held `(workflow run, claim generation)` keys: what the tests read
    /// of the registry.
    #[cfg(any(test, feature = "test-support"))]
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

    /// The number of held wake-ups: what the tests read of the registry.
    #[cfg(any(test, feature = "test-support"))]
    pub fn len(&self) -> usize {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .entries
            .len()
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The lease of a wake-up frame that is sent now
    /// ([`SeatLease::run_lease_at`]).
    pub fn current_run_lease(&self) -> RunLease {
        let lease = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .current_lease;
        lease.run_lease_at(Instant::now())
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
        if guard.entries.remove(&key).is_some() {
            if let std::collections::hash_map::Entry::Occupied(mut slot) =
                guard.by_run.entry(key.workflow_run_id)
            {
                match slot.get_mut() {
                    RunKeys::One(existing) if *existing == key => {
                        let _removed = slot.remove();
                    }
                    RunKeys::One(_) => {}
                    RunKeys::Many(keys) => {
                        keys.retain(|k| *k != key);
                        if keys.is_empty() {
                            let _removed = slot.remove();
                        } else if keys.len() == 1 {
                            let remaining = keys[0];
                            *slot.get_mut() = RunKeys::One(remaining);
                        }
                    }
                }
            }
        }
    }
}

impl LeaseSink for LiveWakeUps {
    fn on_lease_updated(&self, lease: Option<Duration>) {
        let lease = SeatLease::given_now(lease);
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

#[cfg(test)]
mod live_wake_ups_index_tests {
    use super::*;

    /// Exact-count test: `LiveWakeUps::wake_run` and `route_signal` look up by
    /// `by_run` / `entries` hash index with 0 heap allocations.
    #[test]
    fn live_wake_ups_wake_run_and_route_signal_make_zero_heap_allocs() {
        use perennial_core_model::model_test_support::allocator::alloc_count_of_this_thread;

        let live = LiveWakeUps::default();
        let mut held = Vec::with_capacity(64);
        for i in 1..=64_u128 {
            held.push(
                live.hold(
                    ExecutionMode::Isolated,
                    WakeUpFenceKey::new(Uuid::from_u128(i), 1),
                    CancelBell::default(),
                    None,
                )
                .expect("hold"),
            );
        }

        let target = Uuid::from_u128(37);
        let missing = Uuid::from_u128(999);
        let before = alloc_count_of_this_thread();
        for _ in 0..100 {
            assert_eq!(live.wake_run(target), WakeUpSignalRouting::Routed);
            assert_eq!(live.wake_run(missing), WakeUpSignalRouting::NotHeld);
            assert_eq!(
                live.route_signal(WakeUpFenceKey::new(target, 1), WakeUpSignal::LingerWake),
                WakeUpSignalRouting::Routed
            );
        }
        let allocs = alloc_count_of_this_thread() - before;
        assert_eq!(
            allocs, 0,
            "LiveWakeUps::wake_run and route_signal must make 0 heap allocs, got {allocs}"
        );
        drop(held);
        assert!(live.is_empty());
    }
}
