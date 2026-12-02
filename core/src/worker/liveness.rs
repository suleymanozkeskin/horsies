//! The worker liveness lock: the peers of a worker tell that its process
//! ended from a lock that no session holds any more.
//!
//! - Each worker process holds a session advisory lock on one dedicated
//!   connection to the session URL ([`LockSession`]). Its key is
//!   `horsies_worker_liveness_key(worker_id)`, that is
//!   `hashtextextended('horsies-worker-liveness:' || worker_id, 0)`. The
//!   worker id is a new UUIDv4 at each process start, so a restarted worker
//!   never holds the key of its earlier process.
//! - The worker takes the lock before its first claim and holds it until the
//!   end of its stop, after every task ended. Each acquisition writes a new
//!   generation for the worker id in the same transaction, with the worker's
//!   release line, regain bound, outage tolerance and lock release bound
//!   ([`LivenessRecord`], `horsies_take_worker_liveness`), and its
//!   capability: the task names it registers, the queues it claims and the
//!   classes it serves ([`WorkerCapability`]). So no peer sees the worker
//!   live without its capability. The worker counts an acquisition only
//!   after that transaction committed. A take is admitted
//!   only while the database is settled at the worker's release line; a
//!   refused take tries no lock ([`LivenessLineRefusal`]): at the start it
//!   ends the start, and after a loss the hold stays lost. The holder probes
//!   the connection every [`LIVENESS_PROBE_INTERVAL`] with the listener's
//!   statement bound, and opens it again after a loss with the listener's
//!   reconnect backoff.
//! - Each probe reads, in one statement, whether the server of the session
//!   takes writes and the stored release line (the line watch,
//!   [`LineWatcher`]; `horsies_release_line_stage()`, which reads no
//!   `pg_locks`), and each take that the line refuses reads the line too. A
//!   server that takes no writes (a standby, or a primary whose transactions
//!   are read-only, as an old primary that a failover fenced) is a loss: its
//!   lock says nothing about the primary where the peers look for it, and
//!   every write of the session meets `read_only_sql_transaction`. A server
//!   refusal of the read (an SQLSTATE of a statement error), and an answer
//!   that does not decode, confirm the session and are logged: the server
//!   answered, so the session lives. A connection failure or a timeout is a
//!   loss. An
//!   advance requested from the worker's line stops the worker: it drains,
//!   deletes its own liveness row while it holds the lock when its stop was
//!   clean ([`StopOutcome`]), and its run completes superseded
//!   ([`LivenessEnd::Superseded`]): the client exits with
//!   [`RELEASE_LINE_SUPERSEDED_EXIT_CODE`] after its log flush. A database at no settled line or
//!   at a line below the worker's stops it the same way, keeps its row, and
//!   ends it with the refusal of that line ([`LivenessEnd::LineNotAdmitted`]).
//!   A database that moved past the worker's line while it ran makes the
//!   watchdog fail closed with [`RELEASE_LINE_SUPERSEDED_EXIT_CODE`].
//! - A lock that another session holds counts as held: only this worker
//!   uses the key, so that session is an earlier session of this worker
//!   that the server has not ended yet. After a lock statement that failed
//!   or did not end, that session may hold the lock with no committed
//!   generation, so such a lock counts as held only once this worker took
//!   the lock again itself (`DroppedSessions`).
//! - A watchdog on its own OS thread reads the time since the start of the
//!   last statement that confirmed the lock. Past the regain bound of the
//!   worker ([`RideThrough::regain_bound`]: the declared outage duration plus
//!   the regain overhead, at most the fail-closed window),
//!   with stale running recovery on and a task held, the worker fails closed
//!   as for a lost heartbeat: it kills every child that holds a task and ends
//!   the process with [`LIVENESS_LOCK_LOST_EXIT_CODE`], with no drain of its
//!   tasks, before a peer can judge it gone. A task is held while its
//!   dispatch is held, and while its end is held for its write
//!   ([`HeldWork`]); the kill reads the dispatches only, because a held end
//!   has no child. The process ends through the worker's [`ProcessExit`].
//!   With no task held, no task is at risk: it runs
//!   on and keeps taking the lock again.
//! - The fail-closed exits of a worker have a fixed order: a database that
//!   moved past the worker's line (82), then the lock not confirmed past
//!   its regain bound with a task held (79), then the runner heartbeats (1,
//!   or 77 past their grace). The runner heartbeat watchdog reads the
//!   decision of this watchdog ([`LivenessExitFacts::decide`]) before it
//!   closes the dispatch registry, and ends the process with 82 or 79 when
//!   it gives one; this watchdog keeps running on its own thread during the
//!   grace of the runner heartbeats. So one fault gives one exit code. A
//!   worker that holds no task never exits 79. The process exits once
//!   ([`ProcessExit`]): a second watchdog that ends it runs no second drain.
//! - The claim pass claims nothing while the lock is not confirmed held
//!   ([`LockHoldView`], read by the claim gate of the worker): a worker
//!   never claims a task that its lock does not cover. The gate opens again
//!   at the first confirmation after the loss, which also wakes the claim
//!   loop ([`LockHoldView::regained`]).
//! - Each take writes the worker's regain bound into its liveness row next
//!   to the generation: the bound of [`LivenessRule`], the one its watchdog
//!   acts on. Peers judge an owner gone when two reaper reads at least that
//!   recorded bound plus [`OWNER_GONE_MARGIN`] apart find its lock free at
//!   one generation ([`crate::worker::recovery`]), so no peer judges it gone
//!   before it would have failed closed. Each hold that the worker counts commits
//!   a generation while it lasts, so a regain between the two reads changes
//!   the generation. A worker that is alive but stalled keeps its
//!   connection, so it keeps its lock and is never judged gone.

mod line_watch;
mod ride_through;
mod take;

use line_watch::LineSeen;
pub(crate) use line_watch::LineWatcher;
pub use line_watch::RELEASE_LINE_SUPERSEDED_EXIT_CODE;
pub use ride_through::RideThrough;
pub use take::LivenessLineRefusal;
pub(crate) use take::{CapabilityTooLarge, LivenessRecord, WorkerCapability};
use take::{LivenessTakeStatement, LockTake};

use std::panic::AssertUnwindSafe;
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::{Duration, Instant};

use tokio::sync::{oneshot, Notify};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tracing::instrument::WithSubscriber;

use crate::broker::core_rows::{column, RowDecodeError};
use crate::broker::release_line::{LineStage, ReleaseLine};
use crate::core::config::recovery::RecoveryConfig;
use crate::core::PostgresConfig;
use crate::db::{
    error_scope, parse_connection_url, server_writes_of, ConnectPlan, ConnectPlanError,
    ConnectPurpose, ConnectionEnvironment, EnvironmentError, ErrorScope, LockSession,
    LockStatement, Row, ServerWrites, SessionLockFailure, Transience, TypedStatement, UrlError,
    SESSION_LOCK_RECONNECT_FIRST, SESSION_LOCK_RECONNECT_LIMIT, SESSION_LOCK_STATEMENT_BOUND,
};
use crate::process_exit::ProcessExit;
use crate::worker::held_ends::HeldEnds;
use crate::worker::runner_beats::{kill_held_children, BeatCoverageView, LiveDispatches};
use crate::worker::thread_dispatch::with_starter_dispatch;

/// What the peers add to the regain bound that the owner recorded before
/// they judge an unheld owner gone: the watch interval of the worker, the
/// kill of its children (at most 5 s for their answers), its exit, and the
/// reads of the two passes.
pub const OWNER_GONE_MARGIN: Duration = Duration::from_secs(15);

/// How often the holder confirms the lock: one probe of its connection.
pub const LIVENESS_PROBE_INTERVAL: Duration = Duration::from_secs(5);

/// Exit code of the worker process when it failed closed because its
/// liveness lock was not held for its regain bound while it held a task. No
/// child uses it.
pub const LIVENESS_LOCK_LOST_EXIT_CODE: i32 = 79;

/// The end of the liveness row of a superseded worker, on its lock session
/// while it holds the lock: `horsies_end_worker_liveness` with the
/// generation that the row holds. Only the sessions of this worker write the
/// row, and only while they hold the lock, so the row holds the generation
/// of this session's take. No row: nothing to end. Parameter: the worker
/// id.
const END_LIVENESS_ROW_SQL: &str = "\
SELECT horsies_end_worker_liveness(r.worker_id, r.generation) AS answer
FROM horsies_worker_liveness r
WHERE r.worker_id = $1";

/// How often the watchdog reads the time since the last confirmation. Its
/// stop waits at most one interval for the watchdog thread to end.
pub(crate) const WATCH_INTERVAL: Duration = Duration::from_millis(250);

/// A lock that is not confirmed is logged at most once per this time.
const UNCONFIRMED_LOG_INTERVAL: Duration = Duration::from_secs(60);

const WATCH_THREAD_NAME: &str = "horsies-liveness-watch";

/// The cause that the watchdog names while another session holds the lock
/// and a lock statement of this worker failed since its last acquisition.
const UNRECORDED_HOLDER_CAUSE: &str = "another session holds the lock, and a lock statement of \
     this worker failed since it last took the lock, so that session may hold it with no recorded \
     generation";

/// What the worker does when its lock is not confirmed past its regain
/// bound.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LivenessRecovery {
    /// Stale running recovery is on, so a peer recovers the RUNNING rows of
    /// a gone owner: with a task held, the worker fails closed.
    FailClosed,
    /// No reaper recovers a RUNNING row: a lock that is not held puts no
    /// task at risk, so the worker logs it and runs on.
    LogOnly,
}

impl LivenessRecovery {
    /// The rule of the worker's recovery config: the peers recover RUNNING
    /// rows of a gone owner only with `fail_stale_running`.
    pub fn from_config(recovery: &RecoveryConfig) -> Self {
        match recovery.fail_stale_running {
            true => Self::FailClosed,
            false => Self::LogOnly,
        }
    }
}

/// The rule of one worker's liveness lock.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LivenessRule {
    /// The time without a confirmed hold after which the worker acts.
    pub regain_bound: Duration,
    /// The time between two confirmations of a held lock; well below the
    /// regain bound.
    pub probe_interval: Duration,
    pub recovery: LivenessRecovery,
}

impl LivenessRule {
    /// The rule of a worker with this recovery config and ride-through: the
    /// regain bound of the ride-through, [`LIVENESS_PROBE_INTERVAL`] and
    /// [`LivenessRecovery::from_config`].
    pub fn of_config(recovery: &RecoveryConfig, ride_through: &RideThrough) -> Self {
        Self {
            regain_bound: ride_through.regain_bound(),
            probe_interval: LIVENESS_PROBE_INTERVAL,
            recovery: LivenessRecovery::from_config(recovery),
        }
    }
}

/// The connection plan of the liveness lock was refused. Nothing was
/// connected.
#[derive(Debug, thiserror::Error)]
pub enum LivenessPlanError {
    #[error("the connection environment could not be read: {0}")]
    Environment(EnvironmentError),
    #[error("the session URL is refused: {0}")]
    Url(UrlError),
    #[error("the connection plan of the session URL could not be loaded: {0}")]
    Plan(ConnectPlanError),
}

/// The plan of the liveness lock connection: the session URL of `config`
/// with its socket settings, and the process connection environment.
///
/// Reads the connection environment and the files that the URL names.
/// Connects to nothing.
///
/// Errors: [`LivenessPlanError`].
pub fn liveness_connect_plan(config: &PostgresConfig) -> Result<ConnectPlan, LivenessPlanError> {
    let environment = ConnectionEnvironment::capture().map_err(LivenessPlanError::Environment)?;
    let settings = parse_connection_url(config.effective_session_database_url(), &environment)
        .map_err(LivenessPlanError::Url)?;
    ConnectPlan::load(
        &settings,
        &environment,
        &config.socket_settings(),
        ConnectPurpose::Writes,
    )
    .map_err(LivenessPlanError::Plan)
}

/// The liveness lock of a worker did not start. No lock is held, and no
/// holder or watchdog runs.
#[derive(Debug, thiserror::Error)]
pub enum LivenessStartError {
    #[error("the liveness lock connection plan is refused: {0}")]
    Plan(LivenessPlanError),
    #[error("the liveness lock could not be taken: {0}")]
    Lock(SessionLockFailure),
    /// The release line of the database refused the take: no lock was
    /// tried. The same build is refused again until the line changes.
    #[error("the liveness lock was not tried: {0}")]
    ReleaseLine(LivenessLineRefusal),
    #[error("the liveness watchdog thread did not start: {0}")]
    WatchThread(std::io::Error),
}

impl LivenessStartError {
    /// Whether a later start can succeed: a lock failure that may clear.
    pub fn is_retryable(&self) -> bool {
        match self {
            Self::Plan(_) | Self::WatchThread(_) | Self::ReleaseLine(_) => false,
            Self::Lock(failure) => match failure.transience() {
                Transience::Transient => true,
                Transience::Permanent => false,
            },
        }
    }
}

/// Whether a session that this worker opened earlier may hold the lock with
/// no committed generation. A peer can miss such a hold between two reads
/// that see one generation, so an answer "held by another session" confirms
/// the lock only when every such session recorded its acquisition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DroppedSessions {
    /// Every session of this worker that may hold the lock committed the
    /// generation of its acquisition.
    Recorded,
    /// A lock statement of this worker failed or did not end since its last
    /// acquisition: its session may hold the lock with no committed
    /// generation until the server ends that session.
    MayHoldUnrecorded,
}

/// What one answer of the lock statement means for the hold.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TakeVerdict {
    /// The answer confirms the lock.
    Confirms,
    /// Another session holds the lock, and it may hold it with no recorded
    /// generation: the answer confirms nothing.
    Unconfirmed,
}

impl DroppedSessions {
    /// The state after the lock statement answered `take`, and what the
    /// answer means. Pure.
    ///
    /// - `Taken`: this session took the lock and its generation committed;
    ///   no other session holds the lock, so no earlier session does.
    /// - `HeldElsewhere`: an earlier session of this worker holds the lock.
    ///   It confirms the lock only when that session recorded its
    ///   acquisition.
    fn after_answer(self, take: LockTake) -> (DroppedSessions, TakeVerdict) {
        match (take, self) {
            (LockTake::Taken, _) => (DroppedSessions::Recorded, TakeVerdict::Confirms),
            (LockTake::HeldElsewhere, DroppedSessions::Recorded) => {
                (DroppedSessions::Recorded, TakeVerdict::Confirms)
            }
            (LockTake::HeldElsewhere, DroppedSessions::MayHoldUnrecorded) => {
                (DroppedSessions::MayHoldUnrecorded, TakeVerdict::Unconfirmed)
            }
        }
    }

    /// The state after a lock statement (an opening or a new attempt on a
    /// session) failed. A failed connection opened no session; any other
    /// failure may have left its session with the lock and no committed
    /// generation. Pure.
    fn after_failed_take(self, failure: &SessionLockFailure) -> DroppedSessions {
        match failure {
            SessionLockFailure::Connect(_) => self,
            SessionLockFailure::Statement { .. }
            | SessionLockFailure::TimedOut { .. }
            | SessionLockFailure::Answer(_) => DroppedSessions::MayHoldUnrecorded,
        }
    }
}

/// Why the lock is not confirmed now.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Hold {
    /// The last statement confirmed the lock.
    Confirmed,
    /// The session was lost, or a new one could not take the lock.
    Lost { cause: String },
}

/// What the hold was before a confirmation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HoldBefore {
    Confirmed,
    /// The confirmation regained the lock after a loss.
    Lost,
}

/// What the holder last confirmed, shared with the watchdog thread.
#[derive(Debug, Clone)]
struct Confirmation {
    /// The start of the last statement that confirmed the lock held.
    confirmed_at: Instant,
    hold: Hold,
}

struct ConfirmationState {
    confirmation: Mutex<Confirmation>,
    /// Woken at each change from a lost hold to a confirmed one. It keeps
    /// one wake when no reader waits.
    regained: Notify,
}

#[derive(Clone)]
struct SharedConfirmation(Arc<ConfirmationState>);

impl SharedConfirmation {
    fn new(confirmed_at: Instant) -> Self {
        Self::with_hold(confirmed_at, Hold::Confirmed)
    }

    /// The record at the start of the lock, from what the first answer
    /// meant: a confirmation, or a loss until the first statement that takes
    /// the lock. `confirmed_at` is `started` in both cases, so the watchdog
    /// clock is the same.
    fn started(started: Instant, verdict: TakeVerdict) -> Self {
        match verdict {
            TakeVerdict::Confirms => Self::new(started),
            TakeVerdict::Unconfirmed => Self::with_hold(
                started,
                Hold::Lost {
                    cause: UNRECORDED_HOLDER_CAUSE.to_owned(),
                },
            ),
        }
    }

    fn with_hold(confirmed_at: Instant, hold: Hold) -> Self {
        Self(Arc::new(ConfirmationState {
            confirmation: Mutex::new(Confirmation { confirmed_at, hold }),
            regained: Notify::new(),
        }))
    }

    fn read(&self) -> Confirmation {
        self.0
            .confirmation
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// A statement that started at `started` confirmed the lock. A hold
    /// that was lost wakes [`SharedConfirmation::regained`]. Returns what the
    /// hold was before.
    fn confirm(&self, started: Instant) -> HoldBefore {
        let mut confirmation = self
            .0
            .confirmation
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let confirmed_at = confirmation.confirmed_at.max(started);
        let was = std::mem::replace(
            &mut *confirmation,
            Confirmation {
                confirmed_at,
                hold: Hold::Confirmed,
            },
        );
        drop(confirmation);
        match was.hold {
            Hold::Confirmed => HoldBefore::Confirmed,
            Hold::Lost { .. } => {
                self.0.regained.notify_one();
                HoldBefore::Lost
            }
        }
    }

    /// The lock is not confirmed since the last confirmation, for `cause`.
    fn lose(&self, cause: String) {
        let mut confirmation = self
            .0
            .confirmation
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        confirmation.hold = Hold::Lost { cause };
    }

    /// Returns at the next change from a lost hold to a confirmed one, or at
    /// once when one happened since the last return.
    async fn regained(&self) {
        self.0.regained.notified().await;
    }
}

/// Whether the liveness lock is held now, as the holder last found it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum LockHold {
    /// The last lock statement confirmed the lock.
    Held,
    /// The session was lost, or a new one could not take the lock; `cause`
    /// names why. The holder takes the lock again with the reconnect
    /// backoff.
    NotHeld { cause: String },
}

/// A read of what the holder of the liveness lock last found: the claim
/// gate of the worker and the readiness probe of the worker endpoint read
/// it. Clones read one holder.
#[derive(Clone)]
pub(crate) struct LockHoldView(SharedConfirmation);

impl LockHoldView {
    /// Whether the lock is held now. Takes the lock of the shared record for
    /// one copy; never waits on the database.
    pub(crate) fn hold(&self) -> LockHold {
        match self.0.read().hold {
            Hold::Confirmed => LockHold::Held,
            Hold::Lost { cause } => LockHold::NotHeld { cause },
        }
    }

    /// Returns when a lost hold is confirmed again: at the next such change,
    /// or at once when one happened since the last return. Cancel-safe.
    pub(crate) async fn regained(&self) {
        self.0.regained().await;
    }

    /// A view of a lock held now, for the tests of its readers.
    #[cfg(test)]
    pub(crate) fn held_for_test() -> Self {
        Self(SharedConfirmation::new(Instant::now()))
    }

    /// A view of a lock lost for `cause`, for the tests of its readers.
    #[cfg(test)]
    pub(crate) fn lost_for_test(cause: &str) -> Self {
        let shared = SharedConfirmation::new(Instant::now());
        shared.lose(cause.to_owned());
        Self(shared)
    }
}

/// Whether the worker holds a task whose row a peer could recover.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TasksAtRisk {
    Held,
    NoneHeld,
}

/// The tasks of a worker whose rows a peer must not recover while the
/// worker runs: the held dispatches and the held ends. Clones read the same
/// two registries.
#[derive(Clone)]
pub(crate) struct HeldWork {
    /// The dispatches that children run. The fail-closed kill reads only
    /// these.
    pub(crate) dispatches: LiveDispatches,
    /// The ends whose writes wait. They have no child and no beat.
    pub(crate) ends: HeldEnds,
}

impl HeldWork {
    /// `dispatches` with no held end, for a test.
    #[cfg(test)]
    pub(crate) fn of_dispatches_for_test(dispatches: LiveDispatches) -> Self {
        Self {
            dispatches,
            ends: tests::test_held_ends(),
        }
    }

    /// [`TasksAtRisk::Held`] when a dispatch or an end is held. Takes the
    /// lock of each registry once, one after the other.
    fn tasks_at_risk(&self) -> TasksAtRisk {
        self.tasks_at_risk_between(|| {})
    }

    /// [`HeldWork::tasks_at_risk`], with `between` run after the read of the
    /// dispatches and before the read of the ends. The tests of the read
    /// order move an attempt from its dispatch to its hand-over there.
    ///
    /// The order is load-bearing. An attempt takes its hand-over of the held
    /// ends while its slot still holds its dispatch, and the hand-over drops
    /// only after the end is held. So a read of the dispatches that finds
    /// none, followed by a read of the ends, finds the hand-over or the held
    /// end of every attempt that is not done. In the other order, both reads
    /// can miss one attempt: the ends before its hand-over, the dispatches
    /// after its dispatch dropped.
    fn tasks_at_risk_between(&self, between: impl FnOnce()) -> TasksAtRisk {
        let dispatch_held = self.dispatches.holds_any();
        between();
        let end_held = self.ends.holds_any();
        match (dispatch_held, end_held) {
            (true, _) | (_, true) => TasksAtRisk::Held,
            (false, false) => TasksAtRisk::NoneHeld,
        }
    }
}

/// What one watch found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WatchVerdict {
    /// The lock was confirmed within the regain bound.
    WithinBound,
    /// Past the bound, and nothing is at risk (no task held, or no reaper
    /// recovers RUNNING rows): log it and run on.
    PastBoundRunOn,
    /// Past the bound with a task held, and a peer may recover its row.
    FailClosed,
}

/// The verdict of one watch. Pure.
fn watch_verdict(unconfirmed: Duration, rule: LivenessRule, tasks: TasksAtRisk) -> WatchVerdict {
    match (unconfirmed > rule.regain_bound, rule.recovery, tasks) {
        (false, _, _) => WatchVerdict::WithinBound,
        (true, LivenessRecovery::FailClosed, TasksAtRisk::Held) => WatchVerdict::FailClosed,
        (true, LivenessRecovery::FailClosed, TasksAtRisk::NoneHeld)
        | (true, LivenessRecovery::LogOnly, _) => WatchVerdict::PastBoundRunOn,
    }
}

/// What one watch decides, in the fixed order of the fail-closed exits of
/// a worker: the release line (exit 82) before the liveness lock (exit 79),
/// and both before the runner heartbeats (exit 1, or 77 past the grace),
/// which read this decision before they act ([`LivenessExitFacts::decide`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum WatchDecision {
    /// The line watch saw `stored`, a database that moved past the worker's
    /// line while it ran: exit [`RELEASE_LINE_SUPERSEDED_EXIT_CODE`].
    Superseded { stored: LineStage },
    /// The lock was not confirmed for `unconfirmed`, past the regain bound,
    /// with a task held, and a peer recovers RUNNING rows: exit
    /// [`LIVENESS_LOCK_LOST_EXIT_CODE`]. `cause` names why it is not held.
    LockLost {
        unconfirmed: Duration,
        cause: String,
    },
    /// Past the regain bound, and no task is at risk: the worker runs on.
    PastBoundRunOn {
        unconfirmed: Duration,
        cause: String,
    },
    /// The lock was confirmed within the regain bound.
    WithinBound,
}

/// What the runner heartbeats report to the exit of the liveness lock:
/// the time since the coverage start of their newest covered pass, once
/// they started.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BeatsUncovered {
    /// The runner heartbeats start after the liveness lock; they have not
    /// started yet.
    NotStarted,
    /// No covered pass for this long.
    Uncovered(Duration),
}

/// The read-only facts that decide the fail-closed exits 82 and 79 of a
/// worker: the record of the holder, the rule, the held work and the line
/// watch. The liveness watchdog acts on them, and the runner heartbeat
/// watchdog reads them before it acts, so one fault gives one exit code.
/// Clones read the same state.
#[derive(Clone)]
pub(crate) struct LivenessExitFacts {
    shared: SharedConfirmation,
    rule: LivenessRule,
    held: HeldWork,
    /// What the line watch has seen: a database that moved past the
    /// worker's line makes the watchdog fail closed.
    line: LineWatcher,
    /// The coverage of the runner heartbeats, set when they start: the exit
    /// 79 logs it next to the time without a confirmed lock.
    beats: Arc<OnceLock<BeatCoverageView>>,
}

impl LivenessExitFacts {
    /// The decision at `now`, in the fixed order: the line watch first, then
    /// the lock by [`watch_verdict`]. The held work is read here, so a caller
    /// that closes the dispatch registry for its own exit decides first.
    pub(crate) fn decide(&self, now: Instant) -> WatchDecision {
        match self.line.seen() {
            LineSeen::AdvancedWhileRunning { stored } => {
                return WatchDecision::Superseded { stored };
            }
            LineSeen::AtOwnLine | LineSeen::Draining { .. } | LineSeen::NotAdmitted { .. } => {}
        }
        let confirmation = self.shared.read();
        let unconfirmed = now.saturating_duration_since(confirmation.confirmed_at);
        match watch_verdict(unconfirmed, self.rule, self.held.tasks_at_risk()) {
            WatchVerdict::WithinBound => WatchDecision::WithinBound,
            WatchVerdict::PastBoundRunOn => WatchDecision::PastBoundRunOn {
                unconfirmed,
                cause: describe(&confirmation.hold),
            },
            WatchVerdict::FailClosed => WatchDecision::LockLost {
                unconfirmed,
                cause: describe(&confirmation.hold),
            },
        }
    }

    /// Attach the coverage of the runner heartbeats, when they start. A
    /// second attach keeps the first: a worker starts its runner heartbeats
    /// once.
    pub(crate) fn attach_beat_coverage(&self, coverage: BeatCoverageView) {
        let _first = self.beats.set(coverage);
    }

    /// The runner heartbeat coverage at `now`.
    fn beats_uncovered(&self, now: Instant) -> BeatsUncovered {
        match self.beats.get() {
            Some(coverage) => BeatsUncovered::Uncovered(coverage.uncovered(now)),
            None => BeatsUncovered::NotStarted,
        }
    }

    /// Facts that never decide an exit: the lock confirmed now with a
    /// regain bound that no test reaches, no reaper recovery, the worker's
    /// own line, and `held` as the held work.
    #[cfg(test)]
    pub(crate) fn without_exits_for_test(held: HeldWork) -> Self {
        Self::for_test(
            SharedConfirmation::new(Instant::now()),
            LivenessRule {
                regain_bound: Duration::from_secs(24 * 3600),
                probe_interval: LIVENESS_PROBE_INTERVAL,
                recovery: LivenessRecovery::LogOnly,
            },
            held,
        )
    }

    /// Facts of a lock last confirmed `unconfirmed` ago, lost for a test
    /// cause, with `regain_bound`, stale running recovery on, and `held` as
    /// the held work.
    #[cfg(test)]
    pub(crate) fn lock_lost_for_test(
        unconfirmed: Duration,
        regain_bound: Duration,
        held: HeldWork,
    ) -> Self {
        let confirmed_at = Instant::now()
            .checked_sub(unconfirmed)
            .expect("the monotonic clock is past the test's span");
        let shared = SharedConfirmation::with_hold(
            confirmed_at,
            Hold::Lost {
                cause: "a test lost the lock".to_owned(),
            },
        );
        Self::for_test(
            shared,
            LivenessRule {
                regain_bound,
                probe_interval: LIVENESS_PROBE_INTERVAL,
                recovery: LivenessRecovery::FailClosed,
            },
            held,
        )
    }

    #[cfg(test)]
    fn for_test(shared: SharedConfirmation, rule: LivenessRule, held: HeldWork) -> Self {
        Self {
            shared,
            rule,
            held,
            line: LineWatcher::new(
                crate::broker::release_line::RELEASE_LINE,
                CancellationToken::new(),
            ),
            beats: Arc::new(OnceLock::new()),
        }
    }

    /// The line watch of the facts, for a test that moves it.
    #[cfg(test)]
    pub(crate) fn line_for_test(&self) -> &LineWatcher {
        &self.line
    }
}

/// What the watchdog acts on.
struct WatchContext {
    facts: LivenessExitFacts,
    /// How the watchdog ends the process when it fails closed.
    exit: ProcessExit,
}

/// A running liveness lock: its holder task, its watchdog thread, and the
/// signal that the holder closed its connection.
pub(crate) struct RunningLivenessLock {
    /// What the holder last found, for the claim gate and the readiness
    /// probe.
    shared: SharedConfirmation,
    /// What decides the exits 82 and 79, for the runner heartbeat watchdog.
    exit_facts: LivenessExitFacts,
    /// What the line watch has seen, read by the stop.
    line: LineWatcher,
    /// The stop, set before the cancel of the holder: the end of the
    /// liveness row of a superseded worker runs within its deadline, and
    /// only after a clean stop.
    stop_request: Arc<OnceLock<StopRequest>>,
    holder_cancel: CancellationToken,
    released: oneshot::Receiver<()>,
    watch_stop: Sender<()>,
    watch: std::thread::JoinHandle<()>,
}

/// How the stop of a liveness lock ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LivenessEnd {
    /// The lock was released; the liveness row stays for the sweep.
    Released,
    /// An advance of the release line from the worker's line to `to` was
    /// requested: after a clean stop the holder tried to end the liveness
    /// row before the lock was released. The run completes superseded; the
    /// client exits with [`RELEASE_LINE_SUPERSEDED_EXIT_CODE`].
    Superseded { to: ReleaseLine },
    /// The line watch read `stored`, a database that moved past the worker's
    /// line to `to_line` (the settled line, or the target of the advance),
    /// and the stop ended before the watchdog ended the process. The lock
    /// was released and the liveness row stays for the sweep. The run
    /// completes superseded, also after a stop error; the client exits with
    /// [`RELEASE_LINE_SUPERSEDED_EXIT_CODE`].
    AdvancedWhileRunning {
        stored: LineStage,
        to_line: ReleaseLine,
    },
    /// The line watch read `stored`, a database at no settled line or at a
    /// line below the worker's: the worker stopped claiming and drained. The
    /// lock was released and the liveness row stays for the sweep. The
    /// worker ends with the refusal of that line.
    LineNotAdmitted { stored: LineStage },
}

/// What the stop of the worker left, given to [`RunningLivenessLock::stop`]:
/// the liveness row of a superseded worker is deleted only after a clean
/// stop, so the owner-gone rule still recovers the rows that an unclean
/// stop left.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StopOutcome {
    /// Every end was written, no claimed row was left, and the runner
    /// heartbeats did not fail closed.
    Clean,
    /// The stop left work that a recovery rule ends.
    LeftWork(LeftWork),
}

/// The work that an unclean stop left.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LeftWork {
    /// The outcome write drain cancelled writes with ends that were not
    /// settled.
    UnsettledEnds,
    /// The close of the finalize batcher left rows in a cancelled statement
    /// (commit unknown) or not sent.
    BatchRowsLeft,
    /// The release of the rows still claimed at the stop did not end with
    /// none left.
    ClaimsLeft,
    /// The runner heartbeats failed closed.
    RunnerBeatsFailedClosed,
    /// The start of the worker failed.
    StartFailed,
}

/// The stop as the holder reads it: its deadline and what it left.
#[derive(Debug, Clone, Copy)]
struct StopRequest {
    deadline: tokio::time::Instant,
    worker: StopOutcome,
}

/// A started liveness lock, and the holder task that the worker supervises
/// with its other service loops.
pub(crate) struct StartedLivenessLock {
    pub(crate) running: RunningLivenessLock,
    pub(crate) holder: JoinHandle<()>,
}

/// Take the liveness lock of `worker_id` on a new connection of `plan` (one
/// attempt), with `record`, the regain bound of `rule` and `capability`
/// written next to each generation, then start its
/// holder on the current runtime and its watchdog on its own thread. The
/// watchdog acts by `rule` on the tasks of `held`, and ends the process
/// through `exit` when it fails closed. Each probe reads the stored release
/// line; an advance requested from `record.release_line` cancels `stop`,
/// the stop of the worker.
///
/// Errors: [`LivenessStartError::Lock`] when the connection or the lock
/// statement failed (its transience tells whether a later attempt can
/// succeed); [`LivenessStartError::ReleaseLine`] when the database is not
/// settled at `record.release_line` (no lock was tried);
/// [`LivenessStartError::WatchThread`] when the OS refused the thread. On an
/// error the connection is closed, so no lock is held.
pub(crate) async fn start_liveness_lock(
    plan: Arc<ConnectPlan>,
    worker_id: &str,
    record: LivenessRecord,
    capability: &WorkerCapability,
    rule: LivenessRule,
    held: HeldWork,
    exit: ProcessExit,
    stop: CancellationToken,
) -> Result<StartedLivenessLock, LivenessStartError> {
    let started = Instant::now();
    let statement = LivenessTakeStatement::new(worker_id, record, rule.regain_bound, capability);
    let (session, answer) = LockSession::open(&plan, statement.clone())
        .await
        .map_err(LivenessStartError::Lock)?;
    // A refused take tried no lock: dropping the session holds nothing.
    let take = answer
        .lock_take(record.release_line)
        .map_err(LivenessStartError::ReleaseLine)?;
    // An earlier start of this process may have left a session that holds
    // the lock: until this worker takes the lock itself, a lock held
    // elsewhere confirms nothing. The start is the first confirmation only
    // when the answer confirms the lock; otherwise the hold starts lost, so
    // the claim gate stays closed until a statement takes the lock.
    let (dropped, start_verdict) = DroppedSessions::MayHoldUnrecorded.after_answer(take);
    let shared = SharedConfirmation::started(started, start_verdict);
    let regained = held.ends.clone();
    let line = LineWatcher::new(record.release_line, stop);
    let (watch_stop, stop_received) = std::sync::mpsc::channel::<()>();
    let exit_facts = LivenessExitFacts {
        shared: shared.clone(),
        rule,
        held,
        line: line.clone(),
        beats: Arc::new(OnceLock::new()),
    };
    let context = WatchContext {
        facts: exit_facts.clone(),
        exit,
    };
    let watch = std::thread::Builder::new()
        .name(WATCH_THREAD_NAME.to_owned())
        .spawn(with_starter_dispatch(move || {
            run_watch(&context, &stop_received);
        }))
        .map_err(LivenessStartError::WatchThread)?;
    tracing::info!(
        worker_id,
        held = ?take,
        release_line = %record.release_line,
        regain_bound_s = rule.regain_bound.as_secs_f64(),
        lock_release_bound_s = record.lock_release_bound.as_secs_f64(),
        "the worker liveness lock is held",
    );
    let view = shared.clone();
    let holder_cancel = CancellationToken::new();
    let stop_request = Arc::new(OnceLock::new());
    let (released_sender, released) = oneshot::channel();
    let holder = tokio::spawn(
        hold_then_release(
            Holder {
                plan,
                worker_id: worker_id.to_owned(),
                statement,
                release_line: record.release_line,
                probe_interval: rule.probe_interval,
                shared,
                regained,
                line: line.clone(),
                stop_request: Arc::clone(&stop_request),
                cancel: holder_cancel.clone(),
            },
            session,
            take,
            dropped,
            released_sender,
        )
        .with_current_subscriber(),
    );
    Ok(StartedLivenessLock {
        running: RunningLivenessLock {
            shared: view,
            exit_facts,
            line,
            stop_request,
            holder_cancel,
            released,
            watch_stop,
            watch,
        },
        holder,
    })
}

impl RunningLivenessLock {
    /// A read of what the holder last found, for the claim gate and the
    /// readiness probe.
    pub(crate) fn hold_view(&self) -> LockHoldView {
        LockHoldView(self.shared.clone())
    }

    /// What decides the exits 82 and 79, for the runner heartbeat watchdog,
    /// which reads it before its own fail-closed exit.
    pub(crate) fn exit_facts(&self) -> LivenessExitFacts {
        self.exit_facts.clone()
    }

    /// Stop the watchdog, then the holder, and wait at most the statement
    /// bound for its connection to close: the server then releases the lock.
    /// When the line watch saw an advance requested from the worker's line
    /// and `worker` is [`StopOutcome::Clean`], the holder first ends the
    /// liveness row, within the same bound. Call it after every task of the
    /// worker ended.
    pub(crate) async fn stop(self, worker: StopOutcome) -> LivenessEnd {
        // A send error means the watchdog already ended.
        let _sent = self.watch_stop.send(());
        let watch = self.watch;
        match tokio::task::spawn_blocking(move || watch.join()).await {
            Ok(Ok(())) => {}
            Ok(Err(_panic)) => {
                tracing::error!("the liveness watchdog thread panicked");
            }
            Err(error) => {
                tracing::error!(
                    %error,
                    "joining the liveness watchdog thread failed: {error}",
                );
            }
        }
        let deadline = tokio::time::Instant::now() + SESSION_LOCK_STATEMENT_BOUND;
        // Set once, here: a second set cannot happen, the stop takes self.
        let _first = self.stop_request.set(StopRequest { deadline, worker });
        self.holder_cancel.cancel();
        match tokio::time::timeout_at(deadline, self.released).await {
            Ok(Ok(())) => {}
            Ok(Err(_ended)) => {
                tracing::warn!(
                    "the liveness lock holder ended before its stop; its connection is closed",
                );
            }
            Err(_elapsed) => {
                tracing::warn!(
                    bound_s = SESSION_LOCK_STATEMENT_BOUND.as_secs_f64(),
                    "the liveness lock holder did not end within its bound; the lock is released \
                     when its connection closes",
                );
            }
        }
        liveness_end_of(self.line.seen())
    }
}

/// The end of a stopped liveness lock whose line watch saw `seen`. Pure.
///
/// - At its own line: released.
/// - An advance requested from its line: superseded, to the target.
/// - A database past its line: advanced while running, to the settled line
///   or the target of the advance. The line watch never gives this state for
///   a database with no settled line; such a stage is not admitted.
/// - A line that does not admit it: not admitted.
pub(crate) fn liveness_end_of(seen: LineSeen) -> LivenessEnd {
    match seen {
        LineSeen::AtOwnLine => LivenessEnd::Released,
        LineSeen::Draining { to } => LivenessEnd::Superseded { to },
        LineSeen::NotAdmitted { stored } => LivenessEnd::LineNotAdmitted { stored },
        LineSeen::AdvancedWhileRunning { stored } => match stored {
            LineStage::Settled { line } => LivenessEnd::AdvancedWhileRunning {
                stored,
                to_line: line,
            },
            LineStage::AdvanceRequested { to, .. } | LineStage::Migrating { to, .. } => {
                LivenessEnd::AdvancedWhileRunning {
                    stored,
                    to_line: to,
                }
            }
            LineStage::NotSettled => LivenessEnd::LineNotAdmitted { stored },
        },
    }
}

/// What the holder needs across sessions.
struct Holder {
    plan: Arc<ConnectPlan>,
    worker_id: String,
    /// The lock statement of every session of the worker.
    statement: LivenessTakeStatement,
    /// The release line that each take states.
    release_line: ReleaseLine,
    probe_interval: Duration,
    shared: SharedConfirmation,
    /// Woken at each confirmation after a loss: its ends that wait between
    /// two sends send again at once.
    regained: HeldEnds,
    /// The line watch, fed by each probe and each refused take.
    line: LineWatcher,
    /// The stop ([`RunningLivenessLock::stop`]); not set when the holder is
    /// cancelled from elsewhere.
    stop_request: Arc<OnceLock<StopRequest>>,
    cancel: CancellationToken,
}

impl Holder {
    /// A statement that started at `started` confirmed the lock. A
    /// confirmation after a loss wakes the held ends.
    fn confirm(&self, started: Instant) {
        match self.shared.confirm(started) {
            HoldBefore::Lost => self.regained.note_lock_regained(),
            HoldBefore::Confirmed => {}
        }
    }
}

/// How one held session ended.
enum HoldEnd {
    /// The stop was asked for; `take` is what the session last held.
    Stopped { take: LockTake },
    /// The session was lost, for this cause.
    Lost(String),
}

/// Hold the lock until the stop, then report that the connection is closed.
async fn hold_then_release(
    holder: Holder,
    session: LockSession<LivenessTakeStatement>,
    take: LockTake,
    dropped: DroppedSessions,
    released: oneshot::Sender<()>,
) {
    hold(&holder, session, take, dropped).await;
    // The receiver is gone when the stop no longer waits.
    let _reported = released.send(());
}

/// Hold the lock: probe the session; after a loss, open a new one with the
/// reconnect backoff, until the stop. Each session is closed when it is
/// dropped. `dropped` starts as the state of the first session's answer.
async fn hold(
    holder: &Holder,
    first: LockSession<LivenessTakeStatement>,
    first_take: LockTake,
    dropped: DroppedSessions,
) {
    let mut held = Some((first, first_take));
    let mut dropped = dropped;
    let mut delay = SESSION_LOCK_RECONNECT_FIRST;
    loop {
        match held.take() {
            Some((mut session, take)) => {
                match hold_session(holder, &mut session, take, &mut dropped).await {
                    HoldEnd::Stopped { take } => {
                        end_row_of_superseded(holder, &session, take).await;
                        return;
                    }
                    HoldEnd::Lost(cause) => {
                        tracing::warn!(
                            worker_id = %holder.worker_id,
                            %cause,
                            "the worker liveness lock was lost: {cause}; taking it again",
                        );
                        holder.shared.lose(cause);
                        delay = SESSION_LOCK_RECONNECT_FIRST;
                    }
                }
            }
            None => {
                tokio::select! {
                    () = holder.cancel.cancelled() => return,
                    () = tokio::time::sleep(delay) => {}
                }
                let started = Instant::now();
                let opened = tokio::select! {
                    () = holder.cancel.cancelled() => return,
                    opened = LockSession::open(&holder.plan, holder.statement.clone()) => opened,
                };
                let opened = opened
                    .map(|(session, answer)| (session, answer.lock_take(holder.release_line)));
                match opened {
                    Ok((session, Err(refusal))) => {
                        // The take tried no lock: the session holds nothing.
                        // The hold stays lost until a take is admitted.
                        drop(session);
                        holder.line.note(refusal.stored());
                        holder.shared.lose(refusal.to_string());
                        delay = delay.saturating_mul(2).min(SESSION_LOCK_RECONNECT_LIMIT);
                    }
                    Ok((session, Ok(take))) => {
                        let (next, verdict) = dropped.after_answer(take);
                        dropped = next;
                        match verdict {
                            TakeVerdict::Confirms => {
                                holder.confirm(started);
                                tracing::info!(
                                    worker_id = %holder.worker_id,
                                    held = ?take,
                                    "the worker liveness lock is held again",
                                );
                            }
                            TakeVerdict::Unconfirmed => {
                                holder.shared.lose(UNRECORDED_HOLDER_CAUSE.to_owned());
                            }
                        }
                        held = Some((session, take));
                    }
                    Err(failure) => {
                        dropped = dropped.after_failed_take(&failure);
                        holder.shared.lose(failure.to_string());
                        delay = delay.saturating_mul(2).min(SESSION_LOCK_RECONNECT_LIMIT);
                    }
                }
            }
        }
    }
}

/// Hold one session: every probe interval of the rule, confirm the lock
/// (a probe while this session holds it; the lock statement again while an
/// earlier session holds it, read by `dropped`), until the stop or a loss.
async fn hold_session(
    holder: &Holder,
    session: &mut LockSession<LivenessTakeStatement>,
    take: LockTake,
    dropped: &mut DroppedSessions,
) -> HoldEnd {
    let mut take = take;
    loop {
        tokio::select! {
            () = holder.cancel.cancelled() => return HoldEnd::Stopped { take },
            end = session.ended() => return HoldEnd::Lost(end.to_string()),
            () = tokio::time::sleep(holder.probe_interval) => {}
        }
        let started = Instant::now();
        match take {
            LockTake::Taken => match probe_step(read_probe(session).await) {
                ProbeStep::Confirmed(read) => {
                    holder.confirm(started);
                    note_line_read(holder, read);
                }
                ProbeStep::AnswerUnreadable(error) => {
                    // The server answered: the session lives and holds the
                    // lock. The watch keeps what it saw.
                    holder.confirm(started);
                    tracing::error!(
                        worker_id = %holder.worker_id,
                        %error,
                        "the answer of the liveness probe does not decode: {error}; the session \
                         answered, so the lock stays confirmed",
                    );
                }
                ProbeStep::LineNotRead(failure) => {
                    // The server answered: the session lives and holds the
                    // lock. The watch keeps what it saw.
                    holder.confirm(started);
                    tracing::error!(
                        worker_id = %holder.worker_id,
                        %failure,
                        "the liveness probe did not read the release line: {failure}; the \
                         session answered, so the lock stays confirmed",
                    );
                }
                ProbeStep::Lost(cause) => return HoldEnd::Lost(cause),
            },
            LockTake::HeldElsewhere => match session.take().await {
                Ok(answer) => {
                    // A refused take tried no lock, so it changes no
                    // earlier session's state.
                    let now_held = match answer.lock_take(holder.release_line) {
                        Ok(now_held) => now_held,
                        Err(refusal) => {
                            holder.line.note(refusal.stored());
                            return HoldEnd::Lost(refusal.to_string());
                        }
                    };
                    let (next, verdict) = dropped.after_answer(now_held);
                    *dropped = next;
                    match verdict {
                        TakeVerdict::Confirms => holder.confirm(started),
                        TakeVerdict::Unconfirmed => {
                            holder.shared.lose(UNRECORDED_HOLDER_CAUSE.to_owned());
                        }
                    }
                    take = now_held;
                }
                Err(failure) => {
                    *dropped = dropped.after_failed_take(&failure);
                    return HoldEnd::Lost(failure.to_string());
                }
            },
        }
    }
}

/// The probe of a session that holds the lock, one statement: whether the
/// server of the session takes writes (the two text columns of
/// [`server_writes_of`]) and the stage of the stored release line
/// (`horsies_release_line_stage()`, which reads no `pg_locks`). The function
/// answers at most one row; the line columns are NULL when it answers none
/// (no settled line). No parameter.
static LIVENESS_PROBE: TypedStatement = TypedStatement::new(
    "liveness_probe",
    "SELECT probe.in_recovery, probe.transaction_read_only, \
     stage.state, stage.settled_line, stage.target_line \
     FROM (SELECT pg_is_in_recovery()::text AS in_recovery, \
     current_setting('transaction_read_only') AS transaction_read_only) AS probe \
     LEFT JOIN LATERAL horsies_release_line_stage() AS stage ON true",
    &[],
);

/// One probe of a session that holds the lock ([`LIVENESS_PROBE`]), within
/// the statement bound of the session.
///
/// Errors: the [`SessionLockFailure`] of the read ([`probe_failure`] tells
/// a refusal from a loss).
async fn read_probe<S: LockStatement>(
    session: &LockSession<S>,
) -> Result<Vec<Row>, SessionLockFailure> {
    let statement = &LIVENESS_PROBE;
    session
        .query_within(
            statement.name(),
            statement.sql(),
            &[],
            SESSION_LOCK_STATEMENT_BOUND,
        )
        .await
}

/// What one probe of a held session read.
#[derive(Debug)]
struct ProbeRead {
    /// Whether the server of the session takes writes.
    server: ServerWrites,
    /// The stage of the stored release line, or why it does not decode.
    line: Result<LineStage, RowDecodeError>,
}

/// The read of the rows of [`LIVENESS_PROBE`]. Pure.
///
/// Errors: not exactly one row, or a server column that does not decode.
/// Line columns that do not decode are the `line` of the read.
fn probe_read_of_rows(rows: &[Row]) -> Result<ProbeRead, RowDecodeError> {
    let statement = &LIVENESS_PROBE;
    let [row] = rows else {
        return Err(RowDecodeError::Shape {
            statement: statement.name(),
            reason: format!(
                "{} rows; the probe answers one (the stage function answers at most one)",
                rows.len()
            ),
        });
    };
    let in_recovery: String = column(row, statement, "in_recovery")?;
    let read_only: String = column(row, statement, "transaction_read_only")?;
    let server =
        server_writes_of(&in_recovery, &read_only).map_err(|unknown| RowDecodeError::Shape {
            statement: statement.name(),
            reason: unknown.to_string(),
        })?;
    Ok(ProbeRead {
        server,
        line: probe_line_of_row(row),
    })
}

/// The stage of the line columns of a row of [`LIVENESS_PROBE`]: all NULL
/// is [`LineStage::NotSettled`]. Pure.
///
/// Errors: a column that does not decode, or a stage that
/// [`LineStage::decode_nullable`] refuses.
fn probe_line_of_row(row: &Row) -> Result<LineStage, RowDecodeError> {
    let statement = &LIVENESS_PROBE;
    let state: Option<String> = column(row, statement, "state")?;
    let settled: Option<i32> = column(row, statement, "settled_line")?;
    let target: Option<i32> = column(row, statement, "target_line")?;
    LineStage::decode_nullable(state.as_deref(), settled, target).map_err(|reason| {
        RowDecodeError::Shape {
            statement: statement.name(),
            reason,
        }
    })
}

/// What one probe of a held session means for the hold.
#[derive(Debug)]
enum ProbeStep {
    /// The server answered and takes writes: the lock is confirmed. The
    /// line read goes to the watch; a read that does not decode is logged.
    Confirmed(Result<LineStage, RowDecodeError>),
    /// The server answered, and its answer does not decode (not one row, or
    /// a server column outside its values): whether the server takes writes
    /// is not known. The session lives, so the lock stays confirmed; the
    /// probe logs an error, and the watch keeps what it saw.
    AnswerUnreadable(RowDecodeError),
    /// The server refused the read and the session lives: the lock is
    /// confirmed, and the watch keeps what it saw.
    LineNotRead(SessionLockFailure),
    /// The session is lost, for this cause: the server takes no writes, the
    /// connection failed, the session ended, or the read met its bound.
    Lost(String),
}

/// The step of the answer of one probe. Pure.
///
/// - Rows of a server that takes writes: [`ProbeStep::Confirmed`] with the
///   line read.
/// - Rows of a server that takes no writes: [`ProbeStep::Lost`]. The lock
///   of a standby or of a fenced old primary says nothing about the primary
///   where the peers look for it.
/// - Rows that do not decode: [`ProbeStep::AnswerUnreadable`]; the server
///   answered.
/// - A failed read: by [`probe_failure`].
fn probe_step(read: Result<Vec<Row>, SessionLockFailure>) -> ProbeStep {
    match read.map(|rows| probe_read_of_rows(&rows)) {
        Ok(Ok(ProbeRead {
            server: ServerWrites::Accepted,
            line,
        })) => ProbeStep::Confirmed(line),
        Ok(Ok(ProbeRead {
            server: ServerWrites::Refused(reason),
            ..
        })) => ProbeStep::Lost(format!("the session takes no writes: {reason}")),
        Ok(Err(unreadable)) => ProbeStep::AnswerUnreadable(unreadable),
        Err(failure) => match probe_failure(&failure) {
            ProbeFailure::LineNotRead => ProbeStep::LineNotRead(failure),
            ProbeFailure::SessionLost => ProbeStep::Lost(failure.to_string()),
        },
    }
}

/// What a failed line read of the probe says about the session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ProbeFailure {
    /// The server refused the statement and the session lives (for example
    /// 42883 after a restore to an older schema, 42501, 57014): the lock is
    /// held; the line was not read.
    LineNotRead,
    /// The connection failed, the session ended, or the read met its bound:
    /// the lock counts as lost.
    SessionLost,
}

/// The SQLSTATE classes of a server error that ends or breaks the session:
/// connection exceptions (`08`) and operator intervention that ends the
/// session (`57P`).
const SESSION_ENDING_SQLSTATE_PREFIXES: [&str; 2] = ["08", "57P"];

/// What `failure`, the failure of the probe's line read, says about the
/// session. Pure.
///
/// - A server error of statement scope (severity ERROR or lower) whose
///   SQLSTATE is outside [`SESSION_ENDING_SQLSTATE_PREFIXES`]:
///   [`ProbeFailure::LineNotRead`].
/// - Every other failure (a FATAL or PANIC, a session-ending SQLSTATE, a
///   failure with no server error, a timeout, a connect failure, an answer
///   outside the contract): [`ProbeFailure::SessionLost`].
fn probe_failure(failure: &SessionLockFailure) -> ProbeFailure {
    let server_error = match failure {
        SessionLockFailure::Statement { error, .. } => error.as_db_error(),
        SessionLockFailure::Connect(_)
        | SessionLockFailure::TimedOut { .. }
        | SessionLockFailure::Answer(_) => None,
    };
    match server_error {
        Some(server_error) => match (
            error_scope(server_error),
            session_ending_sqlstate(server_error.code().code()),
        ) {
            (ErrorScope::Statement, SqlStateScope::Statement) => ProbeFailure::LineNotRead,
            (ErrorScope::Session, _) | (_, SqlStateScope::Session) => ProbeFailure::SessionLost,
        },
        None => ProbeFailure::SessionLost,
    }
}

/// What a SQLSTATE says it ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SqlStateScope {
    Statement,
    Session,
}

/// The scope of SQLSTATE `code` by [`SESSION_ENDING_SQLSTATE_PREFIXES`].
/// Pure.
fn session_ending_sqlstate(code: &str) -> SqlStateScope {
    match SESSION_ENDING_SQLSTATE_PREFIXES
        .iter()
        .any(|prefix| code.starts_with(prefix))
    {
        true => SqlStateScope::Session,
        false => SqlStateScope::Statement,
    }
}

/// Feed one probe read to the line watch. A row that does not decode is
/// logged; the watch keeps what it saw.
fn note_line_read(holder: &Holder, read: Result<LineStage, RowDecodeError>) {
    match read {
        Ok(stage) => holder.line.note(stage),
        Err(error) => tracing::error!(
            worker_id = %holder.worker_id,
            %error,
            "the release line read of the liveness probe does not decode: {error}",
        ),
    }
}

/// What the end of the liveness row answered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RowEnd {
    /// The row was deleted while this session held the lock.
    Ended,
    /// The worker owns a CLAIMED or RUNNING row: nothing was deleted, and
    /// the owner-gone rule recovers those rows after the lock is released.
    OwnsRows,
    /// This session did not hold the lock, or the row held another
    /// generation: nothing was deleted.
    NotHeld,
    /// The worker has no liveness row: nothing was deleted.
    NoRow,
}

/// The answer of the rows of [`END_LIVENESS_ROW_SQL`]. Pure.
///
/// Errors: more than one row, a column that does not decode, or an unknown
/// answer.
fn row_end_of(rows: &[Row]) -> Result<RowEnd, String> {
    let row = match rows {
        [] => return Ok(RowEnd::NoRow),
        [row] => row,
        _ => return Err(format!("{} rows for one worker id", rows.len())),
    };
    let answer: String = row
        .try_get("answer")
        .map_err(|error| format!("column answer: {error}"))?;
    match answer.as_str() {
        "ENDED" => Ok(RowEnd::Ended),
        "OWNS_ROWS" => Ok(RowEnd::OwnsRows),
        "NOT_HELD" => Ok(RowEnd::NotHeld),
        other => Err(format!("horsies_end_worker_liveness answered {other:?}")),
    }
}

/// At the stop of a worker whose line watch saw an advance requested from
/// its line: delete its liveness row on `session` while the session holds
/// the lock (`take` is [`LockTake::Taken`]), within the deadline of the
/// stop, when the stop was clean ([`StopOutcome::Clean`]). The drain wait of
/// the advance then waits for no owner-gone span of this worker. A row that
/// stays (an unclean stop, a holder cancelled with no stop request, another
/// session of this worker holds the lock, the worker owns rows, the
/// statement failed or met the deadline) is logged; the sweep and the
/// owner-gone rule handle it. Nothing to do for any other line state.
async fn end_row_of_superseded(
    holder: &Holder,
    session: &LockSession<LivenessTakeStatement>,
    take: LockTake,
) {
    let to = match holder.line.seen() {
        LineSeen::Draining { to } => to,
        LineSeen::AtOwnLine
        | LineSeen::NotAdmitted { .. }
        | LineSeen::AdvancedWhileRunning { .. } => return,
    };
    let deadline = match holder.stop_request.get().copied() {
        Some(StopRequest {
            deadline,
            worker: StopOutcome::Clean,
        }) => deadline,
        Some(StopRequest {
            worker: StopOutcome::LeftWork(left),
            ..
        }) => {
            tracing::warn!(
                worker_id = %holder.worker_id,
                target_line = %to,
                left = ?left,
                "the liveness row of the superseded worker stays: its stop left work ({left:?}); \
                 the owner-gone rule recovers its rows, and the advance waits its owner-gone span",
            );
            return;
        }
        None => {
            tracing::warn!(
                worker_id = %holder.worker_id,
                target_line = %to,
                "the liveness row of the superseded worker stays: the holder ended with no stop \
                 request",
            );
            return;
        }
    };
    match take {
        LockTake::Taken => {}
        LockTake::HeldElsewhere => {
            tracing::warn!(
                worker_id = %holder.worker_id,
                target_line = %to,
                "the liveness row of the superseded worker stays: an earlier session of this \
                 worker holds the lock; the advance waits its owner-gone span",
            );
            return;
        }
    }
    let left = deadline.saturating_duration_since(tokio::time::Instant::now());
    let ended = session
        .query_within(
            "end liveness row",
            END_LIVENESS_ROW_SQL,
            &[&holder.worker_id],
            left,
        )
        .await
        .map_err(|failure| failure.to_string())
        .and_then(|rows| row_end_of(&rows));
    match ended {
        Ok(RowEnd::Ended) => tracing::info!(
            worker_id = %holder.worker_id,
            target_line = %to,
            "the liveness row of the superseded worker is deleted; its lock is released next",
        ),
        Ok(end @ (RowEnd::OwnsRows | RowEnd::NotHeld | RowEnd::NoRow)) => tracing::warn!(
            worker_id = %holder.worker_id,
            target_line = %to,
            answer = ?end,
            "the liveness row of the superseded worker was not deleted: {end:?}",
        ),
        Err(cause) => tracing::warn!(
            worker_id = %holder.worker_id,
            target_line = %to,
            %cause,
            "the end of the liveness row of the superseded worker failed: {cause}; the row stays \
             for the sweep",
        ),
    }
}

/// Start the liveness watchdog on `facts` with `exit`, on a thread of its
/// own, for a test: the sender stops it.
#[cfg(test)]
pub(crate) fn spawn_watch_for_test(
    facts: LivenessExitFacts,
    exit: ProcessExit,
) -> (Sender<()>, std::thread::JoinHandle<()>) {
    let (watch_stop, stop_received) = std::sync::mpsc::channel::<()>();
    let context = WatchContext { facts, exit };
    let watch = std::thread::spawn(move || run_watch(&context, &stop_received));
    (watch_stop, watch)
}

/// The watchdog thread body: one decision per [`WATCH_INTERVAL`] until the
/// stop ([`LivenessExitFacts::decide`]).
fn run_watch(context: &WatchContext, stop: &Receiver<()>) {
    let mut last_log: Option<Instant> = None;
    loop {
        match stop.recv_timeout(WATCH_INTERVAL) {
            Ok(()) | Err(RecvTimeoutError::Disconnected) => return,
            Err(RecvTimeoutError::Timeout) => {}
        }
        let now = Instant::now();
        match context.facts.decide(now) {
            WatchDecision::Superseded { stored } => {
                end_superseded(&context.facts, &context.exit, stored)
            }
            WatchDecision::LockLost { unconfirmed, cause } => {
                end_lock_lost(&context.facts, &context.exit, unconfirmed, &cause)
            }
            WatchDecision::PastBoundRunOn { unconfirmed, cause } => {
                let due = last_log
                    .is_none_or(|at| now.saturating_duration_since(at) >= UNCONFIRMED_LOG_INTERVAL);
                if due {
                    last_log = Some(now);
                    tracing::warn!(
                        unconfirmed_s = unconfirmed.as_secs_f64(),
                        regain_bound_s = context.facts.rule.regain_bound.as_secs_f64(),
                        cause = %cause,
                        "the worker liveness lock is not held; no task is at risk, so the worker \
                         runs on and takes the lock again",
                    );
                }
            }
            WatchDecision::WithinBound => last_log = None,
        }
    }
}

fn describe(hold: &Hold) -> String {
    match hold {
        Hold::Confirmed => "the last statement confirmed it".to_owned(),
        Hold::Lost { cause } => cause.clone(),
    }
}

/// The lock was not confirmed for `unconfirmed`, past the regain bound,
/// while a task is held ([`WatchDecision::LockLost`], `cause`): a peer may
/// judge this worker gone and recover the task. Close the dispatch registry,
/// kill every child that holds a dispatch, and end the process at once
/// through `exit`, with no drain of its tasks. A held end has no child: the
/// exit ends its write. A panic while killing also ends the process. The
/// liveness watchdog and the runner heartbeat watchdog both end the process
/// here; the log line names both clocks.
pub(crate) fn end_lock_lost(
    facts: &LivenessExitFacts,
    exit: &ProcessExit,
    unconfirmed: Duration,
    cause: &str,
) -> ! {
    log_lock_lost(facts, unconfirmed, cause);
    kill_then_end(facts, exit, LIVENESS_LOCK_LOST_EXIT_CODE)
}

/// The log line of the exit 79: the time without a confirmed lock
/// (`unconfirmed_s`), and the time without a covered runner-beat pass
/// (`uncovered_s`), or `runner_beats = "not started"` before the runner
/// beats started.
fn log_lock_lost(facts: &LivenessExitFacts, unconfirmed: Duration, cause: &str) {
    let regain_bound_s = facts.rule.regain_bound.as_secs_f64();
    let unconfirmed_s = unconfirmed.as_secs_f64();
    match facts.beats_uncovered(Instant::now()) {
        BeatsUncovered::Uncovered(uncovered) => tracing::error!(
            exit_code = LIVENESS_LOCK_LOST_EXIT_CODE,
            unconfirmed_s,
            uncovered_s = uncovered.as_secs_f64(),
            regain_bound_s,
            cause = %cause,
            "worker failed closed: its liveness lock is not held past its regain bound; every \
             child that holds a task is killed and the process ends, so no peer recovers a task \
             that still runs",
        ),
        BeatsUncovered::NotStarted => tracing::error!(
            exit_code = LIVENESS_LOCK_LOST_EXIT_CODE,
            unconfirmed_s,
            runner_beats = "not started",
            regain_bound_s,
            cause = %cause,
            "worker failed closed: its liveness lock is not held past its regain bound; every \
             child that holds a task is killed and the process ends, so no peer recovers a task \
             that still runs",
        ),
    }
}

/// The database moved past the worker's release line while it ran
/// (`stored`, [`WatchDecision::Superseded`]): the worker missed the advance
/// request, which breaks the rule that no advance migration runs while a
/// worker of the older line holds its lock. Its writes would meet a schema
/// in change. Close the dispatch registry, kill every child that holds a
/// dispatch, and end the process at once with
/// [`RELEASE_LINE_SUPERSEDED_EXIT_CODE`], with no drain. A panic while
/// killing also ends the process. Both watchdogs end the process here.
pub(crate) fn end_superseded(
    facts: &LivenessExitFacts,
    exit: &ProcessExit,
    stored: LineStage,
) -> ! {
    tracing::error!(
        exit_code = RELEASE_LINE_SUPERSEDED_EXIT_CODE,
        stored = %stored,
        "worker failed closed: the database moved past its release line while it ran ({stored}); \
         an invariant of the release line advance is broken; every child that holds a task is \
         killed and the process ends with no drain",
    );
    kill_then_end(facts, exit, RELEASE_LINE_SUPERSEDED_EXIT_CODE)
}

/// Close the dispatch registry of `facts`, kill every child that holds a
/// dispatch, and end the process through `exit` with `code`. A panic while
/// killing also ends the process.
fn kill_then_end(facts: &LivenessExitFacts, exit: &ProcessExit, code: i32) -> ! {
    match std::panic::catch_unwind(AssertUnwindSafe(|| {
        kill_held_children(&facts.held.dispatches);
    })) {
        Ok(()) => {}
        Err(_panic) => {
            tracing::error!("killing the children panicked; ending the process");
        }
    }
    exit.end(code)
}

#[cfg(test)]
mod tests;
