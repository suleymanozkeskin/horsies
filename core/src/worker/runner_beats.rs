//! Runner heartbeats of the worker parent.
//!
//! - The writer beats every task the worker holds, once per
//!   `runner_heartbeat_interval_ms`, in one fenced statement, on its own
//!   connection outside the shared pool, so a busy pool cannot starve it.
//! - The writer and the task that drives the beat connection run on an OS
//!   thread of their own, on a current-thread runtime of their own. No work
//!   on the runtime of the worker (the claim loop, the reaper, the
//!   connection opens and the statements of the shared pool) can delay a
//!   beat. The thread does not get more CPU than the other threads of the
//!   process: a CPU limit that throttles the whole process delays the beats
//!   too. The renewal of the claim leases stays on the runtime of the
//!   worker, which drives the sockets of the children, so the bound of each
//!   frame write runs on the runtime that drives its socket. What the writer
//!   hands to the runtime of the worker is bounded: the misses of the last
//!   pass (one slot, which the cancel router reads), each confirmed pass
//!   (one stored ring, which the renewal reads with the coverage), and its
//!   own end (one value, which the supervised task reads).
//! - A beat lands only on a row that is RUNNING, owned by this worker, at the
//!   claim generation of the dispatch, and without the finalizing marker.
//! - With `fail_stale_running` on, a watchdog on its own OS thread fails
//!   closed when no beat lands for half of `running_stale_threshold_ms`, so
//!   no task runs without a beat when the reaper fails its row. It closes the
//!   registry, kills every child that holds a task, and asks the worker to
//!   stop; the process exits with [`RUNNER_HEARTBEAT_LOST_EXIT_CODE`],
//!   through the worker's [`ProcessExit`], when the worker has not stopped
//!   within [`FAIL_CLOSED_EXIT_GRACE`]. The watchdog does not depend on the
//!   async runtime: a blocked runtime cannot keep it from acting. Before it
//!   closes the registry it reads the decision of the liveness watchdog
//!   ([`LivenessExitFacts::decide`]): a database past the worker's line
//!   (exit 82) and a liveness lock lost past its regain bound with a task
//!   held (exit 79) come first and end the process at once, so one fault
//!   gives one exit code.
//! - With it off, no reaper fails a RUNNING row: late beats are logged and
//!   the worker runs on. A writer that dies is logged once, and the worker
//!   runs on without runner beats.
//! - The registry of held dispatches also routes a stop to the slot that
//!   holds the run ([`LiveDispatches::request_stop`]): an operator cancel,
//!   or the loss of the claim ([`StopCause`]). A dispatch with a stop gets
//!   no beat: its row is in history or at another claim. A held dispatch
//!   whose beat did not land is a beat miss
//!   ([`LiveDispatches::next_beat_misses`]): the cancel router reads its
//!   claim state.
//! - The beat statement also answers, on the beat connection, for each sent
//!   run that the fence gives no beat while its claim holds: a row that is
//!   CLAIMED (not started), or RUNNING with the finalizing marker, at this
//!   worker and claim generation (`HELD_WITHOUT_BEAT`).
//! - A beat pass covers the held runs for the fail-closed watchdog when each
//!   run that it sent got its beat or was answered as held without a beat.
//!   Only a run with neither answer is a miss, and the pass is covered once
//!   the claim state of each miss was read ([`PassCoverage::confirm`]). So
//!   a healthy worker whose runs are held needs no read on the main pool to
//!   stay covered: a starved main pool cannot fail it closed.
//! - With `fail_stale_running` on, each child that holds a run has a claim
//!   lease ([`ClaimLease`]): the run frame carries the first one
//!   ([`HeldDispatch::claim_lease`]), and after each covered pass the
//!   renewal sends each child that holds a run a `claim_lease` frame. The
//!   lease is the fail-closed window less the time since the coverage
//!   start of the newest covered pass, so it ends when the watchdog would
//!   fail closed. A child whose lease ends while it holds a run ends
//!   itself: no body runs past the moment at which the reaper may recover
//!   its row, also when this process is stopped (SIGSTOP) and no watchdog
//!   thread runs.
//! - On Linux the watchdog with stale running recovery on also sees a host
//!   suspend: the boot clock moved more than the monotonic clock between
//!   two watches (the `suspend` module): a suspend that the worker's kernel
//!   went through. The beat writer then runs one pass at once. A pass that
//!   started after the suspend must get an answer from the beat statement
//!   by the end of the boot-clock window (at least the answer bound), and
//!   its confirmation must follow within the read bound, or the worker
//!   fails closed ([`FailClosedCause`]). The windows stay on the monotonic
//!   clock. Other platforms see no suspend ([`MonotonicOnlyCause`]).

use std::any::Any;
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use tokio::runtime::Runtime;
use tokio::sync::{oneshot, Notify};
use tokio::task::JoinHandle;
use tokio_util::sync::{CancellationToken, DropGuard};
use tracing::instrument::WithSubscriber;
use uuid::Uuid;

use crate::broker::core_rows::{column, RowDecodeError};
use crate::broker::pools::PoolSettingsError;
use crate::broker::run_claim_states::{LostEvidence, RunClaim};
use crate::core::config::recovery::{RecoveryConfig, FAIL_CLOSED_WINDOW_DIVISOR};
use crate::core::PostgresConfig;
use crate::db::{
    parse_connection_url, CheckoutClass, ConnectPlan, ConnectPurpose, ConnectionAge,
    ConnectionEnvironment, CorePool, IdlePing, ParameterType, PoolPlan, PoolRole, PoolSizing,
    Reserve, Row, SocketSettings, StatementFailure, StatementProtocol, TypedStatement,
    WorkDeadline,
};
use crate::process_exit::ProcessExit;
use crate::worker::executor::protocol::{ClaimLease, ClaimLeaseMs, ProcessId, MAX_CLAIM_LEASE_MS};
use crate::worker::executor::slots::dispatch::AttemptLog;
use crate::worker::executor::supervisor::{
    ChildId, ClaimLeaseLine, KillOutcome, LeaseRenewal, SpawnerHandle, WorkerKillMark,
    FRAME_WRITE_BOUND,
};
use crate::worker::liveness::{end_lock_lost, end_superseded, LivenessExitFacts, WatchDecision};
use crate::worker::thread_dispatch::with_starter_dispatch;

/// Exit code of the worker process when it failed closed because its runner
/// heartbeats stopped. No other horsies process uses it. The core parent
/// owns exit codes 76 and 77, and 79 for a lost liveness lock
/// ([`crate::worker::liveness::LIVENESS_LOCK_LOST_EXIT_CODE`]).
pub const RUNNER_HEARTBEAT_LOST_EXIT_CODE: i32 = 77;

/// How often the watchdog reads the time since the last beat.
pub(crate) const WATCH_INTERVAL: Duration = Duration::from_millis(250);

/// After it failed closed and asked the worker to stop, the watchdog waits
/// this long for the stop, then ends the process (Python
/// `FAIL_CLOSED_EXIT_GRACE_S`).
pub const FAIL_CLOSED_EXIT_GRACE: Duration = Duration::from_secs(120);

/// The longest wait for the spawner's answers to the kills of a fail-closed
/// stop. The kills are queued at once; the answers only feed the log.
const FAIL_CLOSED_KILL_ANSWER_WAIT: Duration = Duration::from_secs(5);

/// How often the watchdog looks for those answers.
const KILL_ANSWER_POLL: Duration = Duration::from_millis(10);

/// The fail-closed window ends at least this long before the reaper may count
/// the last beat as stale: two watch intervals. It is below the smallest beat
/// interval (1 s), so a beat that lands on time never shortens the window.
pub(crate) const FAIL_CLOSED_KILL_MARGIN: Duration = Duration::from_millis(500);

/// Wait before the first retry after a failed write; it doubles per failure,
/// at most [`BEAT_RETRY_DOUBLINGS_MAX`] times, up to [`BEAT_RETRY_MAX_DELAY`]
/// and never above one beat interval.
const BEAT_RETRY_FIRST_DELAY: Duration = Duration::from_millis(250);
const BEAT_RETRY_DOUBLINGS_MAX: u32 = 5;
pub(crate) const BEAT_RETRY_MAX_DELAY: Duration = Duration::from_secs(5);

/// Failed writes and late beats are logged at most once per this time.
const BEAT_FAILURE_LOG_INTERVAL: Duration = Duration::from_secs(60);

/// With stale running recovery off, a beat is late after this many intervals.
const LATE_BEAT_INTERVALS: u32 = 2;

const WATCH_THREAD_NAME: &str = "horsies-runner-heartbeat-watch";

/// The OS thread of the beat writer, and the blocking threads of its
/// runtime.
const WRITER_THREAD_NAME: &str = "horsies-runner-heartbeat-writer";

/// The most blocking threads of the writer's runtime. A connect of the beat
/// connection resolves its host on one (the driver's host lookup), and one
/// connect runs at a time. The second lets a new connect resolve while the
/// lookup of a connect that its bound cut still runs. A lookup that finds
/// both busy waits, and its connect ends at its bound: a failed beat
/// attempt, not one more thread.
const WRITER_MAX_BLOCKING_THREADS: usize = 2;

/// The start of the watchdog's line for a dead writer with stale running
/// recovery off (Python `describe_fail_closed(BeatThreadDied)`).
const DEAD_WRITER_LINE: &str = "the runner heartbeat writer died";

/// One statement per interval for every held dispatch. Each row is fenced
/// like every other write of a dispatch: this worker, and the claim
/// generation of the dispatch. A row with the finalizing marker gets no beat:
/// its attempt has ended, and the reaper reads the marker for that row.
///
/// Returns one row per sent run whose claim holds, with its answer:
/// - `LANDED`: the row is RUNNING with no finalizing marker, and its beat
///   landed.
/// - `HELD_WITHOUT_BEAT`: the row is CLAIMED (not started), or RUNNING with
///   the finalizing marker, at this worker and claim generation. The fence
///   gives it no beat, and this answer proves on the beat connection that
///   its claim holds.
///
/// A sent run with no row is a beat miss. The insert runs to its end
/// whatever the outer select reads.
const INSERT_RUNNER_HEARTBEATS_SQL: &str = "\
WITH held AS (
    SELECT t.id, d.claimed_at, t.status, t.finalizing_at
    FROM unnest($4::uuid[], $5::timestamptz[]) AS d(task_id, claimed_at)
    JOIN horsies_tasks t ON t.id = d.task_id
    WHERE t.status IN ('CLAIMED', 'RUNNING')
      AND t.claimed_by_worker_id = $1::varchar
      AND t.claimed_at = d.claimed_at
), due AS (
    SELECT held.id, held.claimed_at
    FROM held
    WHERE held.status = 'RUNNING'
      AND held.finalizing_at IS NULL
), landed AS (
    INSERT INTO horsies_heartbeats (task_id, sender_id, role, sent_at, hostname, pid)
    SELECT due.id, $1::varchar, 'runner', NOW(), $2::varchar, $3::integer
    FROM due
    RETURNING task_id
)
SELECT due.id AS task_id, due.claimed_at AS claimed_at, 'LANDED'::text AS answer
FROM due
JOIN landed ON landed.task_id = due.id
UNION ALL
SELECT held.id AS task_id, held.claimed_at AS claimed_at, 'HELD_WITHOUT_BEAT'::text AS answer
FROM held
WHERE held.status = 'CLAIMED'
   OR held.finalizing_at IS NOT NULL";

/// [`INSERT_RUNNER_HEARTBEATS_SQL`] with its parameter types: worker id,
/// hostname, pid, task ids, claim generations.
static INSERT_RUNNER_HEARTBEATS: TypedStatement = TypedStatement::new(
    "insert_runner_heartbeats",
    INSERT_RUNNER_HEARTBEATS_SQL,
    &[
        ParameterType::Text,
        ParameterType::Text,
        ParameterType::Int4,
        ParameterType::UuidArray,
        ParameterType::TimestamptzArray,
    ],
);

/// The bound of one connect of the beat connection, in place of the URL's
/// `connect_timeout` (Python `BEAT_CONNECT_TIMEOUT_S`). Only the writer
/// checks out from the beat pool, one statement at a time, so a checkout
/// waits for no other user; the same time bounds the checkout.
pub const BEAT_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// The child process of the executor that runs a held dispatch: what the
/// fail-closed watchdog needs to mark it and kill its session, the bell of
/// the slot that serves it, which a stop of the dispatch rings, and the
/// line on which the renewal sends its claim lease.
#[derive(Clone)]
pub struct HeldChild {
    pub id: ChildId,
    pub pid: ProcessId,
    pub spawner: SpawnerHandle,
    pub kill_mark: WorkerKillMark,
    pub cancel_bell: CancelBell,
    pub claim_lease_line: ClaimLeaseLine,
}

/// Wakes the slot of a held dispatch when a stop is routed to the dispatch.
/// A ring while the slot does not wait is kept: the next
/// [`CancelBell::rung`] completes at once. A slot that wakes reads which of
/// its dispatches have a stop with [`HeldDispatch::take_stop`].
#[derive(Clone, Default)]
pub struct CancelBell(Arc<Notify>);

impl CancelBell {
    fn ring(&self) {
        self.0.notify_one();
    }

    /// Complete at the next ring, or at once when a ring came since the
    /// last wait completed.
    pub async fn rung(&self) {
        self.0.notified().await;
    }
}

/// Why the run of a held dispatch must stop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StopCause {
    /// An operator cancelled the task with the policy `INCLUDE_RUNNING`: the
    /// cancel statement recorded the attempt and moved the row to history.
    OperatorCancel,
    /// The claim of the run is lost, for good: recovery or another claim
    /// took the task. The run writes nothing; its fenced writes are refused.
    ClaimLost(LostEvidence),
}

/// Whether a stop was routed to a held dispatch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StopMark {
    NotRequested,
    /// The router routed a stop; the slot has not taken it.
    Requested(StopCause),
    /// The slot took the stop.
    Taken(StopCause),
}

/// One dispatch the registry holds.
#[derive(Clone)]
struct LiveDispatch {
    task_id: Uuid,
    /// The claim generation; the beat fences on it.
    claimed_at: DateTime<Utc>,
    /// The log fields of the attempt that the dispatch runs.
    log: AttemptLog,
    child: HeldChild,
    stop: StopMark,
}

/// What [`LiveDispatches::request_stop`] did with a stop of a run. A held
/// run names the log fields of its attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StopRouting {
    /// The dispatch of the run is held: its slot was told.
    Routed { log: AttemptLog },
    /// No dispatch of this task at this claim generation is held: it ended,
    /// it runs on another worker, or the registry was closed.
    NotHeld,
    /// A stop of the run was routed already, for `first`; this stop changed
    /// nothing.
    AlreadyRequested { log: AttemptLog, first: StopCause },
}

/// Whether a held dispatch has a stop that its slot has not taken.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StopTake {
    /// A stop was routed to the dispatch for `cause`; this read took it.
    /// Later reads give `NoRequest`.
    Requested(StopCause),
    NoRequest,
}

/// Whether the registry takes new dispatches (Python executor design,
/// section 8.8).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RegistryState {
    Open,
    /// The worker failed closed: no beat would cover a new dispatch.
    Closed,
}

/// Whether the children of the held dispatches get a claim lease that ends.
#[derive(Clone)]
enum LeaseRule {
    /// No fail-closed watchdog with stale running recovery watches this
    /// registry (recovery off, or no runner beats launched on it): nothing
    /// renews a lease, so none is enforced.
    NotEnforced,
    /// The lease ends with the fail-closed window `window`, counted from the
    /// coverage start of the newest covered pass of `coverage`.
    Until {
        window: Duration,
        coverage: SharedCoverage,
    },
}

impl LeaseRule {
    /// The claim lease of this rule at `now`. Pure but for the read of the
    /// coverage.
    fn lease_at(&self, now: Instant) -> ClaimLease {
        match self {
            Self::NotEnforced => ClaimLease::NotEnforced,
            Self::Until { window, coverage } => {
                claim_lease_until(*window, coverage.read().covered_at, now)
            }
        }
    }
}

/// The lease that ends with the fail-closed window `window` counted from
/// `covered_at`, seen at `now`: the window less the time since `covered_at`,
/// in whole milliseconds rounded down, and 0 once the window passed. A
/// window above [`MAX_CLAIM_LEASE_MS`] (no validated threshold gives one)
/// gives that bound: a shorter lease ends the child earlier, never later.
/// Pure.
fn claim_lease_until(window: Duration, covered_at: Instant, now: Instant) -> ClaimLease {
    let left = window.saturating_sub(now.saturating_duration_since(covered_at));
    let milliseconds = u64::try_from(left.as_millis())
        .unwrap_or(u64::MAX)
        .min(MAX_CLAIM_LEASE_MS);
    ClaimLease::Until {
        remaining_ms: ClaimLeaseMs::new(milliseconds)
            .expect("the lease is cut to the bound of its type"),
    }
}

struct Registry {
    state: RegistryState,
    /// The claim lease of the children of the held dispatches.
    lease_rule: LeaseRule,
    /// By ticket. A ticket is never reused, so the guard of an ended
    /// dispatch cannot remove a later dispatch of the same task.
    held: BTreeMap<u64, LiveDispatch>,
    next_ticket: u64,
    /// The misses of the last beat pass that had any, until the cancel
    /// router takes them. At most the held dispatches.
    beat_misses: NotedMisses,
}

/// The misses of a beat pass that wait for the cancel router.
enum NotedMisses {
    /// No pass with misses waits.
    NoneNoted,
    Noted(BeatMisses),
}

/// The held runs with no stop whose beat did not land in one beat pass, and
/// the coverage of that pass, which the read of their claim states confirms.
pub struct BeatMisses {
    pub runs: Vec<RunClaim>,
    pub pass: PassCoverage,
}

/// The coverage of a beat pass whose misses wait for the read of their claim
/// states: confirmed, the pass counts as covered from `counts_from`.
/// Dropped unconfirmed, it counts for nothing.
pub struct PassCoverage {
    coverage: SharedCoverage,
    times: PassTimes,
}

impl PassCoverage {
    /// The pass covers the held runs from its window start: every run that it
    /// sent got its beat, or the claim state of each miss was read. A
    /// coverage that a later pass moved further stays.
    pub fn confirm(self) {
        self.coverage.record_confirmed(self.times);
    }

    /// The read of the claim states of the misses of the pass failed: the
    /// pass stays unconfirmed, and its start is recorded as the newest pass
    /// whose misses were not read. The resume check after a host suspend
    /// reads it to ring the writer again.
    pub fn read_failed(self) {
        self.coverage.record_read_failed(self.times.started_at);
    }
}

/// When a beat pass started, and when the beat statement answered it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(not(any(test, target_os = "linux")), allow(dead_code))]
struct PassAnswer {
    started_at: Instant,
    answered_at: Instant,
}

/// When a beat pass started, and from when it covers the held runs once
/// confirmed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct PassTimes {
    /// The start of the pass: it sent its beats after this time.
    started_at: Instant,
    /// The window start of the pass ([`window_start`]), or its start for a
    /// pass that held no dispatch.
    counts_from: Instant,
}

impl PassTimes {
    /// A pass that covers from its start: a pass that held no dispatch.
    fn from_start(started_at: Instant) -> Self {
        Self {
            started_at,
            counts_from: started_at,
        }
    }
}

/// The runner heartbeats failed closed: no beat covers a new dispatch. The
/// caller does not start the task; a child that would run it is killed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("the runner heartbeats failed closed; no beat would cover a new task")]
pub struct RegistryClosed;

/// The dispatches this worker holds: task id, claim generation and the
/// child that runs each, with the stop of each.
///
/// A dispatch is held from its send until its end is read, a kill is sent
/// to its child, or its child's exit is seen; the [`HeldDispatch`] guard
/// removes it when dropped. One lock guards every read and write; no caller
/// holds it across I/O.
#[derive(Clone)]
pub struct LiveDispatches {
    registry: Arc<Mutex<Registry>>,
    /// Rung when a beat pass noted misses.
    beat_misses_noted: Arc<Notify>,
}

impl Default for LiveDispatches {
    fn default() -> Self {
        Self {
            registry: Arc::new(Mutex::new(Registry {
                state: RegistryState::Open,
                lease_rule: LeaseRule::NotEnforced,
                held: BTreeMap::new(),
                next_ticket: 1,
                beat_misses: NotedMisses::NoneNoted,
            })),
            beat_misses_noted: Arc::new(Notify::new()),
        }
    }
}

/// One held dispatch. Dropping it ends the runner beats of the task.
pub struct HeldDispatch {
    live: LiveDispatches,
    ticket: u64,
}

impl LiveDispatches {
    fn lock(&self) -> MutexGuard<'_, Registry> {
        // A poisoned lock means a panic while the registry was held; its
        // map and state are still valid values, so they are used as they are.
        self.registry.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Start beating `task_id` at the claim generation `claimed_at`, the
    /// attempt that `log` names, run by `child`.
    ///
    /// `Err(RegistryClosed)` after the watchdog failed closed: the caller
    /// must not start the task, because no beat would cover it.
    pub fn hold(
        &self,
        task_id: Uuid,
        claimed_at: DateTime<Utc>,
        log: AttemptLog,
        child: HeldChild,
    ) -> Result<HeldDispatch, RegistryClosed> {
        let mut registry = self.lock();
        match registry.state {
            RegistryState::Closed => return Err(RegistryClosed),
            RegistryState::Open => {}
        }
        let ticket = registry.next_ticket;
        registry.next_ticket += 1;
        registry.held.insert(
            ticket,
            LiveDispatch {
                task_id,
                claimed_at,
                log,
                child,
                stop: StopMark::NotRequested,
            },
        );
        Ok(HeldDispatch {
            live: self.clone(),
            ticket,
        })
    }

    /// The held task ids and their claim generations, in matching order:
    /// the dispatches that the beats cover. A dispatch with a stop is left
    /// out: its row is in history or at another claim. Empty after
    /// [`LiveDispatches::close`].
    fn snapshot(&self) -> (Vec<Uuid>, Vec<DateTime<Utc>>) {
        self.lock()
            .held
            .values()
            .filter(|dispatch| dispatch.stop == StopMark::NotRequested)
            .map(|dispatch| (dispatch.task_id, dispatch.claimed_at))
            .unzip()
    }

    /// Route a stop for `cause` of the run of `task_id` at the claim
    /// generation `claimed_at` to the slot that holds its dispatch: mark the
    /// dispatch and ring the bell of its slot. A dispatch of the same task
    /// at another claim generation is another run, and is not marked. The
    /// first stop of a run stays.
    pub fn request_stop(
        &self,
        task_id: Uuid,
        claimed_at: DateTime<Utc>,
        cause: StopCause,
    ) -> StopRouting {
        let mut registry = self.lock();
        let Some(dispatch) = registry
            .held
            .values_mut()
            .find(|dispatch| dispatch.task_id == task_id && dispatch.claimed_at == claimed_at)
        else {
            return StopRouting::NotHeld;
        };
        let log = dispatch.log;
        match dispatch.stop {
            StopMark::NotRequested => {
                dispatch.stop = StopMark::Requested(cause);
                dispatch.child.cancel_bell.ring();
                StopRouting::Routed { log }
            }
            StopMark::Requested(first) | StopMark::Taken(first) => {
                StopRouting::AlreadyRequested { log, first }
            }
        }
    }

    /// The runs of the held dispatches with no stop: the runs whose claim
    /// state the cancel router reads after the listener lost notices. At
    /// most the held dispatches.
    pub fn stop_candidates(&self) -> Vec<RunClaim> {
        self.lock()
            .held
            .values()
            .filter(|dispatch| dispatch.stop == StopMark::NotRequested)
            .map(|dispatch| RunClaim {
                task_id: dispatch.task_id,
                claimed_at: dispatch.claimed_at,
            })
            .collect()
    }

    /// Note the beat pass `pass` that sent `sent` and got `answers`: the
    /// runs of `sent` that are still held with no stop, and whose claim the
    /// statement did not prove held (no landed beat, no held-without-beat
    /// answer; every such run when the answers did not read), are its
    /// misses. With no miss the pass is covered now: a run that is CLAIMED
    /// or finalizing needs no read on the main pool. Misses replace those of
    /// an earlier pass that the router did not take, and wake the router,
    /// which confirms the pass once it read their claim states.
    fn note_pass(&self, sent: &[RunClaim], answers: &BeatAnswers, pass: PassCoverage) {
        let mut registry = self.lock();
        let misses: Vec<RunClaim> = sent
            .iter()
            .filter(|run| !answers.proves_held(run))
            .filter(|run| {
                registry.held.values().any(|dispatch| {
                    dispatch.task_id == run.task_id
                        && dispatch.claimed_at == run.claimed_at
                        && dispatch.stop == StopMark::NotRequested
                })
            })
            .copied()
            .collect();
        match misses.is_empty() {
            true => {
                registry.beat_misses = NotedMisses::NoneNoted;
                drop(registry);
                pass.confirm();
            }
            false => {
                registry.beat_misses = NotedMisses::Noted(BeatMisses { runs: misses, pass });
                drop(registry);
                self.beat_misses_noted.notify_one();
            }
        }
    }

    /// Wait for the misses of a beat pass, and take them: the held runs
    /// with no stop whose beat did not land, with the coverage of their
    /// pass. A pass whose misses were replaced by a later pass before this
    /// read gives the later misses; a later pass with no miss clears them,
    /// and the wait goes on.
    pub async fn next_beat_misses(&self) -> BeatMisses {
        loop {
            self.beat_misses_noted.notified().await;
            let noted = std::mem::replace(&mut self.lock().beat_misses, NotedMisses::NoneNoted);
            match noted {
                NotedMisses::Noted(misses) => return misses,
                NotedMisses::NoneNoted => {}
            }
        }
    }

    /// The distinct ids of the tasks that a held dispatch runs now, a
    /// dispatch with a stop included (its run, or its stop, has not ended),
    /// in ticket order of their first dispatch: the tasks whose rows the
    /// claim pass of this worker does not take. At most one per seat of the
    /// worker. Empty after [`LiveDispatches::close`].
    pub(crate) fn live_task_ids(&self) -> Vec<Uuid> {
        let registry = self.lock();
        let mut seen: HashSet<Uuid> = HashSet::with_capacity(registry.held.len());
        registry
            .held
            .values()
            .filter(|dispatch| seen.insert(dispatch.task_id))
            .map(|dispatch| dispatch.task_id)
            .collect()
    }

    /// Whether a task is held now: a task whose row a peer must not recover
    /// while it runs.
    pub(crate) fn holds_any(&self) -> bool {
        !self.lock().held.is_empty()
    }

    /// The ids of the held tasks, in ticket order, for tests that check
    /// what the beats cover.
    #[cfg(test)]
    pub(crate) fn held_task_ids(&self) -> Vec<Uuid> {
        self.snapshot().0
    }

    /// The pid of the child of each held dispatch, in ticket order, for
    /// tests that check which child the beats cover.
    #[cfg(test)]
    pub(crate) fn held_child_pids(&self) -> Vec<ProcessId> {
        self.lock()
            .held
            .values()
            .map(|dispatch| dispatch.child.pid)
            .collect()
    }

    /// From now on, the children of the held dispatches get the lease of
    /// the fail-closed window `window` counted from `coverage`: the run
    /// frames that the slots send carry it, and the renewal renews it.
    fn enforce_claim_leases(&self, window: Duration, coverage: SharedCoverage) {
        self.lock().lease_rule = LeaseRule::Until { window, coverage };
    }

    /// [`LiveDispatches::enforce_claim_leases`] with a coverage that starts
    /// now, for slot tests that read the lease of the run frames.
    #[cfg(test)]
    pub(crate) fn enforce_claim_leases_from_now(&self, window: Duration) {
        self.enforce_claim_leases(window, SharedCoverage::new(Instant::now()));
    }

    /// The children that hold a dispatch now, each once, in ticket order of
    /// their first dispatch: the children whose lease the renewal renews.
    /// A dispatch with a stop counts: its run is not over in the child.
    fn lease_holders(&self) -> Vec<HeldChild> {
        let registry = self.lock();
        let mut holders: BTreeMap<ChildId, HeldChild> = BTreeMap::new();
        for dispatch in registry.held.values() {
            holders
                .entry(dispatch.child.id)
                .or_insert_with(|| dispatch.child.clone());
        }
        holders.into_values().collect()
    }

    /// The claim lease of the run frames that the slots send now.
    fn claim_lease_now(&self) -> ClaimLease {
        let rule = self.lock().lease_rule.clone();
        rule.lease_at(Instant::now())
    }

    /// Refuse every later hold, and return and remove what is held, in
    /// ticket order. A second call returns nothing.
    fn close(&self) -> Vec<LiveDispatch> {
        let mut registry = self.lock();
        registry.state = RegistryState::Closed;
        std::mem::take(&mut registry.held).into_values().collect()
    }
}

impl HeldDispatch {
    /// The claim lease that the run frame of this dispatch carries,
    /// computed now: the slot calls it right before it sends the frame, so
    /// the child holds a lease from the first moment it holds the run.
    pub fn claim_lease(&self) -> ClaimLease {
        self.live.claim_lease_now()
    }

    /// Take the stop that the router routed to this dispatch, once:
    /// `Requested` with its cause for the first read after the route,
    /// `NoRequest` for every other read, and after the registry was closed.
    pub fn take_stop(&self) -> StopTake {
        let mut registry = self.live.lock();
        let Some(dispatch) = registry.held.get_mut(&self.ticket) else {
            return StopTake::NoRequest;
        };
        match dispatch.stop {
            StopMark::Requested(cause) => {
                dispatch.stop = StopMark::Taken(cause);
                StopTake::Requested(cause)
            }
            StopMark::NotRequested | StopMark::Taken(_) => StopTake::NoRequest,
        }
    }
}

impl Drop for HeldDispatch {
    fn drop(&mut self) {
        let _released = self.live.lock().held.remove(&self.ticket);
    }
}

/// How the watchdog asks the worker to stop after it failed closed, and
/// how the worker reads why.
#[derive(Clone)]
pub struct FailClosedStop {
    /// Cancelled to ask the worker to stop.
    worker_stop: CancellationToken,
    cause: Arc<OnceLock<String>>,
}

/// Whether the runner heartbeats failed closed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FailClosedState {
    Watching,
    /// The watchdog failed closed for this cause and asked for the stop.
    FailedClosed {
        cause: String,
    },
}

impl FailClosedStop {
    /// A stop that cancels `worker_stop`, the worker's own stop token.
    pub fn new(worker_stop: CancellationToken) -> Self {
        Self {
            worker_stop,
            cause: Arc::new(OnceLock::new()),
        }
    }

    fn request(&self, cause: String) {
        // Only the watchdog sets the cause, once; a second set is ignored.
        let _first = self.cause.set(cause);
        self.worker_stop.cancel();
    }

    /// Whether the watchdog failed closed, and why. The worker reads it
    /// after its stop, to end with an error.
    pub fn state(&self) -> FailClosedState {
        match self.cause.get() {
            Some(cause) => FailClosedState::FailedClosed {
                cause: cause.clone(),
            },
            None => FailClosedState::Watching,
        }
    }
}

/// Whether a reaper of this config fails RUNNING rows whose beats stopped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StaleRunningRecovery {
    /// The reaper fails a RUNNING row with no runner beat for `threshold`;
    /// the worker fails closed when no beat lands for half of it.
    On { threshold: Duration },
    /// No reaper fails a RUNNING row: a beat that cannot land puts no running
    /// task at risk, so the worker logs it and runs on.
    Off,
}

impl StaleRunningRecovery {
    /// Read the rule from the worker's recovery config.
    pub fn from_config(recovery: &RecoveryConfig) -> Self {
        match recovery.fail_stale_running {
            true => Self::On {
                threshold: Duration::from_millis(recovery.running_stale_threshold_ms),
            },
            false => Self::Off,
        }
    }
}

/// A coverage that a test reads, and the passes it confirms.
#[cfg(test)]
pub(crate) struct TestCoverage(SharedCoverage);

#[cfg(test)]
impl TestCoverage {
    /// A coverage that counts from `at`.
    pub(crate) fn starting_at(at: Instant) -> Self {
        Self(SharedCoverage::new(at))
    }

    /// A pass of this coverage that counts from `counts_from` once
    /// confirmed.
    pub(crate) fn pass_from(&self, counts_from: Instant) -> PassCoverage {
        PassCoverage {
            coverage: self.0.clone(),
            times: PassTimes::from_start(counts_from),
        }
    }

    /// From when the watchdog counts now.
    pub(crate) fn covered_at(&self) -> Instant {
        self.0.read().covered_at
    }

    /// The start of the newest pass whose misses were not all read.
    pub(crate) fn newest_unread_pass_start(&self) -> Instant {
        self.0.read().newest_unread_pass_start
    }
}

/// Half of the stale threshold: the time with no landed beat after which the
/// worker fails closed.
pub(crate) fn fail_closed_window(threshold: Duration) -> Duration {
    threshold / FAIL_CLOSED_WINDOW_DIVISOR as u32
}

/// Where the fail-closed window of a landed beat starts: at the landing,
/// except for a beat whose write took longer than the window less the kill
/// margin. Its window starts earlier, so it ends [`FAIL_CLOSED_KILL_MARGIN`]
/// before the threshold counted from `started_at`. The reaper counts the beat
/// from its `sent_at`, which is not earlier than the start of the write.
fn window_start(threshold: Duration, started_at: Instant, landed_at: Instant) -> Instant {
    let latest = started_at
        + threshold.saturating_sub(FAIL_CLOSED_KILL_MARGIN + fail_closed_window(threshold));
    landed_at.min(latest)
}

/// The retry wait after `consecutive_failures` failed writes.
fn retry_delay(consecutive_failures: u32, interval: Duration) -> Duration {
    let doublings = consecutive_failures
        .saturating_sub(1)
        .min(BEAT_RETRY_DOUBLINGS_MAX);
    (BEAT_RETRY_FIRST_DELAY * 2u32.pow(doublings))
        .min(BEAT_RETRY_MAX_DELAY)
        .min(interval)
}

/// The last write that failed, or none since the last landed beat.
#[derive(Debug, Clone, PartialEq, Eq)]
enum LastFailure {
    NoFailure,
    WriteFailed(String),
}

/// What the writer last achieved, shared with the watchdog thread.
#[derive(Debug, Clone)]
struct Coverage {
    /// From when the watchdog counts: the window start of the last landed
    /// beat, or the time of a pass that held no dispatch.
    covered_at: Instant,
    /// The start of the newest confirmed pass, or the start of the
    /// coverage. The resume check after a host suspend reads it: only a
    /// pass that started after the suspend was seen proves the claims after
    /// it. Only the suspend watch of Linux reads it.
    #[cfg_attr(not(any(test, target_os = "linux")), allow(dead_code))]
    newest_pass_start: Instant,
    /// The newest pass that got an answer from the beat statement (a pass
    /// that held no dispatch counts as answered at its start). The resume
    /// check after a host suspend reads it.
    #[cfg_attr(not(any(test, target_os = "linux")), allow(dead_code))]
    newest_answer: PassAnswer,
    /// The start of the newest pass whose misses the claim-state read did
    /// not all read, or the start of the coverage. The resume check after a
    /// host suspend reads it: a failed read in its confirmation stage rings
    /// the writer again.
    #[cfg_attr(not(any(test, target_os = "linux")), allow(dead_code))]
    newest_unread_pass_start: Instant,
    consecutive_failures: u32,
    last_failure: LastFailure,
}

/// A read of the coverage of the runner beats for the exit of the liveness
/// lock, which logs it: the time since the last covered pass.
#[derive(Clone)]
pub(crate) struct BeatCoverageView(SharedCoverage);

impl BeatCoverageView {
    /// The time from the coverage start of the newest covered pass to `now`.
    pub(crate) fn uncovered(&self, now: Instant) -> Duration {
        now.saturating_duration_since(self.0.read().covered_at)
    }

    /// A coverage whose newest covered pass started at `covered_at`, for a
    /// test.
    #[cfg(test)]
    pub(crate) fn covered_at_for_test(covered_at: Instant) -> Self {
        Self(SharedCoverage::new(covered_at))
    }
}

/// The coverage that the writer and the cancel router record and the
/// watchdog reads, the bell that each confirmed pass rings for the renewal
/// of the claim leases, and the bell that the watchdog rings for a beat
/// pass at once after a host suspend.
#[derive(Clone)]
struct SharedCoverage {
    coverage: Arc<Mutex<Coverage>>,
    confirmed: Arc<Notify>,
    pass_now: Arc<Notify>,
}

impl SharedCoverage {
    fn new(now: Instant) -> Self {
        Self {
            coverage: Arc::new(Mutex::new(Coverage {
                covered_at: now,
                newest_pass_start: now,
                newest_answer: PassAnswer {
                    started_at: now,
                    answered_at: now,
                },
                newest_unread_pass_start: now,
                consecutive_failures: 0,
                last_failure: LastFailure::NoFailure,
            })),
            confirmed: Arc::new(Notify::new()),
            pass_now: Arc::new(Notify::new()),
        }
    }

    /// Ask the writer for one beat pass at once. A ring while the writer
    /// is in a pass starts the next pass at its end.
    #[cfg(any(test, target_os = "linux"))]
    fn ring_pass_now(&self) {
        self.pass_now.notify_one();
    }

    /// Complete at the next ring of [`SharedCoverage::ring_pass_now`], or
    /// at once when a ring came since the last wait completed.
    async fn pass_now_rung(&self) {
        self.pass_now.notified().await;
    }

    fn lock(&self) -> MutexGuard<'_, Coverage> {
        self.coverage.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Complete at the next confirmed pass, or at once when a pass was
    /// confirmed since the last wait completed.
    async fn next_confirmation(&self) {
        self.confirmed.notified().await;
    }

    fn read(&self) -> Coverage {
        self.coverage
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Record a pass whose write ran (or that held no dispatch); returns
    /// the failed writes it ended. It moves no coverage: a pass covers once
    /// it is confirmed ([`SharedCoverage::record_confirmed`]).
    fn record_pass_ran(&self) -> u32 {
        let mut coverage = self.lock();
        let ended = coverage.consecutive_failures;
        coverage.consecutive_failures = 0;
        coverage.last_failure = LastFailure::NoFailure;
        ended
    }

    /// Record a confirmed pass of `times`, and ring the renewal. A coverage
    /// or a pass start that is later already stays: a pass confirmed after
    /// a later pass moves nothing back.
    fn record_confirmed(&self, times: PassTimes) {
        {
            let mut coverage = self.lock();
            coverage.covered_at = coverage.covered_at.max(times.counts_from);
            coverage.newest_pass_start = coverage.newest_pass_start.max(times.started_at);
        }
        self.confirmed.notify_one();
    }

    /// Record the answer of a pass. A pass that started later already
    /// stays.
    fn record_answered(&self, answer: PassAnswer) {
        let mut coverage = self.lock();
        if answer.started_at >= coverage.newest_answer.started_at {
            coverage.newest_answer = answer;
        }
    }

    /// Record a pass that started at `started_at` whose misses were not
    /// all read. A pass that started later already stays.
    fn record_read_failed(&self, started_at: Instant) {
        let mut coverage = self.lock();
        coverage.newest_unread_pass_start = coverage.newest_unread_pass_start.max(started_at);
    }

    /// Record a failed write; returns the failures in a row.
    fn record_failure(&self, detail: String) -> u32 {
        let mut coverage = self.lock();
        coverage.consecutive_failures = coverage.consecutive_failures.saturating_add(1);
        coverage.last_failure = LastFailure::WriteFailed(detail);
        coverage.consecutive_failures
    }
}

/// Who writes the beats: the worker's identity on each heartbeat row.
#[derive(Debug, Clone)]
pub struct BeatSender {
    pub worker_id: String,
    pub hostname: String,
    pub pid: i32,
}

/// How the runner-beat statement answered for one run that it sent (the
/// `answer` column).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BeatAnswer {
    /// `LANDED`: the run passed the fence and got its beat.
    Landed,
    /// `HELD_WITHOUT_BEAT`: the claim of the run holds at this worker and
    /// claim generation, and the fence gives it no beat: its row is CLAIMED
    /// (not started) or finalizing.
    HeldWithoutBeat,
}

impl BeatAnswer {
    /// The answer of the column text `text`, or `None` for a text outside
    /// the statement's contract. Pure.
    fn parse(text: &str) -> Option<Self> {
        match text {
            "LANDED" => Some(Self::Landed),
            "HELD_WITHOUT_BEAT" => Some(Self::HeldWithoutBeat),
            _ => None,
        }
    }
}

/// What one runner-beat statement that ran answered for the runs it sent.
#[derive(Debug)]
enum BeatAnswers {
    /// Every returned row decoded. A sent run in neither list is a beat
    /// miss.
    Read {
        /// These runs passed the fence and got their beat.
        landed: Vec<RunClaim>,
        /// The claims of these runs hold at this worker and claim
        /// generation, and the fence gives them no beat: CLAIMED (not
        /// started) or finalizing.
        held_without_beat: Vec<RunClaim>,
    },
    /// A returned row did not decode: which runs the statement answered for
    /// is not known, so every run sent counts as a miss.
    NotRead,
}

impl BeatAnswers {
    /// Whether the statement proved, on the beat connection, that the claim
    /// of `run` holds: its beat landed, or it is held without a beat. No
    /// run is proved when the rows did not read. Pure.
    fn proves_held(&self, run: &RunClaim) -> bool {
        match self {
            Self::Read {
                landed,
                held_without_beat,
            } => landed.contains(run) || held_without_beat.contains(run),
            Self::NotRead => false,
        }
    }
}

/// Write one runner-beat statement for the given dispatches, in autocommit
/// on `pool`, within `deadline` (checkout and statement). It does not retry.
///
/// Errors: the failed checkout or statement; nothing was written, or the
/// outcome is unknown.
async fn write_beats(
    pool: &CorePool,
    sender: &BeatSender,
    task_ids: &[Uuid],
    claim_generations: &[DateTime<Utc>],
    deadline: WorkDeadline,
) -> Result<BeatAnswers, StatementFailure> {
    let bound = INSERT_RUNNER_HEARTBEATS
        .bind()
        .value(&sender.worker_id)
        .value(&sender.hostname)
        .value(&sender.pid)
        .value(&task_ids)
        .value(&claim_generations)
        .finish();
    let rows = pool
        .query(CheckoutClass::Reserved, &bound, deadline)
        .await?;
    let answered: Option<Vec<(RunClaim, BeatAnswer)>> = rows.iter().map(answered_run).collect();
    Ok(match answered {
        Some(answered) => {
            let (landed, held_without_beat): (Vec<_>, Vec<_>) = answered
                .into_iter()
                .partition(|(_, answer)| *answer == BeatAnswer::Landed);
            BeatAnswers::Read {
                landed: landed.into_iter().map(|(run, _)| run).collect(),
                held_without_beat: held_without_beat.into_iter().map(|(run, _)| run).collect(),
            }
        }
        None => BeatAnswers::NotRead,
    })
}

/// The run and the answer of one row of the beat statement, or `None` when
/// a column does not decode or the answer is outside the contract (logged).
fn answered_run(row: &Row) -> Option<(RunClaim, BeatAnswer)> {
    let statement = &INSERT_RUNNER_HEARTBEATS;
    let read = column::<Uuid>(row, statement, "task_id").and_then(|task_id| {
        column::<DateTime<Utc>>(row, statement, "claimed_at").and_then(|claimed_at| {
            column::<String>(row, statement, "answer").and_then(|text| {
                BeatAnswer::parse(&text)
                    .map(|answer| {
                        (
                            RunClaim {
                                task_id,
                                claimed_at,
                            },
                            answer,
                        )
                    })
                    .ok_or_else(|| RowDecodeError::Shape {
                        statement: statement.name(),
                        reason: format!("unknown beat answer '{text}'"),
                    })
            })
        })
    });
    match read {
        Ok(answered) => Some(answered),
        Err(error) => {
            tracing::error!(
                %error,
                "a row of the runner heartbeat statement did not decode: {error}",
            );
            None
        }
    }
}

/// The pool of the runner beats: one connection of its own
/// ([`PoolRole::RunnerHeartbeat`]) on the `database_url` of `config`,
/// outside the worker profile pool, so a busy pool cannot starve the beats
/// (Python `PostgresBeatWriter`: one psycopg connection in autocommit, on
/// the worker's DSN with the TCP settings of the config). The connection
/// opens at the first write and again after it was lost; it is never
/// pinged and never replaced for its age. Each connect is bounded by
/// [`BEAT_CONNECT_TIMEOUT`]. Behind PgBouncer transaction pooling it sends
/// unnamed statements only (Python `prepare_threshold=None`). The connection
/// opens and runs on the runtime of the writer
/// ([`CorePool::on_checkout_runtime`]), not on the process runtime, and
/// ends with it.
///
/// Reads the process connection environment (`PGPASSWORD`, `~/.pgpass`, the
/// TLS files the URL names). Connects to nothing.
///
/// Errors: [`PoolSettingsError`] when the environment, the URL or its
/// connection plan is refused; nothing was built.
pub fn runner_beat_pool(config: &PostgresConfig) -> Result<CorePool, PoolSettingsError> {
    let environment = ConnectionEnvironment::capture().map_err(PoolSettingsError::Environment)?;
    let protocol = match config.pgbouncer_transaction_mode {
        true => StatementProtocol::UnnamedOnly,
        false => StatementProtocol::PreparedPerConnection,
    };
    runner_beat_pool_on(
        &config.database_url,
        &config.socket_settings(),
        protocol,
        &environment,
    )
}

/// [`runner_beat_pool`] on `url` with the given socket settings, statement
/// protocol and connection environment.
///
/// Errors: [`PoolSettingsError::Url`] or [`PoolSettingsError::Plan`].
pub(crate) fn runner_beat_pool_on(
    url: &str,
    socket: &SocketSettings,
    protocol: StatementProtocol,
    environment: &ConnectionEnvironment,
) -> Result<CorePool, PoolSettingsError> {
    let role = PoolRole::RunnerHeartbeat;
    let settings = parse_connection_url(url, environment)
        .map_err(|cause| PoolSettingsError::Url { role, cause })?
        .with_connect_timeout(BEAT_CONNECT_TIMEOUT);
    let connect = ConnectPlan::load(&settings, environment, socket, ConnectPurpose::Writes)
        .map_err(|cause| PoolSettingsError::Plan { role, cause })?;
    let plan = PoolPlan {
        role,
        sizing: PoolSizing::new(1, Reserve::NoReserve)
            .expect("one connection with no reserve is a valid size"),
        checkout_wait: BEAT_CONNECT_TIMEOUT,
        idle_ping: IdlePing::Off,
        max_age: ConnectionAge::Unlimited,
        protocol,
    };
    Ok(CorePool::on_checkout_runtime(plan, Arc::new(connect)))
}

/// A beat pool on the test database `url`, with the default socket
/// settings and an isolated environment (test URLs carry their password).
#[cfg(test)]
pub(crate) fn test_beat_pool(url: &str) -> Arc<CorePool> {
    Arc::new(
        runner_beat_pool_on(
            url,
            &crate::db::DEFAULT_SOCKET_SETTINGS,
            StatementProtocol::PreparedPerConnection,
            &ConnectionEnvironment::isolated(),
        )
        .expect("the statement layer accepts a test URL"),
    )
}

/// The longest wait of [`end_child`] for the exit of a test child, and for
/// the stop of its spawner.
#[cfg(test)]
const TEST_CHILD_END_WAIT: Duration = Duration::from_secs(10);

/// A child of `spawner` that sleeps: what a held dispatch of a test runs
/// on. End it with [`end_child`].
#[cfg(test)]
pub(crate) async fn sleeping_child(
    spawner: &crate::worker::executor::supervisor::Spawner,
) -> (crate::worker::executor::supervisor::SpawnedChild, HeldChild) {
    let spawned = spawner
        .handle()
        .spawn(crate::worker::executor::supervisor::ChildCommand {
            program: "/bin/sh".into(),
            args: vec!["-c".into(), "exec sleep 60".into()],
        })
        .await
        .expect("spawn a sleeping child");
    let child = HeldChild {
        id: spawned.id,
        pid: spawned.pid,
        spawner: spawner.handle(),
        kill_mark: WorkerKillMark::default(),
        cancel_bell: CancelBell::default(),
        claim_lease_line: ClaimLeaseLine::detached(),
    };
    (spawned, child)
}

/// Block every worker thread of the current multi-thread runtime at once
/// for `block`, as work that does not yield does on the runtime of the
/// worker. `alongside` runs on a thread of its own from the moment every
/// worker is blocked; its value is returned once the block ended and it
/// returned. Call it from outside the runtime's workers (the body of a
/// multi-thread test): each worker takes one blocking task, and a barrier
/// holds the blocking tasks and `alongside` until every worker holds one.
#[cfg(test)]
pub(crate) async fn block_every_runtime_thread<T: Send + 'static>(
    block: Duration,
    alongside: impl FnOnce() -> T + Send + 'static,
) -> T {
    let threads = tokio::runtime::Handle::current().metrics().num_workers();
    let barrier = Arc::new(std::sync::Barrier::new(threads + 1));
    let blockers: Vec<JoinHandle<()>> = (0..threads)
        .map(|_| {
            let barrier = Arc::clone(&barrier);
            tokio::spawn(async move {
                let _leader = barrier.wait();
                std::thread::sleep(block);
            })
        })
        .collect();
    let beside = std::thread::spawn(move || {
        let _leader = barrier.wait();
        alongside()
    });
    for blocker in blockers {
        blocker.await.expect("a blocking task ends");
    }
    beside.join().expect("the thread beside the block ends")
}

/// Kill the child of [`sleeping_child`] if it still runs, then stop the
/// spawner.
#[cfg(test)]
pub(crate) async fn end_child(
    spawner: crate::worker::executor::supervisor::Spawner,
    mut spawned: crate::worker::executor::supervisor::SpawnedChild,
) {
    let _outcome = spawner.handle().kill_session(spawned.id).await;
    let _exit =
        crate::worker::executor::supervisor::wait_for_exit(&mut spawned.exit, TEST_CHILD_END_WAIT)
            .await;
    let _report = spawner.stop(TEST_CHILD_END_WAIT);
}

/// The watchdog thread of the runner beats. Dropping it does not stop the
/// thread; call [`RunnerBeatWatch::stop`].
pub struct RunnerBeatWatch {
    stop_watch: Sender<()>,
    watch: std::thread::JoinHandle<()>,
}

/// What the watchdog acts on: the registry it closes and the stop it asks
/// for.
struct WatchContext {
    stale_running: StaleRunningRecovery,
    interval: Duration,
    coverage: SharedCoverage,
    dead_writer: DeadWriter,
    live: LiveDispatches,
    fail_closed_stop: FailClosedStop,
    /// What decides the exits 82 and 79 of the liveness lock: read before
    /// this watchdog closes the registry, and acted on first.
    preceding: LivenessExitFacts,
    /// How the watchdog ends the process when the worker did not stop.
    exit: ProcessExit,
}

/// Why the beat writer ended with no stop request, recorded once for the
/// watchdog. Only the writer of stale running recovery off records it: with
/// recovery on, the worker's supervision stops the worker.
#[derive(Clone, Default)]
struct DeadWriter(Arc<OnceLock<String>>);

impl DeadWriter {
    /// Record why the writer ended; a later record is ignored.
    fn record(&self, reason: String) {
        let _first = self.0.set(reason);
    }

    /// Why the writer ended, once it ended with no stop request.
    fn reason(&self) -> Option<String> {
        self.0.get().cloned()
    }
}

/// Aborts the task that awaits the end of the writer
/// ([`writer_thread_end`]), which stops the writer, when the task that
/// holds it ends or is dropped.
struct AbortWriterOnDrop(tokio::task::AbortHandle);

impl Drop for AbortWriterOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Start the beat writer on its own thread and runtime
/// ([`start_writer_thread`]) and its watchdog on its own thread. Returns the
/// watchdog and the task that the worker supervises with its other service
/// loops, on the current runtime: it ends when the writer ends, and panics
/// with the panic of the writer. The writer stops when `cancel` fires, and
/// when the supervised task is aborted; the watchdog when
/// [`RunnerBeatWatch::stop`] runs. A watchdog that fails
/// closed first reads `preceding`, the facts of the liveness lock: the exits
/// 82 and 79 come before its own ([`fail_closed`]). Else it asks for the
/// stop through `fail_closed_stop`, and ends the process through `exit` when
/// the worker did not stop. The coverage of the beats is attached to
/// `preceding` for the log of the exit 79.
///
/// The supervised task, per `stale_running`:
/// - on: the task that awaits the writer ([`writer_thread_end`]), with the
///   renewal of the claim leases beside it ([`renew_claim_leases`], each
///   frame write bounded by [`FRAME_WRITE_BOUND`]). The renewal runs on the
///   current runtime, the runtime of the worker, which drives the sockets of
///   the children: the bound of each write runs on the runtime that drives
///   its socket. A writer that ends with no stop request ends the task, and
///   the worker's supervision stops the worker (fail-fatal).
/// - off: a task that awaits the writer (Python: the watchdog logs a dead
///   beat thread and the worker runs on). A writer that ends with no stop
///   request is logged once by the watchdog, which then ends; the task waits
///   for `cancel`, so the supervision sees no early end. An abort of the task
///   aborts the writer.
///
/// The writer closes `pool` when it ends; the connection of `pool` ends
/// with the runtime of the writer.
///
/// Errors: the OS refused the runtime or the thread of the writer, or the
/// thread of the watchdog; nothing runs then (a writer that started is
/// stopped at once).
pub fn launch_runner_beats(
    pool: Arc<CorePool>,
    sender: BeatSender,
    interval: Duration,
    stale_running: StaleRunningRecovery,
    live: LiveDispatches,
    cancel: CancellationToken,
    fail_closed_stop: FailClosedStop,
    preceding: LivenessExitFacts,
    exit: ProcessExit,
) -> std::io::Result<(RunnerBeatWatch, JoinHandle<()>)> {
    let writer_live = live.clone();
    let writer_cancel = cancel.clone();
    launch_with_writer(
        interval,
        stale_running,
        live,
        cancel,
        fail_closed_stop,
        preceding,
        exit,
        FRAME_WRITE_BOUND,
        move |coverage| {
            run_beats(
                pool,
                sender,
                interval,
                stale_running,
                writer_live,
                coverage,
                writer_cancel,
            )
        },
    )
}

/// [`launch_runner_beats`] with the writer that `writer` builds on the
/// coverage it shares with the watchdog, and with `renewal_write_bound` as
/// the bound of each frame write of the renewal of the claim leases
/// ([`FRAME_WRITE_BOUND`] in the worker).
///
/// Errors: the OS refused the runtime or the thread of the writer, or the
/// thread of the watchdog; nothing runs then (a writer that started is
/// stopped at once).
fn launch_with_writer<W>(
    interval: Duration,
    stale_running: StaleRunningRecovery,
    live: LiveDispatches,
    cancel: CancellationToken,
    fail_closed_stop: FailClosedStop,
    preceding: LivenessExitFacts,
    exit: ProcessExit,
    renewal_write_bound: Duration,
    writer: impl FnOnce(SharedCoverage) -> W,
) -> std::io::Result<(RunnerBeatWatch, JoinHandle<()>)>
where
    W: std::future::Future<Output = ()> + Send + 'static,
{
    let coverage = SharedCoverage::new(Instant::now());
    preceding.attach_beat_coverage(BeatCoverageView(coverage.clone()));
    let renewal = match stale_running {
        StaleRunningRecovery::On { threshold } => {
            let window = fail_closed_window(threshold);
            live.enforce_claim_leases(window, coverage.clone());
            LeaseRenewalTask::Renew(renew_claim_leases(
                live.clone(),
                coverage.clone(),
                window,
                renewal_write_bound,
            ))
        }
        StaleRunningRecovery::Off => LeaseRenewalTask::NoLease,
    };
    let dead_writer = DeadWriter::default();
    let (stop_watch, stop_received) = std::sync::mpsc::channel::<()>();
    let context = WatchContext {
        stale_running,
        interval,
        coverage: coverage.clone(),
        dead_writer: dead_writer.clone(),
        live,
        fail_closed_stop,
        preceding,
        exit,
    };
    // The writer runs on its own thread; the renewal runs on this runtime,
    // which drives the sockets of the children, in the task that awaits the
    // end of the writer. A watchdog that does not start drops
    // `writer_thread`, which stops the writer.
    let writer_thread = start_writer_thread(writer(coverage))?;
    let watch = start_watch(context, stop_received)?;
    let writer = tokio::spawn(
        with_lease_renewal(writer_thread_end(writer_thread), renewal).with_current_subscriber(),
    );
    let supervised = match stale_running {
        StaleRunningRecovery::On { .. } => writer,
        StaleRunningRecovery::Off => tokio::spawn(
            run_on_after_writer_end(writer, dead_writer, cancel).with_current_subscriber(),
        ),
    };
    Ok((RunnerBeatWatch { stop_watch, watch }, supervised))
}

/// Start the watchdog thread on `context`, stopped through `stop`. It logs
/// to the dispatcher of its starter.
///
/// Errors: the OS refused the thread; nothing runs then.
fn start_watch(
    context: WatchContext,
    stop: Receiver<()>,
) -> std::io::Result<std::thread::JoinHandle<()>> {
    let interval = context.interval;
    std::thread::Builder::new()
        .name(WATCH_THREAD_NAME.to_owned())
        .spawn(with_starter_dispatch(move || {
            run_watch(&context, || SuspendWatch::of_platform(interval), &stop);
        }))
}

/// The writer on its own thread, as the task that awaits its end holds it.
struct WriterThread {
    /// The end of the writer, sent once by its thread.
    end: oneshot::Receiver<WriterRunEnd>,
    /// Dropped with the task that awaits the end (an abort of that task),
    /// it stops the writer at its next await.
    stop_on_drop: DropGuard,
}

/// How the writer ended on its thread.
enum WriterRunEnd {
    /// The writer future completed, or the stop of a dropped
    /// [`WriterThread`] dropped it.
    Completed,
    /// The writer panicked with this payload.
    Panicked(Box<dyn Any + Send>),
}

/// Start `writer` on an OS thread of its own, on a current-thread runtime
/// of its own, so no work on the runtime of the worker can delay it. The
/// thread runs `writer` until it completes or the returned [`WriterThread`]
/// is dropped, shuts its runtime down (which closes the beat connection
/// that runs on it), then sends the end on a channel of one value.
///
/// Errors: the OS refused the runtime or the thread; nothing runs then.
fn start_writer_thread<W>(writer: W) -> std::io::Result<WriterThread>
where
    W: Future<Output = ()> + Send + 'static,
{
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(WRITER_MAX_BLOCKING_THREADS)
        .thread_name(WRITER_THREAD_NAME)
        .build()?;
    let stop = CancellationToken::new();
    let run = until_stopped(writer, stop.clone());
    let (end_sender, end) = oneshot::channel::<WriterRunEnd>();
    let _detached = std::thread::Builder::new()
        .name(WRITER_THREAD_NAME.to_owned())
        .spawn(with_starter_dispatch(move || {
            let ended = run_on_own_runtime(runtime, run);
            // The receiver is gone only after an abort of the task that
            // awaits the end: no one waits for it then.
            let _receiver_gone = end_sender.send(ended);
        }))?;
    Ok(WriterThread {
        end,
        stop_on_drop: stop.drop_guard(),
    })
}

/// `writer` until it completes or `stop` fires. A stop drops it at its next
/// await, as an abort of a task does.
async fn until_stopped<W>(writer: W, stop: CancellationToken)
where
    W: Future<Output = ()>,
{
    tokio::select! {
        () = writer => {}
        () = stop.cancelled() => {}
    }
}

/// Run `run` on `runtime` to its end, then shut the runtime down without a
/// wait for its blocking threads: every task left on it is dropped, the
/// task that drives the beat connection too, so the connection is closed
/// when this returns. A host lookup that still runs on a blocking thread
/// ends there by itself.
fn run_on_own_runtime<F>(runtime: Runtime, run: F) -> WriterRunEnd
where
    F: Future<Output = ()>,
{
    let ran = std::panic::catch_unwind(AssertUnwindSafe(|| runtime.block_on(run)));
    runtime.shutdown_background();
    match ran {
        Ok(()) => WriterRunEnd::Completed,
        Err(payload) => WriterRunEnd::Panicked(payload),
    }
}

/// The task that the worker supervises in place of the writer: it ends when
/// the thread of the writer sends the end, and panics with the panic of the
/// writer, so the supervision reads the end of the writer as it reads a
/// task. Dropping it (an abort) stops the writer at its next await.
async fn writer_thread_end(thread: WriterThread) {
    let WriterThread {
        end,
        stop_on_drop: _stop_on_drop,
    } = thread;
    match end.await {
        Ok(WriterRunEnd::Completed) => {}
        Ok(WriterRunEnd::Panicked(payload)) => std::panic::resume_unwind(payload),
        // The thread sends its end on every path that does not panic
        // outside the writer: the runtime shutdown is the only such step.
        Err(_no_end) => panic!(
            "the runner heartbeat writer thread ended without its end: the shutdown of its \
             runtime panicked"
        ),
    }
}

/// Whether the supervised task also renews the claim leases.
enum LeaseRenewalTask<R> {
    /// Stale running recovery on: the renewal runs next to the wait for the
    /// end of the writer.
    Renew(R),
    /// Stale running recovery off: no lease is enforced.
    NoLease,
}

/// Run `writer` (the wait for the end of the writer,
/// [`writer_thread_end`]), and the renewal of `renewal` next to it on the
/// same task: the task ends when the writer ends. The renewal never ends by itself, so
/// a writer that ends with no stop request still ends the task (the
/// supervision rule of [`launch_runner_beats`]); a panic of the renewal
/// ends the task as a panic of the writer would.
async fn with_lease_renewal<W, R>(writer: W, renewal: LeaseRenewalTask<R>)
where
    W: std::future::Future<Output = ()>,
    R: std::future::Future<Output = std::convert::Infallible>,
{
    match renewal {
        LeaseRenewalTask::NoLease => writer.await,
        LeaseRenewalTask::Renew(renewal) => tokio::select! {
            () = writer => {}
            never = renewal => match never {},
        },
    }
}

/// The renewal of the claim leases: after each confirmed pass, send each
/// child that holds a dispatch a `claim_lease` frame with the lease of the
/// window `window` counted from the newest coverage, the children at once,
/// one task each. At most one renewal per child is in flight: a child whose
/// renewal from an earlier pass still waits for its socket gets none for
/// this pass, and no child waits for the renewal of another. Passes
/// confirmed while no confirmation is awaited give one more start. Each
/// frame write is bounded by `write_bound`. Run it on the runtime that
/// drives the sockets of the children (the runtime of the worker): the
/// bound of a write then runs on the runtime that drives its socket, and a
/// stall of that runtime holds the bound and the socket alike. Never ends;
/// the supervised task drops it when the writer ends, which aborts the
/// renewals in flight. A panic of a renewal is a panic of this future.
async fn renew_claim_leases(
    live: LiveDispatches,
    coverage: SharedCoverage,
    window: Duration,
    write_bound: Duration,
) -> std::convert::Infallible {
    let mut renewals: tokio::task::JoinSet<ChildId> = tokio::task::JoinSet::new();
    let mut in_flight: BTreeSet<ChildId> = BTreeSet::new();
    loop {
        tokio::select! {
            () = coverage.next_confirmation() => {
                for child in live.lease_holders() {
                    if !in_flight.insert(child.id) {
                        continue;
                    }
                    let coverage = coverage.clone();
                    let _renewal = renewals.spawn(
                        async move {
                            renew_child_lease(&child, window, &coverage, write_bound).await;
                            child.id
                        }
                        .with_current_subscriber(),
                    );
                }
            }
            Some(joined) = renewals.join_next(), if !renewals.is_empty() => match joined {
                Ok(child) => {
                    let _was_in_flight = in_flight.remove(&child);
                }
                Err(error) => match error.try_into_panic() {
                    Ok(payload) => std::panic::resume_unwind(payload),
                    // Only the drop of this future aborts a renewal.
                    Err(_aborted) => {}
                },
            },
        }
    }
}

/// Renew the lease of `child`, computed once the line to the child is held;
/// the write is bounded by `write_bound` ([`FRAME_WRITE_BOUND`] in the
/// worker). A child whose frame was not written in time is marked as
/// killed by the worker and its session is killed: part of the frame may be
/// on its socket, and it reads no lease.
async fn renew_child_lease(
    child: &HeldChild,
    window: Duration,
    coverage: &SharedCoverage,
    write_bound: Duration,
) {
    let lease_now = || claim_lease_until(window, coverage.read().covered_at, Instant::now());
    match child.claim_lease_line.renew(lease_now, write_bound).await {
        LeaseRenewal::Sent | LeaseRenewal::ChildGone => {}
        LeaseRenewal::LineBusy => tracing::warn!(
            pid = child.pid.get(),
            "the claim lease of a child was not renewed: its slot held the socket of the child \
             until the lease ended or for the frame write bound; the next covered pass renews it",
        ),
        LeaseRenewal::WriteFailed(kind) => tracing::debug!(
            pid = child.pid.get(),
            error = ?kind,
            "the claim lease of a child was not renewed: its socket is closed ({kind:?})",
        ),
        LeaseRenewal::WriteStalled => {
            tracing::error!(
                pid = child.pid.get(),
                "a child did not take its claim lease frame in time; killing it",
            );
            child.kill_mark.mark();
            match child.spawner.request_kill(child.id) {
                // The answer only feeds a log; the slot sees the loss.
                Ok(_answer) => {}
                Err(refused) => tracing::error!(
                    pid = child.pid.get(),
                    refused = ?refused,
                    "cannot kill a child that did not take its claim lease frame",
                ),
            }
        }
    }
}

/// With stale running recovery off, the task that the worker supervises in
/// place of the writer: await the writer; when it ended with no stop request
/// (`cancel` not fired), record why for the watchdog and wait for `cancel`.
/// Dropping this task aborts the writer.
async fn run_on_after_writer_end(
    writer: JoinHandle<()>,
    dead_writer: DeadWriter,
    cancel: CancellationToken,
) {
    let _abort_writer = AbortWriterOnDrop(writer.abort_handle());
    let ended = writer.await;
    match cancel.is_cancelled() {
        true => {}
        false => {
            dead_writer.record(crate::worker::supervision::unexpected_end_reason(ended));
            cancel.cancelled().await;
        }
    }
}

impl RunnerBeatWatch {
    /// Stop the watchdog and wait for its thread. Call it after every
    /// dispatch has ended: from then on no held task needs a beat.
    pub fn stop(self) {
        // A send error means the watchdog already ended.
        let _ignored = self.stop_watch.send(());
        if self.watch.join().is_err() {
            tracing::error!("the runner heartbeat watchdog thread panicked");
        }
    }
}

/// The writer loop: wait one interval, then beat; a failed write is retried
/// sooner, and a ring of [`SharedCoverage::ring_pass_now`] (a host suspend)
/// starts a pass at once. The start writes no beat: a task gets its first
/// beat at the first pass after its start, and until then the stale RUNNING
/// rule judges it from its `started_at`.
async fn run_beats(
    pool: Arc<CorePool>,
    sender: BeatSender,
    interval: Duration,
    stale_running: StaleRunningRecovery,
    live: LiveDispatches,
    coverage: SharedCoverage,
    cancel: CancellationToken,
) {
    let mut failure_log = LogGate::new(BEAT_FAILURE_LOG_INTERVAL);
    let mut delay = interval;
    loop {
        tokio::select! {
            _ = cancel.cancelled() => break,
            _ = tokio::time::sleep(delay) => {}
            () = coverage.pass_now_rung() => {}
        }
        delay = beat_once(
            &pool,
            &sender,
            interval,
            stale_running,
            &live,
            &coverage,
            &mut failure_log,
        )
        .await;
    }
    pool.close();
}

/// One beat pass; returns the wait before the next pass.
async fn beat_once(
    pool: &CorePool,
    sender: &BeatSender,
    interval: Duration,
    stale_running: StaleRunningRecovery,
    live: &LiveDispatches,
    coverage: &SharedCoverage,
    failure_log: &mut LogGate,
) -> Duration {
    let started_at = Instant::now();
    let (task_ids, claim_generations) = live.snapshot();
    if task_ids.is_empty() {
        // No held task, so none is at risk.
        let _ended = coverage.record_pass_ran();
        coverage.record_answered(PassAnswer {
            started_at,
            answered_at: started_at,
        });
        coverage.record_confirmed(PassTimes::from_start(started_at));
        return interval;
    }
    match write_beats(
        pool,
        sender,
        &task_ids,
        &claim_generations,
        WorkDeadline::runner_beat(interval),
    )
    .await
    {
        Ok(answers) => {
            let landed_at = Instant::now();
            coverage.record_answered(PassAnswer {
                started_at,
                answered_at: landed_at,
            });
            let counts_from = match stale_running {
                StaleRunningRecovery::On { threshold } => {
                    window_start(threshold, started_at, landed_at)
                }
                StaleRunningRecovery::Off => landed_at,
            };
            let sent: Vec<RunClaim> = task_ids
                .iter()
                .zip(&claim_generations)
                .map(|(task_id, claimed_at)| RunClaim {
                    task_id: *task_id,
                    claimed_at: *claimed_at,
                })
                .collect();
            let ended = coverage.record_pass_ran();
            let pass = PassCoverage {
                coverage: coverage.clone(),
                times: PassTimes {
                    started_at,
                    counts_from,
                },
            };
            live.note_pass(&sent, &answers, pass);
            if ended > 0 {
                tracing::info!(failed_attempts = ended, "runner heartbeat write recovered");
                failure_log.reset();
            }
            (started_at + interval).saturating_duration_since(landed_at)
        }
        Err(error) => {
            let failures = coverage.record_failure(error.to_string());
            if failures == 1 {
                failure_log.reset();
            }
            let now = Instant::now();
            if failure_log.due(now) {
                let uncovered_s = now
                    .saturating_duration_since(coverage.read().covered_at)
                    .as_secs_f64();
                let consequence = match stale_running {
                    StaleRunningRecovery::On { threshold } => format!(
                        "the worker stops at {:.1}s without a landed beat",
                        fail_closed_window(threshold).as_secs_f64()
                    ),
                    StaleRunningRecovery::Off => {
                        "no reaper fails a RUNNING row, so the worker runs on".to_owned()
                    }
                };
                tracing::error!(
                    attempt = failures,
                    held_tasks = task_ids.len(),
                    %error,
                    "Runner heartbeat write failed (attempt {failures}, {uncovered_s:.1}s since \
                     the last beat; {consequence}): {error}",
                );
            }
            retry_delay(failures, interval)
        }
    }
}

/// Logs at most once per interval; a reset allows the next log at once.
struct LogGate {
    interval: Duration,
    last: Option<Instant>,
}

impl LogGate {
    fn new(interval: Duration) -> Self {
        Self {
            interval,
            last: None,
        }
    }

    fn due(&mut self, now: Instant) -> bool {
        match self.last {
            Some(at) if now.saturating_duration_since(at) < self.interval => false,
            Some(_) | None => {
                self.last = Some(now);
                true
            }
        }
    }

    fn reset(&mut self) {
        self.last = None;
    }
}

/// What one watchdog check found.
#[derive(Debug, Clone, PartialEq)]
enum WatchVerdict {
    /// A beat landed within the window.
    Current,
    /// No beat landed for `uncovered`, past `window`.
    Overdue {
        uncovered: Duration,
        window: Duration,
        last_failure: LastFailure,
    },
}

/// Compare the time since the last covered pass with `window`.
fn check_coverage(coverage: &Coverage, window: Duration, now: Instant) -> WatchVerdict {
    let uncovered = now.saturating_duration_since(coverage.covered_at);
    match uncovered > window {
        true => WatchVerdict::Overdue {
            uncovered,
            window,
            last_failure: coverage.last_failure.clone(),
        },
        false => WatchVerdict::Current,
    }
}

/// How a watch with stale running recovery on ended.
#[derive(Debug, Clone, PartialEq)]
enum WatchEnd {
    /// The worker asked the watchdog to stop.
    Stopped,
    /// The process must end, for `cause`.
    FailClosed(FailClosedCause),
}

/// Why the watchdog failed closed.
#[derive(Debug, Clone, PartialEq)]
enum FailClosedCause {
    /// No beat landed within the fail-closed window.
    BeatsOverdue(WatchVerdict),
    /// After a host suspend, the resume check ran out.
    #[cfg(any(test, target_os = "linux"))]
    ResumeUnchecked(suspend::ResumeOverdue),
}

impl FailClosedCause {
    /// The cause text of the stop ([`FailClosedState::FailedClosed`]).
    fn describe(&self) -> String {
        match self {
            Self::BeatsOverdue(verdict) => describe(verdict),
            #[cfg(any(test, target_os = "linux"))]
            Self::ResumeUnchecked(overdue) => overdue.describe(),
        }
    }
}

/// Log the fail-closed stop: one line per cause, each with the prefix
/// "worker failed closed:" and a `reason` from a closed set.
fn log_fail_closed(cause: &FailClosedCause, text: &str) {
    match cause {
        FailClosedCause::BeatsOverdue(_) => tracing::error!(
            reason = "beats_overdue",
            cause = %text,
            "worker failed closed: runner heartbeats stopped; every child that holds a task \
             is killed now, so the reaper cannot fail a task that still runs",
        ),
        #[cfg(any(test, target_os = "linux"))]
        FailClosedCause::ResumeUnchecked(suspend::ResumeOverdue::NoAnswer { .. }) => {
            tracing::error!(
                reason = "resume_unanswered",
                cause = %text,
                "worker failed closed: no runner heartbeat pass got an answer after a host \
                 suspend; every child that holds a task is killed now, so the reaper cannot \
                 fail a task that still runs",
            );
        }
        #[cfg(any(test, target_os = "linux"))]
        FailClosedCause::ResumeUnchecked(suspend::ResumeOverdue::NotConfirmed { .. }) => {
            tracing::error!(
                reason = "resume_unconfirmed",
                cause = %text,
                "worker failed closed: the claim states of the runs missed after a host \
                 suspend were not read in time; every child that holds a task is killed now, \
                 so the reaper cannot fail a task that still runs",
            );
        }
    }
}

/// How the fail-closed watchdog sees a host suspend.
enum SuspendWatch {
    /// Each watch reads the boot clock next to the monotonic clock
    /// ([`suspend::BootClockWatch`], boxed: it is larger than the cause of
    /// the other variant).
    #[cfg(any(test, target_os = "linux"))]
    BootClock(Box<suspend::BootClockWatch>),
    /// Each watch reads the monotonic clock only, and no suspend is seen.
    /// The windows hold on the monotonic clock; after a resume, the next
    /// regular beat pass finds the lost runs.
    MonotonicOnly(MonotonicOnlyCause),
}

/// Why the watchdog reads the monotonic clock only.
#[derive(Debug, Clone, PartialEq, Eq)]
enum MonotonicOnlyCause {
    /// This platform is not Linux. Its monotonic clock and its boot clock
    /// are not read as a pair here; such a host is a development host.
    #[cfg(not(target_os = "linux"))]
    NotLinux,
    /// The boot clock gave no first reading (Linux).
    #[cfg(any(test, target_os = "linux"))]
    BootClockUnread(suspend::BootClockUnread),
}

impl SuspendWatch {
    /// The suspend watch of this platform for a worker whose runner beat
    /// interval is `interval`: on Linux, the boot clock of
    /// [`suspend::SystemClocks`]. Logs when it reads the monotonic clock
    /// only.
    fn of_platform(interval: Duration) -> Self {
        #[cfg(target_os = "linux")]
        let watch = Self::from_reader(
            Box::new(suspend::SystemClocks),
            suspend::ResumeBounds::of_interval(interval),
        );
        #[cfg(not(target_os = "linux"))]
        let watch = {
            let _unused = interval;
            Self::MonotonicOnly(MonotonicOnlyCause::NotLinux)
        };
        match &watch {
            #[cfg(any(test, target_os = "linux"))]
            Self::BootClock(_) => {}
            Self::MonotonicOnly(cause) => log_monotonic_only(cause),
        }
        watch
    }

    /// The boot-clock watch of `reader` with the resume check bounds
    /// `bounds`, or the monotonic clock only when the first reading of the
    /// boot clock failed.
    #[cfg(any(test, target_os = "linux"))]
    fn from_reader(
        reader: Box<dyn suspend::WatchClockReader>,
        bounds: suspend::ResumeBounds,
    ) -> Self {
        match suspend::BootClockWatch::start(reader, bounds) {
            Ok(watch) => Self::BootClock(Box::new(watch)),
            Err(cause) => Self::MonotonicOnly(MonotonicOnlyCause::BootClockUnread(cause)),
        }
    }
}

#[cfg(test)]
impl SuspendWatch {
    /// A boot-clock watch whose clocks never show a suspend.
    fn never_suspended() -> Self {
        Self::from_reader(
            Box::new(suspend::RealTimeClocks::never_suspended()),
            suspend::ResumeBounds::of_interval(Duration::from_secs(1)),
        )
    }
}

/// Log why the watchdog sees no host suspend.
fn log_monotonic_only(cause: &MonotonicOnlyCause) {
    match cause {
        #[cfg(not(target_os = "linux"))]
        MonotonicOnlyCause::NotLinux => tracing::debug!(
            "the runner heartbeat watchdog does not detect a host suspend on this platform \
             (Linux only); its windows count on the monotonic clock",
        ),
        #[cfg(any(test, target_os = "linux"))]
        MonotonicOnlyCause::BootClockUnread(cause) => tracing::error!(
            %cause,
            "the runner heartbeat watchdog cannot read the boot clock, so it does not detect a \
             host suspend; its windows count on the monotonic clock: {cause}",
        ),
    }
}

/// Check every [`WATCH_INTERVAL`] until a stop, an overdue beat, or (with a
/// boot-clock watch) a resume check that ran out.
fn watch_until_end(
    window: Duration,
    coverage: &SharedCoverage,
    suspend_watch: &mut SuspendWatch,
    stop: &Receiver<()>,
) -> WatchEnd {
    loop {
        match stop.recv_timeout(WATCH_INTERVAL) {
            Ok(()) | Err(RecvTimeoutError::Disconnected) => return WatchEnd::Stopped,
            Err(RecvTimeoutError::Timeout) => {}
        }
        let covered = coverage.read();
        match suspend_watch {
            #[cfg(any(test, target_os = "linux"))]
            SuspendWatch::BootClock(watch) => match watch.watch(coverage, &covered, window) {
                Ok(()) => {}
                Err(overdue) => {
                    return WatchEnd::FailClosed(FailClosedCause::ResumeUnchecked(overdue));
                }
            },
            SuspendWatch::MonotonicOnly(_) => {}
        }
        match check_coverage(&covered, window, Instant::now()) {
            WatchVerdict::Current => {}
            overdue @ WatchVerdict::Overdue { .. } => {
                return WatchEnd::FailClosed(FailClosedCause::BeatsOverdue(overdue));
            }
        }
    }
}

/// The watchdog thread body. With stale running recovery on it watches the
/// suspends through the watch that `suspend_watch` builds (the platform's,
/// [`SuspendWatch::of_platform`], in the worker).
fn run_watch(
    context: &WatchContext,
    suspend_watch: impl FnOnce() -> SuspendWatch,
    stop: &Receiver<()>,
) {
    match context.stale_running {
        StaleRunningRecovery::On { threshold } => {
            let window = fail_closed_window(threshold);
            let mut suspend_watch = suspend_watch();
            match watch_until_end(window, &context.coverage, &mut suspend_watch, stop) {
                WatchEnd::Stopped => {}
                WatchEnd::FailClosed(cause) => fail_closed(context, &cause, stop),
            }
        }
        StaleRunningRecovery::Off => watch_and_log(
            context.interval * LATE_BEAT_INTERVALS,
            &context.coverage,
            &context.dead_writer,
            stop,
        ),
    }
}

/// No runner beat landed within the fail-closed window, or the resume check
/// after a host suspend ran out, so the reaper may fail rows whose attempts
/// still run here (Python `_fail_closed`); `cause` says which.
///
/// The fail-closed exits of a worker have a fixed order: a database past
/// the worker's line (82), then a liveness lock lost past its regain bound
/// with a task held (79), then this watchdog (1, or 77 past the grace). So
/// the decision of the liveness lock is read first, before the registry
/// closes (the close empties the dispatches that it counts): exit 82 or 79
/// ends the process at once ([`end_superseded`], [`end_lock_lost`]). Else
/// close the registry, kill every child that held a task, ask the worker to
/// stop, and exit through the worker's [`ProcessExit`] when it has not
/// stopped within [`FAIL_CLOSED_EXIT_GRACE`]. During that grace the
/// liveness watchdog runs on its own thread and still ends the process with
/// 82 or 79. A panic here also ends the process.
fn fail_closed(context: &WatchContext, cause: &FailClosedCause, stop: &Receiver<()>) {
    match context.preceding.decide(Instant::now()) {
        WatchDecision::Superseded { stored } => {
            end_superseded(&context.preceding, &context.exit, stored)
        }
        WatchDecision::LockLost {
            unconfirmed,
            cause: hold,
        } => end_lock_lost(&context.preceding, &context.exit, unconfirmed, &hold),
        WatchDecision::PastBoundRunOn { .. } | WatchDecision::WithinBound => {}
    }
    let text = cause.describe();
    log_fail_closed(cause, &text);
    let stopped = std::panic::catch_unwind(AssertUnwindSafe(|| {
        kill_held_children(&context.live);
        context.fail_closed_stop.request(text);
        match stop.recv_timeout(FAIL_CLOSED_EXIT_GRACE) {
            Ok(()) | Err(RecvTimeoutError::Disconnected) => WorkerStop::Stopped,
            Err(RecvTimeoutError::Timeout) => {
                tracing::error!(
                    exit_code = RUNNER_HEARTBEAT_LOST_EXIT_CODE,
                    grace_s = FAIL_CLOSED_EXIT_GRACE.as_secs(),
                    "the worker did not stop within the grace; ending the process",
                );
                WorkerStop::NotStopped
            }
        }
    }));
    exit_unless_stopped(&context.exit, &stopped);
}

/// After a fail-closed request: return when the worker stopped; else end the
/// process through `exit` with [`RUNNER_HEARTBEAT_LOST_EXIT_CODE`], also
/// when the steps before panicked.
fn exit_unless_stopped(exit: &ProcessExit, stopped: &std::thread::Result<WorkerStop>) {
    match stopped {
        Ok(WorkerStop::Stopped) => {}
        Ok(WorkerStop::NotStopped) => exit.end(RUNNER_HEARTBEAT_LOST_EXIT_CODE),
        Err(_) => {
            tracing::error!(
                exit_code = RUNNER_HEARTBEAT_LOST_EXIT_CODE,
                "failing closed panicked; ending the process",
            );
            exit.end(RUNNER_HEARTBEAT_LOST_EXIT_CODE);
        }
    }
}

/// Whether the worker stopped within the grace after a fail-closed request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WorkerStop {
    Stopped,
    NotStopped,
}

/// The children of a closed registry, each once, with the tasks it held.
struct ChildToKill {
    child: HeldChild,
    task_ids: Vec<Uuid>,
}

/// Close the registry, mark each child that held a task as killed by the
/// worker, and queue `SIGKILL` to its session through the spawner thread.
/// The answers are read for the log, at most
/// [`FAIL_CLOSED_KILL_ANSWER_WAIT`] in all. The fail-closed exit of the
/// worker liveness lock ([`crate::worker::liveness`]) calls it too.
pub(crate) fn kill_held_children(live: &LiveDispatches) {
    let mut children: BTreeMap<ChildId, ChildToKill> = BTreeMap::new();
    for LiveDispatch { task_id, child, .. } in live.close() {
        children
            .entry(child.id)
            .or_insert_with(|| ChildToKill {
                child,
                task_ids: Vec::new(),
            })
            .task_ids
            .push(task_id);
    }
    let mut pending: Vec<(ChildToKill, oneshot::Receiver<KillOutcome>)> = Vec::new();
    for (_, to_kill) in children {
        to_kill.child.kill_mark.mark();
        match to_kill.child.spawner.request_kill(to_kill.child.id) {
            Ok(answer) => pending.push((to_kill, answer)),
            Err(refused) => log_kill(&to_kill, refused),
        }
    }
    read_kill_answers(pending);
}

/// Read the spawner's answers until each came or the wait passed.
fn read_kill_answers(mut pending: Vec<(ChildToKill, oneshot::Receiver<KillOutcome>)>) {
    let until = Instant::now() + FAIL_CLOSED_KILL_ANSWER_WAIT;
    loop {
        let mut waiting = Vec::with_capacity(pending.len());
        for (to_kill, mut answer) in pending {
            match answer.try_recv() {
                Ok(outcome) => log_kill(&to_kill, outcome),
                Err(oneshot::error::TryRecvError::Closed) => {
                    log_kill(&to_kill, KillOutcome::SpawnerStopped);
                }
                Err(oneshot::error::TryRecvError::Empty) => waiting.push((to_kill, answer)),
            }
        }
        pending = waiting;
        if pending.is_empty() {
            return;
        }
        if Instant::now() >= until {
            for (to_kill, _) in &pending {
                tracing::error!(
                    pid = to_kill.child.pid.get(),
                    tasks = ?to_kill.task_ids,
                    "the spawner did not answer the kill of a child that held tasks in time",
                );
            }
            return;
        }
        std::thread::sleep(KILL_ANSWER_POLL);
    }
}

fn log_kill(to_kill: &ChildToKill, outcome: KillOutcome) {
    let pid = to_kill.child.pid.get();
    match outcome {
        KillOutcome::Sent => tracing::error!(
            pid,
            tasks = ?to_kill.task_ids,
            "killed a child that held tasks",
        ),
        KillOutcome::SentToReapedSession => tracing::error!(
            pid,
            tasks = ?to_kill.task_ids,
            "killed the processes left in the session of a reaped child that held tasks",
        ),
        KillOutcome::SessionGone | KillOutcome::PidReused => {}
        KillOutcome::NotPermitted
        | KillOutcome::Failed { .. }
        | KillOutcome::QueueFull
        | KillOutcome::SpawnerStopped => tracing::error!(
            pid,
            tasks = ?to_kill.task_ids,
            outcome = ?outcome,
            "cannot kill a child that held tasks",
        ),
    }
}

fn describe(verdict: &WatchVerdict) -> String {
    match verdict {
        WatchVerdict::Current => "runner heartbeats are current".to_owned(),
        WatchVerdict::Overdue {
            uncovered,
            window,
            last_failure,
        } => {
            let last = match last_failure {
                LastFailure::NoFailure => "the last write has not returned".to_owned(),
                LastFailure::WriteFailed(detail) => format!("last error: {detail}"),
            };
            format!(
                "no runner heartbeat landed for {:.1}s, past {:.1}s (half of \
                 running_stale_threshold_ms); {last}",
                uncovered.as_secs_f64(),
                window.as_secs_f64(),
            )
        }
    }
}

/// With stale running recovery off: log late beats at most once per log
/// interval, never stop the worker. A writer that died is logged once, and
/// the watch ends: no beat lands any more, and no task depends on one
/// (Python `_watch_and_log`).
fn watch_and_log(
    late_after: Duration,
    coverage: &SharedCoverage,
    dead_writer: &DeadWriter,
    stop: &Receiver<()>,
) {
    let mut late_log = LogGate::new(BEAT_FAILURE_LOG_INTERVAL);
    loop {
        match stop.recv_timeout(WATCH_INTERVAL) {
            Ok(()) | Err(RecvTimeoutError::Disconnected) => return,
            Err(RecvTimeoutError::Timeout) => {}
        }
        if let Some(reason) = dead_writer.reason() {
            tracing::error!(
                cause = %reason,
                "{DEAD_WRITER_LINE}: {reason}. The worker runs on without runner heartbeats, \
                 because no reaper fails a RUNNING row (fail_stale_running is off, or no \
                 recovery config)",
            );
            return;
        }
        let now = Instant::now();
        match check_coverage(&coverage.read(), late_after, now) {
            WatchVerdict::Current => late_log.reset(),
            verdict @ WatchVerdict::Overdue { .. } => {
                if late_log.due(now) {
                    tracing::warn!(
                        cause = %describe(&verdict),
                        "runner heartbeats are late; the worker runs on, because no \
                         reaper fails a RUNNING row (fail_stale_running is off)",
                    );
                }
            }
        }
    }
}

#[cfg(any(test, target_os = "linux"))]
mod suspend;

#[cfg(test)]
mod claim_lease_tests;
#[cfg(test)]
mod fail_closed_tests;

#[cfg(test)]
mod tests {

    use super::*;
    use crate::test_support::sql::{self, TestPool};
    use crate::worker::executor::supervisor::Spawner;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn held_dispatches_are_beaten_until_the_guard_drops() {
        let spawner = Spawner::start().unwrap();
        let (spawned, child) = sleeping_child(&spawner).await;
        let live = LiveDispatches::default();
        let task_id = Uuid::new_v4();
        let claimed_at = Utc::now();
        let held = live
            .hold(task_id, claimed_at, AttemptLog::FIRST_UNTRACED, child)
            .unwrap();
        assert_eq!(live.snapshot(), (vec![task_id], vec![claimed_at]));
        drop(held);
        assert_eq!(live.snapshot(), (Vec::new(), Vec::new()));
        end_child(spawner, spawned).await;
    }

    /// Tickets: the guard of an ended dispatch does not end the beats of a
    /// later dispatch of the same task.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_old_guard_does_not_release_a_later_hold_of_the_same_task() {
        let spawner = Spawner::start().unwrap();
        let (spawned, child) = sleeping_child(&spawner).await;
        let live = LiveDispatches::default();
        let task_id = Uuid::new_v4();
        let first = Utc::now();
        let second = first + chrono::Duration::seconds(1);
        let old = live
            .hold(task_id, first, AttemptLog::FIRST_UNTRACED, child.clone())
            .unwrap();
        let new = live
            .hold(task_id, second, AttemptLog::FIRST_UNTRACED, child)
            .unwrap();
        drop(old);
        assert_eq!(live.snapshot(), (vec![task_id], vec![second]));
        drop(new);
        assert_eq!(live.snapshot(), (Vec::new(), Vec::new()));
        end_child(spawner, spawned).await;
    }

    /// The live tasks, for the claim: each held task once, in ticket order
    /// of its first dispatch, a dispatch with a stop included (its run or
    /// its stop has not ended); a task leaves when its last dispatch
    /// drops, and the closed registry names none.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_live_tasks_name_each_held_task_once_with_its_stop() {
        let spawner = Spawner::start().unwrap();
        let (spawned, child) = sleeping_child(&spawner).await;
        let live = LiveDispatches::default();
        let (repeated, stopped) = (Uuid::new_v4(), Uuid::new_v4());
        let first = Utc::now();
        let second = first + chrono::Duration::seconds(1);
        let old = live
            .hold(repeated, first, AttemptLog::FIRST_UNTRACED, child.clone())
            .unwrap();
        let stopped_guard = live
            .hold(stopped, first, AttemptLog::FIRST_UNTRACED, child.clone())
            .unwrap();
        let new = live
            .hold(repeated, second, AttemptLog::FIRST_UNTRACED, child)
            .unwrap();
        assert_eq!(live.live_task_ids(), vec![repeated, stopped]);

        assert!(matches!(
            live.request_stop(
                stopped,
                first,
                StopCause::ClaimLost(LostEvidence::LiveAtOtherClaim)
            ),
            StopRouting::Routed { .. }
        ));
        assert_eq!(
            live.snapshot(),
            (vec![repeated, repeated], vec![first, second])
        );
        assert_eq!(live.live_task_ids(), vec![repeated, stopped]);

        drop(old);
        assert_eq!(live.live_task_ids(), vec![stopped, repeated]);
        drop(new);
        assert_eq!(live.live_task_ids(), vec![stopped]);
        let _closed = live.close();
        assert!(live.live_task_ids().is_empty());
        drop(stopped_guard);
        end_child(spawner, spawned).await;
    }

    /// `close` refuses later holds and
    /// returns what is held, in ticket order; a second close returns
    /// nothing, and a guard dropped after the close changes nothing.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_closed_registry_refuses_holds_and_gives_up_what_it_held() {
        let spawner = Spawner::start().unwrap();
        let (spawned, child) = sleeping_child(&spawner).await;
        let live = LiveDispatches::default();
        let ids = [Uuid::new_v4(), Uuid::new_v4()];
        let claimed_at = Utc::now();
        let guards: Vec<HeldDispatch> = ids
            .iter()
            .map(|id| {
                live.hold(*id, claimed_at, AttemptLog::FIRST_UNTRACED, child.clone())
                    .unwrap()
            })
            .collect();
        let closed: Vec<Uuid> = live.close().iter().map(|held| held.task_id).collect();
        assert_eq!(closed, ids.to_vec());
        assert_eq!(live.snapshot(), (Vec::new(), Vec::new()));
        assert!(matches!(
            live.hold(
                Uuid::new_v4(),
                claimed_at,
                AttemptLog::FIRST_UNTRACED,
                child
            ),
            Err(RegistryClosed)
        ));
        drop(guards);
        assert!(live.close().is_empty());
        end_child(spawner, spawned).await;
    }

    /// The kill of held children: the watchdog marks each held child as
    /// killed by the worker and kills its session through the spawner thread.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_fail_closed_stop_marks_and_kills_each_held_child() {
        use crate::worker::executor::supervisor::{
            wait_for_exit, ChildCommand, ChildExit, ExitState, ReapedExit,
        };
        let spawner = Spawner::start().unwrap();
        let mut spawned = spawner
            .handle()
            .spawn(ChildCommand {
                program: "/bin/sh".into(),
                args: vec!["-c".into(), "exec sleep 60".into()],
            })
            .await
            .unwrap();
        let kill_mark = WorkerKillMark::default();
        let child = HeldChild {
            id: spawned.id,
            pid: spawned.pid,
            spawner: spawner.handle(),
            kill_mark: kill_mark.clone(),
            cancel_bell: CancelBell::default(),
            claim_lease_line: ClaimLeaseLine::detached(),
        };
        let live = LiveDispatches::default();
        let claimed_at = Utc::now();
        let _first = live
            .hold(
                Uuid::new_v4(),
                claimed_at,
                AttemptLog::FIRST_UNTRACED,
                child.clone(),
            )
            .unwrap();
        let _second = live
            .hold(
                Uuid::new_v4(),
                claimed_at,
                AttemptLog::FIRST_UNTRACED,
                child.clone(),
            )
            .unwrap();
        let closing = live.clone();
        tokio::task::spawn_blocking(move || kill_held_children(&closing))
            .await
            .unwrap();
        assert_eq!(
            wait_for_exit(&mut spawned.exit, Duration::from_secs(10)).await,
            ChildExit::Reaped(ReapedExit::KilledBySignal(libc::SIGKILL))
        );
        assert_ne!(*spawned.exit.borrow(), ExitState::Running);
        assert!(matches!(
            live.hold(
                Uuid::new_v4(),
                claimed_at,
                AttemptLog::FIRST_UNTRACED,
                child
            ),
            Err(RegistryClosed)
        ));
        assert_eq!(
            kill_mark.read(),
            crate::worker::executor::supervisor::channel::KillMark::KilledByParent
        );
        let _ = spawner.stop(Duration::from_secs(10));
    }

    #[test]
    fn the_fail_closed_stop_cancels_the_worker_and_keeps_its_cause() {
        let worker_stop = CancellationToken::new();
        let stop = FailClosedStop::new(worker_stop.clone());
        assert_eq!(stop.state(), FailClosedState::Watching);
        stop.request("no runner heartbeat landed".to_owned());
        assert!(worker_stop.is_cancelled());
        assert_eq!(
            stop.state(),
            FailClosedState::FailedClosed {
                cause: "no runner heartbeat landed".to_owned()
            }
        );
    }

    /// The fail-closed window is half the
    /// threshold, and it holds one interval plus the landing allowance at the
    /// smallest threshold the config accepts.
    #[test]
    fn the_fail_closed_window_is_half_the_threshold() {
        let recovery = RecoveryConfig {
            runner_heartbeat_interval_ms: 1_000,
            running_stale_threshold_ms:
                crate::core::config::recovery::fail_closed_threshold_floor_ms(1_000),
            ..RecoveryConfig::default()
        };
        let StaleRunningRecovery::On { threshold } = StaleRunningRecovery::from_config(&recovery)
        else {
            panic!("fail_stale_running is on by default");
        };
        assert_eq!(
            fail_closed_window(threshold),
            Duration::from_millis(
                1_000 + crate::core::config::recovery::RUNNER_BEAT_LANDING_ALLOWANCE_MS
            ),
        );

        let off = RecoveryConfig {
            fail_stale_running: false,
            ..recovery
        };
        assert_eq!(
            StaleRunningRecovery::from_config(&off),
            StaleRunningRecovery::Off
        );
    }

    /// A slow write moves its window start earlier, so the window still ends
    /// the kill margin before the threshold counted from the write's start.
    #[test]
    fn a_slow_beat_starts_its_window_early() {
        let threshold = Duration::from_secs(64);
        let started_at = Instant::now();
        let quick = started_at + Duration::from_millis(100);
        assert_eq!(window_start(threshold, started_at, quick), quick);

        let slow = started_at + Duration::from_secs(40);
        let start = window_start(threshold, started_at, slow);
        assert!(start < slow);
        assert_eq!(
            start + fail_closed_window(threshold),
            started_at + threshold - FAIL_CLOSED_KILL_MARGIN,
        );
    }

    #[test]
    fn retry_delay_doubles_up_to_its_bounds() {
        let interval = Duration::from_secs(30);
        assert_eq!(retry_delay(1, interval), Duration::from_millis(250));
        assert_eq!(retry_delay(2, interval), Duration::from_millis(500));
        assert_eq!(retry_delay(5, interval), Duration::from_secs(4));
        assert_eq!(retry_delay(6, interval), BEAT_RETRY_MAX_DELAY);
        assert_eq!(retry_delay(u32::MAX, interval), BEAT_RETRY_MAX_DELAY);
        assert_eq!(
            retry_delay(6, Duration::from_secs(1)),
            Duration::from_secs(1)
        );
    }

    #[test]
    fn a_covered_pass_is_current_and_a_late_one_is_overdue() {
        let now = Instant::now();
        let coverage = SharedCoverage::new(now);
        let window = Duration::from_secs(10);
        assert_eq!(
            check_coverage(&coverage.read(), window, now + Duration::from_secs(9)),
            WatchVerdict::Current,
        );

        assert_eq!(coverage.record_failure("connection refused".to_owned()), 1);
        assert_eq!(coverage.record_failure("connection refused".to_owned()), 2);
        let verdict = check_coverage(&coverage.read(), window, now + Duration::from_secs(11));
        assert_eq!(
            verdict,
            WatchVerdict::Overdue {
                uncovered: Duration::from_secs(11),
                window,
                last_failure: LastFailure::WriteFailed("connection refused".to_owned()),
            },
        );
        assert!(describe(&verdict).contains("last error: connection refused"));

        assert_eq!(coverage.record_pass_ran(), 2);
        assert!(matches!(
            check_coverage(&coverage.read(), window, now + Duration::from_secs(12)),
            WatchVerdict::Overdue { .. }
        ));
        coverage.record_confirmed(PassTimes::from_start(now + Duration::from_secs(11)));
        assert_eq!(
            check_coverage(&coverage.read(), window, now + Duration::from_secs(12)),
            WatchVerdict::Current,
        );
    }

    /// A pass that ran moves no coverage; its confirmation does. A pass
    /// confirmed after a later pass moves nothing back.
    #[test]
    fn a_pass_covers_at_its_confirmation_and_never_moves_the_coverage_back() {
        let now = Instant::now();
        let coverage = SharedCoverage::new(now);
        let window = Duration::from_secs(10);
        let _ended = coverage.record_pass_ran();
        assert_eq!(coverage.read().covered_at, now);

        let later = PassCoverage {
            coverage: coverage.clone(),
            times: PassTimes::from_start(now + Duration::from_secs(8)),
        };
        let earlier = PassCoverage {
            coverage: coverage.clone(),
            times: PassTimes::from_start(now + Duration::from_secs(4)),
        };
        later.confirm();
        earlier.confirm();

        assert_eq!(coverage.read().covered_at, now + Duration::from_secs(8));
        assert_eq!(
            check_coverage(&coverage.read(), window, now + Duration::from_secs(17)),
            WatchVerdict::Current,
        );
    }

    /// The watch ends with a fail-closed verdict once the window passes with
    /// no landed beat, and with `Stopped` when the worker stops it first.
    #[test]
    fn the_watch_fails_closed_when_no_beat_lands_within_the_window() {
        let coverage = SharedCoverage::new(Instant::now());
        let (_stop_sender, stop_received) = std::sync::mpsc::channel::<()>();
        let mut suspend_watch = SuspendWatch::never_suspended();
        let end = watch_until_end(
            Duration::from_millis(300),
            &coverage,
            &mut suspend_watch,
            &stop_received,
        );
        assert!(matches!(
            end,
            WatchEnd::FailClosed(FailClosedCause::BeatsOverdue(WatchVerdict::Overdue {
                last_failure: LastFailure::NoFailure,
                ..
            }))
        ));

        let (stop_sender, stop_received) = std::sync::mpsc::channel::<()>();
        stop_sender.send(()).expect("watch receiver is alive");
        assert_eq!(
            watch_until_end(
                Duration::from_secs(3_600),
                &coverage,
                &mut suspend_watch,
                &stop_received,
            ),
            WatchEnd::Stopped,
        );
    }

    #[test]
    fn the_runner_beat_statement_is_fenced() {
        for fence in [
            "t.status IN ('CLAIMED', 'RUNNING')",
            "t.claimed_by_worker_id = $1::varchar",
            "t.claimed_at = d.claimed_at",
            "held.status = 'RUNNING'",
            "held.finalizing_at IS NULL",
        ] {
            assert!(INSERT_RUNNER_HEARTBEATS_SQL.contains(fence), "{fence}");
        }
    }

    /// A RUNNING row on the baseline schema, owned by `owner` at the claim
    /// generation `claimed_at`, with or without the finalizing marker.
    async fn seed_running_task(
        pool: &TestPool,
        task_id: Uuid,
        owner: &str,
        claimed_at: DateTime<Utc>,
        finalizing: bool,
    ) {
        sql::query(
            "INSERT INTO horsies_tasks (
                id, task_name, queue_name, priority, input, task_options, execution,
                retention_class_key, sent_at, created_at, command_fingerprint_version,
                command_fingerprint, idempotency_key_digest, status, enqueued_at,
                claimed_at, claimed_by_worker_id, claim_expires_at, started_at,
                finalizing_at, finalizing_by_worker_id, worker_pid, worker_hostname,
                worker_process_name, retry_count, max_retries, next_retry_at, good_until,
                is_workflow_task, updated_at, retain_rerun_input, rerun_of_task_id,
                rerun_root_task_id
            ) VALUES (
                $1, 'runner_beat_test', 'default', 100, '{}', NULL, 'ISOLATED',
                'standard_30d', NOW(), NOW(), 1,
                decode(repeat('00', 32), 'hex'), NULL, 'RUNNING', NOW(),
                $2, $3, NULL, NOW(),
                CASE WHEN $4 THEN NOW() END, CASE WHEN $4 THEN $3 END, 1, 'host',
                'worker', 0, 0, NULL, NULL,
                FALSE, NOW(), FALSE, NULL,
                NULL
            )",
        )
        .bind(task_id)
        .bind(claimed_at)
        .bind(owner)
        .bind(finalizing)
        .execute(pool)
        .await
        .unwrap();
    }

    /// One statement beats the
    /// held RUNNING rows of this worker at their claim generation, and no row
    /// of another generation, another worker, or with the finalizing marker.
    #[tokio::test]
    async fn one_statement_beats_only_rows_that_pass_the_fence() {
        let pool = crate::test_support::migrated_pool().await;
        // The heartbeat table has no default partition: the current hour
        // needs its leaf, as at worker start.
        crate::core::history::maintenance::coverage::ensure_startup_coverage_in_pool(
            &crate::broker::pools::core_pool_for_test_url(pool.url()),
            crate::broker::core_rows::StatementLog::Off,
            2,
            2,
            &[],
        )
        .await
        .expect("partition coverage");
        let ids: Vec<Uuid> = (0..4).map(|_| Uuid::new_v4()).collect();
        let claimed_at: DateTime<Utc> =
            sql::query_scalar("SELECT date_trunc('milliseconds', now())")
                .fetch_one(&pool)
                .await
                .unwrap();
        // ids[0]: passes. ids[1]: other worker. ids[2]: finalizing.
        // ids[3]: other claim generation.
        for (index, id) in ids.iter().enumerate() {
            let owner = match index {
                1 => "other-worker",
                _ => "beat-worker",
            };
            let generation = match index {
                3 => claimed_at - chrono::Duration::seconds(5),
                _ => claimed_at,
            };
            seed_running_task(&pool, *id, owner, generation, index == 2).await;
        }
        let sender = BeatSender {
            worker_id: "beat-worker".to_owned(),
            hostname: "beat-host".to_owned(),
            pid: 7,
        };
        let generations = vec![claimed_at; ids.len()];
        let core_pool = crate::broker::pools::core_pool_for_test_url(pool.url());
        let written = write_beats(
            &core_pool,
            &sender,
            &ids,
            &generations,
            crate::test_support::test_deadline(),
        )
        .await
        .unwrap();
        // The finalizing row is held without a beat; the rows of another
        // worker and another claim generation get no answer.
        match &written {
            BeatAnswers::Read {
                landed,
                held_without_beat,
            } => {
                assert_eq!(
                    landed.iter().map(|run| run.task_id).collect::<Vec<_>>(),
                    vec![ids[0]],
                );
                assert_eq!(
                    held_without_beat
                        .iter()
                        .map(|run| run.task_id)
                        .collect::<Vec<_>>(),
                    vec![ids[2]],
                );
            }
            BeatAnswers::NotRead => panic!("the rows of the beat statement did not decode"),
        }
        let beaten: Vec<Uuid> = sql::query_scalar(
            "SELECT task_id FROM horsies_heartbeats
             WHERE role = 'runner' AND sender_id = 'beat-worker' AND task_id = ANY($1)",
        )
        .bind(&ids)
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(beaten, vec![ids[0]]);
        sql::query("DELETE FROM horsies_heartbeats WHERE task_id = ANY($1)")
            .bind(&ids)
            .execute(&pool)
            .await
            .unwrap();
        sql::query("DELETE FROM horsies_tasks WHERE id = ANY($1)")
            .bind(&ids)
            .execute(&pool)
            .await
            .unwrap();
    }
}

#[cfg(test)]
mod beat_writer_tests;
