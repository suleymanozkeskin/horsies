//! The cluster-wide gate of the reaper pass, its keeper and its lease.
//!
//! The gate serializes the reaper passes of a cluster: a pass runs only
//! while its worker holds `pg_try_advisory_xact_lock` on
//! [`advisory_key_reaper`] in a transaction of its own (the gate
//! transaction). It does not give one pass per interval: each worker tries
//! again one interval after its own pass, and a try fails only while the
//! pass of another worker runs.
//!
//! A holder that stops (SIGSTOP, a stopped container, a stalled VM) keeps
//! its socket open, so the server keeps its session and the gate. Three
//! parts bound that state:
//! 1. The try-lock statement also sets `idle_in_transaction_session_timeout`
//!    to the idle bound `T` ([`GateTiming::idle_bound`]) for the gate
//!    transaction only. The server ends a gate session that sends nothing
//!    for `T`, and the next try of another worker takes the gate.
//! 2. The keeper sends `SELECT 1` on the gate transaction every `K` while
//!    the pass runs, so a live holder never stays idle for `T`.
//! 3. The lease: the try-lock is the first keep-alive, and it and each
//!    keep-alive run within `E`. Each reply moves the lease end to the send
//!    instant of its statement plus `T - M`. The pass admits a unit only
//!    when the unit's own bound ends before the lease end ([`GateLease`] as
//!    a [`PassFence`]). A failed keep-alive marks the lease lost, and the
//!    pass stops at its next unit.
//!
//! A `T` above the largest `idle_in_transaction_session_timeout` that the
//! server accepts ([`SERVER_IDLE_BOUND_MAX`]) cannot be set. The pass then
//! runs with no gate ([`UngatedCause::IdleBoundOutOfRange`]): a worker pool
//! keeps `T` in range for every accepted configuration, so only a pool with
//! no worker loops, whose `D` is `pool_timeout_seconds`, can reach it.
//!
//! The fence is best effort; correctness does not depend on it (each
//! recovery statement judges its rows again under its own locks, and the
//! on-demand recovery calls run the same steps with no gate). Its limits:
//! - A statement that reached the server before the gate ended can still
//!   run after it, next to the new holder.
//! - A freeze between the deadline check of a statement and its write to
//!   the socket lets that one statement out late.
//! - Two units run with no admission of their own:
//!   - The failure count of a workflow recovery candidate that failed
//!     (`record_candidate_failure`): one statement after the candidate, under
//!     the admission of the candidate. It ends at most `D` after the bound
//!     of the candidate: `D` past the lease, and `D - M` past the server
//!     bound. The count is written on the workflow row under its row lock,
//!     so a count of a new holder waits for it.
//!   - Each link of a parent advance after the first: the advance is
//!     admitted once, then runs up to `MAX_PARENT_ADVANCES` (33) links, each
//!     a transaction of its own within `D`. The advance is the same function
//!     that the completion of a task runs on every worker with no gate, so a
//!     link next to the pass of a new holder is its normal case.
//! - The admission and the start of a unit are not one instant: the task
//!   can start the unit up to `S` after its admission.
//! - A gate session that ends for another cause (a server restart, a cut
//!   network, a pooler) is seen at the next keep-alive, at most `K + E`
//!   later; until then the pass can run units next to a new holder.
//! - A host suspend is not counted by the monotonic clock: the lease can
//!   look valid after the resume, until the next keep-alive fails.

use std::convert::Infallible;
use std::future::Future;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use tokio::time::Instant;

use super::fence::{PassEnd, PassFence, PassPlace, PassUnit};
use crate::broker::core_rows::{column, one_row, query_in, StatementLog};
use crate::broker::BrokerError;
use crate::core::history::commands::DETACH_STATEMENT_TIMEOUT_MS;
use crate::core::history::maintenance::coverage::{LEAF_CREATE_LOCK_STEPS, LEAF_CREATE_LOCK_WAIT};
use crate::db::{
    CheckoutClass, CorePool, IsolationLevel, NotSentCause, ParameterType, PartitionDdlBound,
    RollbackOutcome, StatementFailure, Transaction, TypedStatement, WorkDeadline,
};

/// `K`: the interval from a keep-alive reply to the next keep-alive send.
/// The same cadence as the liveness probe of a worker.
pub(crate) const GATE_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(5);

/// `M`: the margin between the end of the lease on the client and the
/// earliest end of the gate on the server. It holds the network transit of
/// a statement from the client to the server.
pub(crate) const GATE_IDLE_MARGIN: Duration = Duration::from_secs(5);

/// `S`: the scheduling delay of the keeper that the bound tolerates. The
/// keeper runs in the task of the pass and is polled at each await of the
/// pass; the pass has no blocking section of seconds.
pub(crate) const GATE_CLIENT_SLACK: Duration = Duration::from_secs(1);

/// The largest idle bound that the server accepts: the largest value of
/// `idle_in_transaction_session_timeout`, an integer of milliseconds
/// (`INT_MAX`). A larger value fails the try-lock with 22023.
pub(crate) const SERVER_IDLE_BOUND_MAX: Duration = Duration::from_millis(2_147_483_647);

/// The fewest connections of the pool with which a pass takes its gate: the
/// gate transaction holds one connection while the pass body checks out
/// another (Python `_reaper_gate_enabled`, `parent_pool_size >= 2`).
const GATED_PASS_MIN_CONNECTIONS: u32 = 2;

/// `pg_try_advisory_xact_lock` on a gate key, and the idle bound of the
/// gate transaction (`$2`, text, in milliseconds). `set_config(..., true)`
/// is transaction-local, as `SET LOCAL`: the rollback of a busy try undoes
/// it, and it overrides a role or provider default for this transaction
/// only.
static GATE_TRY_LOCK: TypedStatement = TypedStatement::new(
    "reaper_gate_try_lock",
    "SELECT pg_try_advisory_xact_lock($1) AS acquired, \
     set_config('idle_in_transaction_session_timeout', $2, true) AS idle_bound",
    &[ParameterType::Int8, ParameterType::Text],
);

/// The keep-alive of the gate transaction.
static GATE_KEEPALIVE: TypedStatement =
    TypedStatement::new("reaper_gate_keepalive", "SELECT 1", &[]);

/// Derive a fixed 64-bit advisory key from a label (first 8 bytes of SHA-256).
fn advisory_key_from(label: &[u8]) -> i64 {
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
    hasher.update(label);
    let digest = hasher.finalize();
    let mut bytes = [0u8; 8];
    bytes.copy_from_slice(&digest[..8]);
    i64::from_be_bytes(bytes)
}

/// Fixed advisory key for the cluster-wide reaper gate (distinct from the claim
/// key). Parity with horsies PR #101 7a3eb0d6.
pub(super) fn advisory_key_reaper() -> i64 {
    advisory_key_from(b"horsies:reaper:v1")
}

/// The timing of the gate of one reaper loop.
///
/// The server bound is `T = K + 2E + U + M + S`:
/// - `K` ([`GATE_KEEPALIVE_INTERVAL`]) and `2E`: keep-alive `k` is sent at
///   `s_k`, its reply comes by `s_k + E`, keep-alive `k + 1` is sent `K`
///   after that reply and reaches the server by `s_k + K + 2E`. So the gate
///   session of a live holder is idle for less than `K + 2E`.
/// - `U`: the fence admits a unit while `now + U <= s_k + T - M`, and `now`
///   reaches `s_k + K + 2E` before the next reply. The longest unit of the
///   pass must fit after that. Every unit of the pass is bounded by `D` or
///   by a fixed term on top of it, so `U` is `D + 10 s` (a partition leaf
///   creation) on a worker pool; `pool_timeout_seconds` is not a term.
/// - `M` ([`GATE_IDLE_MARGIN`]): the lease ends `M` before the server can
///   end the gate, so a statement of an admitted unit reaches the server
///   before the gate ends when its transit is under `M`.
/// - `S` ([`GATE_CLIENT_SLACK`]): the scheduling delay of the keeper.
///
/// `E` is `min(D, K)`: a keep-alive is one `SELECT 1` and needs no unit of
/// the runner heartbeat interval `D`. A keep-alive slower than `E` loses
/// the gate. The try-lock also runs within `E`, so the first lease window
/// holds the same bound as the later ones; a try-lock slower than `E`
/// skips the interval.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct GateTiming {
    /// `K`.
    pub(crate) keepalive_interval: Duration,
    /// `E`.
    pub(crate) keepalive_bound: Duration,
    /// The bound of each class of unit of the pass; `U` is the longest.
    pub(crate) unit_bounds: PassUnitBounds,
    /// `M`.
    pub(crate) margin: Duration,
    /// `S`.
    pub(crate) slack: Duration,
    /// `I`: the interval of the reaper loop.
    pub(crate) check_interval: Duration,
}

impl GateTiming {
    /// The timing of a reaper loop with `check_interval` on `pool`, the pool
    /// of its gate: `D` is the unit bound of the worker parent on the pool,
    /// and `U` the longest unit of a pass on it ([`PassUnitBounds::longest`]).
    pub(crate) fn of_pool(pool: &CorePool, check_interval: Duration) -> GateTiming {
        let unit_bound = pool.worker_parent_work_bound();
        GateTiming {
            keepalive_interval: GATE_KEEPALIVE_INTERVAL,
            keepalive_bound: unit_bound.min(GATE_KEEPALIVE_INTERVAL),
            unit_bounds: PassUnitBounds {
                worker_parent_work: unit_bound,
                leaf_creation: pool
                    .leaf_creation_bound(LEAF_CREATE_LOCK_WAIT, LEAF_CREATE_LOCK_STEPS),
                detach_statement: detach_statement_bound(),
            },
            margin: GATE_IDLE_MARGIN,
            slack: GATE_CLIENT_SLACK,
            check_interval,
        }
    }

    /// `T`: the server bound on an idle gate transaction. Pure.
    pub(crate) fn idle_bound(self) -> Duration {
        self.keepalive_interval
            .saturating_add(self.keepalive_bound.saturating_mul(2))
            .saturating_add(self.unit_bounds.longest())
            .saturating_add(self.margin)
            .saturating_add(self.slack)
    }

    /// The end of the lease of a gate whose last statement was sent at
    /// `sent`: `sent + T - M`. Pure.
    fn lease_end_after(self, sent: Instant) -> Instant {
        sent + self.idle_bound().saturating_sub(self.margin)
    }

    /// `T + I`: a pass that holds the gate longer, or a run of busy
    /// intervals longer, is reported once. A frozen holder ends within `T`,
    /// so a longer run comes from a live holder with a long pass, or from a
    /// holder that sets no bound (an older build). Pure.
    pub(crate) fn report_after(self) -> Duration {
        self.idle_bound().saturating_add(self.check_interval)
    }

    /// This timing, when the server accepts its idle bound `T`. Pure.
    ///
    /// Errors: [`IdleBoundOutOfRange`] when `T` is above
    /// [`SERVER_IDLE_BOUND_MAX`].
    pub(crate) fn for_server(self) -> Result<ServerGateTiming, IdleBoundOutOfRange> {
        ServerIdleBound::of(self.idle_bound()).map(|_in_range| ServerGateTiming(self))
    }
}

/// A gate timing whose idle bound `T` the server accepts. Only
/// [`GateTiming::for_server`] builds it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ServerGateTiming(GateTiming);

impl ServerGateTiming {
    /// The timing. Pure.
    pub(crate) fn timing(self) -> GateTiming {
        self.0
    }

    /// The idle bound `T` that the try-lock sets. Pure.
    pub(crate) fn idle_bound(self) -> ServerIdleBound {
        ServerIdleBound(self.0.idle_bound())
    }
}

/// An idle bound of a gate transaction that the server accepts: at most
/// [`SERVER_IDLE_BOUND_MAX`]. Only [`ServerIdleBound::of`] and
/// [`ServerGateTiming::idle_bound`] build it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ServerIdleBound(Duration);

impl ServerIdleBound {
    /// `bound`, when the server accepts it. Pure.
    ///
    /// Errors: [`IdleBoundOutOfRange`] when `bound` is above
    /// [`SERVER_IDLE_BOUND_MAX`].
    pub(crate) fn of(bound: Duration) -> Result<ServerIdleBound, IdleBoundOutOfRange> {
        match bound <= SERVER_IDLE_BOUND_MAX {
            true => Ok(ServerIdleBound(bound)),
            false => Err(IdleBoundOutOfRange { idle_bound: bound }),
        }
    }

    /// The text of the setting: whole milliseconds, as `"<n>ms"`. Pure.
    fn setting(self) -> String {
        format!("{}ms", self.0.as_millis())
    }
}

/// An idle bound `T` that the server does not accept as
/// `idle_in_transaction_session_timeout`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error(
    "the idle bound {idle_bound:?} of the reaper gate is above {max:?}, the largest \
     idle_in_transaction_session_timeout that the server accepts",
    max = SERVER_IDLE_BOUND_MAX
)]
pub(crate) struct IdleBoundOutOfRange {
    pub(crate) idle_bound: Duration,
}

/// The bound of each class of unit of a pass on one pool. The main pool and
/// the session-work pool of a worker carry the same declared value: the
/// runner heartbeat interval.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PassUnitBounds {
    /// A unit of the worker parent (`D`): every recovery statement, the
    /// client family read and the class coverage read of the reaper.
    pub(crate) worker_parent_work: Duration,
    /// One attempt of a partition leaf creation: its lock waits and `D`.
    pub(crate) leaf_creation: Duration,
    /// The detach statement of a partition leaf: its server statement
    /// timeout and the end of a statement after its deadline.
    pub(crate) detach_statement: Duration,
}

impl PassUnitBounds {
    /// The bound of a unit of the class `unit`. Pure.
    pub(crate) fn of(self, unit: PassUnit) -> Duration {
        match unit {
            PassUnit::WorkerParentWork => self.worker_parent_work,
            PassUnit::LeafCreation => self.leaf_creation,
            PassUnit::DetachStatement => self.detach_statement,
        }
    }

    /// `U`: the longest bound of a unit of the pass. Pure.
    pub(crate) fn longest(self) -> Duration {
        self.worker_parent_work
            .max(self.leaf_creation)
            .max(self.detach_statement)
    }
}

/// The bound of the detach statement of a partition leaf in a pruning pass.
pub(crate) fn detach_statement_bound() -> Duration {
    PartitionDdlBound::ServerStatementTimeout(Duration::from_millis(DETACH_STATEMENT_TIMEOUT_MS))
        .unit()
}

/// Why the fence of a gated pass refuses a unit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FenceRefusal {
    /// A keep-alive failed: the gate session may be gone.
    KeepaliveFailed,
    /// The unit does not end before the lease: no keep-alive reply moved the
    /// lease in time (a holder that was stopped, or a starved keeper).
    LeaseEnded,
}

/// The state of a lease.
#[derive(Debug, Clone)]
enum LeaseState {
    /// The gate is held, and units that end before this instant are
    /// admitted.
    HeldUntil(Instant),
    /// A keep-alive failed with this failure; no unit is admitted.
    Lost(Arc<StatementFailure>),
}

/// What the keeper and the fence share.
#[derive(Debug)]
struct LeaseRecord {
    state: LeaseState,
    place: PassPlace,
}

/// The lease of a held gate, shared by the keeper and the fence of the pass,
/// with the bound of each class of unit of the pass. The keeper and the pass
/// run in one task; the lock is never held across an await.
#[derive(Debug)]
pub(crate) struct GateLease {
    record: Mutex<LeaseRecord>,
    unit_bounds: PassUnitBounds,
}

impl GateLease {
    /// A lease held until `end`, at the start of a pass with `unit_bounds`.
    fn held_until(end: Instant, unit_bounds: PassUnitBounds) -> GateLease {
        GateLease {
            record: Mutex::new(LeaseRecord {
                state: LeaseState::HeldUntil(end),
                place: PassPlace::Started,
            }),
            unit_bounds,
        }
    }

    /// The lease record. Each section under the lock is one read or one
    /// assignment, so a panic cannot leave a torn record, and a poisoned
    /// lock still holds a whole one.
    fn record(&self) -> std::sync::MutexGuard<'_, LeaseRecord> {
        self.record.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Moves the end of a held lease to `end`. A lost lease stays lost.
    fn renew(&self, end: Instant) {
        let mut record = self.record();
        match record.state {
            LeaseState::HeldUntil(_) => record.state = LeaseState::HeldUntil(end),
            LeaseState::Lost(_) => {}
        }
    }

    /// Marks the lease lost after the keep-alive failed with `failure`.
    fn lose(&self, failure: StatementFailure) {
        self.record().state = LeaseState::Lost(Arc::new(failure));
    }

    /// Where the pass is.
    fn place(&self) -> PassPlace {
        self.record().place
    }

    /// Whether a pass that ended with `end` at `now` kept its gate. A lease
    /// that ended before `now` is lost, as for a refused unit: the holder
    /// was frozen after its last unit, and the server may have ended the
    /// gate. Pure.
    fn outcome(&self, end: PassEnd<FenceRefusal>, now: Instant) -> Result<(), GateLoss> {
        match (&self.record().state, end) {
            (LeaseState::Lost(failure), _) => Err(GateLoss::KeepaliveFailed(Arc::clone(failure))),
            (LeaseState::HeldUntil(_), PassEnd::StoppedAt { .. }) => Err(GateLoss::LeaseEnded),
            (LeaseState::HeldUntil(lease_end), PassEnd::Completed) if *lease_end < now => {
                Err(GateLoss::LeaseEnded)
            }
            (LeaseState::HeldUntil(_), PassEnd::Completed) => Ok(()),
        }
    }
}

impl PassFence for GateLease {
    type Refusal = FenceRefusal;

    fn enter(&self, place: PassPlace) {
        self.record().place = place;
    }

    fn admit(&self, unit: PassUnit) -> Result<(), FenceRefusal> {
        let unit_end = Instant::now().checked_add(self.unit_bounds.of(unit));
        match (&self.record().state, unit_end) {
            (LeaseState::Lost(_), _) => Err(FenceRefusal::KeepaliveFailed),
            (LeaseState::HeldUntil(end), Some(unit_end)) if unit_end <= *end => Ok(()),
            (LeaseState::HeldUntil(_), _) => Err(FenceRefusal::LeaseEnded),
        }
    }
}

/// Why a gated pass lost its gate.
#[derive(Debug, Clone)]
pub(crate) enum GateLoss {
    /// A keep-alive failed with this failure; the gate transaction was
    /// discarded.
    KeepaliveFailed(Arc<StatementFailure>),
    /// The lease ended with no keep-alive reply: the fence refused a unit, or
    /// the pass completed after the lease end. The gate transaction was
    /// discarded.
    LeaseEnded,
}

impl std::fmt::Display for GateLoss {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            GateLoss::KeepaliveFailed(failure) => {
                write!(formatter, "the keep-alive failed: {failure}")
            }
            GateLoss::LeaseEnded => formatter.write_str("the lease ended with no keep-alive reply"),
        }
    }
}

/// How one interval of a periodic pass ran under its cluster-wide gate.
#[derive(Debug)]
pub(crate) enum GatedPass {
    /// The gate was held for the pass; its transaction ended after the pass.
    Held,
    /// Another worker holds the gate this interval: the pass did not run.
    Busy,
    /// The gate could not be taken (no connection, or its statement failed):
    /// the pass did not run. The cause is logged.
    Unavailable,
    /// The pass ran with no gate ([`GateMode::Ungated`]).
    Ungated,
    /// The pass lost its gate; it ended with `end`, and its gate transaction
    /// was discarded, so the server ends it.
    Lost {
        loss: GateLoss,
        end: PassEnd<FenceRefusal>,
    },
}

/// Whether a pass on a pool takes the gate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum GateMode {
    /// The pass takes the gate first, with this timing.
    Gated(ServerGateTiming),
    /// The pass runs with no gate. SKIP LOCKED keeps an ungated pass correct
    /// (just possibly duplicated): the gate only removes the overlap of
    /// passes.
    Ungated(UngatedCause),
}

/// Why a pass runs with no gate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum UngatedCause {
    /// The pool has fewer than [`GATED_PASS_MIN_CONNECTIONS`] connections:
    /// the gate would hold its only connection while the pass body waits for
    /// a second one. Parity with horsies PR #101 4a7344ec.
    SingleConnection,
    /// The server does not accept the idle bound `T` of the pool: a pool
    /// with no worker loops, whose `D` is a large `pool_timeout_seconds`.
    IdleBoundOutOfRange(IdleBoundOutOfRange),
}

/// The gate mode of a pass on `pool` with `timing`. Pure.
pub(crate) fn gate_mode(pool: &CorePool, timing: GateTiming) -> GateMode {
    match (
        pool.sizing().size() < GATED_PASS_MIN_CONNECTIONS,
        timing.for_server(),
    ) {
        (true, _) => GateMode::Ungated(UngatedCause::SingleConnection),
        (false, Err(out_of_range)) => {
            GateMode::Ungated(UngatedCause::IdleBoundOutOfRange(out_of_range))
        }
        (false, Ok(server_timing)) => GateMode::Gated(server_timing),
    }
}

/// Run the pass that `pass` builds under the gate `key`: a
/// transaction-scoped advisory lock held by its own transaction on a
/// connection of `pool`, checked out as reserved work
/// ([`CheckoutClass::Reserved`]). The caller has checked [`gate_mode`]:
/// `server_timing` is its timing.
///
/// Xact scoping keeps acquire and release on one server backend under
/// PgBouncer transaction pooling. The lock ends with the gate transaction:
/// at its commit after a pass that kept the gate, at its rollback when the
/// gate is busy, and when the server closes a discarded connection.
///
/// While the pass runs, the keeper of `server_timing` sends the keep-alives on the
/// gate transaction; the pass gets the lease as its fence. The pass and the
/// keeper run in this task (`select!` on the pass first): when the pass
/// ends, the keeper is dropped, and a keep-alive in flight discards the gate
/// connection, which ends the gate on the server.
///
/// `pass` is called only when the gate is taken. A failure to take the gate
/// (the checkout and `BEGIN` within `D`, the try-lock within `E`) is logged
/// as a warning, and the interval is skipped ([`GatedPass::Unavailable`]).
/// A pass that ends with a lost lease returns [`GatedPass::Lost`]; the
/// caller reports it.
pub(crate) async fn run_under_gate<P, Fut>(
    pool: &CorePool,
    log: StatementLog,
    key: i64,
    server_timing: ServerGateTiming,
    pass: P,
) -> GatedPass
where
    P: FnOnce(Arc<GateLease>) -> Fut,
    Fut: Future<Output = PassEnd<FenceRefusal>>,
{
    let timing = server_timing.timing();
    // One unit takes the gate: the checkout, BEGIN, and the rollback when
    // the gate is busy. The try-lock is the first keep-alive: it runs within
    // `E`, so its reply starts the lease with the bound of a keep-alive.
    let deadline = pool.worker_parent_work_deadline();
    let mut connection = match pool
        .checkout_before(CheckoutClass::Reserved, deadline)
        .await
    {
        Ok(connection) => connection,
        Err(error) => return unavailable(&error),
    };
    let mut gate = match connection
        .begin(IsolationLevel::ServerDefault, deadline)
        .await
    {
        Ok(gate) => gate,
        Err(error) => return unavailable(&error),
    };
    let sent = Instant::now();
    let try_lock_deadline = WorkDeadline::gate_keepalive(timing.keepalive_bound);
    match try_gate_lock(
        &mut gate,
        log,
        key,
        server_timing.idle_bound(),
        try_lock_deadline,
    )
    .await
    {
        Ok(true) => {}
        Ok(false) => {
            end_gate(gate, deadline).await;
            return GatedPass::Busy;
        }
        Err(error) => {
            tracing::warn!(
                %error,
                "periodic-pass advisory gate failed: {error}; skipping interval",
            );
            end_gate(gate, deadline).await;
            return GatedPass::Unavailable;
        }
    }
    let lease = Arc::new(GateLease::held_until(
        timing.lease_end_after(sent),
        timing.unit_bounds,
    ));
    let end = {
        let pass = pass(Arc::clone(&lease));
        let keeper = keep_gate(&mut gate, log, &lease, timing, Instant::now());
        tokio::select! {
            biased;
            end = pass => end,
            never = keeper => match never {},
        }
    };
    match lease.outcome(end, Instant::now()) {
        Ok(()) => {
            release_kept_gate(gate, pool).await;
            GatedPass::Held
        }
        Err(loss) => {
            // A transaction dropped while open discards its connection; the
            // server ends the transaction and the gate when the socket closes.
            drop(gate);
            GatedPass::Lost { loss, end }
        }
    }
}

/// Logs a gate connection that could not be had, and skips the interval.
fn unavailable(error: &dyn std::fmt::Display) -> GatedPass {
    tracing::warn!(
        %error,
        "periodic-pass gate connection unavailable: {error}; skipping interval",
    );
    GatedPass::Unavailable
}

/// One try of the gate `key` in the gate transaction, within `deadline`,
/// which also sets the idle bound of the transaction to `idle_bound`:
/// whether this transaction now holds the gate.
///
/// Errors: the statement's [`BrokerError::Statement`], or
/// [`BrokerError::RowDecode`] for a reply that is not one row with the
/// boolean `acquired`.
pub(super) async fn try_gate_lock(
    gate: &mut Transaction<'_>,
    log: StatementLog,
    key: i64,
    idle_bound: ServerIdleBound,
    deadline: WorkDeadline,
) -> Result<bool, BrokerError> {
    let statement = &GATE_TRY_LOCK;
    let idle_bound_ms = idle_bound.setting();
    let bound = statement.bind().value(&key).value(&idle_bound_ms).finish();
    let rows = query_in(gate, log, &bound, deadline).await?;
    let acquired: bool = column(&one_row(rows, statement)?, statement, "acquired")?;
    Ok(acquired)
}

/// Ends a gate transaction that does not hold the gate, or whose lock
/// statement failed, within the `deadline` of the unit that took it. A
/// failed rollback discards the connection; the server ends the transaction
/// when the socket closes.
async fn end_gate(gate: Transaction<'_>, deadline: WorkDeadline) {
    let _ended: RollbackOutcome = gate.rollback(deadline).await;
}

/// Commits the gate transaction of a pass that kept its gate, which releases
/// the gate. The release is a unit of its own on the held connection: its
/// deadline starts now. A commit that was not sent because a keep-alive was
/// cut at the end of the pass leaves a discarded connection; the server
/// ends the transaction when the socket closes.
async fn release_kept_gate(gate: Transaction<'_>, pool: &CorePool) {
    match gate.commit(pool.worker_parent_work_deadline()).await {
        Ok(()) => {}
        Err(StatementFailure::NotSent {
            cause: NotSentCause::ConnectionDiscarded,
            ..
        }) => tracing::debug!(
            "the reaper gate connection was discarded by a keep-alive in flight at the end of \
             the pass; the gate frees when the connection closes",
        ),
        Err(error) => tracing::warn!(
            %error,
            "periodic-pass gate commit failed: {error}; lock frees when the connection closes",
        ),
    }
}

/// The keeper of a held gate: every `K` of `timing`, one `SELECT 1` on
/// `gate` within `E`. A reply renews `lease` from the send instant; a
/// failure marks it lost, and the keeper sends nothing more. It reports a
/// pass that holds the gate past `T + I` since `held_since` once, at WARN,
/// with the place of the pass. It never ends; the caller drops it when the
/// pass ends.
async fn keep_gate(
    gate: &mut Transaction<'_>,
    log: StatementLog,
    lease: &GateLease,
    timing: GateTiming,
    held_since: Instant,
) -> Infallible {
    let mut long_pass = LongPassReport::NotReported;
    loop {
        tokio::time::sleep(timing.keepalive_interval).await;
        let sent = Instant::now();
        let deadline = WorkDeadline::gate_keepalive(timing.keepalive_bound);
        match query_in(gate, log, &GATE_KEEPALIVE.bind().finish(), deadline).await {
            Ok(_reply) => lease.renew(timing.lease_end_after(sent)),
            Err(failure) => {
                lease.lose(failure);
                return std::future::pending::<Infallible>().await;
            }
        }
        let held_for = held_since.elapsed();
        let (report, event) = long_pass.after_keepalive(held_for, timing.report_after());
        long_pass = report;
        match event {
            LongPassEvent::Nothing => {}
            LongPassEvent::PastBound => tracing::warn!(
                held_for_ms = u64::try_from(held_for.as_millis()).unwrap_or(u64::MAX),
                bound_ms = u64::try_from(timing.report_after().as_millis()).unwrap_or(u64::MAX),
                place = %lease.place(),
                "this worker's reaper pass has held the cluster-wide reaper gate for {held_for:?}, \
                 past {:?}, and is at {}; no other worker runs a reaper pass until it ends",
                timing.report_after(),
                lease.place(),
            ),
        }
    }
}

/// Whether the keeper reported the long pass of its holder.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LongPassReport {
    NotReported,
    Reported,
}

/// What one keep-alive of a long pass reports.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LongPassEvent {
    Nothing,
    /// The pass holds the gate past its report bound: one WARN.
    PastBound,
}

impl LongPassReport {
    /// The report after a keep-alive of a pass that has held the gate for
    /// `held_for`, with the report bound `bound`: one `PastBound` per pass.
    /// Pure.
    pub(crate) fn after_keepalive(
        self,
        held_for: Duration,
        bound: Duration,
    ) -> (LongPassReport, LongPassEvent) {
        match (self, held_for >= bound) {
            (LongPassReport::NotReported, true) => {
                (LongPassReport::Reported, LongPassEvent::PastBound)
            }
            (LongPassReport::NotReported, false) => {
                (LongPassReport::NotReported, LongPassEvent::Nothing)
            }
            (LongPassReport::Reported, _) => (LongPassReport::Reported, LongPassEvent::Nothing),
        }
    }
}

/// How the gate went for this worker in one interval, for its busy run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum IntervalGate {
    /// Another session held the gate.
    Busy,
    /// This worker ran a pass (held, ungated, or lost during the pass).
    Ran,
    /// The gate could not be tried: the run of busy intervals goes on
    /// unchanged.
    NotTried,
}

impl IntervalGate {
    /// The interval of `gated`. Pure.
    pub(crate) fn of(gated: &GatedPass) -> IntervalGate {
        match gated {
            GatedPass::Busy => IntervalGate::Busy,
            GatedPass::Held | GatedPass::Ungated | GatedPass::Lost { .. } => IntervalGate::Ran,
            GatedPass::Unavailable => IntervalGate::NotTried,
        }
    }
}

/// The reaper loop's memory of a run of busy intervals.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BusyRun {
    /// The last interval that tried the gate was not busy.
    Free,
    /// Busy since `since`.
    Busy { since: Instant, report: BusyReport },
}

/// Whether a busy run was reported.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BusyReport {
    NotReported,
    Reported,
}

/// What one interval of a busy run reports.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BusyEvent {
    Nothing,
    /// The run passed its report bound after `busy_for`: one INFO and one
    /// count of `horsies.recovery.gate.busy_past_bound`.
    PastBound {
        busy_for: Duration,
    },
    /// A reported run ended after `busy_for`: one INFO.
    FreeAgain {
        busy_for: Duration,
    },
}

impl BusyRun {
    /// The run after an interval that ended `now` with `interval`, with the
    /// report bound `bound`. Pure.
    pub(crate) fn after_interval(
        self,
        interval: IntervalGate,
        now: Instant,
        bound: Duration,
    ) -> (BusyRun, BusyEvent) {
        match (self, interval) {
            (run, IntervalGate::NotTried) => (run, BusyEvent::Nothing),
            (BusyRun::Free, IntervalGate::Busy) => (
                BusyRun::Busy {
                    since: now,
                    report: BusyReport::NotReported,
                },
                BusyEvent::Nothing,
            ),
            (BusyRun::Free, IntervalGate::Ran) => (BusyRun::Free, BusyEvent::Nothing),
            (BusyRun::Busy { since, report }, IntervalGate::Busy) => {
                let busy_for = now.saturating_duration_since(since);
                match (report, busy_for >= bound) {
                    (BusyReport::NotReported, true) => (
                        BusyRun::Busy {
                            since,
                            report: BusyReport::Reported,
                        },
                        BusyEvent::PastBound { busy_for },
                    ),
                    (BusyReport::NotReported, false) | (BusyReport::Reported, _) => {
                        (BusyRun::Busy { since, report }, BusyEvent::Nothing)
                    }
                }
            }
            (BusyRun::Busy { since, report }, IntervalGate::Ran) => match report {
                BusyReport::Reported => (
                    BusyRun::Free,
                    BusyEvent::FreeAgain {
                        busy_for: now.saturating_duration_since(since),
                    },
                ),
                BusyReport::NotReported => (BusyRun::Free, BusyEvent::Nothing),
            },
        }
    }
}

#[cfg(test)]
#[path = "gate_tests.rs"]
mod tests;
