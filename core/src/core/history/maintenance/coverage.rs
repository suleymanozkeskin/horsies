//! Startup and periodic owner for coverage plus reader publication.

use std::num::NonZeroU32;
use std::time::Duration;

use chrono::{DateTime, Utc};

use crate::broker::core_rows::{one_row, query_in, query_on, scalar, StatementLog};

use crate::core::history::ddl::classes::DEFAULT_RETENTION_DAYS;
use crate::core::history::errors::HistoryError;
use crate::core::history::names::HEARTBEAT_CLASS_KEY;
use crate::core::history::outcomes::LeafCreation;
use crate::core::history::periods::RetentionDays;
use crate::core::history::reads::publisher::publish_readers_in;
use crate::db::{
    CheckoutClass, CorePool, IsolationLevel, NotSentCause, PooledConnection, RollbackOutcome,
    StatementFailure, Transaction, TypedStatement, WorkDeadline,
};

use crate::worker::recovery::fence::{Fenced, PassFence, PassUnit, Unfenced};

pub use super::coverage_functions::CoverageRequest;
use super::coverage_functions::{
    create_heartbeat_leaf, create_history_leaf, probe_coverage, register_retention_classes,
    CoverageProbe, DamagedHeartbeatLeaf, DamagedHistoryLeaf, COVERAGE_PROBE, CREATE_HEARTBEAT_LEAF,
    CREATE_HISTORY_LEAF, REGISTER_CLASSES,
};

/// How far the history leaves reach (Python `HistoryCoverage`).
///
/// Serialized as the worker health payload form: `{"kind": "FOREVER"}` or
/// `{"kind": "UNTIL", "at": <RFC 3339 instant>}`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(tag = "kind", rename_all = "SCREAMING_SNAKE_CASE")]
pub enum HistoryCoverage {
    /// No history class has an end of coverage: only the forever class has
    /// leaves, and its leaf has an open upper bound.
    Forever,
    /// The first instant at which a history class has no leaf: the earliest,
    /// over the classes with daily leaves, of the upper bound of each
    /// class's newest leaf.
    Until { at: DateTime<Utc> },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CoverageEnsured {
    /// The history leaves that the pass created where none was cataloged.
    pub created_history_leaves: u64,
    /// The heartbeat leaves that the pass created where none was cataloged.
    pub created_heartbeat_leaves: u64,
    pub republished: bool,
    pub heartbeat_covered_now: bool,
    pub history_covered_through: HistoryCoverage,
    pub heartbeats_covered_through: DateTime<Utc>,
    pub absent_leaves: Vec<String>,
    /// The history and heartbeat leaves, in repair order, that the catalog
    /// recorded as attached, whose relation was gone, and that the pass
    /// created again ([`LeafCreation::RecreatedAfterLoss`]). The rows that
    /// they held are lost; `horsies_task_history_leaf_losses` keeps a row
    /// for each. Not counted in the two counts of created leaves.
    pub recreated_lost_leaves: Vec<String>,
}

/// The step at which a coverage pass stopped ([`CoverageEnsureFailed`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CoverageFailureStage {
    /// A gated pass found the coverage gate held by another pass, and the
    /// probe after it found the set damaged. The pass repaired nothing.
    CoverageGateBusy,
    /// The registered retention classes were not conformant after the
    /// registration was written.
    VerifyRegistration,
    /// A leaf of the repair failed, or the final probe still found damage.
    EnsureLeafCoverage,
}

impl CoverageFailureStage {
    /// The stage as the outcome record of a client names it, for example
    /// `coverage_gate_busy`.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::CoverageGateBusy => "coverage_gate_busy",
            Self::VerifyRegistration => "verify_registration",
            Self::EnsureLeafCoverage => "ensure_leaf_coverage",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CoverageEnsureFailed {
    pub stage: CoverageFailureStage,
    pub class_key: Option<String>,
    pub refusal: String,
    pub heartbeat_covered_now: bool,
    pub absent_leaves: Vec<String>,
    /// The lost leaves that the pass created again before it stopped, as
    /// [`CoverageEnsured::recreated_lost_leaves`]. Empty when the pass
    /// stopped before the leaf repair.
    ///
    /// A pass whose fence (the reaper gate) refuses a unit during the leaf
    /// repair ends with neither outcome, so the names of the leaves that it
    /// created again before the refusal are not in the health of the pass.
    /// Their loss rows stay committed, and each recreation logged its
    /// warning.
    pub recreated_lost_leaves: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CoverageOutcome {
    Ensured(CoverageEnsured),
    Failed(CoverageEnsureFailed),
}

impl CoverageOutcome {
    pub fn heartbeat_covered_now(&self) -> bool {
        match self {
            Self::Ensured(outcome) => outcome.heartbeat_covered_now,
            Self::Failed(outcome) => outcome.heartbeat_covered_now,
        }
    }
}

/// The verdict of the startup coverage ([`startup_verdict`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StartupCoverageOutcome {
    /// A heartbeat leaf covers the present instant: the start goes on.
    Ready(CoverageOutcome),
    /// Another pass holds the coverage gate, and no heartbeat leaf covers
    /// the present instant. The condition can clear: the other pass creates
    /// the leaves and releases the gate, so the start runs the gated pass
    /// again after a backoff.
    GateBusy(CoverageEnsureFailed),
    /// The heartbeat leaf `leaf_name` answered `BUSY` on each of its tries
    /// (`LEAF_BUSY_ATTEMPTS`; another session held the leaf lock or a lock of
    /// its DDL), and no heartbeat leaf covers the present instant.
    /// The condition can clear: the other session ends its transaction, so
    /// the start runs the gated pass again after a backoff.
    HeartbeatLeafBusy { leaf_name: String },
    /// No heartbeat leaf covers the present instant, for a cause that no
    /// retry clears: the leaf function refused a heartbeat leaf (a conflict
    /// between the catalog and the relations), the registration is not
    /// conformant, or the final probe still finds damage that the pass
    /// tried. The start is refused.
    Refused(CoverageOutcome),
}

/// Why the heartbeat leaves of one repair round stopped at one leaf.
#[derive(Debug)]
pub(crate) enum HeartbeatLeafStop {
    /// The leaf answered `BUSY` on each of its [`LEAF_BUSY_ATTEMPTS`] tries:
    /// another session held the leaf lock or a lock of its DDL. Can clear.
    Busy { leaf_name: String },
    /// The checkout, a statement, the commit or the row of the leaf
    /// transaction failed. The error's own rule says whether it can clear.
    Failed(HistoryError),
    /// The leaf function refused the leaf: the catalog and the relations do
    /// not agree (a catalog conflict, an absent class, an interval that does
    /// not match). No retry clears it.
    Refused(LeafCreation),
}

impl HeartbeatLeafStop {
    /// The text of the stop among the failures of a round: the debug form
    /// of the leaf answer, or the error text. Pure.
    fn detail(&self) -> String {
        match self {
            Self::Busy { leaf_name } => format!("Busy {{ leaf_name: {leaf_name:?} }}"),
            Self::Failed(error) => error.to_string(),
            Self::Refused(answer) => format!("{answer:?}"),
        }
    }
}

/// How the heartbeat leaves of a coverage pass ended.
#[derive(Debug, Default)]
pub(crate) enum HeartbeatRepair {
    /// No heartbeat leaf stopped the pass: the pass tried none, or each one
    /// that it tried was created, verified or repaired.
    #[default]
    NoStop,
    /// A heartbeat leaf of the last repair round stopped the heartbeat
    /// leaves of that round.
    Stopped(HeartbeatLeafStop),
}

/// One coverage pass: its outcome, and how its heartbeat leaves ended. The
/// startup verdict ([`startup_verdict`]) reads both.
#[derive(Debug)]
pub(crate) struct CoveragePass {
    pub(crate) outcome: CoverageOutcome,
    pub(crate) heartbeats: HeartbeatRepair,
}

impl CoveragePass {
    /// A pass that repaired no heartbeat leaf, with `outcome`.
    fn without_heartbeat_stop(outcome: CoverageOutcome) -> Self {
        Self {
            outcome,
            heartbeats: HeartbeatRepair::NoStop,
        }
    }
}

/// The default period and every declared period, each once, in day order.
pub(crate) fn registered_periods(declared_periods: &[RetentionDays]) -> Vec<RetentionDays> {
    let mut periods: Vec<RetentionDays> = declared_periods
        .iter()
        .copied()
        .chain(std::iter::once(DEFAULT_RETENTION_DAYS))
        .collect();
    periods.sort_unstable();
    periods.dedup();
    periods
}

/// Tries of one damaged leaf whose creation answers `Busy` (Python
/// `_LEAF_MAINTENANCE_ATTEMPTS`).
const LEAF_BUSY_ATTEMPTS: u32 = 3;
const LEAF_BUSY_BACKOFF_MS: u64 = 25;

/// The longest wait for one lock in a leaf creation:
/// `horsies_create_partition_leaf` runs with `SET lock_timeout TO '2s'`
/// (0008_history_maintenance_functions.sql, and its replacement in
/// 1030_history_leaf_losses.sql), which applies to each lock it waits for,
/// and answers `BUSY` at the first one that is not granted.
pub(crate) const LEAF_CREATE_LOCK_WAIT: Duration = Duration::from_secs(2);

/// The most locks that one call of `horsies_create_partition_leaf` waits for
/// in sequence. The create path waits for three: `CREATE TABLE ... PARTITION
/// OF`, the catalog `INSERT` (KEY SHARE on the class row) and
/// `horsies_publish_history_readers`. The path that creates a lost leaf
/// again waits for two more before them: the `INSERT` of the loss row and
/// the `DELETE` of the old catalog row: five. The repair path waits for two
/// per damaged index (the `ALTER INDEX ... RENAME` and the `DROP INDEX`),
/// and a history leaf has two indexes: four. The constant is the larger
/// count, five. The unit tests pin each number to the SQL text of the
/// newest definition of the function.
pub(crate) const LEAF_CREATE_LOCK_STEPS: NonZeroU32 = match NonZeroU32::new(5) {
    Some(steps) => steps,
    None => panic!("the lock steps of a leaf creation are non-zero"),
};

/// The fewest connections of the session-work pool with which a gated pass
/// takes the coverage gate: the gate transaction holds one connection, and
/// the repair needs another (Python `coverage_gate_enabled`).
const GATED_PASS_MIN_CONNECTIONS: u32 = 2;

/// `pg_try_advisory_xact_lock` on the coverage gate (Python
/// `try_lock_coverage_for_transaction`, the same key).
static COVERAGE_GATE_TRY_LOCK: TypedStatement = TypedStatement::new(
    "coverage_gate_try_lock",
    "SELECT pg_try_advisory_xact_lock(hashtextextended('horsies:partition-coverage:v1', 1601))",
    &[],
);

/// Why a fenced run stopped before its value: the fence refused a unit, or
/// a unit failed. Internal to the fenced runs of maintenance.
#[derive(Debug)]
pub(crate) enum Halt<R> {
    /// The fence refused a unit with `R`; the unit did not run.
    Refused(R),
    /// A unit failed.
    Failed(HistoryError),
}

impl<R> From<HistoryError> for Halt<R> {
    fn from(error: HistoryError) -> Self {
        Self::Failed(error)
    }
}

/// Asks `fence` to admit a unit of the class `unit`, to run next. Reads the
/// monotonic clock.
///
/// Errors: [`Halt::Refused`] when the fence refuses the unit.
pub(crate) fn admit_unit<F: PassFence>(fence: &F, unit: PassUnit) -> Result<(), Halt<F::Refusal>> {
    fence.admit(unit).map_err(Halt::Refused)
}

/// The end of a fenced run as the result of its public form: a refusal is
/// [`Fenced::Stopped`], a failure is the error. Pure.
pub(crate) fn into_fenced<T, R>(result: Result<T, Halt<R>>) -> Result<Fenced<T, R>, HistoryError> {
    match result {
        Ok(value) => Ok(Fenced::Ran(value)),
        Err(Halt::Refused(refusal)) => Ok(Fenced::Stopped(refusal)),
        Err(Halt::Failed(error)) => Err(error),
    }
}

/// The reverse of [`into_fenced`]. Pure.
pub(crate) fn from_fenced<T, R>(result: Result<Fenced<T, R>, HistoryError>) -> Result<T, Halt<R>> {
    match result {
        Ok(Fenced::Ran(value)) => Ok(value),
        Ok(Fenced::Stopped(refusal)) => Err(Halt::Refused(refusal)),
        Err(error) => Err(Halt::Failed(error)),
    }
}

async fn retry_busy_leaf(attempt: u32) {
    let jitter_ms = rand::random::<u64>() % LEAF_BUSY_BACKOFF_MS;
    let backoff_ms = LEAF_BUSY_BACKOFF_MS * u64::from(attempt) + jitter_ms;
    tokio::time::sleep(std::time::Duration::from_millis(backoff_ms)).await;
}

/// Checks out a session-work connection for a unit of maintenance work
/// (coverage and pruning) whose first statement is `first` and whose
/// deadline is `deadline`, built by the caller before this checkout. The
/// reaper's maintenance runs on the reserve ([`CheckoutClass::Reserved`]),
/// as the reaper's recovery statements do; on a pool with no reserve the
/// class changes nothing.
///
/// Errors: the failed checkout as `first`'s `NotSent`.
pub(crate) async fn maintenance_connection(
    pool: &CorePool,
    first: &TypedStatement,
    deadline: WorkDeadline,
) -> Result<PooledConnection, HistoryError> {
    pool.checkout_before(CheckoutClass::Reserved, deadline)
        .await
        .map_err(|cause| {
            HistoryError::Statement(StatementFailure::NotSent {
                statement: first.name(),
                cause: NotSentCause::Checkout(cause),
            })
        })
}

/// The leaf that one leaf transaction serves.
#[derive(Clone, Copy)]
enum DamagedLeaf<'a> {
    History(&'a DamagedHistoryLeaf),
    Heartbeat(&'a DamagedHeartbeatLeaf),
}

/// One expected leaf in its own transaction: one call of
/// `horsies_create_history_leaf` or `horsies_create_heartbeat_leaf` (Python
/// `_maintain_history_leaf`, `_maintain_heartbeat_leaf`). `Busy` is retried
/// [`LEAF_BUSY_ATTEMPTS`] times; the transaction ends and the connection
/// goes back to the pool before each retry delay. Each attempt is one unit
/// of partition DDL: its checkout, `BEGIN`, the call and `COMMIT` share the
/// deadline of a leaf creation ([`LEAF_CREATE_LOCK_STEPS`] lock waits of
/// [`LEAF_CREATE_LOCK_WAIT`] each, and the work bound of the pool), so the
/// server answers `BUSY` before the client deadline. The fence admits each
/// attempt ([`PassUnit::LeafCreation`]) after the retry delay, so a refused
/// attempt leaves no connection held.
///
/// Errors: [`Halt::Refused`] when the fence refuses an attempt; the
/// attempts before it ended. [`Halt::Failed`] when the checkout, `BEGIN`,
/// the call or `COMMIT` failed ([`HistoryError::Statement`]; nothing of
/// this leaf committed, except after `OutcomeUnknown` at `COMMIT`), or the
/// row breaks the function's contract.
async fn maintain_leaf_under<F: PassFence>(
    pool: &CorePool,
    log: StatementLog,
    leaf: DamagedLeaf<'_>,
    fence: &F,
) -> Result<LeafCreation, Halt<F::Refusal>> {
    let mut attempt: u32 = 1;
    loop {
        admit_unit(fence, PassUnit::LeafCreation)?;
        let outcome = leaf_creation_attempt(pool, log, leaf).await?;
        match outcome {
            LeafCreation::Busy { .. } if attempt < LEAF_BUSY_ATTEMPTS => {
                retry_busy_leaf(attempt).await;
                attempt += 1;
            }
            outcome => return Ok(outcome),
        }
    }
}

/// One attempt of [`maintain_leaf_under`]: one unit of partition DDL on its
/// own connection, which goes back to the pool when the attempt ends.
///
/// Errors: as [`maintain_leaf_under`], without the refusal.
async fn leaf_creation_attempt(
    pool: &CorePool,
    log: StatementLog,
    leaf: DamagedLeaf<'_>,
) -> Result<LeafCreation, HistoryError> {
    let first = match leaf {
        DamagedLeaf::History(_) => &CREATE_HISTORY_LEAF,
        DamagedLeaf::Heartbeat(_) => &CREATE_HEARTBEAT_LEAF,
    };
    let deadline = pool.leaf_creation_deadline(LEAF_CREATE_LOCK_WAIT, LEAF_CREATE_LOCK_STEPS);
    let mut connection = maintenance_connection(pool, first, deadline).await?;
    let mut transaction = connection
        .begin(IsolationLevel::ServerDefault, deadline)
        .await?;
    let outcome = match leaf {
        DamagedLeaf::History(leaf) => {
            create_history_leaf(&mut transaction, log, leaf, deadline).await?
        }
        DamagedLeaf::Heartbeat(leaf) => {
            create_heartbeat_leaf(&mut transaction, log, leaf, deadline).await?
        }
    };
    transaction.commit(deadline).await?;
    Ok(outcome)
}

/// One probe statement on a connection of `pool`. Reads only.
async fn probe_in_pool(
    pool: &CorePool,
    log: StatementLog,
    request: &CoverageRequest,
) -> Result<CoverageProbe, HistoryError> {
    let deadline = pool.worker_parent_work_deadline();
    let mut connection = maintenance_connection(pool, &COVERAGE_PROBE, deadline).await?;
    probe_coverage(&mut connection, log, request, deadline).await
}

/// `horsies_history_readers_current()` (baseline `0008`): whether the
/// published readers serve the current leaf catalog. Reads only; takes no
/// lock.
static HISTORY_READERS_CURRENT: TypedStatement = TypedStatement::new(
    "history_readers_current",
    "SELECT horsies_history_readers_current()",
    &[],
);

/// Whether the published history readers serve the current leaf catalog.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReadersCurrency {
    /// The manifest table equals the catalog and each reader carries its
    /// stamp.
    Current,
    /// A reader is missing or carries another stamp, or the manifest differs
    /// from the catalog: for example a leaf that the readers name and whose
    /// relation is gone. A coverage pass publishes the readers again.
    NotCurrent,
}

/// One read of `horsies_history_readers_current()` on a connection of
/// `pool`, as reserved work. Reads only.
///
/// Errors: [`HistoryError::Statement`] for the failed checkout or
/// statement; [`HistoryError::RowDecode`] for a reply that is not one
/// boolean.
pub(crate) async fn read_readers_currency(
    pool: &CorePool,
    log: StatementLog,
) -> Result<ReadersCurrency, HistoryError> {
    let deadline = pool.worker_parent_work_deadline();
    let statement = &HISTORY_READERS_CURRENT;
    let mut connection = maintenance_connection(pool, statement, deadline).await?;
    let rows = query_on(&mut connection, log, &statement.bind().finish(), deadline).await?;
    let current: bool = scalar(&one_row(rows, statement)?, statement)?;
    Ok(match current {
        true => ReadersCurrency::Current,
        false => ReadersCurrency::NotCurrent,
    })
}

/// A healthy probe as the outcome of a pass that changed nothing.
fn ensured_from_probe(probe: CoverageProbe) -> CoverageOutcome {
    CoverageOutcome::Ensured(CoverageEnsured {
        created_history_leaves: 0,
        created_heartbeat_leaves: 0,
        republished: false,
        heartbeat_covered_now: probe.heartbeat_covered_now,
        history_covered_through: probe.history_covered_through,
        heartbeats_covered_through: probe.heartbeats_covered_through,
        absent_leaves: probe.absent_leaves,
        recreated_lost_leaves: Vec::new(),
    })
}

/// How a damaged coverage pass is serialized against other passes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CoverageSerialization {
    /// Worker startup: a damaged pass takes the coverage gate first, when
    /// the pool has at least two connections; a pass that finds the gate
    /// busy repairs nothing.
    Gated,
    /// The reaper's periodic pass: no gate. The per-leaf try-locks contain any
    /// overlap with a worker's startup pass.
    PerLeafLocks,
}

/// Whether a damaged pass takes the coverage gate. Pure.
///
/// A gated pass on a pool of one connection would hold that connection in
/// the gate transaction and wait for a second checkout until the pool
/// timeout, so it runs ungated, as Python (`coverage_gate_enabled`).
fn takes_coverage_gate(serialization: CoverageSerialization, pool_size: u32) -> bool {
    match serialization {
        CoverageSerialization::Gated => pool_size >= GATED_PASS_MIN_CONNECTIONS,
        CoverageSerialization::PerLeafLocks => false,
    }
}

/// Ensure coverage with one short transaction for each leaf, serialized by the
/// coverage gate (the startup rule).
///
/// `pool` must use a direct or session-capable PostgreSQL endpoint because
/// this function runs partition DDL. Errors: as [`run_coverage_pass`], and
/// [`HistoryError::Contract`] for a refused horizon.
pub(crate) async fn ensure_partition_coverage_in_pool(
    pool: &CorePool,
    log: StatementLog,
    history_horizon_days: u32,
    heartbeat_horizon_hours: u32,
    declared_periods: &[RetentionDays],
) -> Result<CoverageOutcome, HistoryError> {
    let request = CoverageRequest::new(
        history_horizon_days,
        heartbeat_horizon_hours,
        declared_periods,
    )?;
    run_coverage_pass(pool, log, &request, CoverageSerialization::Gated).await
}

/// Ensure coverage for the reaper's periodic pass: the same steps as
/// `ensure_partition_coverage_in_pool` without the coverage gate, so a pass
/// during a worker's startup repair still repairs under the per-leaf locks.
pub(crate) async fn ensure_periodic_coverage_in_pool(
    pool: &CorePool,
    log: StatementLog,
    history_horizon_days: u32,
    heartbeat_horizon_hours: u32,
    declared_periods: &[RetentionDays],
) -> Result<CoverageOutcome, HistoryError> {
    let request = CoverageRequest::new(
        history_horizon_days,
        heartbeat_horizon_hours,
        declared_periods,
    )?;
    run_coverage_pass(pool, log, &request, CoverageSerialization::PerLeafLocks).await
}

/// The coverage pass through the functions of
/// `0008_history_maintenance_functions.sql` (Python
/// `maintain_partition_coverage`), on the core pool `pool`. A healthy set
/// costs one probe statement (`horsies_coverage_probe`). A damaged set takes
/// the coverage gate when [`takes_coverage_gate`] says so, probes again under
/// it, and repairs: the registration when the probe finds it unhealthy, then
/// one transaction per damaged leaf, and one more round for the leaves of a
/// UTC hour or day that started during the repair
/// ([`LEAF_REPAIR_ROUNDS`]). A created history leaf is published by
/// its own creation; the last step publishes the readers
/// (`horsies_publish_history_readers`) only when the probe still finds them
/// stale. Every checkout is reserved work ([`maintenance_connection`]).
///
/// A leaf's error or refusal is contained: its class stops, and the other
/// classes and the heartbeat leaves are still served; the outcome is
/// [`CoverageOutcome::Failed`] naming each failure.
///
/// Errors: [`HistoryError::Statement`] when a probe, the gate, the
/// registration or the final publication failed; [`HistoryError::RowDecode`]
/// and [`HistoryError::Contract`] for rows that break a function's contract.
/// The transactions that committed before the error stay committed (each
/// leaf commits alone); the gate is released.
pub(crate) async fn run_coverage_pass(
    pool: &CorePool,
    log: StatementLog,
    request: &CoverageRequest,
    serialization: CoverageSerialization,
) -> Result<CoverageOutcome, HistoryError> {
    run_coverage_pass_under(pool, log, request, serialization, &Unfenced)
        .await
        .map(Fenced::ran)
}

/// [`run_coverage_pass`] under `fence`: the fence admits each unit of the
/// pass before it starts. When the fence refuses a unit, the pass stops
/// there: the units before it keep their effects (each leaf commits alone,
/// and the gate is released), and the result is [`Fenced::Stopped`].
///
/// Errors: as [`run_coverage_pass`].
pub(crate) async fn run_coverage_pass_under<F: PassFence>(
    pool: &CorePool,
    log: StatementLog,
    request: &CoverageRequest,
    serialization: CoverageSerialization,
    fence: &F,
) -> Result<Fenced<CoverageOutcome, F::Refusal>, HistoryError> {
    let pass = coverage_pass_under(pool, log, request, serialization, fence).await;
    into_fenced(pass).map(|fenced| fenced.map(|pass| pass.outcome))
}

/// The startup coverage pass of a worker: the gated pass of `request` on
/// `pool`, then [`startup_verdict`].
///
/// Errors: as [`run_coverage_pass`], and the error of the transaction of a
/// heartbeat leaf that stopped the pass when no heartbeat leaf covers the
/// present instant ([`startup_verdict`]). The leaf transactions that
/// committed before the error stay committed; the gate is released.
pub(crate) async fn run_startup_coverage_pass(
    pool: &CorePool,
    log: StatementLog,
    request: &CoverageRequest,
) -> Result<StartupCoverageOutcome, HistoryError> {
    let pass =
        coverage_pass_under(pool, log, request, CoverageSerialization::Gated, &Unfenced).await;
    startup_verdict(into_fenced(pass)?.ran())
}

/// The steps of [`run_coverage_pass`], with how the heartbeat leaves of the
/// pass ended. The fence admits the first probe and each unit after it.
///
/// Errors: [`Halt::Refused`] when the fence refuses a unit; else as
/// [`run_coverage_pass`].
async fn coverage_pass_under<F: PassFence>(
    pool: &CorePool,
    log: StatementLog,
    request: &CoverageRequest,
    serialization: CoverageSerialization,
    fence: &F,
) -> Result<CoveragePass, Halt<F::Refusal>> {
    admit_unit(fence, PassUnit::WorkerParentWork)?;
    let probe = probe_in_pool(pool, log, request).await?;
    if probe.is_healthy() {
        return Ok(CoveragePass::without_heartbeat_stop(ensured_from_probe(
            probe,
        )));
    }
    match takes_coverage_gate(serialization, pool.sizing().size()) {
        false => repair_partition_coverage_under(pool, log, request, probe, fence).await,
        true => repair_under_coverage_gate(pool, log, request, fence).await,
    }
}

/// Take the coverage gate, then probe and repair under it. A gate that
/// another pass holds repairs nothing: a probe that is healthy by then is
/// `Ensured`, else the pass is `Failed` at the stage `coverage_gate_busy`.
///
/// The fence admits the unit that takes the gate and each unit after it.
/// The release of a held gate is not admitted: it runs on every way out, so
/// a refusal inside the repair still releases the gate.
async fn repair_under_coverage_gate<F: PassFence>(
    pool: &CorePool,
    log: StatementLog,
    request: &CoverageRequest,
    fence: &F,
) -> Result<CoveragePass, Halt<F::Refusal>> {
    // One unit takes the gate: the checkout, BEGIN, the try-lock, and the
    // rollback when the gate is busy.
    admit_unit(fence, PassUnit::WorkerParentWork)?;
    let deadline = pool.worker_parent_work_deadline();
    let mut gate_connection =
        maintenance_connection(pool, &COVERAGE_GATE_TRY_LOCK, deadline).await?;
    let (gate, acquired) = try_take_gate(&mut gate_connection, log, deadline).await?;
    if !acquired {
        end_gate(gate, deadline).await;
        drop(gate_connection);
        admit_unit(fence, PassUnit::WorkerParentWork)?;
        let busy_probe = probe_in_pool(pool, log, request).await?;
        if busy_probe.is_healthy() {
            return Ok(CoveragePass::without_heartbeat_stop(ensured_from_probe(
                busy_probe,
            )));
        }
        return Ok(CoveragePass::without_heartbeat_stop(
            CoverageOutcome::Failed(CoverageEnsureFailed {
                stage: CoverageFailureStage::CoverageGateBusy,
                class_key: busy_probe.first_damaged_class_key(),
                refusal: "another worker owns the partition coverage gate".to_owned(),
                heartbeat_covered_now: busy_probe.heartbeat_covered_now,
                absent_leaves: busy_probe.absent_leaves,
                recreated_lost_leaves: Vec::new(),
            }),
        ));
    }
    let outcome = repair_held_gate(pool, log, request, fence).await;
    // The repair held the gate for as long as it ran. The release is a unit
    // of its own on the held connection: its deadline starts now.
    end_gate(gate, pool.worker_parent_work_deadline()).await;
    outcome
}

/// `BEGIN` and the try-lock of the coverage gate on `connection`. Returns
/// the open gate transaction and whether the lock was granted; the caller
/// ends the transaction ([`end_gate`]).
///
/// Errors: `BEGIN` or the try-lock failed, or the row breaks the contract.
async fn try_take_gate<'connection>(
    connection: &'connection mut PooledConnection,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<(Transaction<'connection>, bool), HistoryError> {
    let mut gate = connection
        .begin(IsolationLevel::ServerDefault, deadline)
        .await?;
    let statement = &COVERAGE_GATE_TRY_LOCK;
    let rows = query_in(&mut gate, log, &statement.bind().finish(), deadline).await?;
    let acquired: bool = scalar(&one_row(rows, statement)?, statement)?;
    Ok((gate, acquired))
}

/// The probe and the repair of a pass that holds the coverage gate. Under
/// the gate the probe runs again: another pass may have repaired the set
/// before the gate was granted.
async fn repair_held_gate<F: PassFence>(
    pool: &CorePool,
    log: StatementLog,
    request: &CoverageRequest,
    fence: &F,
) -> Result<CoveragePass, Halt<F::Refusal>> {
    admit_unit(fence, PassUnit::WorkerParentWork)?;
    let locked_probe = probe_in_pool(pool, log, request).await?;
    match locked_probe.is_healthy() {
        true => Ok(CoveragePass::without_heartbeat_stop(ensured_from_probe(
            locked_probe,
        ))),
        false => repair_partition_coverage_under(pool, log, request, locked_probe, fence).await,
    }
}

/// Ends the gate transaction within `deadline`, which releases the gate. A
/// failed `ROLLBACK` discards the connection, and the server ends the
/// transaction and its lock when the socket closes, so either way the gate
/// is released and the outcome is discarded.
async fn end_gate(gate: Transaction<'_>, deadline: WorkDeadline) {
    let _released: RollbackOutcome = gate.rollback(deadline).await;
}

/// The rounds of leaf repair of one pass. A probe expects the leaves of its
/// own `statement_timestamp()`, so when the start of a UTC hour (or day)
/// falls between the probe that a round repairs and the final probe of the
/// round, the final probe expects a newest leaf that the round did not try
/// ([`CoverageProbe::has_damage_beyond`]). The second round repairs the
/// final probe of the first.
const LEAF_REPAIR_ROUNDS: u32 = 2;

/// The leaves that one round of repair created, the lost leaves that it
/// created again (in repair order), the contained failures of the round
/// (`<class key>: <cause>`, one per class that stopped), and how its
/// heartbeat leaves ended.
#[derive(Debug, Default)]
struct LeafRepair {
    created_history: u64,
    created_heartbeats: u64,
    recreated_lost: Vec<String>,
    failures: Vec<String>,
    heartbeats: HeartbeatRepair,
}

impl LeafRepair {
    /// Records that the heartbeat leaves of the round stopped at `stop`,
    /// with its text among the failures of the round.
    fn stop_heartbeats(&mut self, stop: HeartbeatLeafStop) {
        self.failures
            .push(format!("{HEARTBEAT_CLASS_KEY}: {}", stop.detail()));
        self.heartbeats = HeartbeatRepair::Stopped(stop);
    }
}

/// The step after one round of leaf repair.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AfterRepairRound {
    /// The final probe of the round is healthy.
    Ensured,
    /// No leaf of the round failed, a round is left, and the final probe
    /// finds a damaged leaf that the repaired probe did not list.
    RepairAgain,
    /// A leaf of the round failed, no round is left, or the final probe
    /// finds damage that the round already tried.
    Failed,
}

/// The step after round `round` repaired `repaired`, made `repair` and
/// ended with `final_probe`. Pure.
fn after_repair_round(
    repaired: &CoverageProbe,
    repair: &LeafRepair,
    final_probe: &CoverageProbe,
    round: u32,
) -> AfterRepairRound {
    let repairable = repair.failures.is_empty()
        && round < LEAF_REPAIR_ROUNDS
        && final_probe.has_damage_beyond(repaired);
    match (final_probe.is_healthy(), repairable) {
        (true, _) => AfterRepairRound::Ensured,
        (false, true) => AfterRepairRound::RepairAgain,
        (false, false) => AfterRepairRound::Failed,
    }
}

/// Repairs one damaged probe while the caller holds the gate, if any
/// (Python `_repair_partition_coverage`): the registration, then up to
/// [`LEAF_REPAIR_ROUNDS`] rounds of leaf repair, each ended by the final
/// probe ([`final_coverage_probe`]). A leaf that fails stops its class; the
/// other classes and the heartbeat leaves are still served.
///
/// The fence admits each unit of the repair. A refusal stops the repair
/// there; the leaves created before it stay committed.
async fn repair_partition_coverage_under<F: PassFence>(
    pool: &CorePool,
    log: StatementLog,
    request: &CoverageRequest,
    probe: CoverageProbe,
    fence: &F,
) -> Result<CoveragePass, Halt<F::Refusal>> {
    let mut repaired = match repair_registration_under(pool, log, request, probe, fence).await? {
        RegistrationStep::Healthy(probe) => probe,
        RegistrationStep::Refused(failed) => {
            return Ok(CoveragePass::without_heartbeat_stop(
                CoverageOutcome::Failed(failed),
            ))
        }
    };
    let mut created_history = 0_u64;
    let mut created_heartbeats = 0_u64;
    let mut recreated_lost_leaves: Vec<String> = Vec::new();
    let mut republished = false;
    let mut round: u32 = 1;
    loop {
        let repair = repair_damaged_leaves_under(pool, log, &repaired, fence)
            .await
            .map_err(Halt::Refused)?;
        // A recreated leaf committed in its own transaction: an error of the
        // final probe below loses the names, not the loss rows.
        recreated_lost_leaves.extend(repair.recreated_lost.iter().cloned());
        admit_unit(fence, PassUnit::WorkerParentWork)?;
        let (final_probe, published) = final_coverage_probe(pool, log, request).await?;
        created_history += repair.created_history;
        created_heartbeats += repair.created_heartbeats;
        republished |= published;
        match after_repair_round(&repaired, &repair, &final_probe, round) {
            AfterRepairRound::Ensured => {
                return Ok(CoveragePass {
                    outcome: CoverageOutcome::Ensured(CoverageEnsured {
                        created_history_leaves: created_history,
                        created_heartbeat_leaves: created_heartbeats,
                        republished,
                        heartbeat_covered_now: final_probe.heartbeat_covered_now,
                        history_covered_through: final_probe.history_covered_through,
                        heartbeats_covered_through: final_probe.heartbeats_covered_through,
                        absent_leaves: final_probe.absent_leaves,
                        recreated_lost_leaves,
                    }),
                    heartbeats: repair.heartbeats,
                });
            }
            AfterRepairRound::RepairAgain => {
                repaired = final_probe;
                round += 1;
            }
            AfterRepairRound::Failed => {
                let failed = failed_repair(final_probe, &repair.failures, recreated_lost_leaves);
                return Ok(CoveragePass {
                    outcome: CoverageOutcome::Failed(failed),
                    heartbeats: repair.heartbeats,
                });
            }
        }
    }
}

/// The outcome of the registration step of a repair.
enum RegistrationStep {
    /// The probe to repair, with a healthy registration.
    Healthy(CoverageProbe),
    /// The registration is still not conformant after it was written.
    Refused(CoverageEnsureFailed),
}

/// The registration step of a repair: nothing when `probe` finds the
/// registration healthy; else one registration transaction
/// (`horsies_register_retention_classes`) and a new probe. The fence admits
/// each of the two units.
///
/// Errors: [`Halt::Refused`] when the fence refuses a unit. [`Halt::Failed`]
/// when the checkout, the registration or the probe failed
/// ([`HistoryError::Statement`]); nothing of the registration committed,
/// except after `OutcomeUnknown` at `COMMIT`.
async fn repair_registration_under<F: PassFence>(
    pool: &CorePool,
    log: StatementLog,
    request: &CoverageRequest,
    probe: CoverageProbe,
    fence: &F,
) -> Result<RegistrationStep, Halt<F::Refusal>> {
    if probe.registration_healthy {
        return Ok(RegistrationStep::Healthy(probe));
    }
    admit_unit(fence, PassUnit::WorkerParentWork)?;
    register_classes_unit(pool, log, request).await?;
    admit_unit(fence, PassUnit::WorkerParentWork)?;
    let probe = probe_in_pool(pool, log, request).await?;
    if probe.registration_healthy {
        return Ok(RegistrationStep::Healthy(probe));
    }
    Ok(RegistrationStep::Refused(CoverageEnsureFailed {
        stage: CoverageFailureStage::VerifyRegistration,
        class_key: None,
        refusal: "registered retention class shape is not conformant".to_owned(),
        heartbeat_covered_now: probe.heartbeat_covered_now,
        absent_leaves: probe.absent_leaves,
        recreated_lost_leaves: Vec::new(),
    }))
}

/// The registration transaction of [`repair_registration_under`]: one unit
/// of work on its own connection.
async fn register_classes_unit(
    pool: &CorePool,
    log: StatementLog,
    request: &CoverageRequest,
) -> Result<(), HistoryError> {
    let deadline = pool.worker_parent_work_deadline();
    let mut connection = maintenance_connection(pool, &REGISTER_CLASSES, deadline).await?;
    let mut transaction = connection
        .begin(IsolationLevel::ServerDefault, deadline)
        .await?;
    register_retention_classes(&mut transaction, log, request, deadline).await?;
    transaction.commit(deadline).await?;
    Ok(())
}

/// One round of leaf repair: one transaction per damaged leaf of `probe`
/// ([`maintain_leaf_under`]), the history leaves first. An error or a refusal of
/// a history leaf stops its class; one of a heartbeat leaf stops the
/// heartbeat leaves, and [`LeafRepair::heartbeats`] keeps why. Each is
/// recorded in [`LeafRepair::failures`], so the round itself does not fail.
/// The fence admits each attempt of each leaf ([`maintain_leaf_under`]).
///
/// Errors: the refusal of the fence; the leaves before it stay committed.
/// A lost leaf that the leaf function created again is logged as a warning
/// and recorded in [`LeafRepair::recreated_lost`].
async fn repair_damaged_leaves_under<F: PassFence>(
    pool: &CorePool,
    log: StatementLog,
    probe: &CoverageProbe,
    fence: &F,
) -> Result<LeafRepair, F::Refusal> {
    let mut repair = LeafRepair::default();
    let mut failed_classes: Vec<String> = Vec::new();
    for leaf in &probe.damaged_history {
        if failed_classes.contains(&leaf.class_key) {
            continue;
        }
        match maintain_leaf_under(pool, log, DamagedLeaf::History(leaf), fence).await {
            Ok(LeafCreation::Created { .. }) => repair.created_history += 1,
            Ok(LeafCreation::RecreatedAfterLoss { leaf_name, .. }) => {
                warn_recreated_lost_leaf(&leaf.class_key, &leaf_name);
                repair.recreated_lost.push(leaf_name);
            }
            Ok(
                LeafCreation::AlreadyConformant { .. }
                | LeafCreation::IndexRepaired { .. }
                | LeafCreation::CoveredByOpenEndedLeaf { .. },
            ) => {}
            Ok(
                refusal @ (LeafCreation::Busy { .. }
                | LeafCreation::RetentionClassAbsent { .. }
                | LeafCreation::ForeverClassLeaf { .. }
                | LeafCreation::ClassIntervalMismatch { .. }
                | LeafCreation::CatalogConflict { .. }),
            ) => {
                repair
                    .failures
                    .push(format!("{}: {refusal:?}", leaf.class_key));
                failed_classes.push(leaf.class_key.clone());
            }
            Err(Halt::Refused(refusal)) => return Err(refusal),
            Err(Halt::Failed(error)) => {
                repair.failures.push(format!("{}: {error}", leaf.class_key));
                failed_classes.push(leaf.class_key.clone());
            }
        }
    }
    for leaf in &probe.damaged_heartbeats {
        let stop = match maintain_leaf_under(pool, log, DamagedLeaf::Heartbeat(leaf), fence).await {
            Ok(LeafCreation::Created { .. }) => {
                repair.created_heartbeats += 1;
                continue;
            }
            Ok(LeafCreation::RecreatedAfterLoss { leaf_name, .. }) => {
                warn_recreated_lost_leaf(HEARTBEAT_CLASS_KEY, &leaf_name);
                repair.recreated_lost.push(leaf_name);
                continue;
            }
            Ok(LeafCreation::AlreadyConformant { .. } | LeafCreation::IndexRepaired { .. }) => {
                continue;
            }
            Ok(LeafCreation::Busy { leaf_name }) => HeartbeatLeafStop::Busy { leaf_name },
            Ok(
                refused @ (LeafCreation::RetentionClassAbsent { .. }
                | LeafCreation::ForeverClassLeaf { .. }
                | LeafCreation::CoveredByOpenEndedLeaf { .. }
                | LeafCreation::ClassIntervalMismatch { .. }
                | LeafCreation::CatalogConflict { .. }),
            ) => HeartbeatLeafStop::Refused(refused),
            Err(Halt::Refused(refusal)) => return Err(refusal),
            Err(Halt::Failed(error)) => HeartbeatLeafStop::Failed(error),
        };
        repair.stop_heartbeats(stop);
        break;
    }
    Ok(repair)
}

/// The failed outcome of a repair whose last round ended with the unhealthy
/// `final_probe`: the round's failures, or what the probe still finds wrong
/// when no leaf failed, and the lost leaves that the pass created again.
/// Pure.
fn failed_repair(
    final_probe: CoverageProbe,
    failures: &[String],
    recreated_lost_leaves: Vec<String>,
) -> CoverageEnsureFailed {
    let refusal = match failures.is_empty() {
        true => final_probe.unresolved_detail(),
        false => failures.join("; "),
    };
    CoverageEnsureFailed {
        stage: CoverageFailureStage::EnsureLeafCoverage,
        class_key: final_probe.first_damaged_class_key(),
        refusal,
        heartbeat_covered_now: final_probe.heartbeat_covered_now,
        absent_leaves: final_probe.absent_leaves,
        recreated_lost_leaves,
    }
}

/// The warning of one lost leaf that the leaf function created again: the
/// rows of its old relation are gone, and the loss table keeps its old
/// catalog row.
fn warn_recreated_lost_leaf(class_key: &str, leaf_name: &str) {
    tracing::warn!(
        class_key,
        leaf_name,
        "the relation of leaf {leaf_name} (class {class_key}) was gone while the catalog \
         recorded it as attached; the leaf was created again and the rows that it held are \
         lost; horsies_task_history_leaf_losses keeps its old catalog row",
    );
}

/// The last step of a repair, on one connection and in one unit of work: a
/// probe, and when it finds the readers stale, one publication transaction
/// (`horsies_publish_history_readers`) and a second probe. Returns the last
/// probe and whether the readers were published.
async fn final_coverage_probe(
    pool: &CorePool,
    log: StatementLog,
    request: &CoverageRequest,
) -> Result<(CoverageProbe, bool), HistoryError> {
    let deadline = pool.worker_parent_work_deadline();
    let mut connection = maintenance_connection(pool, &COVERAGE_PROBE, deadline).await?;
    let probe = probe_coverage(&mut connection, log, request, deadline).await?;
    if probe.publication_healthy {
        return Ok((probe, false));
    }
    {
        let mut transaction = connection
            .begin(IsolationLevel::ServerDefault, deadline)
            .await?;
        let _republished = publish_readers_in(&mut transaction, log, deadline).await?;
        transaction.commit(deadline).await?;
    }
    let probe = probe_coverage(&mut connection, log, request, deadline).await?;
    Ok((probe, true))
}

/// Whether a startup may go on after `pass`: only when a heartbeat leaf
/// covers the present instant (Python `ensure_startup_coverage_in_database`).
/// With no such leaf, the verdict follows why the heartbeat leaves of the
/// pass stopped:
/// - a heartbeat leaf that answered `BUSY` on each try is
///   `HeartbeatLeafBusy` (it can clear);
/// - a heartbeat leaf whose transaction failed is the error of that
///   transaction, so its own rule decides the retry;
/// - else a pass that found the coverage gate busy
///   ([`CoverageFailureStage::CoverageGateBusy`]) is `GateBusy`, and every
///   other outcome (a refused heartbeat leaf among them) is `Refused`.
///
/// Pure. Errors: the [`HistoryError`] of the heartbeat leaf transaction that
/// stopped the pass, only when no heartbeat leaf covers the present instant.
pub(crate) fn startup_verdict(pass: CoveragePass) -> Result<StartupCoverageOutcome, HistoryError> {
    let CoveragePass {
        outcome,
        heartbeats,
    } = pass;
    match (outcome.heartbeat_covered_now(), heartbeats) {
        (true, _) => Ok(StartupCoverageOutcome::Ready(outcome)),
        (false, HeartbeatRepair::Stopped(HeartbeatLeafStop::Busy { leaf_name })) => {
            Ok(StartupCoverageOutcome::HeartbeatLeafBusy { leaf_name })
        }
        (false, HeartbeatRepair::Stopped(HeartbeatLeafStop::Failed(error))) => Err(error),
        (
            false,
            HeartbeatRepair::NoStop | HeartbeatRepair::Stopped(HeartbeatLeafStop::Refused(_)),
        ) => Ok(gate_busy_or_refused(outcome)),
    }
}

/// The verdict of a pass with no present heartbeat leaf whose heartbeat
/// leaves did not stop for a cause that can clear: `GateBusy` for a pass
/// that found the coverage gate busy, else `Refused`. Pure.
fn gate_busy_or_refused(outcome: CoverageOutcome) -> StartupCoverageOutcome {
    match outcome {
        CoverageOutcome::Failed(
            failed @ CoverageEnsureFailed {
                stage: CoverageFailureStage::CoverageGateBusy,
                ..
            },
        ) => StartupCoverageOutcome::GateBusy(failed),
        outcome @ (CoverageOutcome::Ensured(_) | CoverageOutcome::Failed(_)) => {
            StartupCoverageOutcome::Refused(outcome)
        }
    }
}

/// Ensure startup coverage through a direct or session-capable core pool:
/// [`run_startup_coverage_pass`] of the request of the three arguments.
///
/// Errors: as [`run_startup_coverage_pass`], and
/// [`HistoryError::Contract`] for a refused horizon.
pub(crate) async fn ensure_startup_coverage_in_pool(
    pool: &CorePool,
    log: StatementLog,
    history_horizon_days: u32,
    heartbeat_horizon_hours: u32,
    declared_periods: &[RetentionDays],
) -> Result<StartupCoverageOutcome, HistoryError> {
    let request = CoverageRequest::new(
        history_horizon_days,
        heartbeat_horizon_hours,
        declared_periods,
    )?;
    run_startup_coverage_pass(pool, log, &request).await
}

#[cfg(test)]
mod leaf_creation_bound_tests {
    use super::*;
    use crate::broker::migrations::{migration_sql_file_texts, BASELINE_SQL_FILE_TEXTS};

    /// The text of the newest definition of `horsies_create_partition_leaf`
    /// in the chain (the last file that creates or replaces it), from its
    /// header to the end of the function.
    fn leaf_function_text() -> &'static str {
        let headers = [
            "CREATE FUNCTION horsies_create_partition_leaf(",
            "CREATE OR REPLACE FUNCTION horsies_create_partition_leaf(",
        ];
        let function = migration_sql_file_texts()
            .into_iter()
            .rev()
            .find_map(|(_version, _name, text)| {
                headers
                    .iter()
                    .find_map(|header| text.find(header).map(|start| &text[start..]))
            })
            .expect("the chain defines horsies_create_partition_leaf");
        let end = function.find("\n$$;").expect("the function ends with $$;");
        &function[..end]
    }

    /// The text of the function before its body.
    fn leaf_function_head() -> &'static str {
        let function = leaf_function_text();
        let end = function.find("AS $$").expect("the function has a body");
        &function[..end]
    }

    /// The lock wait of a leaf creation is the `lock_timeout` that the leaf
    /// function sets on itself: the deadline of the unit is derived from it.
    #[test]
    fn the_lock_wait_is_the_lock_timeout_of_the_leaf_function() {
        let body = leaf_function_head();
        let setting = format!("SET lock_timeout TO '{}s'", LEAF_CREATE_LOCK_WAIT.as_secs());
        assert!(body.contains(&setting), "{body}");
    }

    /// The number of locks that one call waits for in sequence follows from
    /// the statements of the newest definition of the function: each
    /// statement that takes a lock without NOWAIT occurs once, the statements
    /// that move the catalog row of a lost leaf come before the create path
    /// in the same arm, the repair statements are inside the loop over the
    /// damaged indexes, and a history leaf has two indexes.
    #[test]
    fn the_lock_steps_are_the_waiting_statements_of_the_leaf_function() {
        let function = leaf_function_text();
        let once = |needle: &str| {
            assert_eq!(function.matches(needle).count(), 1, "{needle}");
        };
        let create_path = [
            "CREATE TABLE %I PARTITION OF",
            "INSERT INTO horsies_task_history_leaf_catalog",
            "PERFORM 1 FROM horsies_publish_history_readers()",
        ];
        let loss_move = [
            "INSERT INTO horsies_task_history_leaf_losses",
            "DELETE FROM horsies_task_history_leaf_catalog",
        ];
        for statement in create_path.iter().chain(&loss_move) {
            once(statement);
        }
        let move_starts = function
            .find(loss_move[0])
            .expect("the function moves the catalog row of a lost leaf");
        let create_starts = function
            .find(create_path[0])
            .expect("the function creates a leaf");
        assert!(
            move_starts < create_starts,
            "the loss move runs before the create path"
        );
        let repair_per_index = ["ALTER INDEX %I RENAME TO %I", "DROP INDEX %I"];
        for statement in repair_per_index {
            once(statement);
        }
        let history_indexes = BASELINE_SQL_FILE_TEXTS
            .iter()
            .find_map(|(_name, text)| {
                let header = "CREATE FUNCTION horsies_history_leaf_indexes(";
                text.find(header).map(|start| &text[start..])
            })
            .expect("the baseline defines horsies_history_leaf_indexes")
            .lines()
            .take_while(|line| !line.starts_with("$$;"))
            .filter(|line| line.trim_start().starts_with("('HISTORY', '_"))
            .count();
        let most =
            (loss_move.len() + create_path.len()).max(repair_per_index.len() * history_indexes);
        assert_eq!(LEAF_CREATE_LOCK_STEPS.get() as usize, most);
    }
}

#[cfg(test)]
mod gate_rule_tests {
    use super::*;

    /// Python `coverage_gate_enabled`: the startup pass takes the gate only
    /// with two connections or more; the periodic pass never takes it.
    #[test]
    fn the_gate_needs_two_connections_and_only_the_startup_pass_takes_it() {
        assert!(!takes_coverage_gate(CoverageSerialization::Gated, 1));
        assert!(takes_coverage_gate(CoverageSerialization::Gated, 2));
        assert!(takes_coverage_gate(CoverageSerialization::Gated, 10));
        assert!(!takes_coverage_gate(CoverageSerialization::PerLeafLocks, 1));
        assert!(!takes_coverage_gate(
            CoverageSerialization::PerLeafLocks,
            10
        ));
    }

    /// The startup verdict follows only `heartbeat_covered_now`, for an
    /// ensured and for a failed pass.
    #[test]
    fn the_startup_verdict_follows_the_present_heartbeat_coverage() {
        let failed = |covered: bool| {
            CoverageOutcome::Failed(CoverageEnsureFailed {
                stage: CoverageFailureStage::EnsureLeafCoverage,
                class_key: Some("standard_30d".to_owned()),
                refusal: "1 class(es) failed".to_owned(),
                heartbeat_covered_now: covered,
                absent_leaves: Vec::new(),
                recreated_lost_leaves: Vec::new(),
            })
        };
        assert!(matches!(
            startup_verdict(CoveragePass::without_heartbeat_stop(failed(true))),
            Ok(StartupCoverageOutcome::Ready(CoverageOutcome::Failed(_)))
        ));
        assert!(matches!(
            startup_verdict(CoveragePass::without_heartbeat_stop(failed(false))),
            Ok(StartupCoverageOutcome::Refused(CoverageOutcome::Failed(_)))
        ));
    }

    /// A busy coverage gate with no present heartbeat leaf is `GateBusy`;
    /// with that leaf it is `Ready`. Every other failed stage with no present
    /// heartbeat leaf stays `Refused`.
    #[test]
    fn a_busy_gate_with_no_present_heartbeat_leaf_is_the_gate_busy_verdict() {
        let failed = |stage: CoverageFailureStage, covered: bool| {
            CoverageOutcome::Failed(CoverageEnsureFailed {
                stage,
                class_key: None,
                refusal: "a refusal".to_owned(),
                heartbeat_covered_now: covered,
                absent_leaves: Vec::new(),
                recreated_lost_leaves: Vec::new(),
            })
        };
        let verdict = |stage, covered| {
            startup_verdict(CoveragePass::without_heartbeat_stop(failed(stage, covered)))
        };
        assert!(matches!(
            verdict(CoverageFailureStage::CoverageGateBusy, false),
            Ok(StartupCoverageOutcome::GateBusy(CoverageEnsureFailed {
                stage: CoverageFailureStage::CoverageGateBusy,
                heartbeat_covered_now: false,
                ..
            }))
        ));
        assert!(matches!(
            verdict(CoverageFailureStage::CoverageGateBusy, true),
            Ok(StartupCoverageOutcome::Ready(CoverageOutcome::Failed(_)))
        ));
        for stage in [
            CoverageFailureStage::VerifyRegistration,
            CoverageFailureStage::EnsureLeafCoverage,
        ] {
            assert!(
                matches!(
                    verdict(stage, false),
                    Ok(StartupCoverageOutcome::Refused(CoverageOutcome::Failed(_)))
                ),
                "{stage:?}"
            );
        }
    }

    /// A pass whose heartbeat leaves stopped at `stop`, with a present
    /// heartbeat leaf when `covered`.
    fn stopped_pass(stop: HeartbeatLeafStop, covered: bool) -> CoveragePass {
        CoveragePass {
            outcome: CoverageOutcome::Failed(CoverageEnsureFailed {
                stage: CoverageFailureStage::EnsureLeafCoverage,
                class_key: Some(HEARTBEAT_CLASS_KEY.to_owned()),
                refusal: format!("{HEARTBEAT_CLASS_KEY}: {}", stop.detail()),
                heartbeat_covered_now: covered,
                absent_leaves: Vec::new(),
                recreated_lost_leaves: Vec::new(),
            }),
            heartbeats: HeartbeatRepair::Stopped(stop),
        }
    }

    /// A heartbeat leaf that answered `BUSY` on each try, with no present
    /// heartbeat leaf, is `HeartbeatLeafBusy` with its leaf: the start
    /// retries it. With a present heartbeat leaf the start goes on.
    #[test]
    fn a_busy_heartbeat_leaf_with_no_present_heartbeat_leaf_is_the_heartbeat_leaf_busy_verdict() {
        let busy = || HeartbeatLeafStop::Busy {
            leaf_name: "horsies_heartbeats_2026_11_21_04".to_owned(),
        };
        assert!(matches!(
            startup_verdict(stopped_pass(busy(), false)),
            Ok(StartupCoverageOutcome::HeartbeatLeafBusy { leaf_name })
                if leaf_name == "horsies_heartbeats_2026_11_21_04"
        ));
        assert!(matches!(
            startup_verdict(stopped_pass(busy(), true)),
            Ok(StartupCoverageOutcome::Ready(CoverageOutcome::Failed(_)))
        ));
    }

    /// A heartbeat leaf whose transaction failed, with no present heartbeat
    /// leaf, gives the error of that transaction: a lost connection stays
    /// retryable, so the start retries it. With a present heartbeat leaf the
    /// start goes on.
    #[test]
    fn a_failed_heartbeat_leaf_transaction_with_no_present_heartbeat_leaf_is_its_error() {
        let lost = || {
            HeartbeatLeafStop::Failed(HistoryError::Statement(StatementFailure::NotSent {
                statement: CREATE_HEARTBEAT_LEAF.name(),
                cause: NotSentCause::ConnectionClosed,
            }))
        };
        match startup_verdict(stopped_pass(lost(), false)) {
            Err(error) => assert!(error.is_retryable(), "{error}"),
            Ok(verdict) => panic!("expected the leaf transaction error, got {verdict:?}"),
        }
        assert!(matches!(
            startup_verdict(stopped_pass(lost(), true)),
            Ok(StartupCoverageOutcome::Ready(CoverageOutcome::Failed(_)))
        ));
    }

    /// A heartbeat leaf that the leaf function refused (a catalog conflict),
    /// with no present heartbeat leaf, stays `Refused`: no retry clears it.
    #[test]
    fn a_refused_heartbeat_leaf_with_no_present_heartbeat_leaf_is_refused() {
        let conflict = HeartbeatLeafStop::Refused(LeafCreation::CatalogConflict {
            leaf_name: "horsies_heartbeats_2026_11_21_04".to_owned(),
            kind: crate::core::history::outcomes::CatalogConflictKind::PhysicalNonconformant,
            detail: "the range of the relation differs from the catalog".to_owned(),
        });
        assert!(matches!(
            startup_verdict(stopped_pass(conflict, false)),
            Ok(StartupCoverageOutcome::Refused(CoverageOutcome::Failed(_)))
        ));
    }

    /// The text of a busy heartbeat leaf among the failures of a round is
    /// the debug form of the leaf answer, as before the stop had a type.
    #[test]
    fn a_busy_heartbeat_leaf_keeps_the_text_of_its_leaf_answer() {
        let leaf_name = "horsies_heartbeats_2026_11_21_04".to_owned();
        assert_eq!(
            HeartbeatLeafStop::Busy {
                leaf_name: leaf_name.clone()
            }
            .detail(),
            format!("{:?}", LeafCreation::Busy { leaf_name }),
        );
    }
}

#[cfg(test)]
mod repair_round_tests {
    use chrono::TimeZone;

    use super::*;
    use crate::core::history::partitions::catalog::LeafLowerBound;

    /// A probe with healthy flags whose damaged leaves are `history` and
    /// `heartbeats`.
    fn probe(history: &[&str], heartbeats: &[&str]) -> CoverageProbe {
        let anchor = Utc
            .with_ymd_and_hms(2026, 11, 19, 4, 0, 0)
            .single()
            .expect("a valid instant");
        CoverageProbe {
            damaged_history: history
                .iter()
                .map(|leaf_name| DamagedHistoryLeaf {
                    class_key: "standard_30d".to_owned(),
                    leaf_name: (*leaf_name).to_owned(),
                    lower: LeafLowerBound::At(anchor),
                })
                .collect(),
            damaged_heartbeats: heartbeats
                .iter()
                .map(|leaf_name| DamagedHeartbeatLeaf {
                    leaf_name: (*leaf_name).to_owned(),
                    lower_anchor: anchor,
                })
                .collect(),
            registration_healthy: true,
            publication_healthy: true,
            heartbeat_covered_now: true,
            history_covered_through: HistoryCoverage::Forever,
            heartbeats_covered_through: anchor,
            absent_leaves: Vec::new(),
        }
    }

    fn failed_round() -> LeafRepair {
        LeafRepair {
            failures: vec!["standard_30d: Busy".to_owned()],
            ..LeafRepair::default()
        }
    }

    #[test]
    fn a_healthy_final_probe_is_ensured() {
        let repaired = probe(&[], &["hb_05"]);
        assert_eq!(
            after_repair_round(&repaired, &LeafRepair::default(), &probe(&[], &[]), 1),
            AfterRepairRound::Ensured,
        );
    }

    /// The start of an hour between the two probes: the final probe expects
    /// the leaf of the new hour, which the repaired probe did not list.
    #[test]
    fn a_heartbeat_leaf_that_the_repaired_probe_did_not_list_gets_another_round() {
        let repaired = probe(&[], &["hb_05"]);
        assert_eq!(
            after_repair_round(
                &repaired,
                &LeafRepair::default(),
                &probe(&[], &["hb_06"]),
                1,
            ),
            AfterRepairRound::RepairAgain,
        );
    }

    /// The start of a UTC day between the two probes, for a history leaf.
    #[test]
    fn a_history_leaf_that_the_repaired_probe_did_not_list_gets_another_round() {
        let repaired = probe(&["day_21"], &[]);
        assert_eq!(
            after_repair_round(
                &repaired,
                &LeafRepair::default(),
                &probe(&["day_22"], &[]),
                1,
            ),
            AfterRepairRound::RepairAgain,
        );
    }

    #[test]
    fn the_last_round_is_failed() {
        let repaired = probe(&[], &["hb_05"]);
        assert_eq!(
            after_repair_round(
                &repaired,
                &LeafRepair::default(),
                &probe(&[], &["hb_06"]),
                LEAF_REPAIR_ROUNDS,
            ),
            AfterRepairRound::Failed,
        );
    }

    #[test]
    fn a_round_with_a_failed_leaf_is_failed() {
        let repaired = probe(&[], &["hb_05"]);
        assert_eq!(
            after_repair_round(&repaired, &failed_round(), &probe(&[], &["hb_06"]), 1),
            AfterRepairRound::Failed,
        );
    }

    /// A leaf that the round tried and that is still damaged, or damage
    /// outside the leaves: another round would repeat the same work.
    #[test]
    fn damage_that_the_round_tried_is_failed() {
        let repaired = probe(&["day_21"], &["hb_05"]);
        assert_eq!(
            after_repair_round(
                &repaired,
                &LeafRepair::default(),
                &probe(&["day_21"], &["hb_05"]),
                1,
            ),
            AfterRepairRound::Failed,
        );
        let mut stale_readers = probe(&[], &[]);
        stale_readers.publication_healthy = false;
        assert_eq!(
            after_repair_round(&repaired, &LeafRepair::default(), &stale_readers, 1),
            AfterRepairRound::Failed,
        );
    }
}

#[cfg(test)]
mod repair_round_database_tests {
    use chrono::Duration;

    use super::*;
    use crate::broker::pools::core_pool_for_test_url;
    use crate::core::history::heartbeats::partitioning::hourly_leaf_name;
    use crate::test_support::sql::{self, TestPool};
    use crate::test_support::{migrated_pool, MIGRATED_HEARTBEAT_HOURS, MIGRATED_HISTORY_DAYS};

    /// The start of the current UTC hour of the database clock.
    async fn database_hour(pool: &TestPool) -> DateTime<Utc> {
        sql::query_scalar("SELECT date_trunc('hour', statement_timestamp(), 'UTC')")
            .fetch_one(pool)
            .await
            .expect("read the database hour")
    }

    /// Drops the leaf `leaf_name` and its catalog row (Python `_forget_leaf`).
    async fn forget_leaf(pool: &TestPool, leaf_name: &str) {
        sql::query(&format!("DROP TABLE {leaf_name}"))
            .execute(pool)
            .await
            .expect("drop the leaf");
        sql::query("DELETE FROM horsies_task_history_leaf_catalog WHERE leaf_name = $1")
            .bind(leaf_name)
            .execute(pool)
            .await
            .expect("forget the catalog row");
    }

    async fn relation_exists(pool: &TestPool, relation: &str) -> bool {
        sql::query_scalar("SELECT to_regclass($1) IS NOT NULL")
            .bind(relation)
            .fetch_one(pool)
            .await
            .expect("read relation presence")
    }

    /// A repair whose probe was taken one hour before its final probe: the
    /// probe does not list the newest damaged heartbeat leaf of the final
    /// probe. With one round the pass is `Failed` at `ensure_leaf_coverage`
    /// with `unresolved coverage state: <that leaf>`; the second round
    /// creates the leaf and the pass is `Ensured`. The test holds when the
    /// hour of the database clock changes during it: the final probe then
    /// lists one more unlisted leaf, which the same second round creates.
    #[tokio::test]
    async fn a_leaf_of_an_hour_that_starts_during_the_repair_is_created_by_the_next_round() {
        let pool = migrated_pool().await;
        let hour = database_hour(&pool).await;
        for ahead in [1, 2] {
            let leaf_name = hourly_leaf_name(hour + Duration::hours(ahead)).expect("leaf name");
            forget_leaf(&pool, &leaf_name).await;
        }
        let core = core_pool_for_test_url(pool.url());
        let request = CoverageRequest::new(MIGRATED_HISTORY_DAYS, MIGRATED_HEARTBEAT_HOURS, &[])
            .expect("the coverage request of the test database");
        let mut repaired = probe_in_pool(&core, StatementLog::Off, &request)
            .await
            .expect("probe");
        let unlisted = repaired
            .damaged_heartbeats
            .pop()
            .expect("the probe lists the forgotten leaves");
        assert!(
            !repaired.damaged_heartbeats.is_empty(),
            "the repaired probe keeps a damaged heartbeat leaf: {repaired:?}"
        );

        let outcome = repair_partition_coverage_under(
            &core,
            StatementLog::Off,
            &request,
            repaired,
            &Unfenced,
        )
        .await
        .expect("repair")
        .outcome;
        core.close();

        match outcome {
            CoverageOutcome::Ensured(ensured) => assert!(
                ensured.created_heartbeat_leaves >= 2,
                "both forgotten leaves are created: {ensured:?}"
            ),
            CoverageOutcome::Failed(failed) => panic!("expected an ensured pass, got {failed:?}"),
        }
        assert!(relation_exists(&pool, &unlisted.leaf_name).await);
    }
}
