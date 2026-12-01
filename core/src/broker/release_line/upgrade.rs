//! `horsies upgrade`: the operator command that advances the release line of
//! a database to the line of this build.
//!
//! Steps of one run ([`run::run_upgrade`]):
//! 1. Try the advance holder lock (`horsies_release_line_advance_key()`) on a
//!    session of its own, with no wait. Another session holds it:
//!    [`UpgradeError::AdvanceInProgress`]. A database with no line table has
//!    no key function and no request; the run takes no holder lock.
//! 2. Read the stored line and decide ([`start_step`]):
//!    - no line (an empty database, a schema before the release line, or the
//!      table with no row): when a live worker exists (a liveness row whose
//!      lock is granted), [`UpgradeError::WorkersWithoutReleaseLine`]; else
//!      the install runs the chain and settles the first line
//!      ([`UpgradeOutcome::FirstLineSettled`]);
//!    - settled at this build's line: the install applies pending same-line
//!      migrations ([`UpgradeOutcome::AlreadySettled`]);
//!    - settled at an older line: the request is written, then the drain;
//!    - an abandoned request to this line: the drain;
//!    - an abandoned request to another line: the run releases the holder
//!      lock, withdraws the request, takes the holder lock again and decides
//!      again (at most [`START_DECISIONS`] decisions);
//!    - `MIGRATING` to this line: the install continues the chain;
//!    - a database ahead of this build: [`UpgradeError::ReleaseLineNewer`];
//!      `MIGRATING` to another line: [`UpgradeError::AdvanceConflict`].
//! 3. The drain: one read of the waited workers every
//!    [`LIVENESS_PROBE_INTERVAL`] ([`DrainLedger`]), until no worker of an
//!    older line holds its liveness lock and every worker that left a row
//!    with a free lock was seen free in two reads at least its owner-gone
//!    span apart. Past the advance wait ([`advance_wait_bound`]):
//!    [`UpgradeError::OlderLineWorkersLive`].
//! 4. `horsies_begin_line_migration` writes `MIGRATING`, in one READ
//!    COMMITTED transaction with `lock_timeout` = the caller work bound. A
//!    worker that took its lock after the last read (`WORKERS_LIVE`), or a
//!    lock wait met, returns to the drain within the same advance wait.
//! 5. The install under the install lock (`InstallLineRule::Upgrade`): the
//!    pending migrations, the last one with `horsies_settle_line_advance`;
//!    with no pending migration the settle runs alone.
//!
//! Cancel: the caller's `CancellationToken` is read before each write and
//! during each wait. A cancelled run ends with [`UpgradeError::Interrupted`]
//! and names what stays ([`InterruptedAt`]). The install of step 5 and of
//! the first and same-line paths is not cut once it started: it runs to its
//! end within its own bounds (the install lock wait, the lock wait of each
//! migration), so no migration transaction is left by a cancel.
//!
//! What a run never does: start, stop or kill a process; refuse producers
//! of the older line during the drain; roll back a committed migration;
//! withdraw a request after `MIGRATING`; withdraw its own request. A rerun
//! after any end continues from the stored state.

use std::fmt;
use std::time::Duration;

use crate::broker::core_rows::RowDecodeError;
use crate::broker::error::BrokerError;
use crate::broker::migrations::ChainSettle;
use crate::broker::release_line::{LineReading, LineStage, ReleaseLine, ReleaseLineRefusal};
use crate::broker::stale_recovery::OwnerRegainBound;
use crate::db::StatementFailure;
use crate::worker::liveness::{LIVENESS_PROBE_INTERVAL, OWNER_GONE_MARGIN};
use crate::worker::recovery::owner_gone::owner_gone_span;

pub(crate) mod database;
pub(crate) mod run;
#[cfg(test)]
mod tests;

/// The most decisions of step 2 in one run: the first, and one after the
/// withdraw of an abandoned request to another line. A second such request
/// ends the run with [`UpgradeError::LineChanged`].
pub(crate) const START_DECISIONS: u32 = 2;

/// The most rows of one read of the waited workers
/// (`horsies_live_workers_below_line`): the bound of that function. A full
/// read can leave workers out, so it never ends the drain.
pub(crate) const WAITED_WORKER_BATCH: i32 = 10_000;

/// The most worker ids of one read of the live workers of a database with no
/// release line, which [`UpgradeError::WorkersWithoutReleaseLine`] names.
pub(crate) const LINELESS_WORKER_BATCH: i32 = 100;

/// The cancel of one `horsies upgrade` run: the CLIs cancel it on `SIGTERM`
/// and `SIGINT`. A clone cancels the same run. The run reads it before each
/// write and during each wait, and ends with [`UpgradeError::Interrupted`].
#[derive(Clone, Debug, Default)]
pub struct UpgradeCancel(tokio_util::sync::CancellationToken);

impl UpgradeCancel {
    /// A cancel that no one has cancelled.
    pub fn new() -> Self {
        Self::default()
    }

    /// Cancel the run. A second call changes nothing.
    pub fn cancel(&self) {
        self.0.cancel();
    }

    /// Whether the run was cancelled.
    pub fn is_cancelled(&self) -> bool {
        self.0.is_cancelled()
    }

    /// The token that the run reads.
    pub(crate) fn token(&self) -> &tokio_util::sync::CancellationToken {
        &self.0
    }
}

/// How `horsies upgrade` ended when the database admits this build's line.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UpgradeOutcome {
    /// The workers of `from` drained, the advance migrations ran, and the
    /// database is settled at `to`.
    Settled { from: ReleaseLine, to: ReleaseLine },
    /// The database had no release line (an empty database, or a schema
    /// before the release line) and no live worker: the chain is installed
    /// and the database is settled at `line`.
    FirstLineSettled { line: ReleaseLine },
    /// The database was settled at this build's `line`; pending same-line
    /// migrations were applied.
    AlreadySettled { line: ReleaseLine },
}

/// The session that holds the advance holder lock, as the stored line names
/// it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AdvanceRequester {
    /// The run identity of the request (host, process id, start time).
    Recorded(String),
    /// The stored line holds no request: the holder has not written it yet.
    NotRecorded,
}

impl fmt::Display for AdvanceRequester {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Recorded(run) => write!(formatter, "{run}"),
            Self::NotRecorded => write!(formatter, "a run that has not written its request yet"),
        }
    }
}

/// Whether a waited worker's session holds its liveness lock.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LivenessLock {
    /// The worker is live.
    Held,
    /// The worker ended without a clean end; its row waits for the sweep.
    Free,
}

/// What the liveness row of a waited worker records.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WaitedRecord {
    /// A build of the release line: its line and its bounds.
    Recorded {
        line: ReleaseLine,
        lock_release_bound: Duration,
        regain_bound: Duration,
    },
    /// A build before the release line: no line, no bound.
    NotRecorded,
}

/// One worker that the drain waits for: a liveness row whose recorded line
/// is below this build's line, or not recorded.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WaitedWorker {
    pub worker_id: String,
    pub record: WaitedRecord,
    pub lock: LivenessLock,
}

/// Whether a read returned every row it asked for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WorkerListReach {
    /// Fewer rows than the batch: every row is in the list.
    Complete,
    /// A full batch: rows after the last one can exist.
    Cut,
}

/// What stays when a run was cancelled.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InterruptedAt {
    /// The run wrote nothing: the database is as it was.
    NothingWritten,
    /// The advance request from `from` to `to` stays. Once this process
    /// ends, no session holds the advance: older workers that exited stay
    /// out, a rerun continues the drain, and an older worker that starts
    /// withdraws the request.
    Draining { from: ReleaseLine, to: ReleaseLine },
    /// `MIGRATING` from `from` to `to` committed and the install did not
    /// start: no line is admitted for writes and no worker of either line
    /// starts until a rerun installs the chain and settles.
    Migrating { from: ReleaseLine, to: ReleaseLine },
}

impl fmt::Display for InterruptedAt {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NothingWritten => write!(formatter, "nothing was written"),
            Self::Draining { from, to } => write!(
                formatter,
                "the advance request from release line {from} to {to} stays; run horsies upgrade \
                 again to continue the drain (an older worker that starts withdraws the request)"
            ),
            Self::Migrating { from, to } => write!(
                formatter,
                "the advance from release line {from} to {to} is migrating; no worker starts \
                 until horsies upgrade runs again and settles it"
            ),
        }
    }
}

/// Why `horsies upgrade` did not settle this build's line. Each variant
/// states what remains true.
#[derive(Debug, thiserror::Error)]
pub enum UpgradeError {
    /// The database is ahead of this build. Nothing was written. Not
    /// retryable with this build.
    #[error(
        "the database is ahead of this build: it is at {stored}, this build is release line \
         {own}; nothing was written"
    )]
    ReleaseLineNewer { stored: LineStage, own: ReleaseLine },
    /// Another run holds the advance. Nothing was written. Retryable after
    /// that run ends.
    #[error("another horsies upgrade holds the advance ({requested_by}); nothing was written")]
    AdvanceInProgress { requested_by: AdvanceRequester },
    /// An advance to another line has migrations committed; only a build of
    /// `migrating_to` finishes it. Nothing was written. Not retryable with
    /// this build.
    #[error(
        "the database is migrating to release line {migrating_to}; run horsies upgrade with a \
         build of that line; this build is release line {own}; nothing was written"
    )]
    AdvanceConflict {
        migrating_to: ReleaseLine,
        own: ReleaseLine,
    },
    /// Workers of a build before the release line hold their liveness
    /// lock; they never drain for an advance. Nothing was written (in the
    /// drain, the request stays). Retryable after they stop.
    #[error(
        "workers of a build before the release line are live: {}; stop them, then run \
         horsies upgrade again",
        worker_list(.workers, *.reach)
    )]
    WorkersWithoutReleaseLine {
        workers: Vec<String>,
        reach: WorkerListReach,
    },
    /// The advance wait ended with workers of an older line still waited
    /// for. The request stays. Retryable: a rerun continues the drain.
    #[error(
        "workers of an older release line did not drain within {} s: {}; the advance request \
         stays; run horsies upgrade again to continue",
        .waited.as_secs(),
        waited_list(.workers, *.reach)
    )]
    OlderLineWorkersLive {
        workers: Vec<WaitedWorker>,
        reach: WorkerListReach,
        waited: Duration,
    },
    /// A migration met its lock wait on every run of the install; it rolled
    /// back each time and the migrations before it stay. Retryable: a rerun
    /// continues from the stored state.
    #[error(
        "schema migration {version} waited for a lock longer than {} ms on every run of the \
         install: {failure}; run horsies upgrade again",
        .lock_wait.as_millis()
    )]
    LockWaitExhausted {
        version: i64,
        lock_wait: Duration,
        failure: StatementFailure,
    },
    /// The install failed: a migration transaction rolled back (the
    /// migrations before it stay), the install lock was not taken, or the
    /// stored schema refused this build. Retryable when `cause` is.
    #[error("the schema install failed: {cause}")]
    InstallFailed { cause: BrokerError },
    /// The stored line changed while this run held the advance (an older
    /// worker withdrew the request before the holder lock was taken, or a
    /// write outside horsies). Nothing more was written. Retryable: a rerun
    /// reads the line again.
    #[error(
        "the stored release line changed while horsies upgrade ran; run horsies upgrade again"
    )]
    LineChanged,
    /// The caller cancelled the run.
    #[error("horsies upgrade was interrupted: {at}")]
    Interrupted { at: InterruptedAt },
    /// A statement of the run failed. What it wrote is what the steps
    /// before it wrote, and a `COMMIT` with an unknown outcome may have
    /// written its step. Retryable when the failure is transient.
    #[error("a statement of horsies upgrade failed: {cause}")]
    DatabaseUnavailable { cause: StatementFailure },
    /// A row did not have the shape its reader requires. Not retryable.
    #[error("horsies upgrade: {0}")]
    RowDecode(RowDecodeError),
}

impl UpgradeError {
    /// The name of the error in the report of the command. Pure.
    pub const fn name(&self) -> &'static str {
        match self {
            Self::ReleaseLineNewer { .. } => "RELEASE_LINE_NEWER",
            Self::AdvanceInProgress { .. } => "ADVANCE_IN_PROGRESS",
            Self::AdvanceConflict { .. } => "ADVANCE_CONFLICT",
            Self::WorkersWithoutReleaseLine { .. } => "WORKERS_WITHOUT_RELEASE_LINE",
            Self::OlderLineWorkersLive { .. } => "OLDER_LINE_WORKERS_LIVE",
            Self::LockWaitExhausted { .. } => "LOCK_WAIT_EXHAUSTED",
            Self::InstallFailed { .. } => "INSTALL_FAILED",
            Self::LineChanged => "LINE_CHANGED",
            Self::Interrupted { .. } => "INTERRUPTED",
            Self::DatabaseUnavailable { .. } => "DATABASE_UNAVAILABLE",
            Self::RowDecode(_) => "ROW_DECODE",
        }
    }
}

impl UpgradeOutcome {
    /// The name of the outcome in the report of the command. Pure.
    pub const fn name(&self) -> &'static str {
        match self {
            Self::Settled { .. } => "SETTLED",
            Self::FirstLineSettled { .. } => "FIRST_LINE_SETTLED",
            Self::AlreadySettled { .. } => "ALREADY_SETTLED",
        }
    }
}

impl fmt::Display for UpgradeOutcome {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Settled { from, to } => write!(
                formatter,
                "the database advanced from release line {from} to {to}"
            ),
            Self::FirstLineSettled { line } => write!(
                formatter,
                "the schema is installed and the database is settled at release line {line}"
            ),
            Self::AlreadySettled { line } => write!(
                formatter,
                "the database is at release line {line}; pending migrations of the line were \
                 applied"
            ),
        }
    }
}

fn worker_list(workers: &[String], reach: WorkerListReach) -> String {
    let more = match reach {
        WorkerListReach::Complete => "",
        WorkerListReach::Cut => " and more",
    };
    format!("{}{more}", workers.join(", "))
}

fn waited_list(workers: &[WaitedWorker], reach: WorkerListReach) -> String {
    let ids: Vec<String> = workers
        .iter()
        .map(|worker| {
            let lock = match worker.lock {
                LivenessLock::Held => "live",
                LivenessLock::Free => "gone, within its owner-gone span",
            };
            format!("{} ({lock})", worker.worker_id)
        })
        .collect();
    worker_list(&ids, reach)
}

/// The report of a run: the outcome name and the text, for stdout with exit
/// status 0, or for stderr with exit status 1. The three CLIs print it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum UpgradeReport {
    /// [`UpgradeOutcome`]: exit status 0.
    Done { outcome: &'static str, text: String },
    /// [`UpgradeError`]: exit status 1.
    Refused { outcome: &'static str, text: String },
}

/// The report of `ended`. Pure.
pub fn upgrade_report(ended: &Result<UpgradeOutcome, UpgradeError>) -> UpgradeReport {
    match ended {
        Ok(outcome) => UpgradeReport::Done {
            outcome: outcome.name(),
            text: format!("horsies upgrade: {}: {outcome}", outcome.name()),
        },
        Err(error) => UpgradeReport::Refused {
            outcome: error.name(),
            text: format!("horsies upgrade: {}: {error}", error.name()),
        },
    }
}

/// The report of a run whose handle did not connect (`error`): nothing was
/// written. Pure.
pub fn upgrade_connect_failed_report(error: &BrokerError) -> UpgradeReport {
    UpgradeReport::Refused {
        outcome: "CONNECT_FAILED",
        text: format!(
            "horsies upgrade: CONNECT_FAILED: the handle did not connect: {error}; nothing was \
             written"
        ),
    }
}

/// The decision of step 2 for a build of line `own` that holds the advance
/// (or reads a database with no line table).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StartStep {
    /// No release line: check for live workers, then install the chain and
    /// settle the first line.
    FirstLine,
    /// Settled at `own`: apply pending same-line migrations.
    SameLine,
    /// Settled at `from`, below `own`: write the request, then drain.
    Request { from: ReleaseLine },
    /// An abandoned request from `from` to `own`: drain.
    Drain { from: ReleaseLine },
    /// An abandoned request to `stale_to`, another line: withdraw it, then
    /// decide again.
    Withdraw { stale_to: ReleaseLine },
    /// `MIGRATING` from `from` to `own`: install the rest of the chain.
    Migrate { from: ReleaseLine },
    /// The run stops with this error; nothing is written.
    Stop(StartRefusal),
}

/// Why step 2 stops a run.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StartRefusal {
    Newer { stored: LineStage },
    Conflict { migrating_to: ReleaseLine },
}

/// The decision of step 2 for `reading`, for a build of line `own`. Pure.
pub(crate) fn start_step(reading: LineReading, own: ReleaseLine) -> StartStep {
    let stage = match reading {
        LineReading::NoSchema | LineReading::SchemaBeforeLine | LineReading::NotSettled => {
            return StartStep::FirstLine;
        }
        LineReading::Stored { stage, .. } => stage,
    };
    let newer = StartStep::Stop(StartRefusal::Newer { stored: stage });
    match stage {
        LineStage::NotSettled => StartStep::FirstLine,
        LineStage::Settled { line } if line == own => StartStep::SameLine,
        LineStage::Settled { line } if line < own => StartStep::Request { from: line },
        LineStage::Settled { .. } => newer,
        LineStage::AdvanceRequested { from, .. } | LineStage::Migrating { from, .. }
            if from > own =>
        {
            newer
        }
        LineStage::AdvanceRequested { from, to } if to == own => StartStep::Drain { from },
        LineStage::AdvanceRequested { to, .. } => StartStep::Withdraw { stale_to: to },
        LineStage::Migrating { from, to } if to == own => StartStep::Migrate { from },
        LineStage::Migrating { to, .. } => {
            StartStep::Stop(StartRefusal::Conflict { migrating_to: to })
        }
    }
}

/// The decision for the read of the stored line under the install lock.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum InstallLineVerdict {
    /// The install runs, and its last migration carries this settle.
    Continue(ChainSettle),
    /// The install stops; nothing was written.
    Refuse(ReleaseLineRefusal),
    /// The stored line is not one this install runs on; nothing was
    /// written; a later run reads the line again.
    Changed,
}

/// The decision of the upgrade of a build of line `own` for the read under
/// the install lock (`InstallLineRule::Upgrade`). Pure.
///
/// - No line (an empty database, a schema before the release line, the
///   table with no row) and a line settled at `own`: the install runs and
///   settles the first line when the table holds none.
/// - `MIGRATING` to `own`: the install runs the advance migrations and
///   settles the advance in the last one.
/// - Every other line: [`InstallLineVerdict::Changed`]: the run decided on
///   an earlier read, and the line changed since.
pub(crate) fn upgrade_settle_under_install_lock(
    reading: LineReading,
    own: ReleaseLine,
) -> InstallLineVerdict {
    let stage = match reading {
        LineReading::NoSchema | LineReading::SchemaBeforeLine | LineReading::NotSettled => {
            return InstallLineVerdict::Continue(ChainSettle::FirstLine(own));
        }
        LineReading::Stored { stage, .. } => stage,
    };
    match stage {
        LineStage::NotSettled => InstallLineVerdict::Continue(ChainSettle::FirstLine(own)),
        LineStage::Settled { line } if line == own => {
            InstallLineVerdict::Continue(ChainSettle::FirstLine(own))
        }
        LineStage::Migrating { to, .. } if to == own => {
            InstallLineVerdict::Continue(ChainSettle::Advance(own))
        }
        LineStage::Settled { .. }
        | LineStage::AdvanceRequested { .. }
        | LineStage::Migrating { .. } => InstallLineVerdict::Changed,
    }
}

/// The longest the drain waits for `worker`: one probe interval, its lock
/// release bound and its owner-gone span (a worker that loses its session
/// late in its drain cannot take its lock again, and exits within its
/// regain bound). A worker that records no bound (a build before the
/// release line) is waited only when its lock is free: one probe interval
/// and the owner-gone span of an unrecorded regain bound. Pure.
pub(crate) fn worker_wait_bound(worker: &WaitedWorker) -> Duration {
    match worker.record {
        WaitedRecord::Recorded {
            lock_release_bound,
            regain_bound,
            ..
        } => LIVENESS_PROBE_INTERVAL
            .saturating_add(lock_release_bound)
            .saturating_add(owner_gone_span(
                OwnerRegainBound::Recorded(regain_bound),
                OWNER_GONE_MARGIN,
            )),
        WaitedRecord::NotRecorded => LIVENESS_PROBE_INTERVAL.saturating_add(owner_gone_span(
            OwnerRegainBound::NotRecorded,
            OWNER_GONE_MARGIN,
        )),
    }
}

/// The advance wait: the largest [`worker_wait_bound`] of `workers` and
/// `before` (the advance wait of the earlier reads of the run). It only
/// grows: a worker seen once keeps its bound. Pure.
pub(crate) fn advance_wait_bound(before: Duration, workers: &[WaitedWorker]) -> Duration {
    workers
        .iter()
        .map(worker_wait_bound)
        .fold(before, Duration::max)
}

/// The owner-gone span of a waited worker whose lock is free. Pure.
fn free_worker_span(record: WaitedRecord) -> Duration {
    match record {
        WaitedRecord::Recorded { regain_bound, .. } => {
            owner_gone_span(OwnerRegainBound::Recorded(regain_bound), OWNER_GONE_MARGIN)
        }
        WaitedRecord::NotRecorded => {
            owner_gone_span(OwnerRegainBound::NotRecorded, OWNER_GONE_MARGIN)
        }
    }
}

/// One read of the waited workers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct WaitedRead {
    pub(crate) workers: Vec<WaitedWorker>,
    pub(crate) reach: WorkerListReach,
}

/// The verdict of one read of the drain.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum DrainVerdict {
    /// No waited worker is live, and every free row is past its span.
    Drained,
    /// A waited worker is live, a free row is within its span, or the read
    /// was cut.
    Waiting,
    /// Workers of a build before the release line hold their lock.
    WorkersWithoutLine { workers: Vec<String> },
}

/// The memory of the drain: for each worker whose lock a read found free,
/// the end of the first read of the run of reads that found it free. One
/// per run of the command; it holds only the workers of the latest read, so
/// it is bounded by [`WAITED_WORKER_BATCH`].
#[derive(Debug, Default)]
pub(crate) struct DrainLedger {
    first_free: std::collections::BTreeMap<String, tokio::time::Instant>,
}

impl DrainLedger {
    /// The verdict of `read`, which started at `started` and ended at
    /// `ended`. A worker whose lock is held forgets its free reads; a worker
    /// absent from the read ended cleanly (its row was deleted) and is not
    /// waited for.
    pub(crate) fn judge(
        &mut self,
        read: &WaitedRead,
        started: tokio::time::Instant,
        ended: tokio::time::Instant,
    ) -> DrainVerdict {
        let mut kept = std::collections::BTreeMap::new();
        let mut lineless = Vec::new();
        let mut drained = matches!(read.reach, WorkerListReach::Complete);
        for worker in &read.workers {
            match (worker.lock, worker.record) {
                (LivenessLock::Held, WaitedRecord::NotRecorded) => {
                    lineless.push(worker.worker_id.clone());
                }
                (LivenessLock::Held, WaitedRecord::Recorded { .. }) => drained = false,
                (LivenessLock::Free, record) => {
                    let first = self
                        .first_free
                        .get(&worker.worker_id)
                        .copied()
                        .unwrap_or(ended);
                    if started < first + free_worker_span(record) {
                        drained = false;
                    }
                    let _replaced = kept.insert(worker.worker_id.clone(), first);
                }
            }
        }
        self.first_free = kept;
        match (lineless.is_empty(), drained) {
            (false, _) => DrainVerdict::WorkersWithoutLine { workers: lineless },
            (true, true) => DrainVerdict::Drained,
            (true, false) => DrainVerdict::Waiting,
        }
    }
}

/// The answer of `horsies_request_line_advance`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RequestAnswer {
    Requested,
    AlreadyRequested,
    NotSettledAtFrom,
}

impl RequestAnswer {
    /// The answer of its text. Pure.
    ///
    /// Errors: an unknown text.
    pub(crate) fn decode(answer: &str) -> Result<Self, String> {
        match answer {
            "REQUESTED" => Ok(Self::Requested),
            "ALREADY_REQUESTED" => Ok(Self::AlreadyRequested),
            "NOT_SETTLED_AT_FROM" => Ok(Self::NotSettledAtFrom),
            other => Err(format!("horsies_request_line_advance answered {other:?}")),
        }
    }
}

/// The answer of the step that writes `MIGRATING`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum BeginAnswer {
    /// `MIGRATING` committed.
    Migrating,
    /// A worker of an older line holds its lock: nothing changed.
    WorkersLive,
    /// The step met its lock wait (55P03) and rolled back: nothing changed.
    LockWaitMet,
    /// The stored line is not a request: nothing changed.
    NotRequested,
    /// A request to another line: nothing changed.
    OtherTarget,
}

impl BeginAnswer {
    /// The answer of the text of `horsies_begin_line_migration`. Pure.
    ///
    /// Errors: an unknown text.
    pub(crate) fn decode(answer: &str) -> Result<Self, String> {
        match answer {
            "MIGRATING" => Ok(Self::Migrating),
            "WORKERS_LIVE" => Ok(Self::WorkersLive),
            "NOT_REQUESTED" => Ok(Self::NotRequested),
            "OTHER_TARGET" => Ok(Self::OtherTarget),
            other => Err(format!("horsies_begin_line_migration answered {other:?}")),
        }
    }
}

/// The holder try of step 1.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum HolderTake {
    /// This session holds the advance holder lock.
    Taken,
    /// Another session holds it.
    HeldElsewhere { requested_by: AdvanceRequester },
    /// The database has no line table: no key function, and no request.
    NoLineTable,
}

/// The live workers of a database with no release line.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct LinelessRead {
    pub(crate) workers: Vec<String>,
    pub(crate) reach: WorkerListReach,
}
