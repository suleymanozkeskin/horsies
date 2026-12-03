//! `horsies upgrade`: the operator command that advances the release line of
//! a database to the line of this build.
//!
//! Steps of one run ([`run::run_upgrade`]):
//! 0. A session-work pool that admits fewer than [`UPGRADE_SESSIONS`] batch
//!    checkouts is refused ([`UpgradeError::SessionPoolTooSmall`]): the run
//!    holds the holder session and the install session at once.
//! 1. Try the advance holder lock (`horsies_release_line_advance_key()`) on a
//!    session of its own, with no wait. Another session holds it:
//!    [`UpgradeError::AdvanceInProgress`]. A database with no line table has
//!    no key function and no request; the run takes the holder lock when a
//!    later read finds a stored line (another build installed it), before
//!    any write. Then, on a database that still holds the workflow tables of
//!    the names before the run-table migration, the custom-code check of
//!    that migration runs read-only: a stored custom code with the text of a
//!    renamed built-in code ends the run with
//!    [`UpgradeError::CustomCodesNamedAsBuiltIn`] before any write.
//! 2. Read the stored line and decide ([`start_step`]):
//!    - no line (an empty database, a schema before the release line, or the
//!      table with no row): when a live worker exists (a liveness row whose
//!      lock is granted), [`UpgradeError::WorkersWithoutReleaseLine`]; else
//!      the install runs the chain and settles the first line
//!      ([`UpgradeOutcome::FirstLineSettled`]). The install reads the live
//!      workers again under the install lock;
//!    - settled at this build's line: the install applies pending same-line
//!      migrations ([`UpgradeOutcome::AlreadySettled`]);
//!    - settled at an older line: the request is written, then the drain;
//!    - an abandoned request to this line: the request again (it clears the
//!      record of the first read that found it with no holder, so the
//!      abandonment grace of the older workers counts again), then the
//!      drain;
//!    - an abandoned request to another line: the run releases the holder
//!      lock, withdraws the request, takes the holder lock again and decides
//!      again (at most [`START_DECISIONS`] decisions);
//!    - `MIGRATING` to this line: the install continues the chain;
//!    - a database ahead of this build: [`UpgradeError::ReleaseLineNewer`];
//!      `MIGRATING` to another line: [`UpgradeError::AdvanceConflict`].
//! 3. The drain: one read of the waited workers every
//!    [`LIVENESS_PROBE_INTERVAL`] ([`DrainLedger`]), until no worker of an
//!    older line holds its liveness lock and every worker seen with a free
//!    lock (also one whose row is gone since) was first seen free at least
//!    its owner-gone span before the read. Past the advance wait (the
//!    largest [`worker_wait_bound`] seen, plus [`drain_observation_slack`]):
//!    [`UpgradeError::OlderLineWorkersLive`].
//! 4. `horsies_begin_line_migration` writes `MIGRATING`, in one READ
//!    COMMITTED transaction with `lock_timeout` = the caller work bound and
//!    a deadline of that lock wait plus the caller work bound. A worker that
//!    took its lock after the last read (`WORKERS_LIVE`) returns to the
//!    drain; a lock wait met (an open transaction holds the line table)
//!    rolls back on the holder session and returns to the drain at most
//!    [`MIGRATING_LOCK_WAIT_TRIES`] times
//!    ([`UpgradeError::LineTableLockWaitExhausted`]). The advance wait does
//!    not end the run after a lock wait met: the drain had ended.
//! 5. The install under the install lock (`InstallLineRule::Upgrade`): the
//!    pending migrations, the last one with `horsies_settle_line_advance`.
//!    The settle runs alone only when the install applied no migration;
//!    applied migrations with the line still `MIGRATING` are a defect of the
//!    install, and the run panics. A migration that the server refuses with
//!    a permanent SQLSTATE is recorded on the stored line
//!    (`horsies_record_line_migration_failure`): the workers of the newer
//!    line then stop trying the advance by themselves; a rerun of the
//!    command still tries it, and its settle clears the record.
//!
//! Every end after the request names what stays ([`AdvanceState`]); in the
//! drain that is the request and the ways out: run `horsies upgrade` again,
//! run `horsies upgrade --withdraw`, or let the workers of the older line
//! restart with backoff: once no run has held the request for
//! [`ADVANCE_ABANDONMENT_GRACE`], counted from the first read of such a
//! worker that found no holder, that worker withdraws it.
//!
//! A worker of this build's line that finds `MIGRATING` to its line with no
//! holder finishes step 5 itself ([`run::finish_advance`]), under the
//! advance holder lock, unless a refused migration is recorded.
//!
//! `horsies upgrade --withdraw` ([`run::withdraw_advance`]) withdraws a
//! request that no run holds, at once. It never withdraws a request that a
//! running advance holds, nor one whose migrations started.
//!
//! Cancel: the caller's cancel ([`UpgradeCancel`]) is read before each
//! write and during each wait. A cancelled run ends with
//! [`UpgradeError::Interrupted`]. The install of step 5 and of the first and
//! same-line paths is not cut once it started: it runs to its end within its
//! own bounds (the install lock wait, the lock wait of each migration), so
//! no migration transaction is left by a cancel.
//!
//! What a run never does: start, stop or kill a process; refuse producers
//! of the older line during the drain; roll back a committed migration;
//! withdraw a request after `MIGRATING`; withdraw its own request, on any
//! end. A rerun after any end continues from the stored state.

use std::fmt;
use std::time::Duration;

use chrono::{DateTime, Utc};

use crate::broker::core_rows::RowDecodeError;
use crate::broker::error::BrokerError;
use crate::broker::migrations::ChainSettle;
use crate::broker::release_line::boot::ADVANCE_ABANDONMENT_GRACE;
use crate::broker::release_line::{
    LineReading, LineStage, ReleaseLine, ReleaseLineRefusal, StoredLine,
};
use crate::broker::stale_recovery::OwnerRegainBound;
use crate::broker::PoolSettingsError;
use crate::core::config::worker_profile::MAX_DRAIN_TIMEOUT;
use crate::db::StatementFailure;
use crate::worker::liveness::{LIVENESS_PROBE_INTERVAL, OWNER_GONE_MARGIN};
use crate::worker::recovery::owner_gone::owner_gone_span;
use crate::SqlStateCode;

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

/// The connections of the session-work pool that one run holds at once: the
/// advance holder session, held for the whole run, and the session of the
/// install (its state read, then the install lock). A pool that admits
/// fewer batch checkouts is refused before the first write
/// ([`UpgradeError::SessionPoolTooSmall`]): such a run would write
/// `MIGRATING` and then fail to check out the install session.
pub(crate) const UPGRADE_SESSIONS: u32 = 2;

/// The most tries of the step that writes `MIGRATING` that meet the lock
/// wait on `horsies_release_line` (55P03). Each try queues every fence call
/// (every producer write and liveness take) behind it for up to the caller
/// work bound, so the tries are few; past them the run ends with
/// [`UpgradeError::LineTableLockWaitExhausted`].
pub(crate) const MIGRATING_LOCK_WAIT_TRIES: u32 = 3;

/// The most workers that the drain remembers as seen with a free lock,
/// also after their row is gone, until their owner-gone span passed. A
/// worker that does not fit is not remembered, and the drain does not end
/// while any such worker could be left out: a judgement only comes later,
/// never earlier.
pub(crate) const DRAIN_LEDGER_CAP: usize = 10_000;

/// The largest lock release bound or regain bound that a liveness row may
/// record: twice the largest drain timeout of a worker profile
/// ([`MAX_DRAIN_TIMEOUT`], 24 hours). A lock release bound is the drain
/// timeout plus stop steps of minutes; a regain bound is at most the
/// fail-closed window (1 hour). A larger value is a row that no build of
/// the line writes, and is refused as a row decode error, so one row cannot
/// make the advance wait unbounded.
pub(crate) const RECORDED_BOUND_CEILING: Duration = MAX_DRAIN_TIMEOUT.saturating_mul(2);

/// The observation slack of the advance wait, for a caller work bound of
/// `caller_work_bound`: two probe intervals and one caller work bound. A
/// worker that loses its session at the end of its drain is first read
/// free up to one probe interval and one read later, and the read that
/// judges it starts up to one more probe interval and read after its span.
/// Pure.
pub(crate) const fn drain_observation_slack(caller_work_bound: Duration) -> Duration {
    LIVENESS_PROBE_INTERVAL
        .saturating_mul(2)
        .saturating_add(caller_work_bound)
}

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

/// A custom code of the stored rows whose text is the text of a built-in
/// code of this build, at one place. Frozen.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HeldCustomCode {
    /// The table and column, by the names before the run-table migration.
    pub place: String,
    /// The text of the code.
    pub code: String,
    /// The number of rows at `place` that hold `code`; at least 1.
    pub rows: u64,
}

/// The answer of the custom-code check of step 1 (`UpgradePort::custom_codes`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum CustomCodeCheck {
    /// The database holds no `horsies_workflows` table: no schema, or the
    /// run-table migration is applied. The check does not apply.
    NoTableBeforeTheRunTables,
    /// No stored custom code has the text of a built-in code.
    NoneHeld,
    /// Each code with its place and row count; not empty, in place and code
    /// order.
    Held(Vec<HeldCustomCode>),
}

/// Whether a read returned every row it asked for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WorkerListReach {
    /// Fewer rows than the batch: every row is in the list.
    Complete,
    /// A full batch: rows after the last one can exist.
    Cut,
}

/// The state that a run leaves when it ends before it settles: what stays,
/// and the ways out.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AdvanceState {
    /// The run wrote nothing: the database is as it was.
    NothingWritten,
    /// The advance request from `from` to `to` stays. Once this process
    /// ends, no session holds the advance. The ways out: run `horsies
    /// upgrade` again (it continues the drain); run `horsies upgrade
    /// --withdraw` (the fleet runs on at `from`); or let the workers of
    /// `from` restart with backoff: they are refused until no run has held
    /// the request for [`ADVANCE_ABANDONMENT_GRACE`], counted from the first
    /// read of such a worker that found no holder, and that worker then
    /// withdraws it. Producers of `from` keep their writes meanwhile.
    Draining { from: ReleaseLine, to: ReleaseLine },
    /// `MIGRATING` from `from` to `to` committed and the install did not
    /// end: no line is admitted for writes. A rerun installs the chain and
    /// settles; so does the first worker of `to` that starts while no run
    /// holds the advance, unless a refused advance migration is recorded.
    Migrating { from: ReleaseLine, to: ReleaseLine },
}

impl fmt::Display for AdvanceState {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NothingWritten => write!(formatter, "nothing was written"),
            Self::Draining { from, to } => write!(
                formatter,
                "the advance request from release line {from} to {to} stays; run horsies upgrade \
                 again to continue the drain, or horsies upgrade --withdraw to withdraw it now; \
                 workers of release line {from} that restart with backoff withdraw it themselves \
                 once no horsies upgrade has held it for {} s; producers of release line {from} \
                 keep writing meanwhile",
                ADVANCE_ABANDONMENT_GRACE.as_secs()
            ),
            Self::Migrating { from, to } => write!(
                formatter,
                "the advance from release line {from} to {to} is migrating; run horsies upgrade \
                 again to settle it, or start a worker of release line {to}: it finishes the \
                 advance when no horsies upgrade holds it and no refused migration is recorded"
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
         {own_line}; nothing was written"
    )]
    ReleaseLineNewer {
        stored: LineStage,
        own_line: ReleaseLine,
    },
    /// Another session holds the advance: a run of `horsies upgrade`, or a
    /// worker of the target line that finishes it. Nothing was written.
    /// Retryable after that session ends.
    #[error(
        "another session holds the advance (a running horsies upgrade, or a worker of the target \
         line that finishes it; requested by {requested_by}); nothing was written"
    )]
    AdvanceInProgress { requested_by: AdvanceRequester },
    /// An advance to another line has migrations committed; only a build of
    /// `migrating_to` finishes it. Nothing was written. Not retryable with
    /// this build.
    #[error(
        "the database is migrating to release line {migrating_to}; run horsies upgrade with a \
         build of that line; this build is release line {own_line}; nothing was written"
    )]
    AdvanceConflict {
        migrating_to: ReleaseLine,
        own_line: ReleaseLine,
    },
    /// The session-work pool admits fewer batch checkouts than a run holds
    /// at once ([`UPGRADE_SESSIONS`]). Nothing was written. Retryable after
    /// `pool_size + max_overflow` is raised.
    #[error(
        "the session pool admits {sessions} connection(s) for this work; horsies upgrade holds \
         {required} at once (the advance and the install); raise pool_size + max_overflow; \
         nothing was written"
    )]
    SessionPoolTooSmall { sessions: u32, required: u32 },
    /// The pools of the handle could not open again: after a close, the run
    /// opens new pools and loads the connection plan of each again (the TLS
    /// files, `~/.pgpass`, the process user name), and a plan no longer
    /// loads. A connected handle whose pools are open never gives it.
    /// Nothing was written.
    #[error("the pools of the handle did not open: {cause}; nothing was written")]
    PoolSettingsRefused { cause: PoolSettingsError },
    /// Workers of a build before the release line hold their liveness
    /// lock; they never drain for an advance. `state` is what stays.
    /// Retryable after they stop.
    #[error(
        "workers of a build before the release line are live: {}; stop them, then run \
         horsies upgrade again; {state}",
        worker_list(.workers, *.reach)
    )]
    WorkersWithoutReleaseLine {
        workers: Vec<String>,
        reach: WorkerListReach,
        state: AdvanceState,
    },
    /// The advance wait ended with workers of `from` still waited for. The
    /// request stays.
    #[error(
        "workers of an older release line did not drain within {} s: {}; {}",
        .waited.as_secs(),
        waited_list(.workers, *.reach),
        AdvanceState::Draining { from: *.from, to: *.to }
    )]
    OlderLineWorkersLive {
        workers: Vec<WaitedWorker>,
        reach: WorkerListReach,
        waited: Duration,
        from: ReleaseLine,
        to: ReleaseLine,
    },
    /// The step that writes `MIGRATING` met its lock wait on
    /// `horsies_release_line` (a transaction holds the line table: a
    /// producer write or a liveness take that did not end) on
    /// [`MIGRATING_LOCK_WAIT_TRIES`] tries. Nothing of it committed; the
    /// request stays.
    #[error(
        "the step that writes MIGRATING waited longer than {} ms for the lock on \
         horsies_release_line on {attempts} tries; {}",
        .lock_wait.as_millis(),
        AdvanceState::Draining { from: *.from, to: *.to }
    )]
    LineTableLockWaitExhausted {
        attempts: u32,
        lock_wait: Duration,
        from: ReleaseLine,
        to: ReleaseLine,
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
    /// Stored custom codes have the text of a built-in code of this build:
    /// after the run-table migration they would read as that built-in code.
    /// Nothing was written. Retryable after no stored row holds such a
    /// custom code.
    #[error(
        "stored custom error codes have the text of a built-in code of this build: {}; nothing \
         was written",
        held_list(.held)
    )]
    CustomCodesNamedAsBuiltIn { held: Vec<HeldCustomCode> },
    /// The caller cancelled the run.
    #[error("horsies upgrade was interrupted: {at}")]
    Interrupted { at: AdvanceState },
    /// A statement of the run failed. `state` is what the steps before it
    /// left; a `COMMIT` with an unknown outcome may also have written its
    /// own step. Retryable when the failure is transient.
    #[error("a statement of horsies upgrade failed: {cause}; {state}")]
    DatabaseUnavailable {
        cause: StatementFailure,
        state: AdvanceState,
    },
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
            Self::SessionPoolTooSmall { .. } => "SESSION_POOL_TOO_SMALL",
            Self::PoolSettingsRefused { .. } => "POOL_SETTINGS_REFUSED",
            Self::LineTableLockWaitExhausted { .. } => "LINE_TABLE_LOCK_WAIT_EXHAUSTED",
            Self::WorkersWithoutReleaseLine { .. } => "WORKERS_WITHOUT_RELEASE_LINE",
            Self::OlderLineWorkersLive { .. } => "OLDER_LINE_WORKERS_LIVE",
            Self::LockWaitExhausted { .. } => "LOCK_WAIT_EXHAUSTED",
            Self::InstallFailed { .. } => "INSTALL_FAILED",
            Self::LineChanged => "LINE_CHANGED",
            Self::CustomCodesNamedAsBuiltIn { .. } => "CUSTOM_CODES_NAMED_AS_BUILT_IN",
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

fn held_list(held: &[HeldCustomCode]) -> String {
    let entries: Vec<String> = held
        .iter()
        .map(|code| format!("{} in {} ({} rows)", code.code, code.place, code.rows))
        .collect();
    entries.join("; ")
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
        LineReading::NoSchema
        | LineReading::SchemaBeforeLine
        | LineReading::FirstUpgradeStopped { .. }
        | LineReading::NotSettled => {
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
        LineReading::NoSchema
        | LineReading::SchemaBeforeLine
        | LineReading::FirstUpgradeStopped { .. }
        | LineReading::NotSettled => {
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

/// A worker that a read found with its lock free: the end of the first
/// read of the run of reads that found it free, and its owner-gone span.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct FreeSeen {
    first: tokio::time::Instant,
    span: Duration,
}

/// Whether every worker seen free fitted in the memory of the drain.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LedgerOverflow {
    /// Every worker seen free is remembered.
    NoneLeftOut,
    /// A worker seen free did not fit ([`DRAIN_LEDGER_CAP`]): the drain
    /// does not end before this instant, the latest end of the span of a
    /// worker left out.
    LeftOutUntil(tokio::time::Instant),
}

/// The memory of the drain, one per run of the command: each worker that a
/// read found with its lock free, until its owner-gone span passed, also
/// after its row is gone (the sweep of ended liveness rows can delete a row
/// before the owner-gone span of the drain: a missing row is not a clean
/// end). A worker whose lock a read found held forgets its free reads. At
/// most [`DRAIN_LEDGER_CAP`] workers.
#[derive(Debug)]
pub(crate) struct DrainLedger {
    free_seen: std::collections::BTreeMap<String, FreeSeen>,
    overflow: LedgerOverflow,
}

impl Default for DrainLedger {
    fn default() -> Self {
        Self {
            free_seen: std::collections::BTreeMap::new(),
            overflow: LedgerOverflow::NoneLeftOut,
        }
    }
}

impl DrainLedger {
    /// The verdict of `read`, which started at `started` and ended at
    /// `ended`. The drain ends when the read is complete, no row has a held
    /// lock, and every worker seen free (in this read or an earlier one) was
    /// first seen free at least its owner-gone span before `started`.
    pub(crate) fn judge(
        &mut self,
        read: &WaitedRead,
        started: tokio::time::Instant,
        ended: tokio::time::Instant,
    ) -> DrainVerdict {
        let mut lineless = Vec::new();
        let mut drained = matches!(read.reach, WorkerListReach::Complete);
        let mut free_now = std::collections::BTreeSet::new();
        for worker in &read.workers {
            match (worker.lock, worker.record) {
                (LivenessLock::Held, WaitedRecord::NotRecorded) => {
                    lineless.push(worker.worker_id.clone());
                }
                (LivenessLock::Held, WaitedRecord::Recorded { .. }) => {
                    drained = false;
                    let _forgotten = self.free_seen.remove(&worker.worker_id);
                }
                (LivenessLock::Free, record) => {
                    let _first_in_read = free_now.insert(worker.worker_id.as_str());
                    let span = free_worker_span(record);
                    let first = self.remember(&worker.worker_id, span, ended);
                    if started < first + span {
                        drained = false;
                    }
                }
            }
        }
        // A worker seen free earlier whose row is gone stays until its span
        // passed.
        self.free_seen.retain(|worker_id, seen| {
            free_now.contains(worker_id.as_str()) || started < seen.first + seen.span
        });
        let waiting_absent = self.free_seen.iter().any(|(worker_id, seen)| {
            !free_now.contains(worker_id.as_str()) && started < seen.first + seen.span
        });
        let left_out = match self.overflow {
            LedgerOverflow::NoneLeftOut => false,
            LedgerOverflow::LeftOutUntil(until) => started < until,
        };
        match (lineless.is_empty(), drained && !waiting_absent && !left_out) {
            (false, _) => DrainVerdict::WorkersWithoutLine { workers: lineless },
            (true, true) => DrainVerdict::Drained,
            (true, false) => DrainVerdict::Waiting,
        }
    }

    /// The first free read of `worker_id`: the remembered one, or `ended`
    /// for a worker seen free for the first time, which is remembered when
    /// it fits ([`DRAIN_LEDGER_CAP`]) and else keeps the drain from ending
    /// until its span passed.
    fn remember(
        &mut self,
        worker_id: &str,
        span: Duration,
        ended: tokio::time::Instant,
    ) -> tokio::time::Instant {
        if let Some(seen) = self.free_seen.get(worker_id) {
            return seen.first;
        }
        match self.free_seen.len() < DRAIN_LEDGER_CAP {
            true => {
                let _new = self
                    .free_seen
                    .insert(worker_id.to_owned(), FreeSeen { first: ended, span });
            }
            false => {
                let until = ended + span;
                self.overflow = match self.overflow {
                    LedgerOverflow::NoneLeftOut => LedgerOverflow::LeftOutUntil(until),
                    LedgerOverflow::LeftOutUntil(earlier) => {
                        LedgerOverflow::LeftOutUntil(earlier.max(until))
                    }
                };
            }
        }
        ended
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
    /// The step met its lock wait of `lock_wait` (55P03) and rolled back:
    /// nothing changed.
    LockWaitMet { lock_wait: Duration },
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

/// The longest text of a recorded refused migration: the column CHECK of
/// `horsies_release_line.migration_failure`.
pub(crate) const MIGRATION_FAILURE_TEXT_MAX_CHARS: usize = 1024;

/// An advance migration that the server refused with a permanent SQLSTATE,
/// as the stored line records it. Frozen.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct MigrationFailure {
    version: i64,
    sqlstate: SqlStateCode,
    failure: String,
}

impl MigrationFailure {
    /// The failure of migration `version` that the server refused with
    /// `sqlstate`: the text of `failure`, cut to
    /// [`MIGRATION_FAILURE_TEXT_MAX_CHARS`] characters. Pure.
    pub(crate) fn of_refusal(version: i64, sqlstate: SqlStateCode, failure: &str) -> Self {
        Self {
            version,
            sqlstate,
            failure: failure
                .chars()
                .take(MIGRATION_FAILURE_TEXT_MAX_CHARS)
                .collect(),
        }
    }

    /// The failure of the columns of a stored record. Pure.
    pub(crate) fn of_stored(version: i64, sqlstate: SqlStateCode, failure: String) -> Self {
        Self {
            version,
            sqlstate,
            failure,
        }
    }

    pub(crate) fn version(&self) -> i64 {
        self.version
    }

    pub(crate) fn sqlstate(&self) -> SqlStateCode {
        self.sqlstate
    }

    pub(crate) fn failure(&self) -> &str {
        &self.failure
    }
}

impl fmt::Display for MigrationFailure {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "schema migration {} was refused with SQLSTATE {}: {}",
            self.version, self.sqlstate, self.failure
        )
    }
}

/// Whether the stored line records a refused advance migration.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum MigrationFailureRecord {
    NotRecorded,
    /// Recorded at `failed_at`.
    Recorded {
        failed_at: DateTime<Utc>,
        failure: MigrationFailure,
    },
}

/// The answer of `horsies_record_line_migration_failure`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RecordAnswer {
    /// The failure is recorded.
    Recorded,
    /// The stored line does not migrate: nothing changed.
    NotMigrating,
    /// The stored line migrates to another line: nothing changed.
    OtherTarget,
}

impl RecordAnswer {
    /// The answer of its text. Pure.
    ///
    /// Errors: an unknown text.
    pub(crate) fn decode(answer: &str) -> Result<Self, String> {
        match answer {
            "RECORDED" => Ok(Self::Recorded),
            "NOT_MIGRATING" => Ok(Self::NotMigrating),
            "OTHER_TARGET" => Ok(Self::OtherTarget),
            other => Err(format!(
                "horsies_record_line_migration_failure answered {other:?}"
            )),
        }
    }
}

/// How a worker's finish of an advance to its own line ended
/// ([`run::finish_advance`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum FinishEnd {
    /// This finish ran the rest of the chain, or the settle alone: the
    /// database is settled at the worker's line.
    Finished,
    /// The line read under the holder lock was already settled at the
    /// worker's line: another process finished the advance first. Nothing
    /// was written.
    SettledBefore,
    /// Another session holds the advance holder lock (a running `horsies
    /// upgrade`, or another worker of the line that finishes the advance).
    /// Nothing was written.
    HolderLive,
    /// A refused advance migration is recorded: no worker tries the advance
    /// again until `horsies upgrade` settles it. Nothing was written.
    FailureRecorded {
        failed_at: DateTime<Utc>,
        failure: MigrationFailure,
    },
}

/// Why a worker's finish of an advance to its own line did not end
/// ([`run::finish_advance`]). Each variant states what remains true.
#[derive(Debug)]
pub(crate) enum FinishError {
    /// The stored line changed while the finish ran: the line table is
    /// gone, the line read under the holder lock is neither `MIGRATING` to
    /// the worker's line nor settled at it, or the install or the settle
    /// found another line. Nothing more was written. Retryable: a later
    /// start reads the line again.
    LineChanged,
    /// A statement failed: the holder take, a read, the settle alone, or the
    /// install outside a migration transaction. The migrations that
    /// committed stay. Retryable when the failure is transient.
    Statement(StatementFailure),
    /// A row did not have the shape its reader requires. Not retryable.
    RowDecode(RowDecodeError),
    /// A migration met its lock wait on every run of the install; the
    /// migrations before it stay. Retryable.
    LockWaitExhausted {
        version: i64,
        lock_wait: Duration,
        failure: StatementFailure,
    },
    /// The install failed: a migration transaction rolled back (a refused
    /// migration is recorded first), the install lock was not taken, or the
    /// stored schema refused this build. Retryable when `cause` is.
    InstallFailed { cause: BrokerError },
}

/// How `horsies upgrade --withdraw` ended when it withdrew a request: the
/// database stays at `from`, and the request to `to` is gone.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AdvanceWithdrawn {
    pub from: ReleaseLine,
    pub to: ReleaseLine,
}

impl AdvanceWithdrawn {
    /// The name of the outcome in the report of the command. Pure.
    pub const fn name(&self) -> &'static str {
        "WITHDRAWN"
    }
}

impl fmt::Display for AdvanceWithdrawn {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "the advance request from release line {} to {} is withdrawn; the database stays at \
             release line {}, and its workers start again",
            self.from, self.to, self.from
        )
    }
}

/// Why `horsies upgrade --withdraw` withdrew nothing. Each variant states
/// what remains true.
#[derive(Debug, thiserror::Error)]
pub enum WithdrawError {
    /// The stored line holds no advance request. Nothing was written. Not
    /// retryable: there is nothing to withdraw.
    #[error("no advance request is stored: the database is at {stored}; nothing was written")]
    NotRequested { stored: StoredLine },
    /// Another session holds the advance: a running `horsies upgrade` (the
    /// request is not abandoned), or a worker of the target line that
    /// finishes it. Nothing was written. Retryable after that session ends.
    #[error(
        "another session holds the advance (a running horsies upgrade, or a worker of the target \
         line that finishes it; requested by {requested_by}); nothing was written"
    )]
    AdvanceInProgress { requested_by: AdvanceRequester },
    /// The migrations of the advance from `from` to `to` started: a
    /// migrating advance is never withdrawn. Nothing was written. Not
    /// retryable: run `horsies upgrade` with a build of `to`.
    #[error(
        "the advance from release line {from} to {to} is migrating and is never withdrawn; run \
         horsies upgrade with a build of release line {to}; nothing was written"
    )]
    MigrationStarted { from: ReleaseLine, to: ReleaseLine },
    /// The stored line changed between the read and the withdraw. Nothing
    /// was written. Retryable: a rerun reads the line again.
    #[error(
        "the stored release line changed while horsies upgrade --withdraw ran; nothing was \
         written; run it again"
    )]
    LineChanged,
    /// The pools of the handle could not open again after a close. Nothing
    /// was written.
    #[error("the pools of the handle did not open: {cause}; nothing was written")]
    PoolSettingsRefused { cause: PoolSettingsError },
    /// A statement failed. Nothing was written, except when the reply to the
    /// withdraw was lost (`OutcomeUnknown`): the request may be withdrawn.
    /// Retryable when the failure is transient.
    #[error("a statement of horsies upgrade --withdraw failed: {cause}")]
    DatabaseUnavailable { cause: StatementFailure },
    /// A row did not have the shape its reader requires. Not retryable.
    #[error("horsies upgrade --withdraw: {0}")]
    RowDecode(RowDecodeError),
}

impl WithdrawError {
    /// The name of the error in the report of the command. Pure.
    pub const fn name(&self) -> &'static str {
        match self {
            Self::NotRequested { .. } => "NOT_REQUESTED",
            Self::AdvanceInProgress { .. } => "ADVANCE_IN_PROGRESS",
            Self::MigrationStarted { .. } => "MIGRATION_STARTED",
            Self::LineChanged => "LINE_CHANGED",
            Self::PoolSettingsRefused { .. } => "POOL_SETTINGS_REFUSED",
            Self::DatabaseUnavailable { .. } => "DATABASE_UNAVAILABLE",
            Self::RowDecode(_) => "ROW_DECODE",
        }
    }
}

/// The report of a run of `horsies upgrade --withdraw`: exit status 0 for a
/// withdrawn request, 1 for every error. Pure.
pub fn withdraw_report(ended: &Result<AdvanceWithdrawn, WithdrawError>) -> UpgradeReport {
    match ended {
        Ok(withdrawn) => UpgradeReport::Done {
            outcome: withdrawn.name(),
            text: format!(
                "horsies upgrade --withdraw: {}: {withdrawn}",
                withdrawn.name()
            ),
        },
        Err(error) => UpgradeReport::Refused {
            outcome: error.name(),
            text: format!("horsies upgrade --withdraw: {}: {error}", error.name()),
        },
    }
}
