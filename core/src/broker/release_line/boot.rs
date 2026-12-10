//! The release line check at the first operation of a handle: a read of the
//! stored line before any migration, in every schema mode (a reading with no
//! settled line that refuses the process is read once more under the install
//! lock in share mode).
//!
//! - [`line_verdict`] is the decision, pure: what a process of line `own`
//!   does for what it read, by its role ([`LineRole`]) and by whether its
//!   schema mode installs ([`LineCheckMode`]).
//! - [`check_line_at_first_operation`] reads the line
//!   (`horsies_release_line_stage()`, which reads no `pg_locks`) and applies
//!   the decision. A reading with no settled line that refuses the process
//!   is not final ([`reading_before_lock`]): an install that holds the
//!   install lock writes the bookkeeping, the release line table and the
//!   settled line in one transaction (`crate::broker::migrations`). The check
//!   then reads the line again under the install lock in share mode, in one
//!   transaction (`crate::broker::migrations::read_line_under_install_lock`),
//!   which waits while an install holds the lock, and that reading decides.
//!   The wait is at most the wait of an installer for a process that
//!   installs, and the request bound of its handle for a process that does
//!   not ([`lock_of_the_read`]). The check never waits for a change of a
//!   stored line, and it writes nothing.
//! - [`line_verdict_under_install_lock`] is the same decision for the read
//!   that an install runs again under the install lock, before its first
//!   migration: a line that another installer settled while this install
//!   waited for the lock refuses it.
//!
//! No code of this build requests, migrates or withdraws an advance of the
//! line. A stored advance stage, written by another build, decides as a
//! stored line: an advance requested from this build's line supersedes a
//! worker of the line and admits every other process of it (the writers of
//! a line are admitted while its workers drain); every other advance stage
//! refuses this build.

use std::cmp::Ordering;
use std::fmt;
use std::time::Duration;

use chrono::{DateTime, Utc};

use crate::broker::core_rows::{column, one_row, query_in, query_on, RowDecodeError, StatementLog};
use crate::broker::error::InstallLockFailure;
use crate::broker::migrations::{read_line_under_install_lock, InstallLockPlan};
use crate::broker::release_line::failure_record::MigrationFailure;
use crate::broker::release_line::{names_a_missing_object, LineStage, ReleaseLine};
use crate::db::{
    CheckoutClass, CorePool, PooledConnection, Row, StatementFailure, Transaction, TypedStatement,
    WorkDeadline,
};
use crate::SqlStateCode;

#[cfg(test)]
mod tests;

/// `horsies_release_line_stage()`: the stage columns of the stored line,
/// with no read of `pg_locks`. No parameter. No row: no line has settled.
pub(crate) static RELEASE_LINE_READING: TypedStatement = TypedStatement::new(
    "release_line_reading",
    "SELECT state, settled_line, target_line FROM horsies_release_line_stage()",
    &[],
);

/// What one read of the stored line found.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LineReading {
    /// The database has no `horsies_release_line_stage` (SQLSTATE `42883`
    /// or `42P01`) and no migration bookkeeping table
    /// (`horsies_migrations`): an empty database, or horsies objects that
    /// no install wrote (the install classifies and refuses those). A first
    /// install settles the line of its build.
    NoSchema,
    /// The database has no `horsies_release_line_stage` and has the
    /// migration bookkeeping table: a horsies schema of a chain before the
    /// release line. No process of this build installs into it.
    SchemaBeforeLine,
    /// The table holds no row: no line has settled.
    NotSettled,
    /// The stored stage (never [`LineStage::NotSettled`]).
    Stored { stage: LineStage },
}

/// What the check found stored, as a refusal names it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StoredLine {
    /// No release line table and no migration bookkeeping table: an empty
    /// database (or horsies objects that no install of a chain wrote).
    NoSchema,
    /// No release line table, and the migration bookkeeping table: a
    /// horsies schema of a chain before the release line.
    SchemaBeforeLine,
    /// The stored stage.
    Stage(LineStage),
}

impl fmt::Display for StoredLine {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NoSchema => write!(formatter, "no horsies schema"),
            Self::SchemaBeforeLine => write!(
                formatter,
                "a horsies schema before the release line (no release line table)"
            ),
            Self::Stage(stage) => write!(formatter, "{stage}"),
        }
    }
}

impl LineReading {
    /// The stored line that a refusal names for this reading. Pure.
    pub(crate) fn stored_line(self) -> StoredLine {
        match self {
            Self::NoSchema => StoredLine::NoSchema,
            Self::SchemaBeforeLine => StoredLine::SchemaBeforeLine,
            Self::NotSettled => StoredLine::Stage(LineStage::NotSettled),
            Self::Stored { stage } => StoredLine::Stage(stage),
        }
    }
}

/// Which process checks the line. Only a worker stops while an advance from
/// its line is requested (its workers drain).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LineRole {
    Worker,
    /// A producer, a scheduler outside a worker, a web process, a CLI.
    Other,
}

/// Whether the schema mode of the handle installs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LineCheckMode {
    /// `MigrateAndValidate`: the install that follows the check applies the
    /// baseline of the line, and settles the first line of a database that
    /// has none.
    Install,
    /// `ObserveOnly` and `AssumeInitialized`: no schema statement runs.
    NoInstall,
}

/// Why the line refuses a process. Not retryable: the refusal of a stored
/// stage is at once, and a reading with no settled line refuses only after
/// its read under the install lock, when no install holds the lock; the
/// same build is refused until the stored line changes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ReleaseLineRefusal {
    /// The database is at a line above this build's line.
    #[error(
        "release line {own_line} is older than the database: the database is at {stored}; run a \
         build of the database's line"
    )]
    Newer {
        stored: LineStage,
        own_line: ReleaseLine,
    },
    /// The database does not admit this build's line yet: an older line,
    /// an advance to it that has not settled, or no settled line.
    #[error(
        "release line {own_line} is not yet admitted: the database is at {stored}; run horsies \
         upgrade with this build first"
    )]
    NotYetAdvanced {
        stored: StoredLine,
        own_line: ReleaseLine,
    },
    /// An advance away from this build's line runs: its workers drain, or
    /// its migrations run.
    #[error(
        "release line {own_line} is superseded: an advance to release line {to} runs; run a build \
         of release line {to}"
    )]
    Superseded {
        own_line: ReleaseLine,
        to: ReleaseLine,
    },
}

/// A migration of the advance from `from` to `to`, which the stored line
/// migrates, failed for good, and the stored line records the failure: the
/// server refused migration `version` with SQLSTATE `sqlstate` and the text
/// `failure` (at most 1024 characters), recorded at `failed_at` on the
/// database clock. `own_line` is the line of the refused process. No line
/// is admitted for writes, and no worker tries the advance again while the
/// record stands. Nothing was written.
///
/// Not retryable: no automatic try ends it. The operator fixes the cause
/// that the record names, then runs `horsies upgrade` with a build of
/// release line `to`; the settle of that run clears the record, and the
/// same call succeeds after it.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error(
    "release line {own_line} is not admitted: the advance from release line {from} to {to} \
     stopped, because schema migration {version} was refused with SQLSTATE {sqlstate}: \
     {failure} (recorded at {failed_at}); no worker tries the advance again; fix the cause, \
     then run horsies upgrade with a build of release line {to}"
)]
pub struct ReleaseLineMigrationFailed {
    pub from: ReleaseLine,
    pub to: ReleaseLine,
    pub own_line: ReleaseLine,
    pub version: i64,
    pub sqlstate: SqlStateCode,
    pub failure: String,
    pub failed_at: DateTime<Utc>,
}

impl ReleaseLineMigrationFailed {
    /// The refusal of a process of line `own_line` by the advance from
    /// `from` to `to`, whose failure `failure` the stored line recorded at
    /// `failed_at`. Pure.
    pub(crate) fn of_record(
        from: ReleaseLine,
        to: ReleaseLine,
        own_line: ReleaseLine,
        failed_at: DateTime<Utc>,
        failure: &MigrationFailure,
    ) -> Self {
        Self {
            from,
            to,
            own_line,
            version: failure.version(),
            sqlstate: failure.sqlstate(),
            failure: failure.failure().to_owned(),
            failed_at,
        }
    }
}

/// The decision of the check, and of the read under the install lock.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LineVerdict {
    /// The process continues; an install applies the baseline of its line.
    Current,
    /// The process stops at once; nothing was written.
    Refuse(ReleaseLineRefusal),
}

/// The decision of the stored line for a process of line `own` before its
/// role decides a drain of `own`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum StageVerdict {
    /// The process continues; an install applies the baseline.
    Current,
    /// An advance away from `own` to `to` is requested: the workers of `own`
    /// drain, its writers are admitted.
    OwnLineDraining { to: ReleaseLine },
    /// The process stops at once, whatever its role.
    Refuse(ReleaseLineRefusal),
}

/// The decision for a process of line `own` in `role` and `mode` that read
/// `reading`. Pure.
///
/// - No schema (an empty database): an install continues (the install
///   settles at `own`); a process that does not install is refused as not
///   yet advanced.
/// - A schema before the release line: every process is refused as not
///   yet advanced.
/// - No settled line (the table and no row): an install continues; a
///   process that does not install is refused as not yet advanced.
/// - Settled at `own`: continue. Below `own`: not yet advanced. Above:
///   newer.
/// - An advance from `own` requested: a worker is superseded; every other
///   process continues.
/// - An advance from `own` migrating: superseded, every role.
/// - An advance from a line below `own` (to `own` or past it): not yet
///   advanced; from a line above `own`: newer.
pub(crate) fn line_verdict(
    reading: LineReading,
    own: ReleaseLine,
    role: LineRole,
    mode: LineCheckMode,
) -> LineVerdict {
    match stage_verdict(reading, own, mode) {
        StageVerdict::Current => LineVerdict::Current,
        StageVerdict::OwnLineDraining { to } => match role {
            LineRole::Worker => {
                LineVerdict::Refuse(ReleaseLineRefusal::Superseded { own_line: own, to })
            }
            LineRole::Other => LineVerdict::Current,
        },
        StageVerdict::Refuse(refusal) => LineVerdict::Refuse(refusal),
    }
}

/// The decision of the stored line in `reading` for a process of line
/// `own` in `mode`, before its role decides a drain of `own`. Pure.
fn stage_verdict(reading: LineReading, own: ReleaseLine, mode: LineCheckMode) -> StageVerdict {
    let stage = match reading {
        LineReading::NoSchema => {
            return not_settled_verdict(StoredLine::NoSchema, own, mode);
        }
        LineReading::SchemaBeforeLine => {
            return StageVerdict::Refuse(ReleaseLineRefusal::NotYetAdvanced {
                stored: StoredLine::SchemaBeforeLine,
                own_line: own,
            });
        }
        LineReading::NotSettled => {
            return not_settled_verdict(StoredLine::Stage(LineStage::NotSettled), own, mode);
        }
        LineReading::Stored { stage } => stage,
    };
    match stage {
        LineStage::NotSettled => {
            not_settled_verdict(StoredLine::Stage(LineStage::NotSettled), own, mode)
        }
        LineStage::Settled { line } => match line.cmp(&own) {
            Ordering::Equal => StageVerdict::Current,
            Ordering::Less => not_yet_advanced(stage, own),
            Ordering::Greater => newer(stage, own),
        },
        LineStage::AdvanceRequested { from, to } => match from.cmp(&own) {
            Ordering::Equal => StageVerdict::OwnLineDraining { to },
            Ordering::Less => not_yet_advanced(stage, own),
            Ordering::Greater => newer(stage, own),
        },
        LineStage::Migrating { from, to } => match from.cmp(&own) {
            Ordering::Equal => {
                StageVerdict::Refuse(ReleaseLineRefusal::Superseded { own_line: own, to })
            }
            Ordering::Less => not_yet_advanced(stage, own),
            Ordering::Greater => newer(stage, own),
        },
    }
}

/// The verdict when no line has settled: an install settles `own`, and a
/// process that does not install is refused. Pure.
fn not_settled_verdict(stored: StoredLine, own: ReleaseLine, mode: LineCheckMode) -> StageVerdict {
    match mode {
        LineCheckMode::Install => StageVerdict::Current,
        LineCheckMode::NoInstall => StageVerdict::Refuse(ReleaseLineRefusal::NotYetAdvanced {
            stored,
            own_line: own,
        }),
    }
}

fn not_yet_advanced(stored: LineStage, own: ReleaseLine) -> StageVerdict {
    StageVerdict::Refuse(ReleaseLineRefusal::NotYetAdvanced {
        stored: StoredLine::Stage(stored),
        own_line: own,
    })
}

fn newer(stored: LineStage, own: ReleaseLine) -> StageVerdict {
    StageVerdict::Refuse(ReleaseLineRefusal::Newer {
        stored,
        own_line: own,
    })
}

/// Whether a reading of the line before the install lock decides the check.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ReadingBeforeLock {
    /// The verdict of the reading ([`line_verdict`]) decides.
    Decides,
    /// No line has settled, and the verdict refuses the process. An install
    /// can hold the install lock: it writes the bookkeeping, the release
    /// line table and the settled line in one transaction. The check reads
    /// the line again under the install lock in share mode, and that
    /// reading decides.
    ReadAgainUnderLock,
}

/// Whether `reading`, read before the install lock, decides the check of a
/// process of line `own` in `role` and `mode`. Pure.
///
/// - A stored stage decides: its refusal is at once.
/// - A reading with no settled line ([`LineReading::NoSchema`],
///   [`LineReading::SchemaBeforeLine`], [`LineReading::NotSettled`])
///   decides when its verdict admits the process: an install continues, and
///   its own read under the install lock decides before its first
///   migration.
/// - The same reading does not decide when its verdict refuses the process
///   (a schema before the release line; no settled line for a process that
///   does not install): an install that holds the lock may settle the line
///   at its end.
fn reading_before_lock(
    reading: LineReading,
    own: ReleaseLine,
    role: LineRole,
    mode: LineCheckMode,
) -> ReadingBeforeLock {
    match reading {
        LineReading::Stored { .. } => ReadingBeforeLock::Decides,
        LineReading::NoSchema | LineReading::SchemaBeforeLine | LineReading::NotSettled => {
            match line_verdict(reading, own, role, mode) {
                LineVerdict::Refuse(_) => ReadingBeforeLock::ReadAgainUnderLock,
                LineVerdict::Current => ReadingBeforeLock::Decides,
            }
        }
    }
}

/// Why the check did not let the process continue. Nothing was written.
#[derive(Debug, thiserror::Error)]
pub(crate) enum LineCheckError {
    /// The line refuses the process ([`ReleaseLineRefusal`]).
    #[error("{0}")]
    Refused(ReleaseLineRefusal),
    /// The read under the install lock did not run: installers held the
    /// lock for the whole wait `waited`. Retryable: the install ends.
    #[error(
        "the release line check: schema install lock: installers held the lock for the whole \
         wait of {} s",
        waited.as_secs()
    )]
    InstallLock { waited: Duration },
    /// A statement failed.
    #[error("the release line check: {0}")]
    Statement(StatementFailure),
    /// A row does not decode.
    #[error("the release line check: {0}")]
    RowDecode(RowDecodeError),
}

impl LineCheckError {
    /// Whether a later check can pass with the same build and settings: the
    /// rule of its broker error. A line that does not admit this build yet
    /// can settle at it (an installing process installs the database), and
    /// a held install lock clears; a newer or superseding line and a row
    /// that does not decode do not clear; a failed statement by its cause.
    pub(crate) fn is_retryable(&self) -> bool {
        match self {
            Self::Refused(refusal) => match refusal {
                ReleaseLineRefusal::NotYetAdvanced { .. } => true,
                ReleaseLineRefusal::Newer { .. } | ReleaseLineRefusal::Superseded { .. } => false,
            },
            Self::RowDecode(_) => false,
            Self::InstallLock { .. } => true,
            Self::Statement(failure) => {
                crate::broker::error::is_retryable_statement_failure(failure)
            }
        }
    }
}

impl From<LineCheckError> for crate::broker::error::BrokerError {
    fn from(error: LineCheckError) -> Self {
        match error {
            LineCheckError::Refused(refusal) => Self::ReleaseLine(refusal),
            LineCheckError::InstallLock { waited } => {
                Self::InstallLock(InstallLockFailure::WaitBoundReached { waited })
            }
            LineCheckError::Statement(failure) => Self::Statement(failure),
            LineCheckError::RowDecode(error) => Self::RowDecode(error),
        }
    }
}

/// Why one read of the stored line failed. Nothing was written.
#[derive(Debug, thiserror::Error)]
pub(crate) enum LineReadError {
    /// A statement of the read failed.
    #[error("the release line read: {0}")]
    Statement(StatementFailure),
    /// A row of the read does not decode.
    #[error("the release line read: {0}")]
    RowDecode(RowDecodeError),
}

impl From<LineReadError> for LineCheckError {
    fn from(error: LineReadError) -> Self {
        match error {
            LineReadError::Statement(failure) => LineCheckError::Statement(failure),
            LineReadError::RowDecode(error) => LineCheckError::RowDecode(error),
        }
    }
}

impl From<LineReadError> for crate::broker::error::BrokerError {
    fn from(error: LineReadError) -> Self {
        match error {
            LineReadError::Statement(failure) => Self::Statement(failure),
            LineReadError::RowDecode(error) => Self::RowDecode(error),
        }
    }
}

/// Why the read of the stored line under the install lock in share mode
/// failed. Nothing was written.
#[derive(Debug, thiserror::Error)]
pub(crate) enum LockedLineReadError {
    /// Installers held the install lock for the whole wait `waited`.
    /// Retryable: the install ends.
    #[error(
        "the release line read: schema install lock: installers held the lock for the whole \
         wait of {} s",
        waited.as_secs()
    )]
    InstallLock { waited: Duration },
    /// The checkout, a statement of a try or of the read, or a row failed.
    #[error("{0}")]
    Read(LineReadError),
}

impl From<LockedLineReadError> for LineCheckError {
    fn from(error: LockedLineReadError) -> Self {
        match error {
            LockedLineReadError::InstallLock { waited } => LineCheckError::InstallLock { waited },
            LockedLineReadError::Read(error) => LineCheckError::from(error),
        }
    }
}

/// The reads of one check: the database of a handle ([`PoolLineCheck`]), or
/// a script in a test.
trait LineCheckPort {
    /// One read of the stored line.
    ///
    /// Errors: [`LineReadError`].
    async fn read(&self) -> Result<LineReading, LineReadError>;

    /// One read of the stored line under the install lock in share mode: it
    /// waits while an install holds the lock, so the reading is not the
    /// state in the middle of an install.
    ///
    /// Errors: [`LockedLineReadError`].
    async fn read_under_install_lock(&self) -> Result<LineReading, LockedLineReadError>;
}

/// The reads on `pool`, and the install lock `lock` of the read under it.
/// Each read is one unit of caller work with a deadline of its own, taken
/// at its start: a wait under the install lock can outlast any deadline
/// taken before it, so no statement after it runs on an older deadline.
struct PoolLineCheck<'a> {
    pool: &'a CorePool,
    lock: InstallLockPlan,
    log: StatementLog,
}

impl LineCheckPort for PoolLineCheck<'_> {
    async fn read(&self) -> Result<LineReading, LineReadError> {
        read_line(self.pool, self.pool.caller_work_deadline()).await
    }

    async fn read_under_install_lock(&self) -> Result<LineReading, LockedLineReadError> {
        read_line_under_install_lock(self.pool, self.lock, self.log).await
    }
}

/// The check of a process of line `own` in `role` and `mode` on `pool`,
/// with the install lock of the installers `installers` for the read under
/// it, and the statement log `log` of that read.
///
/// Reads the line once before the install lock, followed by one read under
/// the install lock when the reading does not decide
/// ([`reading_before_lock`]). Each read takes a new deadline at its start
/// ([`PoolLineCheck`]). Writes nothing. Never waits for a change of a
/// stored line; waits for the install lock only after a reading with no
/// settled line that refuses the process, at most the wait of
/// [`lock_of_the_read`]: the wait of `installers` in
/// [`LineCheckMode::Install`], the caller work bound of `pool` (the
/// declared `pool_timeout_seconds`) in [`LineCheckMode::NoInstall`].
///
/// Errors: [`LineCheckError`].
pub(crate) async fn check_line_at_first_operation(
    pool: &CorePool,
    own: ReleaseLine,
    role: LineRole,
    mode: LineCheckMode,
    installers: InstallLockPlan,
    log: StatementLog,
) -> Result<(), LineCheckError> {
    let lock = lock_of_the_read(mode, installers, pool.caller_work_bound());
    let port = PoolLineCheck { pool, lock, log };
    run_line_check(&port, own, role, mode).await
}

/// The install lock of the read under it in a check of a process in `mode`:
/// the lock of the installers `installers`, waited for at most
/// - [`LineCheckMode::Install`]: the wait of `installers`
///   ([`crate::broker::migrations::INSTALL_LOCK_WAIT`] for the fleet lock):
///   the process installs after the check, and its install waits as long
///   for the lock;
/// - [`LineCheckMode::NoInstall`]: `request_bound`, the declared
///   `pool_timeout_seconds` of the handle: the first operation of a process
///   that does not install serves a request, and waits for an install no
///   longer than one unit of its caller work. Then the read ends with
///   [`LockedLineReadError::InstallLock`], retryable.
///
/// Pure.
fn lock_of_the_read(
    mode: LineCheckMode,
    installers: InstallLockPlan,
    request_bound: Duration,
) -> InstallLockPlan {
    match mode {
        LineCheckMode::Install => installers,
        LineCheckMode::NoInstall => installers.waited_for(request_bound),
    }
}

/// The reading that decides the check over `port`: the read before the
/// install lock, and, when that reading does not decide
/// ([`reading_before_lock`]), the read under the install lock in its place.
///
/// Errors: the first error of `port`.
async fn deciding_reading<P: LineCheckPort>(
    port: &P,
    own: ReleaseLine,
    role: LineRole,
    mode: LineCheckMode,
) -> Result<LineReading, LineCheckError> {
    let reading = port.read().await?;
    match reading_before_lock(reading, own, role, mode) {
        ReadingBeforeLock::Decides => Ok(reading),
        ReadingBeforeLock::ReadAgainUnderLock => Ok(port.read_under_install_lock().await?),
    }
}

/// The check over `port`: the reading that decides ([`deciding_reading`]),
/// then its verdict ([`line_verdict`]).
///
/// Errors: [`LineCheckError::Refused`] for a refusing verdict; the first
/// error of `port`.
async fn run_line_check<P: LineCheckPort>(
    port: &P,
    own: ReleaseLine,
    role: LineRole,
    mode: LineCheckMode,
) -> Result<(), LineCheckError> {
    let reading = deciding_reading(port, own, role, mode).await?;
    match line_verdict(reading, own, role, mode) {
        LineVerdict::Current => Ok(()),
        LineVerdict::Refuse(refusal) => Err(LineCheckError::Refused(refusal)),
    }
}

/// The decision for the read that an install of line `own` in `role` runs
/// again under the install lock, before its first migration
/// ([`line_verdict`] in [`LineCheckMode::Install`]): a line that another
/// installer settled while this install waited for the lock refuses it.
/// Nothing is written under the lock. Pure.
pub(crate) fn line_verdict_under_install_lock(
    reading: LineReading,
    own: ReleaseLine,
    role: LineRole,
) -> LineVerdict {
    line_verdict(reading, own, role, LineCheckMode::Install)
}

/// One read of the stored line on `pool` before `deadline`. A database with
/// no `horsies_release_line_stage` is read by a second read of the catalog
/// ([`MIGRATION_LEDGER_PRESENCE`]) within the same deadline:
/// [`LineReading::NoSchema`] or [`LineReading::SchemaBeforeLine`].
///
/// Errors: [`LineReadError`].
async fn read_line(pool: &CorePool, deadline: WorkDeadline) -> Result<LineReading, LineReadError> {
    let bound = RELEASE_LINE_READING.bind().finish();
    let ledger = match pool.query(CheckoutClass::Batch, &bound, deadline).await {
        Ok(rows) => return line_reading_of_rows(&rows).map_err(LineReadError::RowDecode),
        Err(failure) if names_a_missing_object(&failure) => {
            MIGRATION_LEDGER_PRESENCE.bind().finish()
        }
        Err(failure) => return Err(LineReadError::Statement(failure)),
    };
    let rows = pool
        .query(CheckoutClass::Batch, &ledger, deadline)
        .await
        .map_err(LineReadError::Statement)?;
    ledger_presence_of_rows(&rows).map_err(LineReadError::RowDecode)
}

/// One read of the stored line on `pool` before `deadline`, for a reader
/// that only reports it (the monitoring app): as [`read_line`], with its
/// errors as broker errors. Reads only.
///
/// Errors: [`crate::broker::BrokerError::Statement`],
/// [`crate::broker::BrokerError::RowDecode`].
#[cfg(feature = "web")]
pub(crate) async fn read_line_reading(
    pool: &CorePool,
    deadline: WorkDeadline,
) -> Result<LineReading, crate::broker::error::BrokerError> {
    read_line(pool, deadline).await.map_err(Into::into)
}

/// One read of the stored line on `connection` before `deadline`: the read
/// of [`read_line`] on a connection that the caller holds (the install
/// lock session).
///
/// Errors: [`LineReadError`].
pub(crate) async fn read_line_on(
    connection: &mut PooledConnection,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<LineReading, LineReadError> {
    let bound = RELEASE_LINE_READING.bind().finish();
    let ledger = match query_on(connection, log, &bound, deadline).await {
        Ok(rows) => return line_reading_of_rows(&rows).map_err(LineReadError::RowDecode),
        Err(failure) if names_a_missing_object(&failure) => {
            MIGRATION_LEDGER_PRESENCE.bind().finish()
        }
        Err(failure) => return Err(LineReadError::Statement(failure)),
    };
    let rows = query_on(connection, log, &ledger, deadline)
        .await
        .map_err(LineReadError::Statement)?;
    ledger_presence_of_rows(&rows).map_err(LineReadError::RowDecode)
}

/// Whether `horsies_release_line_stage()` and the migration bookkeeping
/// table (`horsies_migrations`) exist in the current schema. No parameter;
/// one row. A read in a transaction runs it first: a call of a missing
/// function aborts the transaction.
static RELEASE_LINE_PRESENCE: TypedStatement = TypedStatement::new(
    "release_line_presence",
    "SELECT to_regprocedure('horsies_release_line_stage()') IS NOT NULL AS line_stage,
            to_regclass('horsies_migrations') IS NOT NULL AS ledger",
    &[],
);

/// One read of the stored line in `transaction` before `deadline`: the
/// presence of `horsies_release_line_stage()` and of the bookkeeping table
/// ([`RELEASE_LINE_PRESENCE`]), then, when the function exists, the stage
/// ([`RELEASE_LINE_READING`]). With no function the reading is
/// [`LineReading::NoSchema`] with no bookkeeping table, and
/// [`LineReading::SchemaBeforeLine`] with one. In READ COMMITTED each
/// statement takes a new snapshot. Reads only.
///
/// Errors: [`LineReadError`]; the transaction is then aborted or its
/// connection discarded.
pub(crate) async fn read_line_in(
    transaction: &mut Transaction<'_>,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<LineReading, LineReadError> {
    let presence = &RELEASE_LINE_PRESENCE;
    let rows = query_in(transaction, log, &presence.bind().finish(), deadline)
        .await
        .map_err(LineReadError::Statement)?;
    let row = one_row(rows, presence).map_err(LineReadError::RowDecode)?;
    let line_stage: bool =
        column(&row, presence, "line_stage").map_err(LineReadError::RowDecode)?;
    let ledger: bool = column(&row, presence, "ledger").map_err(LineReadError::RowDecode)?;
    match line_stage {
        true => {
            let bound = RELEASE_LINE_READING.bind().finish();
            let rows = query_in(transaction, log, &bound, deadline)
                .await
                .map_err(LineReadError::Statement)?;
            line_reading_of_rows(&rows).map_err(LineReadError::RowDecode)
        }
        false => Ok(reading_without_line_table(ledger)),
    }
}

/// Whether the migration bookkeeping table (`horsies_migrations`) exists
/// in the current schema. No parameter; one row.
pub(crate) static MIGRATION_LEDGER_PRESENCE: TypedStatement = TypedStatement::new(
    "migration_ledger_presence",
    "SELECT to_regclass('horsies_migrations') IS NOT NULL AS ledger",
    &[],
);

/// The reading of a database with no `horsies_release_line_stage`, from
/// the row of [`MIGRATION_LEDGER_PRESENCE`] ([`reading_without_line_table`]).
/// Pure.
///
/// Errors: not one row, or a column that does not decode.
pub(crate) fn ledger_presence_of_rows(rows: &[Row]) -> Result<LineReading, RowDecodeError> {
    let statement = &MIGRATION_LEDGER_PRESENCE;
    let [row] = rows else {
        return Err(RowDecodeError::Shape {
            statement: statement.name(),
            reason: format!("{} rows; the statement returns one", rows.len()),
        });
    };
    let ledger: bool = column(row, statement, "ledger")?;
    Ok(reading_without_line_table(ledger))
}

/// The reading of a database with no `horsies_release_line_stage`, by
/// whether it has the migration bookkeeping table: a horsies schema of a
/// chain before the release line with it, no schema without it. Pure.
fn reading_without_line_table(ledger: bool) -> LineReading {
    match ledger {
        true => LineReading::SchemaBeforeLine,
        false => LineReading::NoSchema,
    }
}

/// The reading of the rows of [`RELEASE_LINE_READING`]: no row is
/// [`LineReading::NotSettled`]. Pure.
///
/// Errors: more than one row, a column that does not decode, or a stage
/// that [`LineStage::decode`] refuses.
pub(crate) fn line_reading_of_rows(rows: &[Row]) -> Result<LineReading, RowDecodeError> {
    let statement = &RELEASE_LINE_READING;
    let row = match rows {
        [] => return Ok(LineReading::NotSettled),
        [row] => row,
        _ => {
            return Err(RowDecodeError::Shape {
                statement: statement.name(),
                reason: format!("{} rows; the function returns at most one", rows.len()),
            });
        }
    };
    let state: String = column(row, statement, "state")?;
    let settled: i32 = column(row, statement, "settled_line")?;
    let target: Option<i32> = column(row, statement, "target_line")?;
    let stage =
        LineStage::decode(&state, settled, target).map_err(|reason| RowDecodeError::Shape {
            statement: statement.name(),
            reason,
        })?;
    Ok(LineReading::Stored { stage })
}
