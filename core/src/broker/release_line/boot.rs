//! The release line check at the first operation of a handle: a read of the
//! stored line before any migration, in every schema mode (a reading with no
//! settled line that refuses the process is read once more under the install
//! lock in share mode), and the withdraw of an abandoned advance request by a
//! worker.
//!
//! - [`line_verdict`] is the decision, pure: what a process of line `own`
//!   does for what it read, by its role ([`LineRole`]) and by whether its
//!   schema mode installs ([`LineCheckMode`]).
//! - [`check_line_at_first_operation`] reads the line
//!   (`horsies_release_line_state()`), applies the decision, and runs the
//!   withdraw of a worker. A reading with no settled line that refuses the
//!   process is not final ([`reading_before_lock`]): a first install that
//!   holds the install lock creates the migration bookkeeping table with its
//!   first migration and settles the line only with its last. The check then
//!   reads the line again under the install lock in share mode, in one
//!   transaction ([`read_line_under_install_lock`]), which waits while an
//!   install holds the lock, and that reading decides. The check never waits
//!   for a change of a stored line: the refusal of a stored stage is at once.
//!   The loop runs over a [`LineCheckPort`]: the read, the read under the
//!   install lock, and the withdraw.
//! - [`line_verdict_under_install_lock`] is the same decision for the read
//!   that an install runs again under the install lock, before its first
//!   migration: a line that another installer settled while this install
//!   waited for the lock refuses it.
//!
//! A worker never writes an advance request. Its only write to the line row
//! is the withdraw of a request whose advance holder lock no session holds
//! (`horsies_withdraw_line_advance`), which returns the cluster to the line
//! that is already settled. Producers never withdraw.

use std::cmp::Ordering;
use std::fmt;

use crate::broker::core_rows::{column, one_row, query_in, query_on, RowDecodeError, StatementLog};
use crate::broker::error::InstallLockFailure;
use crate::broker::migrations::{read_line_under_install_lock, InstallLockPlan};
use crate::broker::release_line::{names_a_missing_object, LineStage, ReleaseLine};
use crate::db::{
    CheckoutClass, CorePool, ParameterType, PooledConnection, Row, StatementFailure, Transaction,
    TypedStatement, WorkDeadline,
};

#[cfg(test)]
mod tests;

/// The most reads of the line before the install lock in one check; each
/// can be followed by one read under the install lock
/// ([`reading_before_lock`]). A withdraw that answers `NOT_REQUESTED` means
/// that the stored line changed after the read (an other worker withdrew
/// first, or a new advance replaced the request): the check reads it once
/// more. A second change in that time ends the check with
/// [`LineCheckError::Changed`], which a later start reads again.
pub(crate) const LINE_CHECK_READS: u32 = 2;

/// `horsies_release_line_state()`: the stage columns and whether the
/// advance holder lock is held. No parameter. No row: no line has settled.
pub(crate) static RELEASE_LINE_READING: TypedStatement = TypedStatement::new(
    "release_line_reading",
    "SELECT state, settled_line, target_line, advance_holder FROM horsies_release_line_state()",
    &[],
);

/// `horsies_withdraw_line_advance($1)`: the withdraw of an abandoned
/// request to the line `$1`. One row.
pub(crate) static WITHDRAW_LINE_ADVANCE: TypedStatement = TypedStatement::new(
    "withdraw_line_advance",
    "SELECT horsies_withdraw_line_advance($1) AS answer",
    &[ParameterType::Int4],
);

/// Whether a running advance (the operator command) holds the advance
/// holder lock (`horsies_release_line_advance_key()`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum AdvanceHolder {
    /// A session of the database holds it: the advance runs.
    Live,
    /// No session holds it: a request is abandoned.
    Abandoned,
}

/// What one read of the stored line found.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LineReading {
    /// The database has no `horsies_release_line_state` (SQLSTATE `42883`
    /// or `42P01`) and no migration bookkeeping table
    /// (`horsies_migrations`): an empty database, or horsies objects that
    /// no install of a migration chain wrote (the install classifies and
    /// refuses those). A first install settles the line of its build.
    NoSchema,
    /// The database has no `horsies_release_line_state` and has the
    /// migration bookkeeping table: a horsies schema of a chain before the
    /// release line. Only `horsies upgrade` installs into it.
    SchemaBeforeLine,
    /// The table holds no row: an install stopped after the migration that
    /// created it and before its last migration.
    NotSettled,
    /// The stored stage (never [`LineStage::NotSettled`]) and the holder
    /// lock, read in one statement.
    Stored {
        stage: LineStage,
        holder: AdvanceHolder,
    },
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
            Self::Stored { stage, .. } => StoredLine::Stage(stage),
        }
    }
}

/// Which process checks the line. Only a worker drains, refuses during a
/// drain of its line, and withdraws an abandoned request.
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
    /// pending migrations of the line, and settles the first line of a
    /// database that has none.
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

/// The decision of the check.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LineVerdict {
    /// The process continues; an install applies the pending migrations.
    Current,
    /// The worker withdraws the abandoned request to `to`, then continues.
    Withdraw { to: ReleaseLine },
    /// The process stops at once.
    Refuse(ReleaseLineRefusal),
}

/// The decision of the stored line for a process of line `own` before its
/// role decides a drain of `own`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum StageVerdict {
    /// The process continues; an install applies the pending migrations.
    Current,
    /// An advance away from `own` to `to` is requested, and its holder is
    /// `holder`: the workers of `own` drain.
    OwnLineDraining {
        to: ReleaseLine,
        holder: AdvanceHolder,
    },
    /// The process stops at once, whatever its role.
    Refuse(ReleaseLineRefusal),
}

/// The decision of a process that is not a worker.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ProducerLineVerdict {
    /// The process continues; an install applies the pending migrations.
    Current,
    /// The process stops at once.
    Refuse(ReleaseLineRefusal),
}

/// The decision for a process of line `own` in `role` and `mode` that read
/// `reading`. Pure.
///
/// - No schema (an empty database): an install continues (the chain runs,
///   and the install settles at `own`); a process that does not install is
///   refused as not yet advanced.
/// - A schema before the release line: every process is refused as not
///   yet advanced; only `horsies upgrade` installs into it.
/// - No settled line (the table and no row): an install continues; a
///   process that does not install is refused as not yet advanced.
/// - Settled at `own`: continue. Below `own`: not yet advanced. Above:
///   newer.
/// - An advance from `own` requested: a worker is superseded while the
///   holder is live, and withdraws the request when it is abandoned; every
///   other process continues ([`producer_line_verdict`]).
/// - An advance from `own` migrating: superseded, every role.
/// - An advance from a line below `own`: not yet advanced; from a line
///   above `own`: newer.
pub(crate) fn line_verdict(
    reading: LineReading,
    own: ReleaseLine,
    role: LineRole,
    mode: LineCheckMode,
) -> LineVerdict {
    match role {
        LineRole::Other => match producer_line_verdict(reading, own, mode) {
            ProducerLineVerdict::Current => LineVerdict::Current,
            ProducerLineVerdict::Refuse(refusal) => LineVerdict::Refuse(refusal),
        },
        LineRole::Worker => match stage_verdict(reading, own, mode) {
            StageVerdict::Current => LineVerdict::Current,
            StageVerdict::OwnLineDraining {
                to,
                holder: AdvanceHolder::Live,
            } => LineVerdict::Refuse(ReleaseLineRefusal::Superseded { own_line: own, to }),
            StageVerdict::OwnLineDraining {
                to,
                holder: AdvanceHolder::Abandoned,
            } => LineVerdict::Withdraw { to },
            StageVerdict::Refuse(refusal) => LineVerdict::Refuse(refusal),
        },
    }
}

/// The decision for a process of line `own` that is not a worker, in
/// `mode`, that read `reading`: a drain of `own` admits it (writers of
/// `own` are admitted during the drain); every other stage decides as for
/// a worker ([`line_verdict`]). Pure.
pub(crate) fn producer_line_verdict(
    reading: LineReading,
    own: ReleaseLine,
    mode: LineCheckMode,
) -> ProducerLineVerdict {
    match stage_verdict(reading, own, mode) {
        StageVerdict::Current | StageVerdict::OwnLineDraining { .. } => {
            ProducerLineVerdict::Current
        }
        StageVerdict::Refuse(refusal) => ProducerLineVerdict::Refuse(refusal),
    }
}

/// The decision of the stored line in `reading` for a process of line
/// `own` in `mode`, before its role decides a drain of `own`. Pure.
fn stage_verdict(reading: LineReading, own: ReleaseLine, mode: LineCheckMode) -> StageVerdict {
    let (stage, holder) = match reading {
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
        LineReading::Stored { stage, holder } => (stage, holder),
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
            Ordering::Equal => StageVerdict::OwnLineDraining { to, holder },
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
    /// No line has settled, and the verdict refuses the process. A first
    /// install can hold the install lock in its chain: the chain creates the
    /// migration bookkeeping table with its first migration, the release line
    /// table with migration 1012, and settles the line only in the
    /// transaction of its last migration. The check reads the line again under
    /// the install lock in share mode, and that reading decides.
    ReadAgainUnderLock,
}

/// Whether `reading`, read before the install lock, decides the check of a
/// process of line `own` in `role` and `mode`. Pure.
///
/// - A stored stage decides: it changes only by an advance or a withdraw,
///   and its refusal is at once.
/// - A reading with no settled line ([`LineReading::NoSchema`],
///   [`LineReading::SchemaBeforeLine`], [`LineReading::NotSettled`]) decides
///   when its verdict admits the process: an install continues, and its own
///   read under the install lock decides before its first migration.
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
    let verdict = line_verdict(reading, own, role, mode);
    match reading {
        LineReading::Stored { .. } => ReadingBeforeLock::Decides,
        LineReading::NoSchema | LineReading::SchemaBeforeLine | LineReading::NotSettled => {
            match verdict {
                LineVerdict::Refuse(_) => ReadingBeforeLock::ReadAgainUnderLock,
                LineVerdict::Current | LineVerdict::Withdraw { .. } => ReadingBeforeLock::Decides,
            }
        }
    }
}

/// The answer of `horsies_withdraw_line_advance`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum WithdrawAnswer {
    /// The abandoned request was withdrawn: the settled line stays.
    Withdrawn,
    /// A holder took the advance after the read: nothing changed.
    HolderLive,
    /// The advance migrations started after the read: nothing changed.
    MigrationStarted,
    /// The stored line is not a request to that line any more: nothing
    /// changed.
    NotRequested,
}

impl WithdrawAnswer {
    /// The answer of its text. Pure.
    ///
    /// Errors: an unknown text.
    pub(crate) fn decode(answer: &str) -> Result<Self, String> {
        match answer {
            "WITHDRAWN" => Ok(Self::Withdrawn),
            "HOLDER_LIVE" => Ok(Self::HolderLive),
            "MIGRATION_STARTED" => Ok(Self::MigrationStarted),
            "NOT_REQUESTED" => Ok(Self::NotRequested),
            other => Err(format!("horsies_withdraw_line_advance answered {other:?}")),
        }
    }
}

/// Why the check did not let the process continue.
#[derive(Debug, thiserror::Error)]
pub(crate) enum LineCheckError {
    /// The line refuses the process ([`ReleaseLineRefusal`]).
    #[error("{0}")]
    Refused(ReleaseLineRefusal),
    /// The stored line changed while the check ran: each of the
    /// [`LINE_CHECK_READS`] reads found an abandoned request that its
    /// withdraw then did not find. Nothing was written. A later check reads
    /// the line again.
    #[error(
        "the stored release line changed while the release line check ran (at most \
         {LINE_CHECK_READS} reads); nothing was written; a later check reads the line again"
    )]
    Changed,
    /// The read under the install lock did not run: installers held the
    /// lock for the whole wait `waited`. Nothing was written. Retryable: the
    /// install ends.
    #[error(
        "the release line check: schema install lock: installers held the lock for the whole \
         wait of {} s",
        waited.as_secs()
    )]
    InstallLock { waited: std::time::Duration },
    /// A statement failed.
    #[error("the release line check: {0}")]
    Statement(StatementFailure),
    /// A row does not decode.
    #[error("the release line check: {0}")]
    RowDecode(RowDecodeError),
}

impl From<LineCheckError> for crate::broker::error::BrokerError {
    fn from(error: LineCheckError) -> Self {
        match error {
            LineCheckError::Refused(refusal) => Self::ReleaseLine(refusal),
            LineCheckError::Changed => Self::ReleaseLineChanged,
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
    InstallLock { waited: std::time::Duration },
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

/// The reads and the withdraw of one check: the database of a handle
/// ([`PoolLineCheck`]), or a script in a test.
trait LineCheckPort {
    /// One read of the stored line.
    ///
    /// Errors: [`LineReadError`].
    async fn read(&self) -> Result<LineReading, LineReadError>;

    /// One read of the stored line under the install lock in share mode: it
    /// waits while an install holds the lock, so the reading is not the
    /// state in the middle of a chain.
    ///
    /// Errors: [`LockedLineReadError`].
    async fn read_under_install_lock(&self) -> Result<LineReading, LockedLineReadError>;

    /// The withdraw of the abandoned request to `to`.
    ///
    /// Errors: [`LineCheckError::Statement`], [`LineCheckError::RowDecode`].
    async fn withdraw(&self, to: ReleaseLine) -> Result<WithdrawAnswer, LineCheckError>;
}

/// The reads and the withdraw on `pool`, and the install lock `lock` of the
/// read under it. Each read and each withdraw is one unit of caller work
/// with a deadline of its own, taken at its start: a wait under the install
/// lock can outlast any deadline taken before it, so no statement after it
/// runs on an older deadline.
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

    async fn withdraw(&self, to: ReleaseLine) -> Result<WithdrawAnswer, LineCheckError> {
        withdraw(self.pool, to, self.pool.caller_work_deadline()).await
    }
}

/// The check of a process of line `own` in `role` and `mode` on `pool`,
/// with the install lock `lock` for the read under it, and the statement
/// log `log` of that read.
///
/// Reads the line, at most [`LINE_CHECK_READS`] times before the install
/// lock, each followed by one read under the install lock when the reading
/// does not decide ([`reading_before_lock`]). Each read and the withdraw
/// take a new deadline at their start ([`PoolLineCheck`]). Writes only the
/// withdraw of a worker ([`LineVerdict::Withdraw`]). Never waits for a
/// change of a stored line; waits for the install lock only after a reading
/// with no settled line that refuses the process, at most the wait bound of
/// `lock`.
///
/// Errors: [`LineCheckError`]. After an error nothing was written, except a
/// withdraw that committed before a later statement failed (the request is
/// then withdrawn, and the next check reads a settled line).
pub(crate) async fn check_line_at_first_operation(
    pool: &CorePool,
    own: ReleaseLine,
    role: LineRole,
    mode: LineCheckMode,
    lock: InstallLockPlan,
    log: StatementLog,
) -> Result<(), LineCheckError> {
    let port = PoolLineCheck { pool, lock, log };
    run_line_check(&port, own, role, mode).await
}

/// The reading that decides one pass of the check over `port`: the read
/// before the install lock, and, when that reading does not decide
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

/// The loop of [`check_line_at_first_operation`] over `port`: at most
/// [`LINE_CHECK_READS`] passes, each a reading that decides
/// ([`deciding_reading`]) followed by the withdraw that its verdict asks
/// for.
///
/// - `Current` after a read: `Ok`.
/// - `Refuse` after a read: that refusal.
/// - `Withdraw`: `WITHDRAWN` is `Ok`; `HOLDER_LIVE` and `MIGRATION_STARTED`
///   are [`ReleaseLineRefusal::Superseded`]; `NOT_REQUESTED` reads again.
/// - [`LINE_CHECK_READS`] reads that each ended in `NOT_REQUESTED`:
///   [`LineCheckError::Changed`].
///
/// Errors: [`LineCheckError`]; the first error of `port` ends the loop.
async fn run_line_check<P: LineCheckPort>(
    port: &P,
    own: ReleaseLine,
    role: LineRole,
    mode: LineCheckMode,
) -> Result<(), LineCheckError> {
    for _read in 0..LINE_CHECK_READS {
        let reading = deciding_reading(port, own, role, mode).await?;
        let to = match line_verdict(reading, own, role, mode) {
            LineVerdict::Current => return Ok(()),
            LineVerdict::Refuse(refusal) => return Err(LineCheckError::Refused(refusal)),
            LineVerdict::Withdraw { to } => to,
        };
        match port.withdraw(to).await? {
            WithdrawAnswer::Withdrawn => {
                tracing::warn!(
                    release_line = %own,
                    withdrawn_target = %to,
                    "an abandoned advance request of release line {own} to {to} was withdrawn: no \
                     advance holds it; the database stays at release line {own}",
                );
                return Ok(());
            }
            WithdrawAnswer::HolderLive | WithdrawAnswer::MigrationStarted => {
                return Err(LineCheckError::Refused(ReleaseLineRefusal::Superseded {
                    own_line: own,
                    to,
                }));
            }
            WithdrawAnswer::NotRequested => {}
        }
    }
    Err(LineCheckError::Changed)
}

/// The decision for the read that an install runs again under the install
/// lock, before its first migration.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LockedLineVerdict {
    /// The install continues.
    Continue,
    /// The install stops; nothing was written.
    Refuse(ReleaseLineRefusal),
    /// An abandoned request of the worker's line came after the check
    /// before the lock; nothing was written, and a later check reads the
    /// line again.
    Changed,
}

/// The decision for the read that an install of line `own` in `role` runs
/// again under the install lock, before its first migration
/// ([`line_verdict`] in [`LineCheckMode::Install`]). The check before the
/// lock withdrew an abandoned request of the worker's line already, so a
/// `Withdraw` here means that a request came after that read
/// ([`LockedLineVerdict::Changed`]). Nothing is written under the lock.
/// Pure.
pub(crate) fn line_verdict_under_install_lock(
    reading: LineReading,
    own: ReleaseLine,
    role: LineRole,
) -> LockedLineVerdict {
    match line_verdict(reading, own, role, LineCheckMode::Install) {
        LineVerdict::Current => LockedLineVerdict::Continue,
        LineVerdict::Refuse(refusal) => LockedLineVerdict::Refuse(refusal),
        LineVerdict::Withdraw { .. } => LockedLineVerdict::Changed,
    }
}

/// One read of the stored line on `pool` before `deadline`. A database with
/// no `horsies_release_line_state` is [`LineReading::NoSchema`] or
/// [`LineReading::SchemaBeforeLine`], by a second read of the catalog
/// ([`MIGRATION_LEDGER_PRESENCE`]) within the same deadline.
///
/// Errors: [`LineReadError`].
async fn read_line(pool: &CorePool, deadline: WorkDeadline) -> Result<LineReading, LineReadError> {
    let bound = RELEASE_LINE_READING.bind().finish();
    match pool.query(CheckoutClass::Batch, &bound, deadline).await {
        Ok(rows) => line_reading_of_rows(&rows).map_err(LineReadError::RowDecode),
        Err(failure) if names_a_missing_object(&failure) => {
            let ledger = MIGRATION_LEDGER_PRESENCE.bind().finish();
            let rows = pool
                .query(CheckoutClass::Batch, &ledger, deadline)
                .await
                .map_err(LineReadError::Statement)?;
            reading_without_line_table(&rows).map_err(LineReadError::RowDecode)
        }
        Err(failure) => Err(LineReadError::Statement(failure)),
    }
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
/// lock session, the advance holder session).
///
/// Errors: [`LineReadError`].
pub(crate) async fn read_line_on(
    connection: &mut PooledConnection,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<LineReading, LineReadError> {
    let bound = RELEASE_LINE_READING.bind().finish();
    match query_on(connection, log, &bound, deadline).await {
        Ok(rows) => line_reading_of_rows(&rows).map_err(LineReadError::RowDecode),
        Err(failure) if names_a_missing_object(&failure) => {
            let ledger = MIGRATION_LEDGER_PRESENCE.bind().finish();
            let rows = query_on(connection, log, &ledger, deadline)
                .await
                .map_err(LineReadError::Statement)?;
            reading_without_line_table(&rows).map_err(LineReadError::RowDecode)
        }
        Err(failure) => Err(LineReadError::Statement(failure)),
    }
}

/// Whether `horsies_release_line_state()` and the migration bookkeeping
/// table (`horsies_migrations`) exist in the current schema. No parameter;
/// one row. A read in a transaction runs it first: a call of a missing
/// function aborts the transaction.
static RELEASE_LINE_PRESENCE: TypedStatement = TypedStatement::new(
    "release_line_presence",
    "SELECT to_regprocedure('horsies_release_line_state()') IS NOT NULL AS line_state,
            to_regclass('horsies_migrations') IS NOT NULL AS ledger",
    &[],
);

/// One read of the stored line in `transaction` before `deadline`: the
/// presence of `horsies_release_line_state()` and of the bookkeeping table
/// ([`RELEASE_LINE_PRESENCE`]), then, when the function exists, the stage
/// ([`RELEASE_LINE_READING`]). With no function the reading is
/// [`LineReading::NoSchema`] or [`LineReading::SchemaBeforeLine`], by the
/// bookkeeping table, as in [`read_line`]. In READ COMMITTED each statement
/// takes a new snapshot. Reads only.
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
    let line_state: bool =
        column(&row, presence, "line_state").map_err(LineReadError::RowDecode)?;
    let ledger: bool = column(&row, presence, "ledger").map_err(LineReadError::RowDecode)?;
    match line_state {
        true => {
            let bound = RELEASE_LINE_READING.bind().finish();
            let rows = query_in(transaction, log, &bound, deadline)
                .await
                .map_err(LineReadError::Statement)?;
            line_reading_of_rows(&rows).map_err(LineReadError::RowDecode)
        }
        false => Ok(reading_of_ledger(ledger)),
    }
}

/// Whether the migration bookkeeping table (`horsies_migrations`) exists
/// in the current schema. No parameter; one row.
pub(crate) static MIGRATION_LEDGER_PRESENCE: TypedStatement = TypedStatement::new(
    "migration_ledger_presence",
    "SELECT to_regclass('horsies_migrations') IS NOT NULL AS ledger",
    &[],
);

/// The reading of a database with no `horsies_release_line_state`, from
/// the row of [`MIGRATION_LEDGER_PRESENCE`] ([`reading_of_ledger`]). Pure.
///
/// Errors: no row, or a column that does not decode.
pub(crate) fn reading_without_line_table(rows: &[Row]) -> Result<LineReading, RowDecodeError> {
    let statement = &MIGRATION_LEDGER_PRESENCE;
    let [row] = rows else {
        return Err(RowDecodeError::Shape {
            statement: statement.name(),
            reason: format!("{} rows; the statement returns one", rows.len()),
        });
    };
    let ledger: bool = column(row, statement, "ledger")?;
    Ok(reading_of_ledger(ledger))
}

/// The reading of a database with no `horsies_release_line_state`, by
/// whether it has the migration bookkeeping table: the table is
/// [`LineReading::SchemaBeforeLine`], no table is [`LineReading::NoSchema`].
/// Pure.
fn reading_of_ledger(ledger: bool) -> LineReading {
    match ledger {
        true => LineReading::SchemaBeforeLine,
        false => LineReading::NoSchema,
    }
}

/// The reading of the rows of [`RELEASE_LINE_READING`]: no row is
/// [`LineReading::NotSettled`]. Pure.
///
/// Errors: more than one row, a column that does not decode, a stage that
/// [`LineStage::decode`] refuses, or an unknown holder text.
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
    let holder: String = column(row, statement, "advance_holder")?;
    let shape = |reason: String| RowDecodeError::Shape {
        statement: statement.name(),
        reason,
    };
    let stage = LineStage::decode(&state, settled, target).map_err(shape)?;
    let holder = advance_holder_of(&holder).map_err(shape)?;
    Ok(LineReading::Stored { stage, holder })
}

/// The holder of its text. Pure.
///
/// Errors: a text other than `LIVE` and `ABANDONED`.
fn advance_holder_of(text: &str) -> Result<AdvanceHolder, String> {
    match text {
        "LIVE" => Ok(AdvanceHolder::Live),
        "ABANDONED" => Ok(AdvanceHolder::Abandoned),
        other => Err(format!("unknown advance holder {other:?}")),
    }
}

/// The withdraw of the abandoned request to `to` on `pool`, before
/// `deadline`, in autocommit.
///
/// Errors: [`LineCheckError::Statement`], [`LineCheckError::RowDecode`].
async fn withdraw(
    pool: &CorePool,
    to: ReleaseLine,
    deadline: WorkDeadline,
) -> Result<WithdrawAnswer, LineCheckError> {
    let statement = &WITHDRAW_LINE_ADVANCE;
    let line = to.as_sql();
    let bound = statement.bind().value(&line).finish();
    let rows = pool
        .query(CheckoutClass::Batch, &bound, deadline)
        .await
        .map_err(LineCheckError::Statement)?;
    let row = one_row(rows, statement).map_err(LineCheckError::RowDecode)?;
    let answer: String = column(&row, statement, "answer").map_err(LineCheckError::RowDecode)?;
    WithdrawAnswer::decode(&answer).map_err(|reason| {
        LineCheckError::RowDecode(RowDecodeError::Shape {
            statement: statement.name(),
            reason,
        })
    })
}
