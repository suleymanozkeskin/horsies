//! The release line check at the first operation of a handle: a read of the
//! stored line before any migration, in every schema mode (a reading with no
//! settled line that refuses the process is read once more under the install
//! lock in share mode), and the judgement of a worker of an advance request
//! of its own line.
//!
//! - [`line_verdict`] is the decision, pure: what a process of line `own`
//!   does for what it read, by its role ([`LineRole`]) and by whether its
//!   schema mode installs ([`LineCheckMode`]).
//! - [`check_line_at_first_operation`] reads the line
//!   (`horsies_release_line_state()`), applies the decision, and runs the
//!   judgement of a worker. A reading with no settled line that refuses the
//!   process is not final ([`reading_before_lock`]): a first install that
//!   holds the install lock commits the migration bookkeeping table and the
//!   release line table with its first transaction (migrations 1000 through
//!   1012) and settles the line only with its last migration; an upgrade
//!   from a schema before the release line holds it too. The check then
//!   reads the line again under the install lock in share mode, in one
//!   transaction ([`read_line_under_install_lock`]), which waits while an
//!   install holds the lock, and that reading decides. The wait is at most
//!   the wait of an installer for a process that installs, and the request
//!   bound of its handle for a process that does not ([`lock_of_the_read`]).
//!   The check never waits for a change of a stored line: the refusal of a
//!   stored stage is at once.
//!   The loop runs over a [`LineCheckPort`]: the read, the read under the
//!   install lock, and the judgement.
//! - [`line_verdict_under_install_lock`] is the same decision for the read
//!   that an install runs again under the install lock, before its first
//!   migration: a line that another installer settled while this install
//!   waited for the lock refuses it.
//! - A schema with no release line table whose newest migration no release
//!   before the release line applies (1010 or 1011,
//!   [`LineReading::FirstUpgradeStopped`]) is a first `horsies upgrade` that
//!   stopped. A process that installs continues: its install completes the
//!   chain under the install lock and settles its line, as the upgrade
//!   would (`crate::broker::migrations`). Every other process is refused as
//!   on a schema before the release line.
//!
//! A worker never writes an advance request. Its only writes to the line row
//! are those of `horsies_withdraw_abandoned_line_advance`: the first time a
//! read finds a request of its line with no holder (the advance holder lock
//! that no session holds), the clear of that record when a read finds a
//! live holder (so a span with a live holder never counts toward the
//! grace), and the withdraw of that request once
//! [`ADVANCE_ABANDONMENT_GRACE`] passed from that time with no holder, which
//! returns the cluster to the line that is already settled. Until then the
//! worker is refused as superseded, and its supervisor restarts it with
//! backoff. Producers never withdraw.
//!
//! A worker of a newer line whose install finds `MIGRATING` to its own line
//! with no holder finishes the advance ([`LineAdmission::FinishAdvance`]):
//! the broker runs the rest of the chain under the advance holder lock and
//! the install lock, as `horsies upgrade` does
//! (`upgrade::database::finish_abandoned_advance`).

use std::cmp::Ordering;
use std::fmt;
use std::time::Duration;

use chrono::{DateTime, Utc};

use crate::broker::core_rows::{column, one_row, query_in, query_on, RowDecodeError, StatementLog};
use crate::broker::error::InstallLockFailure;
use crate::broker::migrations::{
    embedded_migrations, read_line_under_install_lock, schema_end_before_the_line, InstallLockPlan,
    SchemaEndBeforeTheLine,
};
use crate::broker::release_line::upgrade::database::read_failure_record;
use crate::broker::release_line::upgrade::{MigrationFailure, MigrationFailureRecord};
use crate::broker::release_line::{names_a_missing_object, LineStage, ReleaseLine};
use crate::db::{
    CheckoutClass, CorePool, ParameterType, PooledConnection, Row, StatementFailure, Transaction,
    TypedStatement, WorkDeadline,
};
use crate::SqlStateCode;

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
/// request to the line `$1` at once, by the operator command. One row.
pub(crate) static WITHDRAW_LINE_ADVANCE: TypedStatement = TypedStatement::new(
    "withdraw_line_advance",
    "SELECT horsies_withdraw_line_advance($1) AS answer",
    &[ParameterType::Int4],
);

/// `horsies_withdraw_abandoned_line_advance($1, $2)`: the withdraw of a
/// worker of a request to the line `$1` that has had no holder for the grace
/// `$2` (milliseconds). One row.
pub(crate) static WITHDRAW_ABANDONED_LINE_ADVANCE: TypedStatement = TypedStatement::new(
    "withdraw_abandoned_line_advance",
    "SELECT answer, holder_free_seen_at, judged_at \
     FROM horsies_withdraw_abandoned_line_advance($1, $2)",
    &[ParameterType::Int4, ParameterType::Int8],
);

/// How long an advance request of a worker's line must have had no holder,
/// counted from the first read that found it with no holder, before a
/// worker of that line withdraws it: 10 minutes. Declared: above the
/// longest pod backoff of a Kubernetes Job (6 minutes), so a retried
/// `horsies upgrade` takes the holder lock again before an older worker
/// withdraws its request. A run of the command that holds the request again
/// starts the count again (`horsies_request_line_advance`). On the database
/// clock.
pub(crate) const ADVANCE_ABANDONMENT_GRACE: Duration = Duration::from_secs(600);

/// [`ADVANCE_ABANDONMENT_GRACE`] in milliseconds, the argument of
/// `horsies_withdraw_abandoned_line_advance`.
const ADVANCE_ABANDONMENT_GRACE_MS: i64 = ADVANCE_ABANDONMENT_GRACE.as_millis() as i64;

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
    /// release line. Only `horsies upgrade` installs into it. A first install
    /// of a build with the release line does not leave it: its first
    /// transaction runs migrations 1000 through 1012
    /// (`crate::broker::migrations::chain_transactions`).
    SchemaBeforeLine,
    /// The database has no `horsies_release_line_state`, and the newest
    /// migration of its bookkeeping table recorded as succeeded, `newest`,
    /// is one that no release before the release line applies (1010 or
    /// 1011: `crate::broker::migrations::schema_end_before_the_line`). Only
    /// a first `horsies upgrade` from a release before the release line
    /// that stopped after `newest` committed leaves it. An install continues
    /// the chain under the install lock and settles its line; every other
    /// process is refused as for [`LineReading::SchemaBeforeLine`].
    FirstUpgradeStopped { newest: i64 },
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
            Self::SchemaBeforeLine | Self::FirstUpgradeStopped { .. } => {
                StoredLine::SchemaBeforeLine
            }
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

/// The decision of the check.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LineVerdict {
    /// The process continues; an install applies the pending migrations.
    Current,
    /// The request to `to` of the worker's line has no holder: the worker
    /// records the first time it saw none, or withdraws it after the
    /// abandonment grace ([`ADVANCE_ABANDONMENT_GRACE`]).
    JudgeAbandoned { to: ReleaseLine },
    /// The request to `to` of the worker's line has a live holder: the
    /// worker's judgement clears the record of an earlier read with no
    /// holder, and the worker is superseded (unless the holder ended
    /// before the judgement: then it is judged as abandoned).
    JudgeHeld { to: ReleaseLine },
    /// The advance from `from` to the worker's own line migrates with no
    /// holder: the installing worker finishes it.
    FinishAdvance { from: ReleaseLine },
    /// The process stops at once.
    Refuse(ReleaseLineRefusal),
}

/// What the check admits a process to do.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LineAdmission {
    /// The process continues; an install applies the pending migrations of
    /// its line.
    Current,
    /// The installing worker finishes the advance from `from` to its own
    /// line, which migrates with no holder, under the advance holder lock
    /// and the install lock, in place of its plain install.
    FinishAdvance { from: ReleaseLine },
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
    /// The advance from `from` to `own` migrates, and its holder is
    /// `holder`: no line is admitted; only an installing worker may finish
    /// it, when no holder lives.
    MigratingToOwn {
        from: ReleaseLine,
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
/// - A first `horsies upgrade` that stopped before the release line table
///   ([`LineReading::FirstUpgradeStopped`]): an install continues (it
///   completes the chain under the install lock and settles at `own`); a
///   process that does not install is refused as for a schema before the
///   release line.
/// - No settled line (the table and no row): an install continues; a
///   process that does not install is refused as not yet advanced.
/// - Settled at `own`: continue. Below `own`: not yet advanced. Above:
///   newer.
/// - An advance from `own` requested: a worker judges the request. With a
///   live holder the judgement clears the abandonment record and the
///   worker is superseded; with no holder it records the first read or
///   withdraws the request after the abandonment grace. Every other process
///   continues ([`producer_line_verdict`]).
/// - An advance from `own` migrating: superseded, every role.
/// - An advance from a line below `own` migrating to `own`: an installing
///   worker finishes it when no holder lives; every other case is not yet
///   advanced.
/// - Any other advance from a line below `own`: not yet advanced; from a
///   line above `own`: newer.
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
            } => LineVerdict::JudgeHeld { to },
            StageVerdict::OwnLineDraining {
                to,
                holder: AdvanceHolder::Abandoned,
            } => LineVerdict::JudgeAbandoned { to },
            StageVerdict::MigratingToOwn { from, holder } => match (mode, holder) {
                (LineCheckMode::Install, AdvanceHolder::Abandoned) => {
                    LineVerdict::FinishAdvance { from }
                }
                (LineCheckMode::Install, AdvanceHolder::Live) | (LineCheckMode::NoInstall, _) => {
                    LineVerdict::Refuse(migrating_to_own_refusal(from, own))
                }
            },
            StageVerdict::Refuse(refusal) => LineVerdict::Refuse(refusal),
        },
    }
}

/// The refusal of a process of line `own` that may not finish the advance
/// from `from` to `own`, which migrates: not yet advanced. Pure.
fn migrating_to_own_refusal(from: ReleaseLine, own: ReleaseLine) -> ReleaseLineRefusal {
    ReleaseLineRefusal::NotYetAdvanced {
        stored: StoredLine::Stage(LineStage::Migrating { from, to: own }),
        own_line: own,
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
        StageVerdict::MigratingToOwn { from, .. } => {
            ProducerLineVerdict::Refuse(migrating_to_own_refusal(from, own))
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
        LineReading::FirstUpgradeStopped { .. } => {
            return not_settled_verdict(StoredLine::SchemaBeforeLine, own, mode);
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
            Ordering::Less if to == own => StageVerdict::MigratingToOwn { from, holder },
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
    /// can hold the install lock in its chain: a first install commits the
    /// migration bookkeeping table and the release line table with its first
    /// transaction (migrations 1000 through 1012), and settles the line only
    /// in the transaction of its last migration; an upgrade from a schema
    /// before the release line runs its migrations under the lock. The check
    /// reads the line again under the install lock in share mode, and that
    /// reading decides.
    ReadAgainUnderLock,
}

/// Whether `reading`, read before the install lock, decides the check of a
/// process of line `own` in `role` and `mode`. Pure.
///
/// - A stored stage decides, as before: it changes only by an advance or a
///   withdraw, its refusal is at once, and a request of a worker's line,
///   with a live holder or with none, goes to the worker's judgement
///   ([`LineVerdict::JudgeHeld`], [`LineVerdict::JudgeAbandoned`]).
/// - A reading with no settled line ([`LineReading::NoSchema`],
///   [`LineReading::SchemaBeforeLine`],
///   [`LineReading::FirstUpgradeStopped`], [`LineReading::NotSettled`])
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
    let verdict = line_verdict(reading, own, role, mode);
    match reading {
        LineReading::Stored { .. } => ReadingBeforeLock::Decides,
        LineReading::NoSchema
        | LineReading::SchemaBeforeLine
        | LineReading::FirstUpgradeStopped { .. }
        | LineReading::NotSettled => match verdict {
            LineVerdict::Refuse(_) => ReadingBeforeLock::ReadAgainUnderLock,
            LineVerdict::Current
            | LineVerdict::JudgeAbandoned { .. }
            | LineVerdict::JudgeHeld { .. }
            | LineVerdict::FinishAdvance { .. } => ReadingBeforeLock::Decides,
        },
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

/// The answer of `horsies_withdraw_abandoned_line_advance`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum AbandonedAnswer {
    /// The request had no holder for the grace: it was withdrawn; the
    /// settled line stays.
    Withdrawn,
    /// A holder took the advance after the read: nothing changed but the
    /// abandonment record, which is cleared.
    HolderLive,
    /// The advance migrations started after the read: nothing changed.
    MigrationStarted,
    /// The stored line is not a request to that line any more: nothing
    /// changed.
    NotRequested,
    /// No read had found the request with no holder: this call recorded
    /// `seen_at` as the first such read.
    FirstSeenAbandoned { seen_at: DateTime<Utc> },
    /// The request has had no holder since `seen_at`, and the grace had not
    /// passed at `judged_at`: nothing changed.
    WithinGrace {
        seen_at: DateTime<Utc>,
        judged_at: DateTime<Utc>,
    },
}

impl AbandonedAnswer {
    /// The answer of the row of the function: its text, and the two times
    /// that only the answers of an abandoned request carry. Pure.
    ///
    /// Errors: an unknown text, or times present or absent against the
    /// answer.
    pub(crate) fn decode(
        answer: &str,
        seen_at: Option<DateTime<Utc>>,
        judged_at: Option<DateTime<Utc>>,
    ) -> Result<Self, String> {
        match (answer, seen_at, judged_at) {
            ("WITHDRAWN", None, None) => Ok(Self::Withdrawn),
            ("HOLDER_LIVE", None, None) => Ok(Self::HolderLive),
            ("MIGRATION_STARTED", None, None) => Ok(Self::MigrationStarted),
            ("NOT_REQUESTED", None, None) => Ok(Self::NotRequested),
            ("FIRST_SEEN_ABANDONED", Some(seen_at), Some(_)) => {
                Ok(Self::FirstSeenAbandoned { seen_at })
            }
            ("WITHIN_GRACE", Some(seen_at), Some(judged_at)) => {
                Ok(Self::WithinGrace { seen_at, judged_at })
            }
            (other, seen_at, judged_at) => Err(format!(
                "horsies_withdraw_abandoned_line_advance answered {other:?} with first seen \
                 {seen_at:?} and judged at {judged_at:?}"
            )),
        }
    }
}

/// Why the check did not let the process continue.
#[derive(Debug, thiserror::Error)]
pub(crate) enum LineCheckError {
    /// The line refuses the process ([`ReleaseLineRefusal`]).
    #[error("{0}")]
    Refused(ReleaseLineRefusal),
    /// The stored line migrates, and records a migration of the advance that
    /// failed for good ([`ReleaseLineMigrationFailed`]): the refusal is not
    /// retryable until an operator runs `horsies upgrade` again.
    #[error("{0}")]
    MigrationFailed(Box<ReleaseLineMigrationFailed>),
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
            LineCheckError::MigrationFailed(failed) => Self::ReleaseLineMigrationFailed(failed),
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

/// The reads and the judgement of one check: the database of a handle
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

    /// The judgement of the request to `to` with no holder: the record of
    /// the first read with no holder, or the withdraw after
    /// [`ADVANCE_ABANDONMENT_GRACE`].
    ///
    /// Errors: [`LineCheckError::Statement`], [`LineCheckError::RowDecode`].
    async fn withdraw_abandoned(&self, to: ReleaseLine) -> Result<AbandonedAnswer, LineCheckError>;

    /// One read of the failure record of the stored line
    /// (`horsies_release_line_records()`). A database with no such function
    /// (before migration 1024) records no failure.
    ///
    /// Errors: [`LineReadError`].
    async fn read_migration_failure(&self) -> Result<MigrationFailureRecord, LineReadError>;
}

/// The reads and the judgement on `pool`, and the install lock `lock` of the
/// read under it. Each read and each judgement is one unit of caller work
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

    async fn withdraw_abandoned(&self, to: ReleaseLine) -> Result<AbandonedAnswer, LineCheckError> {
        withdraw_abandoned(self.pool, to, self.pool.caller_work_deadline()).await
    }

    async fn read_migration_failure(&self) -> Result<MigrationFailureRecord, LineReadError> {
        read_failure_record(self.pool, self.pool.caller_work_deadline()).await
    }
}

/// The check of a process of line `own` in `role` and `mode` on `pool`,
/// with the install lock of the installers `installers` for the read under
/// it, and the statement log `log` of that read.
///
/// Reads the line, at most [`LINE_CHECK_READS`] times before the install
/// lock, each followed by one read under the install lock when the reading
/// does not decide ([`reading_before_lock`]). Each read and the judgement
/// take a new deadline at their start ([`PoolLineCheck`]). Writes only the
/// judgement of a request of a worker's line by that worker
/// ([`LineVerdict::JudgeAbandoned`], [`LineVerdict::JudgeHeld`]). Never
/// waits for a change of a stored line; waits for the install lock only
/// after a reading with no settled line that refuses the process, at most
/// the wait of [`lock_of_the_read`]: the wait of `installers` in
/// [`LineCheckMode::Install`], the caller work bound of `pool` (the
/// declared `pool_timeout_seconds`) in [`LineCheckMode::NoInstall`].
/// Answers [`LineAdmission::FinishAdvance`] only to an installing worker;
/// the caller then finishes the advance in place of its install.
///
/// Errors: [`LineCheckError`]. After an error nothing was written, except a
/// judgement that committed before a later statement failed (the request is
/// then recorded with no holder, or withdrawn, and the next check reads it).
pub(crate) async fn check_line_at_first_operation(
    pool: &CorePool,
    own: ReleaseLine,
    role: LineRole,
    mode: LineCheckMode,
    installers: InstallLockPlan,
    log: StatementLog,
) -> Result<LineAdmission, LineCheckError> {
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
/// ([`deciding_reading`]) followed by the judgement that its verdict asks
/// for.
///
/// - `Current` after a read: [`LineAdmission::Current`].
/// - `FinishAdvance` after a read: [`LineAdmission::FinishAdvance`].
/// - `Refuse` after a read: that refusal; a refusal as not yet advanced by
///   an advance that migrates reads the failure record once
///   ([`refused_with_record`]).
/// - `JudgeAbandoned` and `JudgeHeld` (one judgement, which reads the
///   holder again under the row lock): `WITHDRAWN` is
///   [`LineAdmission::Current`]; `HOLDER_LIVE` (it cleared the abandonment
///   record), `MIGRATION_STARTED`, `FIRST_SEEN_ABANDONED` and
///   `WITHIN_GRACE` are [`ReleaseLineRefusal::Superseded`] (the two last
///   ones log when the request is withdrawn at the earliest);
///   `NOT_REQUESTED` reads again.
/// - [`LINE_CHECK_READS`] reads that each ended in `NOT_REQUESTED`:
///   [`LineCheckError::Changed`].
///
/// Errors: [`LineCheckError`]; the first error of `port` ends the loop.
async fn run_line_check<P: LineCheckPort>(
    port: &P,
    own: ReleaseLine,
    role: LineRole,
    mode: LineCheckMode,
) -> Result<LineAdmission, LineCheckError> {
    for _read in 0..LINE_CHECK_READS {
        let reading = deciding_reading(port, own, role, mode).await?;
        let to = match line_verdict(reading, own, role, mode) {
            LineVerdict::Current => return Ok(LineAdmission::Current),
            LineVerdict::FinishAdvance { from } => {
                return Ok(LineAdmission::FinishAdvance { from });
            }
            LineVerdict::Refuse(refusal) => return Err(refused_with_record(port, refusal).await),
            LineVerdict::JudgeAbandoned { to } | LineVerdict::JudgeHeld { to } => to,
        };
        let superseded =
            LineCheckError::Refused(ReleaseLineRefusal::Superseded { own_line: own, to });
        match port.withdraw_abandoned(to).await? {
            AbandonedAnswer::Withdrawn => {
                tracing::warn!(
                    release_line = %own,
                    withdrawn_target = %to,
                    grace_s = ADVANCE_ABANDONMENT_GRACE.as_secs(),
                    "an advance request of release line {own} to {to} had no holder for the \
                     abandonment grace and was withdrawn; the database stays at release line \
                     {own}",
                );
                return Ok(LineAdmission::Current);
            }
            AbandonedAnswer::FirstSeenAbandoned { seen_at } => {
                log_abandoned(own, to, seen_at, seen_at);
                return Err(superseded);
            }
            AbandonedAnswer::WithinGrace { seen_at, judged_at } => {
                log_abandoned(own, to, seen_at, judged_at);
                return Err(superseded);
            }
            AbandonedAnswer::HolderLive | AbandonedAnswer::MigrationStarted => {
                return Err(superseded);
            }
            AbandonedAnswer::NotRequested => {}
        }
    }
    Err(LineCheckError::Changed)
}

/// The error of a check that the line refused with `refusal`, over `port`.
///
/// - A refusal as not yet advanced whose stored line migrates (`MIGRATING`
///   from `from` to `to`) reads the failure record of the line once: a
///   recorded failure is [`LineCheckError::MigrationFailed`]; no record
///   keeps the refusal.
/// - Every other refusal: [`LineCheckError::Refused`], with no read.
///
/// A record read that fails keeps the refusal, and is logged: the refusal
/// as not yet advanced is true either way. Reads only.
async fn refused_with_record<P: LineCheckPort>(
    port: &P,
    refusal: ReleaseLineRefusal,
) -> LineCheckError {
    match migrating_advance_of(&refusal) {
        Some(advance) => {
            let read = port.read_migration_failure().await;
            refusal_after_record_read(refusal, advance, read)
        }
        None => LineCheckError::Refused(refusal),
    }
}

/// [`refused_with_record`] for a refusal that a process met outside the
/// check at the first operation (the install under the install lock, the
/// take of the liveness lock, the finish of an abandoned advance), with the
/// record read on `pool` before a new caller work deadline. Reads only.
pub(crate) async fn refused_with_record_on_pool(
    pool: &CorePool,
    refusal: ReleaseLineRefusal,
) -> LineCheckError {
    match migrating_advance_of(&refusal) {
        Some(advance) => {
            let read = read_failure_record(pool, pool.caller_work_deadline()).await;
            refusal_after_record_read(refusal, advance, read)
        }
        None => LineCheckError::Refused(refusal),
    }
}

/// The advance that a refusal as not yet advanced names: `from`, `to` and
/// the line `own` of the refused process, when the stored line migrates and
/// `from` is below `own`. A process of `from` is superseded and a process
/// below it is refused as newer, so neither reads a record. Pure.
pub(crate) fn migrating_advance_of(
    refusal: &ReleaseLineRefusal,
) -> Option<(ReleaseLine, ReleaseLine, ReleaseLine)> {
    match refusal {
        ReleaseLineRefusal::NotYetAdvanced {
            stored: StoredLine::Stage(LineStage::Migrating { from, to }),
            own_line,
        } if from < own_line => Some((*from, *to, *own_line)),
        ReleaseLineRefusal::NotYetAdvanced { .. }
        | ReleaseLineRefusal::Newer { .. }
        | ReleaseLineRefusal::Superseded { .. } => None,
    }
}

/// The error of `refusal` after the read `read` of the failure record of the
/// advance `advance` (`from`, `to`, `own`): a recorded failure is
/// [`LineCheckError::MigrationFailed`]; no record, or a read that failed
/// (logged), keeps the refusal. Pure but for the log.
fn refusal_after_record_read(
    refusal: ReleaseLineRefusal,
    (from, to, own): (ReleaseLine, ReleaseLine, ReleaseLine),
    read: Result<MigrationFailureRecord, LineReadError>,
) -> LineCheckError {
    match read {
        Ok(MigrationFailureRecord::NotRecorded) => LineCheckError::Refused(refusal),
        Ok(MigrationFailureRecord::Recorded { failed_at, failure }) => {
            LineCheckError::MigrationFailed(Box::new(ReleaseLineMigrationFailed::of_record(
                from, to, own, failed_at, &failure,
            )))
        }
        Err(read) => {
            tracing::warn!(
                from_line = %from,
                target_line = %to,
                %read,
                "the advance from release line {from} to {to} migrates, and the read of its \
                 failure record failed: {read}; the refusal stays as not yet advanced",
            );
            LineCheckError::Refused(refusal)
        }
    }
}

/// Log a request of line `own` to `to` that has had no holder since
/// `seen_at`, judged at `judged_at` within the grace: the earliest withdraw.
fn log_abandoned(
    own: ReleaseLine,
    to: ReleaseLine,
    seen_at: DateTime<Utc>,
    judged_at: DateTime<Utc>,
) {
    let grace = chrono::Duration::from_std(ADVANCE_ABANDONMENT_GRACE)
        .expect("the abandonment grace fits a chrono duration");
    let withdraw_from = seen_at + grace;
    let left_s = (withdraw_from - judged_at).num_seconds().max(0);
    tracing::warn!(
        release_line = %own,
        target_line = %to,
        holder_free_seen_at = %seen_at,
        withdraw_from = %withdraw_from,
        left_s,
        "an advance request of release line {own} to {to} has no holder since {seen_at}; a \
         worker of release line {own} withdraws it from {withdraw_from} (in {left_s} s) unless \
         horsies upgrade holds it again; until then the worker is refused as superseded and its \
         supervisor restarts it with backoff",
    );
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
/// lock admitted the plain install, so an abandoned request of the worker's
/// line or an advance to it that migrates with no holder here came after
/// that read ([`LockedLineVerdict::Changed`]); a request of the worker's
/// line with a live holder supersedes the worker. Nothing is written under
/// the lock. Pure.
pub(crate) fn line_verdict_under_install_lock(
    reading: LineReading,
    own: ReleaseLine,
    role: LineRole,
) -> LockedLineVerdict {
    match line_verdict(reading, own, role, LineCheckMode::Install) {
        LineVerdict::Current => LockedLineVerdict::Continue,
        LineVerdict::Refuse(refusal) => LockedLineVerdict::Refuse(refusal),
        LineVerdict::JudgeHeld { to } => {
            LockedLineVerdict::Refuse(ReleaseLineRefusal::Superseded { own_line: own, to })
        }
        LineVerdict::JudgeAbandoned { .. } | LineVerdict::FinishAdvance { .. } => {
            LockedLineVerdict::Changed
        }
    }
}

/// One read of the stored line on `pool` before `deadline`. A database with
/// no `horsies_release_line_state` is read by a second read of the catalog
/// ([`MIGRATION_LEDGER_PRESENCE`]) and, when it has the migration
/// bookkeeping table, a third read of its newest migration
/// ([`NEWEST_SUCCEEDED_MIGRATION`]), within the same deadline:
/// [`LineReading::NoSchema`], [`LineReading::SchemaBeforeLine`] or
/// [`LineReading::FirstUpgradeStopped`].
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
    match ledger_presence_of_rows(&rows).map_err(LineReadError::RowDecode)? {
        WithoutLineTable::NoSchema => Ok(LineReading::NoSchema),
        WithoutLineTable::ReadNewestMigration => {
            let newest = NEWEST_SUCCEEDED_MIGRATION.bind().finish();
            let rows = pool
                .query(CheckoutClass::Batch, &newest, deadline)
                .await
                .map_err(LineReadError::Statement)?;
            reading_before_line_of_rows(&rows).map_err(LineReadError::RowDecode)
        }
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
    match ledger_presence_of_rows(&rows).map_err(LineReadError::RowDecode)? {
        WithoutLineTable::NoSchema => Ok(LineReading::NoSchema),
        WithoutLineTable::ReadNewestMigration => {
            let newest = NEWEST_SUCCEEDED_MIGRATION.bind().finish();
            let rows = query_on(connection, log, &newest, deadline)
                .await
                .map_err(LineReadError::Statement)?;
            reading_before_line_of_rows(&rows).map_err(LineReadError::RowDecode)
        }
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
/// [`LineReading::NoSchema`] with no bookkeeping table, and otherwise the
/// reading of its newest migration ([`NEWEST_SUCCEEDED_MIGRATION`]), as in
/// [`read_line`]. In READ COMMITTED each statement takes a new snapshot.
/// Reads only.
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
    match (line_state, without_line_table(ledger)) {
        (true, _) => {
            let bound = RELEASE_LINE_READING.bind().finish();
            let rows = query_in(transaction, log, &bound, deadline)
                .await
                .map_err(LineReadError::Statement)?;
            line_reading_of_rows(&rows).map_err(LineReadError::RowDecode)
        }
        (false, WithoutLineTable::NoSchema) => Ok(LineReading::NoSchema),
        (false, WithoutLineTable::ReadNewestMigration) => {
            let bound = NEWEST_SUCCEEDED_MIGRATION.bind().finish();
            let rows = query_in(transaction, log, &bound, deadline)
                .await
                .map_err(LineReadError::Statement)?;
            reading_before_line_of_rows(&rows).map_err(LineReadError::RowDecode)
        }
    }
}

/// Whether the migration bookkeeping table (`horsies_migrations`) exists
/// in the current schema. No parameter; one row.
pub(crate) static MIGRATION_LEDGER_PRESENCE: TypedStatement = TypedStatement::new(
    "migration_ledger_presence",
    "SELECT to_regclass('horsies_migrations') IS NOT NULL AS ledger",
    &[],
);

/// The newest version of the migration bookkeeping table recorded as
/// succeeded; NULL when no row succeeded. No parameter; one row. Runs only
/// after a read found the table.
pub(crate) static NEWEST_SUCCEEDED_MIGRATION: TypedStatement = TypedStatement::new(
    "newest_succeeded_migration",
    "SELECT max(version) AS newest FROM horsies_migrations WHERE success",
    &[],
);

/// What a read of a database with no `horsies_release_line_state` reads
/// next.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum WithoutLineTable {
    /// No migration bookkeeping table: nothing more; the reading is
    /// [`LineReading::NoSchema`].
    NoSchema,
    /// The migration bookkeeping table: its newest migration recorded as
    /// succeeded ([`NEWEST_SUCCEEDED_MIGRATION`]) decides the reading
    /// ([`reading_before_line`]).
    ReadNewestMigration,
}

/// The [`WithoutLineTable`] of a database with no
/// `horsies_release_line_state`, from the row of
/// [`MIGRATION_LEDGER_PRESENCE`] ([`without_line_table`]). Pure.
///
/// Errors: no row, or a column that does not decode.
pub(crate) fn ledger_presence_of_rows(rows: &[Row]) -> Result<WithoutLineTable, RowDecodeError> {
    let statement = &MIGRATION_LEDGER_PRESENCE;
    let [row] = rows else {
        return Err(RowDecodeError::Shape {
            statement: statement.name(),
            reason: format!("{} rows; the statement returns one", rows.len()),
        });
    };
    let ledger: bool = column(row, statement, "ledger")?;
    Ok(without_line_table(ledger))
}

/// The [`WithoutLineTable`] of a database with no
/// `horsies_release_line_state`, by whether it has the migration
/// bookkeeping table. Pure.
fn without_line_table(ledger: bool) -> WithoutLineTable {
    match ledger {
        true => WithoutLineTable::ReadNewestMigration,
        false => WithoutLineTable::NoSchema,
    }
}

/// The reading of a database with the migration bookkeeping table and no
/// `horsies_release_line_state`, whose newest migration recorded as
/// succeeded is `newest` (`None`: no row succeeded). Pure.
///
/// - A migration that no release before the release line applies, before
///   migration 1012 ([`schema_end_before_the_line`] of this build's chain):
///   [`LineReading::FirstUpgradeStopped`].
/// - Any other migration, or no succeeded row:
///   [`LineReading::SchemaBeforeLine`]. The install classifies the
///   bookkeeping itself, under the install lock, before any migration.
pub(crate) fn reading_before_line(newest: Option<i64>) -> LineReading {
    let Some(newest) = newest else {
        return LineReading::SchemaBeforeLine;
    };
    match schema_end_before_the_line(embedded_migrations(), newest) {
        SchemaEndBeforeTheLine::FirstUpgradeStopped => LineReading::FirstUpgradeStopped { newest },
        SchemaEndBeforeTheLine::AReleaseApplies => LineReading::SchemaBeforeLine,
    }
}

/// The reading of the row of [`NEWEST_SUCCEEDED_MIGRATION`]
/// ([`reading_before_line`]). Pure.
///
/// Errors: not one row, or a column that does not decode.
pub(crate) fn reading_before_line_of_rows(rows: &[Row]) -> Result<LineReading, RowDecodeError> {
    let statement = &NEWEST_SUCCEEDED_MIGRATION;
    let [row] = rows else {
        return Err(RowDecodeError::Shape {
            statement: statement.name(),
            reason: format!("{} rows; the statement returns one", rows.len()),
        });
    };
    let newest: Option<i64> = column(row, statement, "newest")?;
    Ok(reading_before_line(newest))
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

/// The judgement of the request to `to` with no holder on `pool`, before
/// `deadline`, in autocommit, with the grace [`ADVANCE_ABANDONMENT_GRACE`].
///
/// Errors: [`LineCheckError::Statement`], [`LineCheckError::RowDecode`].
async fn withdraw_abandoned(
    pool: &CorePool,
    to: ReleaseLine,
    deadline: WorkDeadline,
) -> Result<AbandonedAnswer, LineCheckError> {
    let statement = &WITHDRAW_ABANDONED_LINE_ADVANCE;
    let line = to.as_sql();
    let grace_ms = ADVANCE_ABANDONMENT_GRACE_MS;
    let bound = statement.bind().value(&line).value(&grace_ms).finish();
    let rows = pool
        .query(CheckoutClass::Batch, &bound, deadline)
        .await
        .map_err(LineCheckError::Statement)?;
    let row = one_row(rows, statement).map_err(LineCheckError::RowDecode)?;
    abandoned_answer_of_row(&row).map_err(LineCheckError::RowDecode)
}

/// The answer of a row of [`WITHDRAW_ABANDONED_LINE_ADVANCE`]. Pure.
///
/// Errors: a column that does not decode, or an answer that
/// [`AbandonedAnswer::decode`] refuses.
pub(crate) fn abandoned_answer_of_row(row: &Row) -> Result<AbandonedAnswer, RowDecodeError> {
    let statement = &WITHDRAW_ABANDONED_LINE_ADVANCE;
    let answer: String = column(row, statement, "answer")?;
    let seen_at: Option<DateTime<Utc>> = column(row, statement, "holder_free_seen_at")?;
    let judged_at: Option<DateTime<Utc>> = column(row, statement, "judged_at")?;
    AbandonedAnswer::decode(&answer, seen_at, judged_at).map_err(|reason| RowDecodeError::Shape {
        statement: statement.name(),
        reason,
    })
}
