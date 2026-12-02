//! The release line: the number of the cluster contract
//! (`core/contract/release_line`), and the line that a database admits
//! (`horsies_release_line`, migration 1012).
//!
//! - [`RELEASE_LINE`] is the line of this build. It is read from the
//!   committed file at compile time; a missing file or a value outside
//!   1..=65535 fails the build. The clients use the core, so they share it.
//! - Every producer write passes [`RELEASE_LINE`] to its SQL function, which
//!   calls the write fence first: SQLSTATE `HR001` when the line is older
//!   than the line the database admits (permanent by the class rule), and
//!   `55H02` when it is newer or the advance migrations run (transient by
//!   the class rule).
//! - A write that the fence refused reads the stored line once, before the
//!   deadline of the write ([`classify_producer_failure`]): `HR001` becomes
//!   [`BrokerError::ReleaseLineNewer`] (the database is at a newer line) or
//!   [`BrokerError::ReleaseLineSuperseded`] (an advance away from this build's
//!   line migrates), by [`PastLine`], and `55H02`
//!   [`BrokerError::ReleaseLineNotYetAdvanced`], each with the stored line
//!   that the read found. A `55H02` whose stored line migrates reads the
//!   failure record of the line once more: a recorded failure becomes
//!   [`BrokerError::ReleaseLineMigrationFailed`]. A read that fails keeps
//!   the refusal as it was.
//! - An advance can drop a producer function signature. A write that meets
//!   a missing function (SQLSTATE `42883` or `42P01`) reads the stored line
//!   once, before the deadline of the write ([`classify_producer_failure`]):
//!   when the database moved past this build's line, the failure is
//!   [`BrokerError::ReleaseLineNewer`] or [`BrokerError::ReleaseLineSuperseded`]
//!   (`RerunError::ReleaseLineNewer` or `RerunError::ReleaseLineSuperseded`
//!   for a rerun); else it stays as it was.
//! - Every handle reads the stored line at its first operation and before
//!   any migration, in every schema mode
//!   ([`check_line_at_first_operation`]); a reading with no settled line that
//!   refuses the handle is read again under the install lock in share mode,
//!   in one transaction, after any install that holds the lock; a worker that
//!   meets an advance request of its own line with no holder withdraws it
//!   once the abandonment grace passed, and a worker whose line an advance
//!   migrates to with no holder finishes it.

use std::fmt;
use std::num::NonZeroU16;

use crate::broker::core_rows::{column, RowDecodeError};
use crate::broker::error::BrokerError;
use crate::db::{CheckoutClass, CorePool, Row, StatementFailure, TypedStatement, WorkDeadline};
use crate::fault_harness_build::{LineStep, FAULT_HARNESS_BUILD};

mod boot;
#[cfg(test)]
mod tests;
pub(crate) mod upgrade;

use upgrade::database::read_failure_record;
use upgrade::MigrationFailureRecord;

pub(crate) use boot::{
    check_line_at_first_operation, line_verdict_under_install_lock, migrating_advance_of,
    read_line_in, read_line_on, refused_with_record_on_pool, LineAdmission, LineCheckError,
    LineCheckMode, LineReadError, LineReading, LineRole, LockedLineReadError, LockedLineVerdict,
};
// The holder of a stored reading, for the tests of the readers of the line:
// the monitoring app and the schema install.
#[cfg(test)]
pub(crate) use boot::AdvanceHolder;
#[cfg(feature = "web")]
pub(crate) use boot::{producer_line_verdict, read_line_reading, ProducerLineVerdict};
pub use boot::{ReleaseLineMigrationFailed, ReleaseLineRefusal, StoredLine};
pub use upgrade::{
    upgrade_connect_failed_report, upgrade_report, withdraw_report, AdvanceRequester, AdvanceState,
    AdvanceWithdrawn, LivenessLock, UpgradeCancel, UpgradeError, UpgradeOutcome, UpgradeReport,
    WaitedRecord, WaitedWorker, WithdrawError, WorkerListReach,
};
pub(crate) use upgrade::{upgrade_settle_under_install_lock, InstallLineVerdict};

/// A release line: 1 to 65535. Frozen.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ReleaseLine(NonZeroU16);

impl ReleaseLine {
    /// The line `line`. Every `NonZeroU16` is a line, so this never fails;
    /// a client bridge checks its own number into a `NonZeroU16` at its
    /// boundary. Pure.
    pub const fn new(line: NonZeroU16) -> Self {
        Self(line)
    }

    /// The value of the line.
    pub const fn get(self) -> u16 {
        self.0.get()
    }

    /// The SQL value of the line (`integer`).
    pub(crate) const fn as_sql(self) -> i32 {
        // A u16 always fits an i32.
        self.0.get() as i32
    }

    /// The line of a stored `integer` column. Pure.
    ///
    /// Errors: the value is outside 1..=65535 (the column CHECKs refuse it,
    /// so it is a defect of the stored row).
    pub(crate) fn from_stored(value: i32) -> Result<Self, String> {
        u16::try_from(value)
            .ok()
            .and_then(NonZeroU16::new)
            .map(Self)
            .ok_or_else(|| format!("release line {value} is outside 1 to 65535"))
    }

    /// Parses the text of `core/contract/release_line` at compile time:
    /// ASCII digits, one optional final newline, value 1 to 65535. A text
    /// outside that form panics, which fails the build in a const context.
    const fn parse_committed(text: &str) -> Self {
        let bytes = text.as_bytes();
        let end = match bytes {
            [.., b'\n'] => bytes.len() - 1,
            _ => bytes.len(),
        };
        assert!(end > 0, "core/contract/release_line holds no digit");
        let mut value: u32 = 0;
        let mut index = 0;
        while index < end {
            let byte = bytes[index];
            assert!(
                byte.is_ascii_digit(),
                "core/contract/release_line holds a byte that is not a digit"
            );
            value = value * 10 + (byte - b'0') as u32;
            assert!(
                value <= u16::MAX as u32,
                "core/contract/release_line is above 65535"
            );
            index += 1;
        }
        match NonZeroU16::new(value as u16) {
            Some(line) => Self(line),
            None => panic!("core/contract/release_line is 0; a line is 1 to 65535"),
        }
    }
}

impl ReleaseLine {
    /// The line after this one, for a fault harness build variant that takes
    /// the next line. A const context only: at 65535 there is no next line,
    /// which fails the build.
    const fn next_line(self) -> Self {
        match self.0.checked_add(1) {
            Some(line) => Self(line),
            None => panic!("the committed release line is 65535; no next line exists"),
        }
    }
}

impl fmt::Display for ReleaseLine {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}", self.0)
    }
}

/// The committed release line: `core/contract/release_line`.
const COMMITTED_RELEASE_LINE: ReleaseLine =
    ReleaseLine::parse_committed(include_str!("../../contract/release_line"));

/// The release line of this build: the committed `core/contract/release_line`.
/// Only a fault harness build variant ([`crate::fault_harness_build`], never
/// a published build) takes the next line.
pub const RELEASE_LINE: ReleaseLine = match FAULT_HARNESS_BUILD.line_step() {
    LineStep::Committed => COMMITTED_RELEASE_LINE,
    LineStep::Next => COMMITTED_RELEASE_LINE.next_line(),
};

/// The stage of the stored release line, without its times
/// (`horsies_release_line.state`, `settled_line`, `target_line`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LineStage {
    /// The table holds no row: no line has settled. An install stopped after
    /// migration 1012 and before the last migration of its chain; the next
    /// install settles its line. No line is admitted.
    NotSettled,
    /// `SETTLED`: `line` is admitted.
    Settled { line: ReleaseLine },
    /// `ADVANCE_REQUESTED`: the workers of `from` drain; writers of `from`
    /// are still admitted.
    AdvanceRequested { from: ReleaseLine, to: ReleaseLine },
    /// `MIGRATING`: the advance migrations run; no line is admitted.
    Migrating { from: ReleaseLine, to: ReleaseLine },
}

impl LineStage {
    /// The stage of the three stored values. Pure.
    ///
    /// Errors: an unknown state, a line outside 1..=65535, or a target that
    /// is present in `SETTLED` or absent in the other states (the table's
    /// CHECKs refuse each, so each is a defect of the stored row).
    pub(crate) fn decode(state: &str, settled: i32, target: Option<i32>) -> Result<Self, String> {
        let settled = ReleaseLine::from_stored(settled)?;
        let target = target.map(ReleaseLine::from_stored).transpose()?;
        match (state, target) {
            ("SETTLED", None) => Ok(Self::Settled { line: settled }),
            ("ADVANCE_REQUESTED", Some(to)) => Ok(Self::AdvanceRequested { from: settled, to }),
            ("MIGRATING", Some(to)) => Ok(Self::Migrating { from: settled, to }),
            ("SETTLED", Some(to)) => Err(format!("state SETTLED with a target line {to}")),
            (other @ ("ADVANCE_REQUESTED" | "MIGRATING"), None) => {
                Err(format!("state {other} with no target line"))
            }
            (other, _) => Err(format!("unknown release line state {other:?}")),
        }
    }
}

impl LineStage {
    /// The stage of three values that are all NULL when the table holds no
    /// row ([`LineStage::NotSettled`]). Pure.
    ///
    /// Errors: some values NULL and some not (a defect of the answering
    /// function), or [`LineStage::decode`]'s errors.
    pub(crate) fn decode_nullable(
        state: Option<&str>,
        settled: Option<i32>,
        target: Option<i32>,
    ) -> Result<Self, String> {
        match (state, settled, target) {
            (None, None, None) => Ok(Self::NotSettled),
            (Some(state), Some(settled), target) => Self::decode(state, settled, target),
            (state, settled, target) => Err(format!(
                "a partly empty stored line: state {state:?}, settled line {settled:?}, target line {target:?}"
            )),
        }
    }
}

impl fmt::Display for LineStage {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotSettled => write!(formatter, "no settled release line"),
            Self::Settled { line } => write!(formatter, "release line {line}, settled"),
            Self::AdvanceRequested { from, to } => write!(
                formatter,
                "release line {from}, with an advance to {to} requested"
            ),
            Self::Migrating { from, to } => {
                write!(formatter, "release line {from}, migrating to {to}")
            }
        }
    }
}

/// How the stored line moved past this build's line: the two causes of a
/// write that the write fence refuses as older (`HR001`), each with the
/// facts of its refusal.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PastLine {
    /// The database is at a line above this build's (`RELEASE_LINE_NEWER`):
    /// `stored` is the stage that the read found.
    Newer { stored: LineStage },
    /// An advance away from this build's line migrates
    /// (`RELEASE_LINE_SUPERSEDED`): `to_line` is the target of the advance.
    Superseded { to_line: ReleaseLine },
}

impl fmt::Display for PastLine {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Newer { stored } => write!(formatter, "it is at {stored}"),
            Self::Superseded { to_line } => {
                write!(formatter, "an advance to release line {to_line} migrates")
            }
        }
    }
}

/// What a missing producer function means for this build.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum MissingFunctionVerdict {
    /// The database moved past `own`: [`PastLine::Newer`] with the stored
    /// stage when it settled a line above `own`, [`PastLine::Superseded`]
    /// with the target when it migrates from `own`.
    LineAdvanced { past: PastLine },
    /// The database did not move past `own`: the missing function has
    /// another cause, and the failure stays as it was.
    NotAdvanced,
}

/// The verdict for a producer write of line `own` that met a missing
/// function, from the stored stage. Pure.
///
/// - A settled line above `own` (in any state): the line advanced past
///   `own`; the past is [`PastLine::Newer`] with `stage`.
/// - `MIGRATING` from `own`: the advance away from `own` runs; the past is
///   [`PastLine::Superseded`] with its target.
/// - Every other stage (settled at or below `own`, a request from `own`,
///   an advance from a line below `own`): not advanced.
pub(crate) fn missing_function_verdict(
    stage: LineStage,
    own: ReleaseLine,
) -> MissingFunctionVerdict {
    match stage {
        LineStage::NotSettled => MissingFunctionVerdict::NotAdvanced,
        LineStage::Settled { line: settled }
        | LineStage::AdvanceRequested { from: settled, .. }
        | LineStage::Migrating { from: settled, .. }
            if settled > own =>
        {
            MissingFunctionVerdict::LineAdvanced {
                past: PastLine::Newer { stored: stage },
            }
        }
        LineStage::Migrating { from, to } if from == own => MissingFunctionVerdict::LineAdvanced {
            past: PastLine::Superseded { to_line: to },
        },
        LineStage::Settled { .. }
        | LineStage::AdvanceRequested { .. }
        | LineStage::Migrating { .. } => MissingFunctionVerdict::NotAdvanced,
    }
}

/// `horsies_release_line_state()`, the stage columns only. No parameter.
pub(crate) static RELEASE_LINE_STAGE: TypedStatement = TypedStatement::new(
    "release_line_state",
    "SELECT state, settled_line, target_line FROM horsies_release_line_state()",
    &[],
);

/// `horsies_release_line_stage()`: the stage columns, with no read of the
/// advance holder lock (no `pg_locks` scan). The read of a producer write
/// after a refusal ([`read_line_stage`]); the periodic liveness probe of
/// every worker reads the same function in a statement of its own, with
/// the state of the server. No parameter.
pub(crate) static RELEASE_LINE_PROBE: TypedStatement = TypedStatement::new(
    "release_line_probe",
    "SELECT state, settled_line, target_line FROM horsies_release_line_stage()",
    &[],
);

/// SQLSTATE of the write fence when the writer's line is older than the
/// line the database admits (`LINE_ADVANCED`).
const FENCE_LINE_ADVANCED_SQLSTATE: &str = "HR001";

/// SQLSTATE of the write fence when the writer's line is newer than the
/// admitted line, or the advance migrations run (`LINE_NOT_YET_ADVANCED`).
const FENCE_LINE_NOT_YET_ADVANCED_SQLSTATE: &str = "55H02";

/// Why the write fence refused a producer write.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FenceRefusal {
    /// The writer's line is older than the admitted line (`HR001`).
    LineAdvanced,
    /// The writer's line is not admitted yet (`55H02`).
    LineNotYetAdvanced,
}

/// What the failure of a producer write says about the write fence.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FenceFailure {
    /// The fence refused the write.
    Refused(FenceRefusal),
    /// Another failure: the fence did not refuse the write.
    NotFence,
}

/// The fence part of `failure`, by its SQLSTATE. Pure.
pub(crate) fn fence_failure_of(failure: &StatementFailure) -> FenceFailure {
    match failure {
        StatementFailure::StatementRefused { cause, .. } => {
            match cause.server_error().code().code() {
                FENCE_LINE_ADVANCED_SQLSTATE => FenceFailure::Refused(FenceRefusal::LineAdvanced),
                FENCE_LINE_NOT_YET_ADVANCED_SQLSTATE => {
                    FenceFailure::Refused(FenceRefusal::LineNotYetAdvanced)
                }
                _ => FenceFailure::NotFence,
            }
        }
        StatementFailure::NotSent { .. } | StatementFailure::OutcomeUnknown { .. } => {
            FenceFailure::NotFence
        }
    }
}

/// What a fence refusal of a write of line `own` means after the read of
/// the stored stage. Pure.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FenceVerdict {
    /// The database moved past `own` ([`missing_function_verdict`]).
    LineAdvanced { past: PastLine },
    /// The database does not admit `own` yet.
    LineNotYetAdvanced,
    /// The stage read after an `HR001` does not show a line past `own` (the
    /// line moved back between the fence and the read): the refusal stays
    /// as it was.
    StageDisagrees,
}

/// The verdict of the fence refusal `refused` of a write of line `own`,
/// after the read found `stage`. Pure.
///
/// - `HR001`: the line advanced past `own` when [`missing_function_verdict`]
///   says so; else the stage disagrees.
/// - `55H02`: not yet advanced, whatever the stage.
pub(crate) fn fence_verdict(
    refused: FenceRefusal,
    stage: LineStage,
    own: ReleaseLine,
) -> FenceVerdict {
    match refused {
        FenceRefusal::LineAdvanced => match missing_function_verdict(stage, own) {
            MissingFunctionVerdict::LineAdvanced { past } => FenceVerdict::LineAdvanced { past },
            MissingFunctionVerdict::NotAdvanced => FenceVerdict::StageDisagrees,
        },
        FenceRefusal::LineNotYetAdvanced => FenceVerdict::LineNotYetAdvanced,
    }
}

/// SQLSTATEs of a statement that names a function or a table that the
/// database does not have: `undefined_function` and `undefined_table`.
const MISSING_OBJECT_SQLSTATES: [&str; 2] = ["42883", "42P01"];

/// Whether `failure` is the server's refusal of a missing function or
/// table. Pure.
pub(crate) fn names_a_missing_object(failure: &StatementFailure) -> bool {
    match failure {
        StatementFailure::StatementRefused { cause, .. } => {
            MISSING_OBJECT_SQLSTATES.contains(&cause.server_error().code().code())
        }
        StatementFailure::NotSent { .. } | StatementFailure::OutcomeUnknown { .. } => false,
    }
}

/// Why the stored stage could not be read.
#[derive(Debug, thiserror::Error)]
pub(crate) enum StageReadError {
    /// The statement failed (a database before migration 1012 has no
    /// `horsies_release_line_state`, which is a refusal too).
    #[error("{0}")]
    Statement(StatementFailure),
    /// The row does not decode.
    #[error("{0}")]
    RowDecode(RowDecodeError),
}

/// One read of the stored stage on `pool` before `deadline` (the deadline
/// of the unit that reads it): `horsies_release_line_stage()`, which reads
/// no `pg_locks` ([`RELEASE_LINE_PROBE`]). A producer write reads it after
/// each refusal of the fence or of a missing function, so the read does not
/// scan the lock table. The function is in the contract snapshot: a line
/// that changes or drops it is a contract change. Reads only.
///
/// Errors: [`StageReadError`].
pub(crate) async fn read_line_stage(
    pool: &CorePool,
    deadline: WorkDeadline,
) -> Result<LineStage, StageReadError> {
    let statement = &RELEASE_LINE_PROBE;
    let bound = statement.bind().finish();
    let rows = pool
        .query(CheckoutClass::Batch, &bound, deadline)
        .await
        .map_err(StageReadError::Statement)?;
    line_stage_of_rows(&rows, statement).map_err(StageReadError::RowDecode)
}

/// The stage of the rows of `statement`, [`RELEASE_LINE_STAGE`] or
/// [`RELEASE_LINE_PROBE`] (the same three columns): no row is
/// [`LineStage::NotSettled`]. Pure.
///
/// Errors: more than one row, a column that does not decode, or a row
/// that [`LineStage::decode`] refuses.
pub(crate) fn line_stage_of_rows(
    rows: &[Row],
    statement: &TypedStatement,
) -> Result<LineStage, RowDecodeError> {
    let row = match rows {
        [] => return Ok(LineStage::NotSettled),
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
    LineStage::decode(&state, settled, target).map_err(|reason| RowDecodeError::Shape {
        statement: statement.name(),
        reason,
    })
}

/// What the failure of a producer write of this build means, after the
/// read of the stored line.
#[derive(Debug)]
pub(crate) enum ProducerFailure {
    /// The failure stays as the statement layer reported it.
    Statement(StatementFailure),
    /// The write met a missing function or table, and the database moved
    /// past this build's line: `past` is that of
    /// [`MissingFunctionVerdict::LineAdvanced`].
    LineAdvanced {
        past: PastLine,
        cause: StatementFailure,
    },
}

/// The meaning of `failure`, the failure of a producer write of this build.
///
/// A refusal of a missing function or table (`42883`, `42P01`) reads the
/// stored stage once on `pool`, before `deadline`, the deadline of the
/// write's unit: the write and the read share one bound.
/// [`ProducerFailure::LineAdvanced`] when the database moved past
/// [`RELEASE_LINE`] ([`missing_function_verdict`]). Every other failure, a
/// stage that did not move past this line, and a stage read that failed
/// keep [`ProducerFailure::Statement`] with `failure`; a failed read is
/// logged.
///
/// Call it only after the write's connection left the write (autocommit,
/// or a transaction that was discarded): the read checks out a connection
/// of its own, and inside a caller's transaction the refusal aborted the
/// transaction.
pub(crate) async fn classify_missing_function(
    pool: &CorePool,
    failure: StatementFailure,
    deadline: WorkDeadline,
) -> ProducerFailure {
    if !names_a_missing_object(&failure) {
        return ProducerFailure::Statement(failure);
    }
    match read_line_stage(pool, deadline).await {
        Ok(stage) => match missing_function_verdict(stage, RELEASE_LINE) {
            MissingFunctionVerdict::LineAdvanced { past } => ProducerFailure::LineAdvanced {
                past,
                cause: failure,
            },
            MissingFunctionVerdict::NotAdvanced => ProducerFailure::Statement(failure),
        },
        Err(read) => {
            tracing::warn!(
                statement = failure.statement(),
                %read,
                "a producer write met a missing function, and the release line read failed: {read}",
            );
            ProducerFailure::Statement(failure)
        }
    }
}

/// What the failure of a producer write of this build means, after the
/// line read that a refusal of the fence or a missing function asks for.
#[derive(Debug)]
pub(crate) enum WriteFailure {
    /// The failure stays as the statement layer reported it.
    Statement(StatementFailure),
    /// The database moved past this build's line; `past` says how, from the
    /// stage that the read found.
    LineAdvanced {
        past: PastLine,
        cause: StatementFailure,
    },
    /// The database does not admit this build's line yet; `stored` is the
    /// stage that the read found.
    LineNotYetAdvanced {
        stored: StoredLine,
        cause: StatementFailure,
    },
    /// The stored line migrates, and records a migration of the advance
    /// that failed for good: `failed` is that record.
    LineMigrationFailed {
        failed: Box<ReleaseLineMigrationFailed>,
        cause: StatementFailure,
    },
}

/// The meaning of `failure`, the failure of a producer write of this build,
/// on `pool` before `deadline`, the deadline of the write's unit:
///
/// - A refusal of the write fence (`HR001`, `55H02`) reads the stored stage
///   once ([`fence_verdict`]): [`WriteFailure::LineAdvanced`] or
///   [`WriteFailure::LineNotYetAdvanced`]. A read that fails, or a stage
///   that disagrees with the refusal, keeps [`WriteFailure::Statement`];
///   both are logged. A not-yet-advanced refusal whose stage migrates reads
///   the failure record once more ([`with_failure_record`]):
///   [`WriteFailure::LineMigrationFailed`] when the line records one.
/// - A missing function or table: [`classify_missing_function`].
/// - Any other failure: [`WriteFailure::Statement`].
///
/// Call it only after the write's connection left the write, as
/// [`classify_missing_function`].
pub(crate) async fn classify_write_failure(
    pool: &CorePool,
    failure: StatementFailure,
    deadline: WorkDeadline,
) -> WriteFailure {
    match fence_failure_of(&failure) {
        FenceFailure::Refused(refused) => {
            classify_fence_refusal(pool, refused, failure, deadline).await
        }
        FenceFailure::NotFence => match classify_missing_function(pool, failure, deadline).await {
            ProducerFailure::Statement(failure) => WriteFailure::Statement(failure),
            ProducerFailure::LineAdvanced { past, cause } => {
                WriteFailure::LineAdvanced { past, cause }
            }
        },
    }
}

/// The broker error of a producer write of this build that failed with
/// `failure` ([`classify_write_failure`] on `pool` before `deadline`):
/// [`BrokerError::ReleaseLineNewer`], [`BrokerError::ReleaseLineSuperseded`],
/// [`BrokerError::ReleaseLineNotYetAdvanced`],
/// [`BrokerError::ReleaseLineMigrationFailed`] or [`BrokerError::Statement`].
pub(crate) async fn classify_producer_failure(
    pool: &CorePool,
    failure: StatementFailure,
    deadline: WorkDeadline,
) -> BrokerError {
    match classify_write_failure(pool, failure, deadline).await {
        WriteFailure::Statement(failure) => BrokerError::Statement(failure),
        WriteFailure::LineAdvanced { past, cause } => {
            moved_past_error(past, RELEASE_LINE, Box::new(cause))
        }
        WriteFailure::LineNotYetAdvanced { stored, cause } => {
            BrokerError::ReleaseLineNotYetAdvanced {
                stored,
                own_line: RELEASE_LINE,
                cause: Box::new(cause),
            }
        }
        // The refused statement is logged by the classification; the
        // record names the cause that the operator fixes.
        WriteFailure::LineMigrationFailed { failed, .. } => {
            BrokerError::ReleaseLineMigrationFailed(failed)
        }
    }
}

/// The broker error of a producer write of the line `own_line` that the
/// database moved past (`past`), refused with `cause`:
/// [`BrokerError::ReleaseLineNewer`] for [`PastLine::Newer`],
/// [`BrokerError::ReleaseLineSuperseded`] for [`PastLine::Superseded`]. Pure.
pub(crate) fn moved_past_error(
    past: PastLine,
    own_line: ReleaseLine,
    cause: Box<StatementFailure>,
) -> BrokerError {
    match past {
        PastLine::Newer { stored } => BrokerError::ReleaseLineNewer {
            stored,
            own_line,
            cause,
        },
        PastLine::Superseded { to_line } => BrokerError::ReleaseLineSuperseded {
            own_line,
            to_line,
            cause,
        },
    }
}

/// The meaning of a fence refusal `refused` of a write of this build, after
/// one read of the stored stage on `pool` before `deadline`.
async fn classify_fence_refusal(
    pool: &CorePool,
    refused: FenceRefusal,
    failure: StatementFailure,
    deadline: WorkDeadline,
) -> WriteFailure {
    let stage = match read_line_stage(pool, deadline).await {
        Ok(stage) => stage,
        Err(read) => {
            tracing::warn!(
                statement = failure.statement(),
                %read,
                "the write fence refused a producer write, and the release line read failed: \
                 {read}; the refusal stays as the server gave it",
            );
            return WriteFailure::Statement(failure);
        }
    };
    match fence_verdict(refused, stage, RELEASE_LINE) {
        FenceVerdict::LineAdvanced { past } => WriteFailure::LineAdvanced {
            past,
            cause: failure,
        },
        FenceVerdict::LineNotYetAdvanced => {
            with_failure_record(pool, stage, failure, deadline).await
        }
        FenceVerdict::StageDisagrees => {
            tracing::warn!(
                statement = failure.statement(),
                %stage,
                "the write fence refused a producer write of release line {RELEASE_LINE} as \
                 older, and the read after it found {stage}; the refusal stays as the server \
                 gave it",
            );
            WriteFailure::Statement(failure)
        }
    }
}

/// The meaning of a fence refusal as not yet advanced of a write of this
/// build that failed with `failure`, whose read found `stage`, on `pool`
/// before `deadline`:
///
/// - `MIGRATING` from `from` to `to`, with `from` below this build's line:
///   one read of the failure record of the line ([`read_failure_record`]); a
///   recorded failure is
///   [`WriteFailure::LineMigrationFailed`] (logged with the refused
///   statement); no record, or a read that fails (logged), is
///   [`WriteFailure::LineNotYetAdvanced`].
/// - Any other stage, `MIGRATING` from this build's line or above included:
///   [`WriteFailure::LineNotYetAdvanced`], with no read.
async fn with_failure_record(
    pool: &CorePool,
    stage: LineStage,
    failure: StatementFailure,
    deadline: WorkDeadline,
) -> WriteFailure {
    let not_yet = |cause: StatementFailure| WriteFailure::LineNotYetAdvanced {
        stored: StoredLine::Stage(stage),
        cause,
    };
    let (from, to) = match stage {
        LineStage::Migrating { from, to } if from < RELEASE_LINE => (from, to),
        LineStage::Migrating { .. }
        | LineStage::NotSettled
        | LineStage::Settled { .. }
        | LineStage::AdvanceRequested { .. } => {
            return not_yet(failure);
        }
    };
    match read_failure_record(pool, deadline).await {
        Ok(MigrationFailureRecord::NotRecorded) => not_yet(failure),
        Ok(MigrationFailureRecord::Recorded {
            failed_at,
            failure: recorded,
        }) => {
            let failed =
                ReleaseLineMigrationFailed::of_record(from, to, RELEASE_LINE, failed_at, &recorded);
            tracing::warn!(
                statement = failure.statement(),
                from_line = %from,
                target_line = %to,
                "the write fence refused a producer write of release line {RELEASE_LINE}: {failed}",
            );
            WriteFailure::LineMigrationFailed {
                failed: Box::new(failed),
                cause: failure,
            }
        }
        Err(read) => {
            tracing::warn!(
                statement = failure.statement(),
                %read,
                "the write fence refused a producer write while the advance from release line \
                 {from} to {to} migrates, and the read of its failure record failed: {read}; the \
                 refusal stays as not yet advanced",
            );
            not_yet(failure)
        }
    }
}

/// A producer write that the release line refused, as the send and start
/// errors of the clients name it: the stored line that the refusal read and
/// this build's line.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum RefusedWriteLine {
    /// The database moved past `own_line` (`RELEASE_LINE_NEWER` or
    /// `RELEASE_LINE_SUPERSEDED`, by `past`): never retryable for this
    /// build.
    Advanced {
        past: PastLine,
        own_line: ReleaseLine,
    },
    /// The database does not admit `own_line` yet
    /// (`RELEASE_LINE_NOT_YET_ADVANCED`): retryable after the advance
    /// settles.
    NotYetAdvanced {
        stored: StoredLine,
        own_line: ReleaseLine,
    },
    /// The stored line migrates and records a migration of the advance that
    /// failed for good (`RELEASE_LINE_MIGRATION_FAILED`): not retryable
    /// until an operator runs `horsies upgrade` again.
    MigrationFailed(Box<ReleaseLineMigrationFailed>),
}

/// Whether a broker error is a release line refusal of a producer write.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum WriteLineRefusal {
    Refused(RefusedWriteLine),
    /// Another error.
    NotLineRefusal,
}

/// The release line refusal of a producer write that failed with `error`.
/// Pure.
///
/// - The fence and the missing function after the line read:
///   [`BrokerError::ReleaseLineNewer`] and
///   [`BrokerError::ReleaseLineSuperseded`] are advanced,
///   [`BrokerError::ReleaseLineNotYetAdvanced`] is not yet advanced.
/// - The check at the first operation of the handle
///   ([`BrokerError::ReleaseLine`]): a newer database and an advance away
///   from this build's line are advanced; not yet advanced stays so.
/// - A recorded migration failure
///   ([`BrokerError::ReleaseLineMigrationFailed`]): migration failed.
/// - Every other error: not a line refusal.
pub(crate) fn write_line_refusal(error: &BrokerError) -> WriteLineRefusal {
    let refused = match error {
        BrokerError::ReleaseLineNewer {
            stored, own_line, ..
        } => RefusedWriteLine::Advanced {
            past: PastLine::Newer { stored: *stored },
            own_line: *own_line,
        },
        BrokerError::ReleaseLineSuperseded {
            own_line, to_line, ..
        } => RefusedWriteLine::Advanced {
            past: PastLine::Superseded { to_line: *to_line },
            own_line: *own_line,
        },
        BrokerError::ReleaseLineNotYetAdvanced {
            stored, own_line, ..
        } => RefusedWriteLine::NotYetAdvanced {
            stored: *stored,
            own_line: *own_line,
        },
        BrokerError::ReleaseLine(refusal) => refused_write_line(refusal),
        BrokerError::ReleaseLineMigrationFailed(failed) => {
            RefusedWriteLine::MigrationFailed(failed.clone())
        }
        BrokerError::InvalidWorkflowNodeStatus
        | BrokerError::IncompleteTaskHistoryCutover
        | BrokerError::Serialization(_)
        | BrokerError::InvalidStatus(_)
        | BrokerError::InvalidExecutionClass(_)
        | BrokerError::ConnectionFailed(_)
        | BrokerError::InvalidConnectionSettings(_)
        | BrokerError::PayloadMismatch { .. }
        | BrokerError::EnqueueConflictUnverifiable { .. }
        | BrokerError::IdempotencyKeyConflict { .. }
        | BrokerError::EnqueueContract(_)
        | BrokerError::RetentionClassKey(_)
        | BrokerError::ClientFamilyMismatch { .. }
        | BrokerError::UnknownStoredFamily(_)
        | BrokerError::SchemaRefused(_)
        | BrokerError::InstallLock(_)
        | BrokerError::InstallCoverage(_)
        | BrokerError::ListenerClosed
        | BrokerError::TerminalizationContract(_)
        | BrokerError::HistoryReadContract(_)
        | BrokerError::InvalidClaimArgument(_)
        | BrokerError::ClaimContract(_)
        | BrokerError::Statement(_)
        | BrokerError::PoolSettings(_)
        | BrokerError::RowDecode(_)
        | BrokerError::ReleaseLineChanged
        | BrokerError::ProcessRuntime(_) => return WriteLineRefusal::NotLineRefusal,
    };
    WriteLineRefusal::Refused(refused)
}

/// The refusal of the check at the first operation, as a refused write.
/// Pure.
///
/// A producer's check refuses `Superseded` only while the advance from its
/// line migrates (`MIGRATING`): during `ADVANCE_REQUESTED` it admits
/// producers, and a worker whose check refuses ends its start before any
/// write. So the past of that refusal is [`PastLine::Superseded`] with the
/// target of the advance.
pub(crate) fn refused_write_line(refusal: &ReleaseLineRefusal) -> RefusedWriteLine {
    match refusal {
        ReleaseLineRefusal::Newer { stored, own_line } => RefusedWriteLine::Advanced {
            past: PastLine::Newer { stored: *stored },
            own_line: *own_line,
        },
        ReleaseLineRefusal::Superseded { own_line, to } => RefusedWriteLine::Advanced {
            past: PastLine::Superseded { to_line: *to },
            own_line: *own_line,
        },
        ReleaseLineRefusal::NotYetAdvanced { stored, own_line } => {
            RefusedWriteLine::NotYetAdvanced {
                stored: *stored,
                own_line: *own_line,
            }
        }
    }
}

/// A line as a whole number of a generated error class (`Int` slot).
impl From<ReleaseLine> for i128 {
    fn from(line: ReleaseLine) -> Self {
        i128::from(line.get())
    }
}
