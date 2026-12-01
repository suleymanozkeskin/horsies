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
//! - An advance can drop a producer function signature. A write that meets
//!   a missing function (SQLSTATE `42883` or `42P01`) reads the stored line
//!   once, before the deadline of the write ([`classify_producer_failure`]):
//!   when the database moved past this build's line, the failure is
//!   [`BrokerError::ReleaseLineAdvanced`] (`RerunError::ReleaseLineAdvanced`
//!   for a rerun); else it stays as it was.
//! - Every handle reads the stored line once, at its first operation and
//!   before any migration, in every schema mode
//!   ([`check_line_at_first_operation`]); a worker that meets an abandoned
//!   advance request of its own line withdraws it.

use std::fmt;
use std::num::NonZeroU16;

use crate::broker::core_rows::{column, RowDecodeError};
use crate::broker::error::BrokerError;
use crate::db::{CheckoutClass, CorePool, Row, StatementFailure, TypedStatement, WorkDeadline};

mod boot;
#[cfg(test)]
mod tests;
pub(crate) mod upgrade;

pub(crate) use boot::{
    check_line_at_first_operation, line_verdict_under_install_lock, read_line_on, LineCheckError,
    LineCheckMode, LineReading, LineRole, LockedLineVerdict,
};
pub use boot::{ReleaseLineRefusal, StoredLine};
pub use upgrade::{
    upgrade_connect_failed_report, upgrade_report, AdvanceRequester, InterruptedAt, LivenessLock,
    UpgradeCancel, UpgradeError, UpgradeOutcome, UpgradeReport, WaitedRecord, WaitedWorker,
    WorkerListReach,
};
pub(crate) use upgrade::{upgrade_settle_under_install_lock, InstallLineVerdict};

/// A release line: 1 to 65535. Frozen.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ReleaseLine(NonZeroU16);

impl ReleaseLine {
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

impl fmt::Display for ReleaseLine {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}", self.0)
    }
}

/// The release line of this build: the committed `core/contract/release_line`.
pub(crate) const RELEASE_LINE: ReleaseLine =
    ReleaseLine::parse_committed(include_str!("../../contract/release_line"));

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

/// What a missing producer function means for this build.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum MissingFunctionVerdict {
    /// The database moved past `own`: `stored` is the line it settled, or
    /// the line it migrates to when it migrates from `own`.
    LineAdvanced { stored: ReleaseLine },
    /// The database did not move past `own`: the missing function has
    /// another cause, and the failure stays as it was.
    NotAdvanced,
}

/// The verdict for a producer write of line `own` that met a missing
/// function, from the stored stage. Pure.
///
/// - A settled line above `own` (in any state): the line advanced past
///   `own`; `stored` is the settled line.
/// - `MIGRATING` from `own`: the advance away from `own` runs; `stored` is
///   its target.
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
            MissingFunctionVerdict::LineAdvanced { stored: settled }
        }
        LineStage::Migrating { from, to } if from == own => {
            MissingFunctionVerdict::LineAdvanced { stored: to }
        }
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
/// advance holder lock (no `pg_locks` scan). The statement of the periodic
/// liveness probe of every worker. No parameter.
pub(crate) static RELEASE_LINE_PROBE: TypedStatement = TypedStatement::new(
    "release_line_probe",
    "SELECT state, settled_line, target_line FROM horsies_release_line_stage()",
    &[],
);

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
/// of the unit that reads it). Reads only.
///
/// Errors: [`StageReadError`].
pub(crate) async fn read_line_stage(
    pool: &CorePool,
    deadline: WorkDeadline,
) -> Result<LineStage, StageReadError> {
    let statement = &RELEASE_LINE_STAGE;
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
    /// past this build's line: `stored` is the line of
    /// [`MissingFunctionVerdict::LineAdvanced`].
    LineAdvanced {
        stored: ReleaseLine,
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
            MissingFunctionVerdict::LineAdvanced { stored } => ProducerFailure::LineAdvanced {
                stored,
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

/// The broker error of a producer write of this build that failed with
/// `failure` ([`classify_missing_function`] on `pool` before `deadline`):
/// [`BrokerError::ReleaseLineAdvanced`] or [`BrokerError::Statement`].
pub(crate) async fn classify_producer_failure(
    pool: &CorePool,
    failure: StatementFailure,
    deadline: WorkDeadline,
) -> BrokerError {
    match classify_missing_function(pool, failure, deadline).await {
        ProducerFailure::Statement(failure) => BrokerError::Statement(failure),
        ProducerFailure::LineAdvanced { stored, cause } => BrokerError::ReleaseLineAdvanced {
            stored,
            own: RELEASE_LINE,
            cause,
        },
    }
}
