//! The release line: the number of the cluster contract
//! (`core/contract/release_line`), and the line that a database admits
//! (`horsies_release_line`).
//!
//! - [`RELEASE_LINE`] is the line of this build. It is read from the
//!   committed file at compile time; a missing file or a value outside
//!   1..=65535 fails the build. The clients use the core, so they share it.
//! - Every process reads the stored line at its first operation and before
//!   any install, in every schema mode ([`check_line_at_first_operation`]);
//!   a reading with no settled line that refuses the process is read again
//!   under the install lock in share mode, in one transaction, after any
//!   install that holds the lock. A line that does not admit this build
//!   refuses the process before it writes ([`ReleaseLineRefusal`]).
//! - The writes of this build do not pass the line to their SQL functions:
//!   no write is fenced by the line. A running worker reads the stored line
//!   with each probe of its liveness lock (`crate::worker::liveness`).

use std::fmt;
use std::num::NonZeroU16;

use crate::broker::error::BrokerError;
use crate::db::StatementFailure;
use crate::fault_harness_build::{LineStep, FAULT_HARNESS_BUILD};

mod boot;
pub(crate) mod failure_record;
#[cfg(test)]
mod tests;

pub(crate) use failure_record::MigrationFailure;

#[cfg(feature = "web")]
pub(crate) use boot::read_line_reading;
pub(crate) use boot::{
    check_line_at_first_operation, line_verdict_under_install_lock, read_line_in, read_line_on,
    LineCheckError, LineCheckMode, LineReadError, LineReading, LineRole, LineVerdict,
    LockedLineReadError,
};
pub use boot::{ReleaseLineMigrationFailed, ReleaseLineRefusal, StoredLine};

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

/// How the stored line moved past this build's line, each cause with the
/// facts of its refusal.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PastLine {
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
/// - A refusal of a write by the stored line:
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
