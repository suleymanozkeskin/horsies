//! The installation id: the id of one horsies database
//! (`horsies_installation`, migration 1013).
//!
//! - The migration writes the one row with an id from `gen_random_uuid()`.
//!   No later migration changes it; only the reset does
//!   (`horsies_reset_installation`).
//! - A handle reads the id once and keeps it
//!   ([`PostgresBroker::installation`](crate::broker::PostgresBroker::installation)).
//!   A statement in a caller's transaction compares it with the stored id,
//!   so the statement proves that it runs on the database of the handle.
//! - Two databases restored from one dump share the id. The operator resets
//!   the id of the copy. A process keeps the id it read until a statement in
//!   a caller's transaction finds another id: the handle then reads the id
//!   again
//!   ([`PostgresBroker::recheck_installation`](crate::broker::PostgresBroker::recheck_installation)),
//!   and keeps the new id when its own database holds the id that the
//!   statement found.

use std::fmt;

use uuid::Uuid;

use crate::broker::core_rows::{column, RowDecodeError};
use crate::broker::pools::PoolSettingsError;
use crate::broker::release_line::names_a_missing_object;
use crate::db::{CorePool, ParameterType, StatementFailure, Transience, TypedStatement};

// Deferred to schema-install phase
// #[cfg(test)]
// mod tests;

/// The id of one horsies database (`horsies_installation.installation_id`).
/// Frozen.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct InstallationId(Uuid);

impl InstallationId {
    /// The stored id.
    pub const fn as_uuid(self) -> Uuid {
        self.0
    }

    /// The id of a value that names it: the stored column, or the id that an
    /// operator gives to the reset. Every UUID is an id.
    pub const fn from_uuid(id: Uuid) -> Self {
        Self(id)
    }
}

impl fmt::Display for InstallationId {
    /// The canonical UUID text (lower case, hyphenated).
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}", self.0.hyphenated())
    }
}

/// What a database records about its installation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecordedInstallation {
    /// The row exists and holds this id.
    Recorded(InstallationId),
    /// The table holds no row: the row was deleted outside horsies.
    NotRecorded,
    /// The database has no `horsies_installation`: the schema is not
    /// installed, or it is older than migration 1013.
    NoInstallationTable,
}

impl fmt::Display for RecordedInstallation {
    /// The value of the `installation id:` line of `check --live`.
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Recorded(id) => write!(formatter, "{id}"),
            Self::NotRecorded => write!(
                formatter,
                "not recorded (horsies_installation holds no row)"
            ),
            Self::NoInstallationTable => write!(
                formatter,
                "none (no horsies_installation table: the schema is not installed, or it is older \
                 than this build)"
            ),
        }
    }
}

/// The answer of a reset (`horsies_reset_installation`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InstallationReset {
    /// The stored id was the operator's id; the database now holds `current`.
    Reset {
        previous: InstallationId,
        current: InstallationId,
    },
    /// The stored id is not the operator's id. Nothing was written.
    CurrentDiffers { stored: InstallationId },
    /// The table holds no row. Nothing was written.
    NotRecorded,
    /// The database has no reset function: the schema is not installed, or
    /// it is older than migration 1013. Nothing was written.
    NoInstallationTable,
}

/// Why a read or a reset of the installation had no answer.
#[derive(Debug, thiserror::Error)]
pub enum InstallationQueryFailure {
    /// The statement failed on the main core pool. For a reset,
    /// [`StatementFailure::OutcomeUnknown`] means the new id may have been
    /// committed: read the id again. Retryable when its cause may clear
    /// ([`StatementFailure::transience`]).
    #[error("the installation statement failed: {0}")]
    Statement(StatementFailure),
    /// The handle was closed, and its core pools could not be built again:
    /// the connection settings were refused. Not retryable.
    #[error("the core pools could not be opened again: {0}")]
    PoolsNotReopened(PoolSettingsError),
    /// The row does not decode, or the reset answered a text outside its
    /// contract. Not retryable: the same row meets the same refusal.
    #[error("the installation row does not decode: {0}")]
    RowUndecodable(RowDecodeError),
}

/// The answer of a second read of the stored id, after a statement in a
/// caller's transaction found another id than the one that the handle keeps
/// ([`PostgresBroker::recheck_installation`](crate::broker::PostgresBroker::recheck_installation)).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InstallationRecheck {
    /// The handle's own database holds the id that the statement found: the
    /// id was reset after the handle read it. The handle keeps `current`
    /// from now on. The same command can run once more, on `current`, in
    /// the same caller's transaction.
    Reset { current: InstallationId },
    /// The handle's own database does not hold the id that the statement
    /// found (it holds another id, no row, or no table), or the statement
    /// found no row: the caller's transaction runs on another database. The
    /// refusal of the statement stands, and the handle keeps its id.
    Differs,
}

/// The recheck answer of `stored`, the state of the handle's own database,
/// for the id `found` that a statement in a caller's transaction found.
/// Pure.
pub(crate) fn recheck_answer(
    found: InstallationId,
    stored: RecordedInstallation,
) -> InstallationRecheck {
    match stored {
        RecordedInstallation::Recorded(current) if current == found => {
            InstallationRecheck::Reset { current }
        }
        RecordedInstallation::Recorded(_)
        | RecordedInstallation::NotRecorded
        | RecordedInstallation::NoInstallationTable => InstallationRecheck::Differs,
    }
}

/// What a failed reset leaves in the database.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResetAfterFailure {
    /// The reset did not run or the server refused it. Nothing was written.
    NothingChanged,
    /// The statement was sent and its answer is lost or unreadable. The new
    /// id may have been committed: read the id again. A repeat of the same
    /// reset can answer `CurrentDiffers` although the first reset wrote.
    MayHaveCommitted,
}

impl InstallationQueryFailure {
    /// What the failure of a reset leaves in the database. The failure of a
    /// read leaves nothing, whatever this says.
    pub fn reset_state(&self) -> ResetAfterFailure {
        match self {
            Self::Statement(StatementFailure::NotSent { .. })
            | Self::Statement(StatementFailure::StatementRefused { .. })
            | Self::PoolsNotReopened(_) => ResetAfterFailure::NothingChanged,
            Self::Statement(StatementFailure::OutcomeUnknown { .. }) | Self::RowUndecodable(_) => {
                ResetAfterFailure::MayHaveCommitted
            }
        }
    }

    /// Whether the cause may clear, so a repeat can have an answer.
    pub fn transience(&self) -> Transience {
        match self {
            Self::Statement(failure) => failure.transience(),
            Self::PoolsNotReopened(_) | Self::RowUndecodable(_) => Transience::Permanent,
        }
    }
}

/// The stored id. No parameter; zero or one row.
pub(crate) static READ_INSTALLATION: TypedStatement = TypedStatement::new(
    "read_installation",
    "SELECT installation_id FROM horsies_installation",
    &[],
);

/// `horsies_reset_installation($1)`: `$1` the id that the operator names as
/// the stored one. One row: the outcome and an id.
pub(crate) static RESET_INSTALLATION: TypedStatement = TypedStatement::new(
    "reset_installation",
    "SELECT outcome, installation_id FROM horsies_reset_installation($1)",
    &[ParameterType::Uuid],
);

/// Reads the installation once on `pool`, as caller work with the pool's
/// caller deadline. Reads only. A missing table (`42P01`) is
/// [`RecordedInstallation::NoInstallationTable`], not a failure.
///
/// Errors: [`InstallationQueryFailure::Statement`] for every other failed
/// statement, [`InstallationQueryFailure::RowUndecodable`] for a column that
/// does not decode.
pub(crate) async fn read_installation_on(
    pool: &CorePool,
) -> Result<RecordedInstallation, InstallationQueryFailure> {
    let statement = &READ_INSTALLATION;
    let bound = statement.bind().finish();
    let rows = match pool
        .query(
            crate::db::CheckoutClass::Batch,
            &bound,
            pool.caller_work_deadline(),
        )
        .await
    {
        Ok(rows) => rows,
        Err(failure) if names_a_missing_object(&failure) => {
            return Ok(RecordedInstallation::NoInstallationTable)
        }
        Err(failure) => return Err(InstallationQueryFailure::Statement(failure)),
    };
    match rows.first() {
        None => Ok(RecordedInstallation::NotRecorded),
        Some(row) => column::<Uuid>(row, statement, "installation_id")
            .map(|id| RecordedInstallation::Recorded(InstallationId(id)))
            .map_err(InstallationQueryFailure::RowUndecodable),
    }
}

/// Runs the reset of the id `current` once on `pool`, as caller work with
/// the pool's caller deadline. Writes at most the one row. A missing
/// function (`42883`) is [`InstallationReset::NoInstallationTable`], not a
/// failure.
///
/// Errors: [`InstallationQueryFailure::Statement`] for every other failed
/// statement, [`InstallationQueryFailure::RowUndecodable`] for a row outside
/// the function's contract.
pub(crate) async fn reset_installation_on(
    pool: &CorePool,
    current: InstallationId,
) -> Result<InstallationReset, InstallationQueryFailure> {
    let statement = &RESET_INSTALLATION;
    let stored_id = current.as_uuid();
    let bound = statement.bind().value(&stored_id).finish();
    let rows = match pool
        .query(
            crate::db::CheckoutClass::Batch,
            &bound,
            pool.caller_work_deadline(),
        )
        .await
    {
        Ok(rows) => rows,
        Err(failure) if names_a_missing_object(&failure) => {
            return Ok(InstallationReset::NoInstallationTable)
        }
        Err(failure) => return Err(InstallationQueryFailure::Statement(failure)),
    };
    let [row] = rows.as_slice() else {
        return Err(InstallationQueryFailure::RowUndecodable(
            RowDecodeError::Shape {
                statement: statement.name(),
                reason: format!("{} rows; the function returns one", rows.len()),
            },
        ));
    };
    let outcome: String =
        column(row, statement, "outcome").map_err(InstallationQueryFailure::RowUndecodable)?;
    let id: Option<Uuid> = column(row, statement, "installation_id")
        .map_err(InstallationQueryFailure::RowUndecodable)?;
    reset_answer(&outcome, id, current).map_err(|reason| {
        InstallationQueryFailure::RowUndecodable(RowDecodeError::Shape {
            statement: statement.name(),
            reason,
        })
    })
}

/// The answer of a reset row: the outcome text and the id column, for a
/// reset of `current`. Pure.
///
/// Errors: an unknown outcome, or an id that is absent where the outcome
/// names one or present where it names none (the function never returns
/// either, so each is a defect).
fn reset_answer(
    outcome: &str,
    id: Option<Uuid>,
    current: InstallationId,
) -> Result<InstallationReset, String> {
    match (outcome, id) {
        ("RESET", Some(new)) => Ok(InstallationReset::Reset {
            previous: current,
            current: InstallationId(new),
        }),
        ("CURRENT_DIFFERS", Some(stored)) => Ok(InstallationReset::CurrentDiffers {
            stored: InstallationId(stored),
        }),
        ("NOT_RECORDED", None) => Ok(InstallationReset::NotRecorded),
        (known @ ("RESET" | "CURRENT_DIFFERS"), None) => {
            Err(format!("outcome {known} with no installation id"))
        }
        ("NOT_RECORDED", Some(id)) => Err(format!("outcome NOT_RECORDED with the id {id}")),
        (other, _) => Err(format!("unknown reset outcome {other:?}")),
    }
}
