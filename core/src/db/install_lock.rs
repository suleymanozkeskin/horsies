//! The session lock of a schema install, and the proof that a session holds it.
//!
//! [`PooledConnection::run_schema_change_in_transaction`] is the only run of the core that has no deadline: a migration
//! text can run for as long as its tables are large. It takes an [`InstallLockHeld`]. Its field is private, and only
//! [`PooledConnection::try_install_lock`] builds one, from the answer of the server. So no code runs a statement without a
//! deadline in a session that does not hold the lock.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use super::row_decode::RowDecodeError;
use super::statement::{ParameterType, TypedStatement};
use super::{PooledConnection, StatementFailure, WorkDeadline};

pub(crate) static TRY_INSTALL_LOCK: TypedStatement = TypedStatement::new(
    "try_install_lock",
    "SELECT pg_try_advisory_lock($1) AS acquired",
    &[ParameterType::Int8],
);

/// Proof that this session holds the schema install lock. The release of the lock consumes it.
///
/// It is also the only source of a deadline after a run with no deadline:
/// a schema change can outlast any deadline built before it, so the step of
/// the install that follows it starts a new unit of caller work
/// ([`InstallLockHeld::step_deadline`]).
#[derive(Debug)]
pub(crate) struct InstallLockHeld {
    caller_work_bound: Duration,
}

impl InstallLockHeld {
    /// The deadline of the next step of the install under the lock, from
    /// now: one unit of caller work. Reads the monotonic clock.
    pub(crate) fn step_deadline(&self) -> WorkDeadline {
        WorkDeadline::caller_work(self.caller_work_bound)
    }

    /// The caller bound of the pool whose connection holds the
    /// lock: the bound of one unit of caller work of the installer.
    pub(crate) fn caller_work_bound(&self) -> Duration {
        self.caller_work_bound
    }

    /// The value of a session that does not hold the lock, for the test of a release that frees none.
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn not_held_for_test(caller_work_bound: Duration) -> InstallLockHeld {
        InstallLockHeld { caller_work_bound }
    }
}

/// What one try of the install lock gave.
#[derive(Debug)]
pub(crate) enum InstallLockTry {
    /// This session holds the lock.
    Held(InstallLockHeld),
    /// Another session holds it. This session holds nothing.
    HeldByAnother,
}

/// Why the answer of a try is not known. The session may hold the lock: the caller closes the connection.
#[derive(Debug)]
pub(crate) enum InstallLockTryFailure {
    Statement(StatementFailure),
    RowDecode(RowDecodeError),
}

impl PooledConnection {
    /// Asks one time for the session lock `key` of a schema install, and does not wait for it. `caller_work_bound` is the
    /// caller bound of the pool of this connection.
    ///
    /// Errors: the statement failed, or its answer does not decode.
    pub(crate) async fn try_install_lock(
        &mut self,
        key: i64,
        caller_work_bound: Duration,
        deadline: WorkDeadline,
    ) -> Result<InstallLockTry, InstallLockTryFailure> {
        let rows = self
            .query(&TRY_INSTALL_LOCK.bind().value(&key).finish(), deadline)
            .await
            .map_err(InstallLockTryFailure::Statement)?;
        let row = rows
            .into_iter()
            .next()
            .ok_or(InstallLockTryFailure::RowDecode(RowDecodeError::NoRow {
                statement: TRY_INSTALL_LOCK.name(),
            }))?;
        let acquired: bool = row.try_get("acquired").map_err(|cause| {
            InstallLockTryFailure::RowDecode(RowDecodeError::Column {
                statement: TRY_INSTALL_LOCK.name(),
                column: "acquired",
                cause,
            })
        })?;
        Ok(match acquired {
            true => InstallLockTry::Held(InstallLockHeld { caller_work_bound }),
            false => InstallLockTry::HeldByAnother,
        })
    }
}
