//! The timeouts of one maintenance statement that runs in autocommit.
//!
//! A statement that cannot run in a transaction block (`CREATE INDEX
//! CONCURRENTLY`, `VACUUM`, `DETACH PARTITION ... CONCURRENTLY`) takes its
//! `lock_timeout` and its `statement_timeout` from the session. The default of
//! a role or of a database can be far below the time that the statement needs:
//! it would cancel the statement at each pass. So the caller sets both for the
//! statement, and gives the session its own values back after it.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use crate::broker::core_rows::{read_on, StatementLog};
use perennial_core_db::db::{
    ParameterType, PartitionDdlBound, PooledConnection, SessionSetup, SqlScript, StatementFailure,
    TypedStatement, WorkDeadline,
};
use perennial_core_model::core::length::postgres_millis_setting;

static SET_SESSION_TIMEOUTS: TypedStatement = TypedStatement::new(
    "partition_set_session_timeouts",
    "SELECT set_config('lock_timeout', $1::text, false), \
            set_config('statement_timeout', $2::text, false)",
    &[ParameterType::Text, ParameterType::Text],
);

static RESET_SESSION_TIMEOUTS: SqlScript = SqlScript::new(
    "partition_reset_session_timeouts",
    "RESET lock_timeout; RESET statement_timeout",
);

/// The two timeouts of one statement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct StatementTimeouts {
    /// The longest wait for one lock (`lock_timeout`).
    pub(crate) lock_wait: Duration,
    /// The longest run of the statement (`statement_timeout`).
    pub(crate) run: Duration,
}

impl StatementTimeouts {
    /// The deadline of a statement that starts now under these timeouts: the
    /// server ends the statement before it. Reads the clock.
    pub(crate) fn deadline(self) -> WorkDeadline {
        WorkDeadline::partition_ddl(PartitionDdlBound::ServerStatementTimeout(self.run))
    }

    /// The deadline of a statement that sets or resets the timeouts. It waits
    /// for no lock, so the time of one lock wait is enough for it. Reads the
    /// clock.
    fn settings_deadline(self) -> WorkDeadline {
        WorkDeadline::partition_ddl(PartitionDdlBound::ServerStatementTimeout(self.lock_wait))
    }
}

/// Sets both timeouts of the session of `connection`.
///
/// Errors: the statement failed. The session can hold a part of the settings
/// then, so the connection is discarded.
pub(crate) async fn set_session_timeouts_on(
    connection: &mut PooledConnection,
    log: StatementLog,
    timeouts: StatementTimeouts,
) -> Result<(), StatementFailure> {
    let lock_wait = postgres_millis_setting(timeouts.lock_wait);
    let run = postgres_millis_setting(timeouts.run);
    let bound = SET_SESSION_TIMEOUTS
        .bind()
        .value(&lock_wait)
        .value(&run)
        .finish();
    match read_on(connection, log, &bound, timeouts.settings_deadline()).await {
        Ok(_rows) => Ok(()),
        Err(failure) => {
            connection.discard();
            Err(failure)
        }
    }
}

/// Gives the session of `connection` its own timeouts back: the values of the
/// server, and then the limits that the core sets when a connection opens
/// ([`SessionSetup::Ran`]). A step that fails discards the connection, so no later statement runs under
/// the timeouts of another.
pub(crate) async fn reset_session_timeouts_on(
    connection: &mut PooledConnection,
    log: StatementLog,
    timeouts: StatementTimeouts,
) {
    log.log_script(&RESET_SESSION_TIMEOUTS);
    let deadline = timeouts.settings_deadline();
    // One command for both: a boot runs this after each of its partition statements.
    let with_the_session = match connection.session_setup() {
        SessionSetup::Ran(script) => Some(format!("{}; {script}", RESET_SESSION_TIMEOUTS.sql())),
        SessionSetup::SharedSession => None,
    };
    let reset = match with_the_session {
        Some(text) => {
            connection
                .run_script_text(RESET_SESSION_TIMEOUTS.name(), &text, deadline)
                .await
        }
        None => {
            connection
                .run_script(&RESET_SESSION_TIMEOUTS, deadline)
                .await
        }
    };
    if reset.is_err() {
        connection.discard();
    }
}
