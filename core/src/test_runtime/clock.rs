//! The database clock of a test runtime.
//!
//! Every statement of the engine reads time through `horsies_now()` and
//! `horsies_clock_timestamp()`. A test database replaces both with the
//! server clock plus a forward offset ([`INSTALL_TEST_CLOCK_SQL`]); the
//! offset moves only through [`TestClock::advance`]. The comment of the
//! schema `horsies` ([`TEST_SCHEMA_MARKER`]) marks a test schema: a `horsies`
//! schema with relations and without that comment is a production schema.
//! The runtime sets the comment in one statement batch with the creation of
//! the schema, before the install, so no crash leaves an installed schema
//! without its marker.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};

use crate::broker::core_rows::{column, one_row, StatementLog};
use crate::broker::partition_maintenance::ensure_partition_coverage;
use crate::core::history::commands::CoverageOptions;
use crate::db::{CheckoutClass, CorePool, ParameterType, StatementFailure, TypedStatement};
use crate::HistoryError;

/// The comment that marks the schema `horsies` as the schema of a test
/// runtime.
pub(crate) const TEST_SCHEMA_MARKER: &str = "horsies test runtime schema";

/// Replaces `horsies_now()` and `horsies_clock_timestamp()` with the server
/// clock plus a forward offset, which `horsies_test_clock_advance(interval)`
/// moves. Install it before the first statement that reads the clock.
pub(crate) const INSTALL_TEST_CLOCK_SQL: &str = "\
CREATE TABLE horsies.horsies_test_clock ( \
    only_row boolean NOT NULL, \
    offset_by interval NOT NULL, \
    CONSTRAINT horsies_test_clock_pkey PRIMARY KEY (only_row), \
    CONSTRAINT horsies_test_clock_one_row CHECK (only_row), \
    CONSTRAINT horsies_test_clock_forward CHECK (offset_by >= interval '0') \
); \
INSERT INTO horsies.horsies_test_clock (only_row, offset_by) VALUES (true, interval '0'); \
CREATE OR REPLACE FUNCTION horsies.horsies_now() RETURNS timestamptz LANGUAGE sql STABLE PARALLEL SAFE \
    AS 'SELECT now() + (SELECT offset_by FROM horsies.horsies_test_clock)'; \
CREATE OR REPLACE FUNCTION horsies.horsies_clock_timestamp() RETURNS timestamptz LANGUAGE sql VOLATILE PARALLEL SAFE \
    AS 'SELECT clock_timestamp() + (SELECT offset_by FROM horsies.horsies_test_clock)'; \
CREATE FUNCTION horsies.horsies_test_clock_advance(p_by interval) RETURNS timestamptz LANGUAGE sql AS $$ \
    UPDATE horsies.horsies_test_clock SET offset_by = offset_by + p_by WHERE only_row RETURNING now() + offset_by \
$$;";

/// The longest advance of one call: the largest whole number of
/// microseconds that the `interval` of the statement takes from a `bigint`.
const ADVANCE_MAXIMUM_MICROS: u128 = i64::MAX as u128;

static ADVANCE_CLOCK: TypedStatement = TypedStatement::new(
    "test_clock_advance",
    "SELECT horsies.horsies_test_clock_advance($1::bigint * interval '1 microsecond') AS now",
    &[ParameterType::Int8],
);

static READ_CLOCK: TypedStatement =
    TypedStatement::new("test_clock_now", "SELECT horsies.horsies_now() AS now", &[]);

/// Why a clock call gave no time. The clock did not move.
#[derive(Debug, thiserror::Error)]
pub enum ClockError {
    /// `advance` takes a duration above zero.
    #[error("the clock advances by a duration above zero, not by zero")]
    NoAdvance,
    /// The duration has a part below one microsecond, which the clock cannot
    /// keep.
    #[error("the advance of {requested:?} has a part below one microsecond")]
    AdvanceHasPartBelowMicrosecond { requested: Duration },
    /// The duration does not fit the statement's microsecond count.
    #[error(
        "the advance of {requested:?} is over the maximum of {ADVANCE_MAXIMUM_MICROS} microseconds"
    )]
    AdvanceOverMaximum { requested: Duration },
    /// The statement failed; the clock may or may not have moved when the
    /// failure is a lost reply.
    #[error("the clock statement `{statement}` failed: {cause}")]
    Statement {
        statement: &'static str,
        cause: StatementFailure,
    },
    /// The clock moved, and the partition coverage pass for the new time
    /// failed: a send at the new time may find its id range not open.
    #[error("the clock moved to {moved_to}, and the partition coverage pass failed: {cause}")]
    Coverage {
        moved_to: DateTime<Utc>,
        cause: HistoryError,
    },
    /// The row of the answer did not read.
    #[error("the answer of the clock statement did not read: {0}")]
    Answer(crate::broker::core_rows::RowDecodeError),
}

/// The database clock of a test runtime.
#[derive(Clone)]
pub struct TestClock {
    pool: Arc<CorePool>,
}

impl TestClock {
    pub(crate) fn on(pool: Arc<CorePool>) -> Self {
        Self { pool }
    }

    /// Moves the clock forward by `by` (above zero), opens the partitions
    /// that the new time needs, and answers the new time. Timers that are
    /// now due fire at the next step.
    ///
    /// Errors: [`ClockError::NoAdvance`],
    /// [`ClockError::AdvanceHasPartBelowMicrosecond`] and
    /// [`ClockError::AdvanceOverMaximum`] (nothing was sent),
    /// [`ClockError::Statement`], and [`ClockError::Coverage`] (the clock
    /// did move).
    pub async fn advance(&self, by: Duration) -> Result<DateTime<Utc>, ClockError> {
        if by.is_zero() {
            return Err(ClockError::NoAdvance);
        }
        if !by.subsec_nanos().is_multiple_of(1_000) {
            return Err(ClockError::AdvanceHasPartBelowMicrosecond { requested: by });
        }
        let micros = by.as_micros();
        if micros > ADVANCE_MAXIMUM_MICROS {
            return Err(ClockError::AdvanceOverMaximum { requested: by });
        }
        let micros =
            i64::try_from(micros).map_err(|_| ClockError::AdvanceOverMaximum { requested: by })?;
        let moved_to = self
            .read(&ADVANCE_CLOCK, ADVANCE_CLOCK.bind().value(&micros).finish())
            .await?;
        ensure_partition_coverage(&self.pool, StatementLog::Off, &CoverageOptions::default())
            .await
            .map_err(|cause| ClockError::Coverage { moved_to, cause })?;
        Ok(moved_to)
    }

    /// The database time now: the server clock plus the offset.
    pub async fn now(&self) -> Result<DateTime<Utc>, ClockError> {
        self.read(&READ_CLOCK, READ_CLOCK.bind().finish()).await
    }

    async fn read(
        &self,
        statement: &'static TypedStatement,
        bound: crate::db::BoundStatement<'_>,
    ) -> Result<DateTime<Utc>, ClockError> {
        let rows = self
            .pool
            .query(
                CheckoutClass::Reserved,
                &bound,
                self.pool.worker_parent_work_deadline(),
            )
            .await
            .map_err(|cause| ClockError::Statement {
                statement: statement.name(),
                cause,
            })?;
        let row = one_row(rows, statement).map_err(ClockError::Answer)?;
        column(&row, statement, "now").map_err(ClockError::Answer)
    }
}
