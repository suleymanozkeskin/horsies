//! The stop request of begun attempts, with the notice to the worker of each: one
//! statement for every path that stops an attempt. The cancel of a task run, the
//! ending of a workflow run and a `stop_steps` call send it.
//!
//! The worker that runs an attempt learns of the request by the notice on
//! [`CANCEL_CHANNEL`]. Without a notice, it learns of it only by the stop poll
//! after its next beat.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::broker::core_rows::{column, query_in, StatementLog};
use crate::broker::error::BrokerError;
use crate::broker::process_listener::CANCEL_CHANNEL;
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{ParameterType, Row, Transaction, TypedStatement, WorkDeadline};
use perennial_core_model::catalog::AttemptEndedBy;
use perennial_core_model::compiled_once::compiled_once;

/// Moves the begun entries of `$1` to stop requested (state 5) by the path `$2`, at
/// the time `$3`, or at the time of the statement for `NULL`. The time is never
/// before the begin of the attempt: a CHECK of the entry wants it. The payload of a
/// notice is `<task_run_id> <claim_generation> <stop_cause>`: the cancel router of
/// the worker reads it.
static REQUEST_STOPS: TypedStatement = TypedStatement::new(
    "stop_notices_request_stops",
    "WITH stopped AS ( \
         UPDATE perennial.perennial_attempt_queue \
         SET state = 5::smallint, \
             stop_cause = $2, \
             stop_requested_at = greatest( \
                 coalesce($3, perennial.perennial_clock_timestamp()), begun_at) \
         WHERE task_run_id = ANY($1::uuid[]) \
           AND state = 3 \
         RETURNING task_run_id, worker_id, claim_generation, stop_requested_at \
     ) \
     SELECT worker_id, claim_generation, stop_requested_at, \
            perennial.perennial_owe_notice( \
                $4, \
                task_run_id::text || ' ' || claim_generation::text || ' ' || $2::text) \
     FROM stopped",
    &[
        ParameterType::UuidArray,
        ParameterType::Int2,
        ParameterType::Timestamptz,
        ParameterType::Text,
    ],
);

/// The time of a stop request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StopRequestTime {
    /// The time that the caller read under the lock of the workflow run.
    RunLocked(DateTime<Utc>),
    /// The time of the statement. The caller holds the lock of the entry.
    OfTheStatement,
}

/// A begun attempt that a stop request reached.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StoppedAttempt {
    pub worker_id: i32,
    pub claim_generation: i64,
    pub stop_requested_at: DateTime<Utc>,
}

/// Asks the begun attempts of `task_runs` to stop, by the path `stopper` at `time`,
/// and owes one notice for each. It gives the attempts that the request reached: a
/// task run with no begun attempt, or with one that was asked before, has none.
///
/// Effects: updates entries and owes notices in `tx`. It does not commit, and the
/// caller pokes the notice pump after its commit.
///
/// Errors: the statement failed, or its answer does not decode.
#[compiled_once]
pub async fn request_stops_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    task_runs: &[Uuid],
    stopper: AttemptEndedBy,
    time: StopRequestTime,
    deadline: WorkDeadline,
) -> Result<Vec<StoppedAttempt>, BrokerError> {
    if task_runs.is_empty() {
        return Ok(Vec::new());
    }
    let task_run_ids = task_runs.to_vec();
    let stop_cause = stopper.to_db_code();
    let at = match time {
        StopRequestTime::RunLocked(at) => Some(at),
        StopRequestTime::OfTheStatement => None,
    };
    let request = REQUEST_STOPS
        .bind()
        .value(&task_run_ids)
        .value(&stop_cause)
        .value(&at)
        .value(&CANCEL_CHANNEL)
        .finish();
    let rows = query_in(tx, log, &request, deadline).await?;
    let stopped: Result<Vec<StoppedAttempt>, RowDecodeError> =
        rows.iter().map(stopped_attempt_of).collect();
    Ok(stopped?)
}

fn stopped_attempt_of(row: &Row) -> Result<StoppedAttempt, RowDecodeError> {
    Ok(StoppedAttempt {
        worker_id: column(row, &REQUEST_STOPS, "worker_id")?,
        claim_generation: column(row, &REQUEST_STOPS, "claim_generation")?,
        stop_requested_at: column(row, &REQUEST_STOPS, "stop_requested_at")?,
    })
}
