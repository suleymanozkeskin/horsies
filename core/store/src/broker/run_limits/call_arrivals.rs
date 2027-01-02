//! The arrivals that one creating call makes at its run limits: first the due
//! entries of each limit key that the call touches, so its runs never pass a
//! run that was due before them, then its own runs in their order.
//!
//! Each part is one statement, whatever the number of runs and keys. A call is
//! applied in one transaction with one deadline, so a statement for each run
//! would let a large batch pass its deadline at every try.
//!
//! Precondition of both parts: the transaction holds the advisory lock
//! `(LOCK_NS_LIMIT_KEY, perennial_run_limit_lock_key(run_limit_id, key_digest))`
//! of each touched limit key.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::{BTreeSet, HashMap};

use chrono::{DateTime, Utc};
use uuid::Uuid;

use super::ArrivalStatus;
use crate::broker::core_rows::{column, query_in, StatementLog};
use crate::broker::error::BrokerError;
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{ParameterType, Row, Transaction, TypedStatement, WorkDeadline};
use perennial_core_model::compiled_once::compiled_once;

/// Arrives each due entry of the limit keys (`$1[i]`, `$2[i]`) at its limit, in
/// due order over both queues. Every entry is locked before the first arrival.
/// The lateral reads take the entries of each key by the index of its arrivals.
static ARRIVE_DUE_OF_KEYS: TypedStatement = TypedStatement::new(
    "run_limit_arrive_due_of_keys",
    "WITH due_attempts AS MATERIALIZED ( \
         SELECT due.id, due.arrives_at \
         FROM unnest($1::integer[], $2::uuid[]) AS k(run_limit_id, key_digest) \
         CROSS JOIN LATERAL ( \
             SELECT q.task_run_id AS id, q.arrives_at \
             FROM perennial.perennial_attempt_queue q \
             WHERE q.run_limit_id = k.run_limit_id \
               AND q.limit_key_digest = k.key_digest \
               AND q.arrives_at >= '-infinity'::timestamptz \
               AND q.arrives_at <= perennial.perennial_now() \
             ORDER BY q.arrives_at, q.task_run_id \
             FOR UPDATE \
         ) AS due \
     ), \
     due_wake_ups AS MATERIALIZED ( \
         SELECT due.id, due.arrives_at \
         FROM unnest($1::integer[], $2::uuid[]) AS k(run_limit_id, key_digest) \
         CROSS JOIN LATERAL ( \
             SELECT q.workflow_run_id AS id, q.arrives_at \
             FROM perennial.perennial_wake_up_queue q \
             WHERE q.run_limit_id = k.run_limit_id \
               AND q.limit_key_digest = k.key_digest \
               AND q.arrives_at >= '-infinity'::timestamptz \
               AND q.arrives_at <= perennial.perennial_now() \
             ORDER BY q.arrives_at, q.workflow_run_id \
             FOR UPDATE \
         ) AS due \
     ), \
     due AS MATERIALIZED ( \
         SELECT id, arrives_at, 1 AS subject_kind FROM due_attempts \
         UNION ALL \
         SELECT id, arrives_at, 2 AS subject_kind FROM due_wake_ups \
         ORDER BY arrives_at, id \
     ) \
     SELECT CASE due.subject_kind \
                WHEN 1 THEN perennial.perennial_run_limit_arrive_attempt_locked(due.id) \
                ELSE perennial.perennial_run_limit_arrive_wake_up_locked(due.id, false) \
            END AS status \
     FROM due",
    &[ParameterType::Int4Array, ParameterType::UuidArray],
);

/// Arrives the new run `$3[i]` of the class `$4[i]` at the limit key (`$1[i]`,
/// `$2[i]`), for each `i` in this order; `$5` is the kind of the runs. The
/// function runs once for each element, and each call sees the places that the
/// calls before it took.
static ARRIVE_NEW_RUNS: TypedStatement = TypedStatement::new(
    "run_limit_arrive_new_runs",
    "SELECT u.run_id, a.status, a.due_at, a.wait_seq \
     FROM unnest($1::integer[], $2::uuid[], $3::uuid[], $4::smallint[]) \
          WITH ORDINALITY AS u(run_limit_id, key_digest, run_id, retention_class_id, place) \
     CROSS JOIN LATERAL perennial.perennial_run_limit_arrive_locked( \
         u.run_limit_id, u.key_digest, u.run_id, $5, u.retention_class_id) AS a \
     ORDER BY u.place",
    &[
        ParameterType::Int4Array,
        ParameterType::UuidArray,
        ParameterType::UuidArray,
        ParameterType::Int2Array,
        ParameterType::Int2,
    ],
);

/// Arrives every due entry of the limit keys `keys` (run limit id, key digest)
/// at its limit in `tx`, the attempts and the first wake-ups together, in due
/// order. Gives how many arrived. Runs no statement without a key.
///
/// A workflow run that its full REFUSE limit refuses stays in state 7 for
/// [`super::run_workflow_arrival_pass`]: its end needs the locks of the run,
/// which come before the limit key lock.
///
/// Errors: a failed statement, or a status that no arrival function answers.
#[compiled_once]
pub async fn arrive_due_entries_of_keys(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    keys: &BTreeSet<(i32, Uuid)>,
    deadline: WorkDeadline,
) -> Result<usize, BrokerError> {
    if keys.is_empty() {
        return Ok(0);
    }
    let limit_ids: Vec<i32> = keys.iter().map(|(limit_id, _)| *limit_id).collect();
    let digests: Vec<Uuid> = keys.iter().map(|(_, digest)| *digest).collect();
    let bound = ARRIVE_DUE_OF_KEYS
        .bind()
        .value(&limit_ids)
        .value(&digests)
        .finish();
    let rows = query_in(tx, log, &bound, deadline).await?;
    let mut arrived = 0_usize;
    for row in &rows {
        match ArrivalStatus::of_row(row, &ARRIVE_DUE_OF_KEYS)? {
            ArrivalStatus::Held | ArrivalStatus::Waiting | ArrivalStatus::Refused => arrived += 1,
            ArrivalStatus::RefusedLater | ArrivalStatus::NotArriving => {}
        }
    }
    Ok(arrived)
}

/// The kind of the runs of one call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NewRunKind {
    TaskRuns,
    WorkflowRuns,
}

impl NewRunKind {
    /// The `p_kind` of `perennial_run_limit_arrive_locked`.
    const fn code(self) -> i16 {
        match self {
            Self::TaskRuns => 1,
            Self::WorkflowRuns => 2,
        }
    }
}

/// A new run that arrives at its run limit now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NewRun {
    pub run_id: Uuid,
    pub retention_class_id: i16,
    pub run_limit_id: i32,
    pub limit_key_digest: Uuid,
}

/// What a new run got at its run limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NewRunArrival {
    /// It holds a place, and may run from `from`.
    Held { from: DateTime<Utc> },
    /// It waits for a place, behind the waiters of its key with a smaller
    /// `wait_seq`.
    Waiting { wait_seq: i64 },
    /// The limit is full and refuses: the call cannot be applied.
    Refused,
}

impl NewRunArrival {
    /// The arrival in `row`, a row of [`ARRIVE_NEW_RUNS`].
    ///
    /// Errors: a column that does not decode, or a status that the function
    /// does not answer.
    fn of_row(row: &Row) -> Result<Self, RowDecodeError> {
        let statement = &ARRIVE_NEW_RUNS;
        let status: String = column(row, statement, "status")?;
        match status.as_str() {
            "HELD" => Ok(Self::Held {
                from: column(row, statement, "due_at")?,
            }),
            "WAITING" => Ok(Self::Waiting {
                wait_seq: column(row, statement, "wait_seq")?,
            }),
            "REFUSED" => Ok(Self::Refused),
            other => Err(RowDecodeError::Shape {
                statement: statement.name(),
                reason: format!("unexpected run limit arrival status {other:?}"),
            }),
        }
    }
}

/// The arrival of each new run of one call, by its id.
pub struct NewRunArrivals(HashMap<Uuid, NewRunArrival>);

impl NewRunArrivals {
    /// The arrival of the run `run_id` of the call. Pure.
    ///
    /// Errors: the statement answered no row for the run.
    pub fn of(&self, run_id: Uuid) -> Result<NewRunArrival, RowDecodeError> {
        self.0
            .get(&run_id)
            .copied()
            .ok_or_else(|| RowDecodeError::Shape {
                statement: ARRIVE_NEW_RUNS.name(),
                reason: format!("no arrival of the run {run_id}"),
            })
    }
}

/// Arrives `runs`, the limited runs of one call that are due now, at their run
/// limits in this order. A refused run does not end the statement: the caller
/// rolls the arrivals of the whole call back. Runs no statement without a run.
///
/// Errors: a failed statement or a row that does not decode.
#[compiled_once]
pub async fn arrive_new_runs(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    kind: NewRunKind,
    runs: &[NewRun],
    deadline: WorkDeadline,
) -> Result<NewRunArrivals, BrokerError> {
    let mut arrivals = HashMap::with_capacity(runs.len());
    if runs.is_empty() {
        return Ok(NewRunArrivals(arrivals));
    }
    let limit_ids: Vec<i32> = runs.iter().map(|run| run.run_limit_id).collect();
    let digests: Vec<Uuid> = runs.iter().map(|run| run.limit_key_digest).collect();
    let run_ids: Vec<Uuid> = runs.iter().map(|run| run.run_id).collect();
    let classes: Vec<i16> = runs.iter().map(|run| run.retention_class_id).collect();
    let kind_code = kind.code();
    let bound = ARRIVE_NEW_RUNS
        .bind()
        .value(&limit_ids)
        .value(&digests)
        .value(&run_ids)
        .value(&classes)
        .value(&kind_code)
        .finish();
    let rows = query_in(tx, log, &bound, deadline).await?;
    for row in &rows {
        let run_id: Uuid = column(row, &ARRIVE_NEW_RUNS, "run_id")?;
        let _none_before = arrivals.insert(run_id, NewRunArrival::of_row(row)?);
    }
    Ok(NewRunArrivals(arrivals))
}

#[cfg(test)]
mod linear_batch_tests {
    use super::*;
    use crate::test_support::queue_plans::{assert_linear_in_the_batch, BatchStatement};

    #[tokio::test]
    async fn the_arrivals_of_a_batch_are_linear() {
        assert_linear_in_the_batch(
            "",
            &["perennial_attempt_queue", "perennial_wake_up_queue"],
            &[
                BatchStatement {
                    name: ARRIVE_DUE_OF_KEYS.name(),
                    sql: ARRIVE_DUE_OF_KEYS.sql(),
                    members: &["k"],
                },
                BatchStatement {
                    name: ARRIVE_NEW_RUNS.name(),
                    sql: ARRIVE_NEW_RUNS.sql(),
                    members: &["u"],
                },
            ],
        )
        .await;
    }
}
