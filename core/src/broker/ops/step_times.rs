//! The times of the attempts of the steps of a workflow run: when each attempt
//! became due, was claimed, began and ended.
//!
//! The last attempt of each step is on its task run end, or on its live entry
//! while the step is open. The attempts before it are the retried ones. Two
//! statements in one snapshot read both.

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

use crate::broker::core_rows::{
    checkout_batch, query_in, query_unnamed_in, roll_back, StatementLog,
};
use crate::broker::error::BrokerError;
use crate::broker::workflow_reads::{WorkflowReadError, WorkflowRunLocation};
use crate::workflow_engine::signals::{workflow_run_leaves_in, WorkflowRunLeaves};
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{
    CorePool, IsolationLevel, ParameterType, Row, SizedValue, Transaction, TypedStatement,
    WorkDeadline,
};
use perennial_core_model::catalog::RunEndKind;
use perennial_core_model::core::defaults::MAX_STEPS_PER_SEGMENT_MAXIMUM;

/// The class of a run, and the position after which the steps of the current
/// segment of a durable function run come.
static LOCATE_RUN: TypedStatement = TypedStatement::new(
    "step_times_locate_run",
    "SELECT retention_class_id, segment_first_seq FROM perennial.perennial_workflow_runs \
      WHERE id = $1",
    &[ParameterType::Uuid],
);

const LAST_ATTEMPTS: &str = "step_times_last_attempts";
const RETRIED_ATTEMPTS: &str = "step_times_retried_attempts";

/// The most retried attempts of one answer: as many as a segment can have
/// steps. Engine tuning: a higher value makes a larger
/// answer, and the answer says when attempts are left out.
pub(crate) const RETRIED_ATTEMPTS_MAXIMUM: usize = MAX_STEPS_PER_SEGMENT_MAXIMUM as usize;

/// How an attempt of a step stands.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum StepAttemptEnd {
    /// The attempt has not ended.
    Open,
    /// The attempt ended and a later one replaced it.
    Retried {
        ended_at: DateTime<Utc>,
        error_code: String,
    },
    /// The attempt is the last one: its task run ended.
    Final {
        ended_at: DateTime<Utc>,
        outcome: RunEndKind,
        /// The code of a run that did not complete.
        error_code: Option<String>,
    },
}

/// The times of one attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct StepAttemptTimes {
    pub attempt: i16,
    /// When the attempt became claimable: the due time of the task run, or the
    /// end of the backoff after the attempt before it.
    pub due_at: DateTime<Utc>,
    /// `None`: no worker has claimed the attempt.
    pub claimed_at: Option<DateTime<Utc>>,
    /// `None`: the attempt did not begin.
    pub began_at: Option<DateTime<Utc>>,
    pub worker_id: Option<i32>,
    pub end: StepAttemptEnd,
}

/// The attempts of one step, in their order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct StepTimes {
    pub step_seq: i32,
    pub attempts: Vec<StepAttemptTimes>,
}

/// The times of the steps that have a task run, in step order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RunStepTimes {
    pub steps: Vec<StepTimes>,
    /// Whether retried attempts of the first steps are left out.
    pub retried_left_out: bool,
}

/// Reads the times of the steps of the run `workflow_run_id`: all steps of a
/// graph, and the steps of the current segment of a durable function.
///
/// `None`: the database has no such run, or retention dropped it. Errors: a
/// failed checkout or statement, or a stored row that does not decode.
pub(crate) async fn read_step_times(
    pool: &CorePool,
    log: StatementLog,
    workflow_run_id: Uuid,
    retried_maximum: usize,
) -> Result<Option<RunStepTimes>, WorkflowReadError> {
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &LOCATE_RUN, deadline).await?;
    let mut tx = conn
        .begin(IsolationLevel::RepeatableRead, deadline)
        .await
        .map_err(BrokerError::from)?;
    let read = step_times_in(&mut tx, log, workflow_run_id, retried_maximum, deadline).await;
    roll_back(tx, deadline).await?;
    read
}

async fn step_times_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    workflow_run_id: Uuid,
    retried_maximum: usize,
    deadline: WorkDeadline,
) -> Result<Option<RunStepTimes>, WorkflowReadError> {
    let bound = LOCATE_RUN.bind().value(&workflow_run_id).finish();
    let found = query_in(tx, log, &bound, deadline)
        .await
        .map_err(BrokerError::from)?;
    let Some(row) = found.first() else {
        return Ok(None);
    };
    let location = WorkflowRunLocation {
        workflow_run_id,
        retention_class_id: value(row, LOCATE_RUN.name(), "retention_class_id")?,
    };
    let segment_after: Option<i32> = value(row, LOCATE_RUN.name(), "segment_first_seq")?;
    let Some(leaves) = workflow_run_leaves_in(tx, log, location, deadline).await? else {
        return Ok(None);
    };
    let read = TimedRun {
        leaves: &leaves,
        location,
        // A graph has no segments: the answer holds all its steps.
        steps_after: segment_after.unwrap_or(0),
        log,
        deadline,
    };
    let last = read.last_attempts_in(tx).await?;
    let retried = read.retried_attempts_in(tx, retried_maximum).await?;
    Ok(Some(assemble(last, retried, retried_maximum)))
}

/// The run of one read, as both statements name it.
struct TimedRun<'a> {
    leaves: &'a WorkflowRunLeaves,
    location: WorkflowRunLocation,
    /// The steps of the answer come after this position.
    steps_after: i32,
    log: StatementLog,
    deadline: WorkDeadline,
}

/// The last attempt of a step, with the due time of its task run.
struct LastAttempt {
    step_seq: i32,
    run_due_at: DateTime<Utc>,
    times: StepAttemptTimes,
}

/// One retried attempt, with the time from which the next one was due.
struct RetriedAttempt {
    step_seq: i32,
    attempt: i16,
    claimed_at: DateTime<Utc>,
    began_at: DateTime<Utc>,
    ended_at: DateTime<Utc>,
    retry_due_at: DateTime<Utc>,
    worker_id: i32,
    error_code: String,
}

impl TimedRun<'_> {
    async fn rows_in(
        &self,
        tx: &mut Transaction<'_>,
        name: &'static str,
        sql: &str,
        limit: Option<i64>,
    ) -> Result<Vec<Row>, WorkflowReadError> {
        const TYPES_3: [ParameterType; 3] = [
            ParameterType::Uuid,
            ParameterType::Int2,
            ParameterType::Int4,
        ];
        const TYPES_4: [ParameterType; 4] = [
            ParameterType::Uuid,
            ParameterType::Int2,
            ParameterType::Int4,
            ParameterType::Int8,
        ];
        match &limit {
            Some(limit) => {
                let values: [&dyn SizedValue; 4] = [
                    &self.location.workflow_run_id,
                    &self.location.retention_class_id,
                    &self.steps_after,
                    limit,
                ];
                query_unnamed_in(tx, self.log, name, sql, &TYPES_4, &values, self.deadline)
                    .await
                    .map_err(|failure| BrokerError::from(failure).into())
            }
            None => {
                let values: [&dyn SizedValue; 3] = [
                    &self.location.workflow_run_id,
                    &self.location.retention_class_id,
                    &self.steps_after,
                ];
                query_unnamed_in(tx, self.log, name, sql, &TYPES_3, &values, self.deadline)
                    .await
                    .map_err(|failure| BrokerError::from(failure).into())
            }
        }
    }

    /// The last attempt of each step with a task run: one probe of each table
    /// for each step.
    async fn last_attempts_in(
        &self,
        tx: &mut Transaction<'_>,
    ) -> Result<Vec<LastAttempt>, WorkflowReadError> {
        let sql = format!(
            "SELECT s.step_seq, t.due_at AS run_due_at, \
                    coalesce(q.attempt, e.final_attempt, retried.attempt + 1::smallint, 1::smallint)::smallint AS attempt, \
                    coalesce(retried.retry_due_at, t.due_at) AS due_at, \
                    coalesce(q.claimed_at, e.claimed_at, s.inline_attempt_claimed_at) AS claimed_at, \
                    coalesce(q.begun_at, e.began_at, s.inline_attempt_began_at) AS began_at, \
                    coalesce(q.worker_id, e.worker_id) AS worker_id, \
                    e.ended_at, e.outcome, ec.code AS error_code \
             FROM perennial.{steps} s \
             JOIN LATERAL ( \
                 SELECT r.due_at FROM perennial.perennial_task_runs r \
                  WHERE r.id = s.task_run_id LIMIT 1) t ON true \
             LEFT JOIN perennial.perennial_attempt_queue q ON q.task_run_id = s.task_run_id \
             LEFT JOIN LATERAL ( \
                 SELECT x.final_attempt, x.claimed_at, x.began_at, x.ended_at, x.worker_id, \
                        x.outcome, x.error_code_id \
                   FROM perennial.perennial_task_run_ends x \
                  WHERE x.task_run_id = s.task_run_id LIMIT 1) e ON true \
             LEFT JOIN LATERAL ( \
                 SELECT a.attempt, a.retry_due_at \
                   FROM perennial.perennial_task_run_superseded_attempts a \
                  WHERE a.task_run_id = s.task_run_id \
                  ORDER BY a.attempt DESC LIMIT 1) retried ON true \
             LEFT JOIN perennial.perennial_error_codes ec ON ec.error_code_id = e.error_code_id \
             WHERE s.workflow_run_id = $1 AND s.retention_class_id = $2 AND s.step_seq > $3 \
               AND s.kind IN (1, 2, 3) \
             ORDER BY s.step_seq",
            steps = self.leaves.steps,
        );
        let rows = self.rows_in(tx, LAST_ATTEMPTS, &sql, None).await?;
        rows.iter().map(last_attempt_of).collect()
    }

    /// The retried attempts of the newest steps, newest first: one row more
    /// than `maximum`, which says that older ones exist.
    async fn retried_attempts_in(
        &self,
        tx: &mut Transaction<'_>,
        maximum: usize,
    ) -> Result<Vec<RetriedAttempt>, WorkflowReadError> {
        let limit = i64::try_from(maximum.saturating_add(1)).unwrap_or(i64::MAX);
        let sql = format!(
            "SELECT s.step_seq, a.attempt, a.claimed_at, a.began_at, a.ended_at, \
                    a.retry_due_at, a.worker_id, ec.code AS error_code \
             FROM perennial.{steps} s \
             JOIN LATERAL ( \
                 SELECT x.* FROM perennial.perennial_task_run_superseded_attempts x \
                  WHERE x.task_run_id = s.task_run_id \
                  ORDER BY x.attempt DESC LIMIT $4) a ON true \
             JOIN perennial.perennial_error_codes ec ON ec.error_code_id = a.error_code_id \
             WHERE s.workflow_run_id = $1 AND s.retention_class_id = $2 AND s.step_seq > $3 \
               AND s.kind IN (1, 2, 3) \
             ORDER BY s.step_seq DESC, a.attempt DESC LIMIT $4",
            steps = self.leaves.steps,
        );
        let rows = self
            .rows_in(tx, RETRIED_ATTEMPTS, &sql, Some(limit))
            .await?;
        rows.iter().map(retried_attempt_of).collect()
    }
}

/// Puts the retried attempts, newest first, before the last attempt of their
/// step using a two-pointer merge over the already-sorted SQL results
/// (`last` ascending by `step_seq`, `retried` descending by `(step_seq, attempt)`).
/// The row over `maximum` gives only the due time of the attempt after it. Pure.
fn assemble(
    last: Vec<LastAttempt>,
    mut retried: Vec<RetriedAttempt>,
    maximum: usize,
) -> RunStepTimes {
    let retried_left_out = retried.len() > maximum;
    let mut end = retried.len();
    let mut steps = Vec::with_capacity(last.len());
    for last_row in last {
        while end > 0 && retried[end - 1].step_seq < last_row.step_seq {
            end -= 1;
        }
        let mut start = end;
        while start > 0 && retried[start - 1].step_seq == last_row.step_seq {
            start -= 1;
        }
        let kept_end = end.min(maximum);
        let kept_count = kept_end.saturating_sub(start);
        let mut attempts = Vec::with_capacity(kept_count + 1);
        for idx in (start..kept_end).rev() {
            let attempt = retried[idx].attempt;
            let due_at = match idx + 1 < end && retried[idx + 1].attempt + 1 == attempt {
                true => retried[idx + 1].retry_due_at,
                false => last_row.run_due_at,
            };
            let error_code = std::mem::take(&mut retried[idx].error_code);
            attempts.push(StepAttemptTimes {
                attempt,
                due_at,
                claimed_at: Some(retried[idx].claimed_at),
                began_at: Some(retried[idx].began_at),
                worker_id: Some(retried[idx].worker_id),
                end: StepAttemptEnd::Retried {
                    ended_at: retried[idx].ended_at,
                    error_code,
                },
            });
        }
        attempts.push(last_row.times);
        steps.push(StepTimes {
            step_seq: last_row.step_seq,
            attempts,
        });
        end = start;
    }
    RunStepTimes {
        steps,
        retried_left_out,
    }
}

fn last_attempt_of(row: &Row) -> Result<LastAttempt, WorkflowReadError> {
    let ended_at: Option<DateTime<Utc>> = value(row, LAST_ATTEMPTS, "ended_at")?;
    let outcome: Option<i16> = value(row, LAST_ATTEMPTS, "outcome")?;
    let end = match (ended_at, outcome) {
        (None, None) => StepAttemptEnd::Open,
        (Some(ended_at), Some(code)) => StepAttemptEnd::Final {
            ended_at,
            outcome: RunEndKind::from_db_code(code)
                .ok_or_else(|| shape(format!("unknown task run outcome {code}")))?,
            error_code: value(row, LAST_ATTEMPTS, "error_code")?,
        },
        (ended_at, outcome) => {
            return Err(shape(format!(
                "a task run end has the time {ended_at:?} and the outcome {outcome:?}"
            )))
        }
    };
    Ok(LastAttempt {
        step_seq: value(row, LAST_ATTEMPTS, "step_seq")?,
        run_due_at: value(row, LAST_ATTEMPTS, "run_due_at")?,
        times: StepAttemptTimes {
            attempt: value(row, LAST_ATTEMPTS, "attempt")?,
            due_at: value(row, LAST_ATTEMPTS, "due_at")?,
            claimed_at: value(row, LAST_ATTEMPTS, "claimed_at")?,
            began_at: value(row, LAST_ATTEMPTS, "began_at")?,
            worker_id: value(row, LAST_ATTEMPTS, "worker_id")?,
            end,
        },
    })
}

fn retried_attempt_of(row: &Row) -> Result<RetriedAttempt, WorkflowReadError> {
    Ok(RetriedAttempt {
        step_seq: value(row, RETRIED_ATTEMPTS, "step_seq")?,
        attempt: value(row, RETRIED_ATTEMPTS, "attempt")?,
        claimed_at: value(row, RETRIED_ATTEMPTS, "claimed_at")?,
        began_at: value(row, RETRIED_ATTEMPTS, "began_at")?,
        ended_at: value(row, RETRIED_ATTEMPTS, "ended_at")?,
        retry_due_at: value(row, RETRIED_ATTEMPTS, "retry_due_at")?,
        worker_id: value(row, RETRIED_ATTEMPTS, "worker_id")?,
        error_code: value(row, RETRIED_ATTEMPTS, "error_code")?,
    })
}

fn value<'row, T: tokio_postgres::types::FromSql<'row>>(
    row: &'row Row,
    statement: &'static str,
    column: &'static str,
) -> Result<T, WorkflowReadError> {
    row.try_get(column).map_err(|cause| {
        BrokerError::RowDecode(RowDecodeError::Column {
            statement,
            column,
            cause,
        })
        .into()
    })
}

fn shape(reason: String) -> WorkflowReadError {
    BrokerError::RowDecode(RowDecodeError::Shape {
        statement: LAST_ATTEMPTS,
        reason,
    })
    .into()
}

#[cfg(test)]
mod tests {
    use chrono::TimeDelta;

    use super::*;

    fn ts(secs: i64) -> DateTime<Utc> {
        DateTime::<Utc>::UNIX_EPOCH + TimeDelta::seconds(secs)
    }

    fn last_row(step_seq: i32, run_due: i64, attempt: i16, due: i64) -> LastAttempt {
        LastAttempt {
            step_seq,
            run_due_at: ts(run_due),
            times: StepAttemptTimes {
                attempt,
                due_at: ts(due),
                claimed_at: Some(ts(due + 1)),
                began_at: Some(ts(due + 2)),
                worker_id: Some(7),
                end: StepAttemptEnd::Final {
                    ended_at: ts(due + 3),
                    outcome: RunEndKind::Completed,
                    error_code: None,
                },
            },
        }
    }

    fn retried_row(step_seq: i32, attempt: i16, retry_due: i64, code: &str) -> RetriedAttempt {
        RetriedAttempt {
            step_seq,
            attempt,
            claimed_at: ts(retry_due - 3),
            began_at: ts(retry_due - 2),
            ended_at: ts(retry_due - 1),
            retry_due_at: ts(retry_due),
            worker_id: 7,
            error_code: code.to_owned(),
        }
    }

    #[test]
    fn assemble_merges_sorted_attempts_with_exact_capacity_and_overflow_due_time() {
        let last = vec![last_row(1, 10, 1, 10), last_row(2, 20, 4, 50)];
        // Descending by (step_seq, attempt); maximum = 2 keeps attempt 3 and 2,
        // while index 2 (attempt 1) is the overflow row supplying attempt 2's due_at.
        let r3 = retried_row(2, 3, 50, "ERR_THREE");
        let r2 = retried_row(2, 2, 40, "ERR_TWO");
        let r1 = retried_row(2, 1, 30, "ERR_ONE");
        let r2_code_ptr = r2.error_code.as_ptr() as usize;
        let r3_code_ptr = r3.error_code.as_ptr() as usize;

        let assembled = assemble(last, vec![r3, r2, r1], 2);
        assert!(assembled.retried_left_out);
        assert_eq!(assembled.steps.len(), 2);
        assert_eq!(assembled.steps[0].attempts.len(), 1);
        assert_eq!(assembled.steps[0].attempts.capacity(), 1);

        let step2 = &assembled.steps[1];
        assert_eq!(step2.attempts.len(), 3);
        assert_eq!(step2.attempts.capacity(), 3);
        assert_eq!(step2.attempts[0].attempt, 2);
        assert_eq!(step2.attempts[0].due_at, ts(30));
        assert_eq!(step2.attempts[1].attempt, 3);
        assert_eq!(step2.attempts[1].due_at, ts(40));
        assert_eq!(step2.attempts[2].attempt, 4);
        assert_eq!(step2.attempts[2].due_at, ts(50));

        match &step2.attempts[0].end {
            StepAttemptEnd::Retried { error_code, .. } => {
                assert_eq!(error_code.as_ptr() as usize, r2_code_ptr);
            }
            other @ (StepAttemptEnd::Open | StepAttemptEnd::Final { .. }) => {
                panic!("expected retried attempt 2, got {other:?}")
            }
        }
        match &step2.attempts[1].end {
            StepAttemptEnd::Retried { error_code, .. } => {
                assert_eq!(error_code.as_ptr() as usize, r3_code_ptr);
            }
            other @ (StepAttemptEnd::Open | StepAttemptEnd::Final { .. }) => {
                panic!("expected retried attempt 3, got {other:?}")
            }
        }
    }
}
