//! The end, in the ending of a durable run, of the steps that run inside
//! their wake-up (an inline step, a database step) and wait for their next
//! attempt.
//!
//! Such a step has no queue entry: between two attempts its task run has no
//! attempt in flight, and its step row stays started. An ending starts no
//! attempt, so no other path ends the step: the drain of the ending ends it
//! here, as it ends a queued step whose next attempt did not begin.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::fmt::Display;

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::durable::{lookup_engine_error_code_id_in, ERROR_CODE_CANCELLED_BY_WORKFLOW_ENDING};
use perennial_core_db::db::{ParameterType, Transaction, TypedStatement, WorkDeadline};
use perennial_core_model::catalog::{AttemptEndedBy, RunEndKind};
use perennial_core_model::core::lifecycle::AttemptEndOutcome;
use perennial_core_store::broker::contract_breach::ContractBreach;
use perennial_core_store::broker::core_rows::{
    first_row, query_in, query_unnamed_in, StatementLog,
};
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::workflow_engine::stored_run::DurableStepState;

/// Ends the task run of a step that has no attempt in flight. The end names
/// no attempt; its invocation, its task and its workflow run are those of the
/// task run.
static END_TASK_RUN_BETWEEN_ATTEMPTS: TypedStatement = TypedStatement::new(
    "durable_ending_end_task_run_between_attempts",
    "SELECT e.write_status, e.ended_at, e.next_attempt, e.retry_due_at \
     FROM perennial.perennial_task_runs t \
     CROSS JOIN LATERAL perennial.perennial_end_task_run_batch( \
         p_task_run_ids => ARRAY[t.id], \
         p_retention_class_ids => ARRAY[t.retention_class_id], \
         p_ended_bys => ARRAY[$3::smallint], \
         p_outcomes => ARRAY[$4::smallint], \
         p_error_codes => ARRAY[$5::text], \
         p_direct_invocations => ARRAY[t.invocation], \
         p_direct_task_name_ids => ARRAY[t.task_name_id], \
         p_direct_workflow_run_ids => ARRAY[t.workflow_run_id], \
         p_run_locked_at => $6 \
     ) e \
     WHERE t.id = $1 AND t.retention_class_id = $2",
    &[
        ParameterType::Uuid,
        ParameterType::Int2,
        ParameterType::Int2,
        ParameterType::Int2,
        ParameterType::Text,
        ParameterType::Timestamptz,
    ],
);

/// A started inline step or database step of a run in its ending, and its
/// task run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct StepBetweenAttempts {
    pub(super) step_seq: i32,
    pub(super) task_run_id: Uuid,
}

/// The place of an end that a wake-up writes for a step of its run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct EndByWakeUp {
    /// The time that the wake-up read under the lock of the run.
    pub(super) run_locked_at: DateTime<Utc>,
    /// The place of the step among the ended steps of its run.
    pub(super) ended_rank: i32,
}

/// Ends `step` of the ending run `run`, whose step rows are in `steps_leaf`:
/// its task run ends cancelled by the ending with
/// `CANCELLED_BY_WORKFLOW_ENDING`, and its step row becomes cancelled at the
/// same time with the rank of `end`. Writes in `tx`, under the run row lock
/// and the exclusive lock of the run, which the caller holds. It does not
/// write the counters of the run, starts no hook and does not commit.
///
/// Errors: a failed statement; [`BrokerError::TerminalizationContract`] when
/// the step is not started or has an attempt in flight, or its task run is
/// gone or has another end. Each of these is a defect: the attempt, the task
/// run and the step row of such a step change in one transaction. The caller
/// rolls `tx` back after an error.
pub(super) async fn end_step_between_attempts_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    run: WorkflowRunLocation,
    steps_leaf: &str,
    step: StepBetweenAttempts,
    end: EndByWakeUp,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let ended_at = end_task_run_in(tx, log, run, step, end.run_locked_at, deadline).await?;
    let place = StepEndPlace {
        ended_at,
        ended_rank: end.ended_rank,
    };
    cancel_step_row_in(tx, log, run, steps_leaf, step, place, deadline).await
}

/// Ends the task run of `step` cancelled by the ending at `run_locked_at`, with
/// no attempt, and gives its end time (never before the begin of its last
/// attempt). Writes in `tx`; it does not commit.
///
/// Errors: a failed statement; [`BrokerError::TerminalizationContract`] when
/// the task run is gone or has another end.
async fn end_task_run_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    run: WorkflowRunLocation,
    step: StepBetweenAttempts,
    run_locked_at: DateTime<Utc>,
    deadline: WorkDeadline,
) -> Result<DateTime<Utc>, BrokerError> {
    let code = ERROR_CODE_CANCELLED_BY_WORKFLOW_ENDING;
    let _code_id = lookup_engine_error_code_id_in(tx, log, code, deadline).await?;
    let ended_by = AttemptEndedBy::WorkflowRunEnding.to_db_code();
    let outcome = RunEndKind::Cancelled.to_db_code();
    let end = END_TASK_RUN_BETWEEN_ATTEMPTS
        .bind()
        .value(&step.task_run_id)
        .value(&run.retention_class_id)
        .value(&ended_by)
        .value(&outcome)
        .value(&code)
        .value(&run_locked_at)
        .finish();
    let rows = query_in(tx, log, &end, deadline).await?;
    let Some(row) = first_row(rows) else {
        return Err(defect(run, step, "its task run has no row"));
    };
    let answer = perennial_core_store::broker::terminalization::attempt_end_of_row(&row)
        .map_err(|refused| defect(run, step, refused))?;
    match answer {
        AttemptEndOutcome::Applied { ended_at, .. } => Ok(ended_at),
        other @ (AttemptEndOutcome::AlreadyApplied { .. }
        | AttemptEndOutcome::LostClaim { .. }
        | AttemptEndOutcome::SourceStateConflict { .. }
        | AttemptEndOutcome::TaskAbsent) => Err(defect(
            run,
            step,
            format!("the end of its task run answered {other:?}"),
        )),
    }
}

/// When a step ends, and its place among the ended steps of its run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct StepEndPlace {
    ended_at: DateTime<Utc>,
    ended_rank: i32,
}

/// Moves the step row of `step` from started, with no attempt in flight, to
/// cancelled at `place`. Writes in `tx`; it does not commit.
///
/// Errors: a failed statement; [`BrokerError::TerminalizationContract`] when
/// the row is in another state or has an attempt in flight.
async fn cancel_step_row_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    run: WorkflowRunLocation,
    steps_leaf: &str,
    step: StepBetweenAttempts,
    place: StepEndPlace,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let sql = format!(
        "UPDATE perennial.{steps_leaf} \
         SET state = $4, ended_at = $5, ended_rank = $6 \
         WHERE workflow_run_id = $1 AND step_seq = $2 AND retention_class_id = $3 \
           AND state = $7 AND inline_attempt_claim_generation IS NULL \
         RETURNING step_seq"
    );
    let cancelled = query_unnamed_in(
        tx,
        log,
        "durable_ending_cancel_step_between_attempts",
        &sql,
        &[
            ParameterType::Uuid,
            ParameterType::Int4,
            ParameterType::Int2,
            ParameterType::Int2,
            ParameterType::Timestamptz,
            ParameterType::Int4,
            ParameterType::Int2,
        ],
        &[
            &run.workflow_run_id,
            &step.step_seq,
            &run.retention_class_id,
            &DurableStepState::Cancelled.to_db_code(),
            &place.ended_at,
            &place.ended_rank,
            &DurableStepState::Started.to_db_code(),
        ],
        deadline,
    )
    .await?;
    match first_row(cancelled) {
        Some(_row) => Ok(()),
        None => Err(defect(
            run,
            step,
            "it is not started, or an attempt of it is in flight",
        )),
    }
}

/// The defect `cause` of `step`, which the ending of `run` cannot end. Pure.
fn defect(run: WorkflowRunLocation, step: StepBetweenAttempts, cause: impl Display) -> BrokerError {
    BrokerError::TerminalizationContract(ContractBreach::impossible(
        format!(
            "the end of step {} (task run {}) of durable run {} between two attempts",
            step.step_seq, step.task_run_id, run.workflow_run_id
        ),
        cause,
    ))
}
