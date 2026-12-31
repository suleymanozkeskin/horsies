//! The end of an inline attempt that its workflow run stopped.
//!
//! The record is the one of a queued attempt that the ending of its run stopped:
//! the attempt ends cancelled by the ending with `CANCELLED_BY_WORKFLOW_ENDING`
//! and the seat end `StoppedAtStopRequest`, and its step ends cancelled. The
//! next wake-up writes the ending of the run itself.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};

use super::{
    claimed_run_lock_of, fence_of, lock_claimed_run_rows_in, lock_inline_step_hooks_in,
    recorded_rank_in, run_of, start_inline_step_hooks_in, step_attempt_claimed_at,
    BegunInlineAttempt, ClaimedRunLock, InlineStepOutcome, LOCK_RUN_CHECKOUT,
};
use crate::durable::{
    lookup_engine_error_code_id_in, DeferredCallCause, DurableBodyError,
    ERROR_CODE_CANCELLED_BY_WORKFLOW_ENDING,
};
use perennial_core_db::db::{CorePool, IsolationLevel, ParameterType, Transaction, WorkDeadline};
use perennial_core_model::catalog::{AttemptEndedBy, RunEndKind, SeatEndCode};
use perennial_core_store::broker::core_rows::{
    checkout_batch, execute_unnamed_in, roll_back, StatementLog,
};
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::terminalization::{
    end_direct_step_task_in_tx, DirectStepTaskEnd, EndBatchTime, EndTaskRunItemOutcome,
};
use perennial_core_store::workflow_engine::stored_run::DurableStepState;

/// Writes the end of the attempt `begun`, which the stop of its run ended, in
/// one transaction: the end of the task run, the cancelled step, the counters
/// of the run and the step's hook runs. An end that an earlier write committed
/// is answered, and nothing more is written.
///
/// Errors: a failed statement; the transaction is rolled back then.
pub(super) async fn end_attempt_stopped_by_its_run_tx(
    pool: &CorePool,
    log: StatementLog,
    begun: &BegunInlineAttempt<'_>,
    deadline: WorkDeadline,
) -> Result<InlineStepOutcome, DurableBodyError> {
    let mut conn = checkout_batch(pool, &LOCK_RUN_CHECKOUT, deadline).await?;
    let mut tx = conn
        .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
        .await
        .map_err(BrokerError::from)?;
    match end_attempt_in(&mut tx, log, begun, deadline).await {
        Ok(InlineStepOutcome::RunAbsent) => {
            let _ = roll_back(tx, deadline).await;
            Ok(InlineStepOutcome::RunAbsent)
        }
        Ok(ended) => {
            tx.commit(deadline).await.map_err(BrokerError::from)?;
            Ok(ended)
        }
        Err(error) => {
            let _ = roll_back(tx, deadline).await;
            Err(error)
        }
    }
}

/// The writes of [`end_attempt_stopped_by_its_run_tx`], under the row lock and
/// the exclusive lock of the run. A wake-up that lost its claim writes nothing.
async fn end_attempt_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    begun: &BegunInlineAttempt<'_>,
    deadline: WorkDeadline,
) -> Result<InlineStepOutcome, DurableBodyError> {
    let req = begun.req;
    let Some(next_rank) = lock_claimed_run_in(tx, log, begun, deadline).await? else {
        return Ok(InlineStepOutcome::LostClaim);
    };
    let hooks = lock_inline_step_hooks_in(tx, log, begun, deadline).await?;
    let code = ERROR_CODE_CANCELLED_BY_WORKFLOW_ENDING;
    let _code_id = lookup_engine_error_code_id_in(tx, log, code, deadline).await?;
    let end = end_direct_step_task_in_tx(tx, log, &end_of(begun, code), deadline)
        .await
        .map_err(BrokerError::from)?;
    let ended_at = match end {
        EndTaskRunItemOutcome::Applied { ended_at, .. } => ended_at,
        // An earlier write of this end committed, and its reply was lost.
        EndTaskRunItemOutcome::AlreadyApplied { .. } => {
            let ended_rank = recorded_rank_in(tx, log, begun, deadline).await?;
            return Ok(begun.stopped_by_its_run(ended_rank));
        }
        // The wake-up no longer holds this step's attempt (the same rule as a task end).
        EndTaskRunItemOutcome::LostClaim { .. }
        | EndTaskRunItemOutcome::SourceStateConflict { .. }
        | EndTaskRunItemOutcome::TaskAbsent => return Ok(InlineStepOutcome::LostClaim),
        EndTaskRunItemOutcome::LeafGone { .. } => return Ok(InlineStepOutcome::RunAbsent),
        EndTaskRunItemOutcome::LeafNotMade { .. } => {
            return Err(DurableBodyError::CallDeferred {
                step_seq: req.step_seq,
                cause: DeferredCallCause::TaskRunEndLeafMissing {
                    task_run_id: begun.task_run_id,
                },
            });
        }
    };
    tx.watch_spans(req.workflow_run_id, req.retention_class_id);
    cancel_step_in(tx, log, begun, (ended_at, next_rank), deadline).await?;
    store_rank_after_in(tx, log, begun, next_rank, deadline).await?;
    let ended = (req.step_seq, ended_at);
    start_inline_step_hooks_in(tx, log, hooks.as_ref(), ended, deadline).await?;
    Ok(begun.stopped_by_its_run(next_rank))
}

impl BegunInlineAttempt<'_> {
    /// The step that the stop of its run ended. Pure.
    const fn stopped_by_its_run(&self, ended_rank: i32) -> InlineStepOutcome {
        InlineStepOutcome::CancelledByRunStop {
            step_seq: self.req.step_seq,
            ended_rank,
        }
    }
}

/// The end of the attempt `begun` with `code`. Pure.
fn end_of(begun: &BegunInlineAttempt<'_>, code: &str) -> DirectStepTaskEnd<'static> {
    let req = begun.req;
    DirectStepTaskEnd {
        task_run_id: begun.task_run_id,
        workflow_run_id: req.workflow_run_id,
        retention_class_id: req.retention_class_id,
        invocation: 2,
        task_name_id: begun.task_name_id,
        worker_id: req.worker_id,
        claim_generation: req.claim_generation,
        claimed_at: step_attempt_claimed_at(begun.attempt, req.wake_up_claimed_at, begun.began_at),
        began_at: begun.began_at,
        attempt: begun.attempt,
        ended_by: AttemptEndedBy::WorkflowRunEnding,
        outcome: RunEndKind::Cancelled,
        ended_how: SeatEndCode::StoppedAtStopRequest,
        exit_facts: None,
        result: None,
        error_code: Some(code.to_owned()),
        error_message: None,
        error_data: None,
        retry: None,
        time: EndBatchTime::ReadByTheEnd,
    }
}

/// Locks the row and the exclusive lock of the run, and gives the next rank of
/// an ended step. `None`: the wake-up does not hold the run any more; it took
/// no lock and waited for none.
async fn lock_claimed_run_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    begun: &BegunInlineAttempt<'_>,
    deadline: WorkDeadline,
) -> Result<Option<i32>, BrokerError> {
    let req = begun.req;
    let run = (run_of(req), begun.run_leaf);
    let lock_rows = lock_claimed_run_rows_in(tx, log, run, fence_of(req), deadline).await?;
    match claimed_run_lock_of(&lock_rows)? {
        ClaimedRunLock::Held(run) => Ok(Some(run.next_ended_rank.max(req.next_ended_rank))),
        ClaimedRunLock::ClaimNotHeld => Ok(None),
    }
}

/// Moves the step from started to cancelled at `ended_at` with `ended_rank`; it
/// has no attempt in flight then.
async fn cancel_step_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    begun: &BegunInlineAttempt<'_>,
    (ended_at, ended_rank): (DateTime<Utc>, i32),
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let req = begun.req;
    let sql = format!(
        "UPDATE perennial.{steps_leaf} \
         SET state = $4, ended_at = $5, ended_rank = $6, \
             inline_attempt_claimed_at = NULL, \
             inline_attempt_began_at = NULL, \
             inline_attempt_claim_generation = NULL \
         WHERE workflow_run_id = $1 AND step_seq = $2 AND retention_class_id = $3 \
           AND state = $7",
        steps_leaf = begun.steps_leaf,
    );
    execute_unnamed_in(
        tx,
        log,
        "durable_inline_run_stop_cancel_step",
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
            &req.workflow_run_id,
            &req.step_seq,
            &req.retention_class_id,
            &DurableStepState::Cancelled.to_db_code(),
            &ended_at,
            &ended_rank,
            &DurableStepState::Started.to_db_code(),
        ],
        deadline,
    )
    .await?;
    Ok(())
}

/// Stores the rank after `ended_rank` on the row of the run. The stored count of
/// open steps does not change: the live attempt of the step kept it out of the
/// count. A cancelled step is no failed step.
async fn store_rank_after_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    begun: &BegunInlineAttempt<'_>,
    ended_rank: i32,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let req = begun.req;
    let sql = format!(
        "UPDATE perennial.{run_leaf} \
         SET next_ended_rank = $3 \
         WHERE id = $1 AND retention_class_id = $2",
        run_leaf = begun.run_leaf,
    );
    execute_unnamed_in(
        tx,
        log,
        "durable_inline_run_stop_close_step",
        &sql,
        &[
            ParameterType::Uuid,
            ParameterType::Int2,
            ParameterType::Int4,
        ],
        &[
            &req.workflow_run_id,
            &req.retention_class_id,
            &(ended_rank + 1),
        ],
        deadline,
    )
    .await?;
    Ok(())
}
