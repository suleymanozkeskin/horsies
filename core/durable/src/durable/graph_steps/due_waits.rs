//! The waits of a graph run: the sleeps and the signal waits, from their start to
//! their due time.
//!
//! A due time is applied only when the slice took every inbox item: a signal that
//! arrived before the due time of a wait, and whose item is still in the inbox,
//! ends the wait first.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};

use super::run_steps::{StepEnd, SIGNAL_WAIT_STEP, SLEEP_STEP, STEP_STARTED};
use super::slice::{SliceContext, SliceState};
use super::starts::NodeStart;
use super::{
    error_code_id_in, try_consume_buffered_signal_in, DELETE_OPEN_WAITS, INSERT_OPEN_WAIT,
};
use perennial_core_db::db::{ParameterType, Transaction};
use perennial_core_model::catalog::BuiltInCode;
use perennial_core_store::broker::claims::is_undefined_table;
use perennial_core_store::broker::contract_breach::ContractBreach;
use perennial_core_store::broker::core_rows::{execute_in, execute_unnamed_in};
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::step_value_home::{HeldStepError, HeldStepValue};
use perennial_core_store::workflow_engine::args_merge::{
    encode_plain_null_bytes, encode_step_error_envelope,
};
use perennial_core_store::workflow_engine::graph_runtime::{
    GraphSignalWaitNodeSpec, GraphSleepNodeSpec,
};
use perennial_core_store::workflow_engine::leaf_answer::LeafAnswer;

/// The statement that records one outcome for a group of ended waits.
const INSERT_ENDED_WAIT_OUTCOMES: &str = "graph_steps_insert_ended_wait_outcomes";

/// The end of a wait with no signal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WaitEnd {
    /// The due time of a sleep passed: its value is `null`.
    SleepIsOver,
    /// The due time of a signal wait passed: `SIGNAL_WAIT_TIMED_OUT`.
    NoSignalCame,
}

/// Starts the sleep node `step_seq`: a sleep whose due time has passed ends at
/// once. [`LeafAnswer::LeafGone`]: the leaf of the outcomes is gone, and the node does
/// not end.
///
/// Errors: a statement failed.
pub(super) async fn start_sleep_in(
    tx: &mut Transaction<'_>,
    ctx: &SliceContext<'_>,
    state: &mut SliceState,
    step_seq: i32,
    spec: &GraphSleepNodeSpec,
) -> Result<LeafAnswer<NodeStart>, BrokerError> {
    let db_now = ctx.start.db_now;
    let due_at = spec.target.resolve_due_at(db_now);
    if due_at > db_now {
        open_wait_in(tx, ctx, state, (step_seq, SLEEP_STEP), due_at).await?;
        return Ok(LeafAnswer::Answered(NodeStart::Waits));
    }
    let ended = [step_seq];
    let record = record_ended_waits_in(tx, ctx, state, &ended, WaitEnd::SleepIsOver);
    let LeafAnswer::Answered(()) = record.await? else {
        return Ok(LeafAnswer::LeafGone);
    };
    state
        .steps
        .end_at_its_start(step_seq, StepEnd::Succeeded, (db_now, due_at));
    Ok(LeafAnswer::Answered(NodeStart::EndedAtOnce))
}

/// Starts the signal wait node `step_seq`: it takes the oldest buffered signal of
/// its name and key, and ends at once with it. With no such signal it ends at
/// once when its due time has passed, and else it waits. [`LeafAnswer::LeafGone`]: a
/// leaf that the start needs is gone (of the signals, of the outcomes or of the
/// published values), and the node does not start.
///
/// Errors: a statement failed.
pub(super) async fn start_signal_wait_in(
    tx: &mut Transaction<'_>,
    ctx: &SliceContext<'_>,
    state: &mut SliceState,
    step_seq: i32,
    spec: &GraphSignalWaitNodeSpec,
) -> Result<LeafAnswer<NodeStart>, BrokerError> {
    let (begun, db_now) = (ctx.start.begun, ctx.start.db_now);
    let due_at = spec.until.resolve_due_at(db_now);
    let looked = Box::pin(try_consume_buffered_signal_in(
        tx,
        ctx.start.log,
        ctx.leaves.signals,
        ctx.leaves.outcomes,
        ctx.leaves.published_values,
        begun.workflow_run_id,
        begun.retention_class_id,
        step_seq,
        spec,
        ctx.start.reg,
        due_at,
        db_now,
        &mut state.outcomes,
        &mut state.published_value_ids,
        ctx.start.deadline,
    ))
    .await?;
    let LeafAnswer::Answered(took_a_signal) = looked else {
        return Ok(LeafAnswer::LeafGone);
    };
    let end = if took_a_signal {
        StepEnd::Succeeded
    } else if due_at <= db_now {
        let ended = [step_seq];
        let record = record_ended_waits_in(tx, ctx, state, &ended, WaitEnd::NoSignalCame);
        let LeafAnswer::Answered(()) = record.await? else {
            return Ok(LeafAnswer::LeafGone);
        };
        StepEnd::Failed
    } else {
        open_wait_in(tx, ctx, state, (step_seq, SIGNAL_WAIT_STEP), due_at).await?;
        return Ok(LeafAnswer::Answered(NodeStart::Waits));
    };
    state
        .steps
        .end_at_its_start(step_seq, end, (db_now, due_at));
    Ok(LeafAnswer::Answered(NodeStart::EndedAtOnce))
}

/// Starts the step `step_seq` of the stored kind `kind` as a wait until `due_at`.
///
/// Errors: the statement failed.
async fn open_wait_in(
    tx: &mut Transaction<'_>,
    ctx: &SliceContext<'_>,
    state: &mut SliceState,
    (step_seq, kind): (i32, i16),
    due_at: DateTime<Utc>,
) -> Result<(), BrokerError> {
    let insert = INSERT_OPEN_WAIT
        .bind()
        .value(&ctx.start.begun.workflow_run_id)
        .value(&due_at)
        .value(&step_seq)
        .value(&kind)
        .finish();
    let _inserted: u64 = execute_in(tx, ctx.start.log, &insert, ctx.start.deadline).await?;
    let _none_before = state.open_waits.insert(step_seq, (kind, Some(due_at)));
    state.steps.start(step_seq, ctx.start.db_now, |step| {
        step.due_at = Some(due_at);
    });
    Ok(())
}

/// Ends the step of every open wait whose due time has passed: a sleep succeeds,
/// and a signal wait fails with `SIGNAL_WAIT_TIMED_OUT`. The statements do not
/// grow with the waits. [`LeafAnswer::LeafGone`]: the leaf of the outcomes is gone, and
/// `state` is used no more.
///
/// Errors: a statement failed, or an open wait names a step with no row or has a
/// kind that no graph step has.
pub(super) async fn end_due_waits_in(
    tx: &mut Transaction<'_>,
    ctx: &SliceContext<'_>,
    state: &mut SliceState,
) -> Result<LeafAnswer<()>, BrokerError> {
    let db_now = ctx.start.db_now;
    let run_id = ctx.start.begun.workflow_run_id;
    let due: Vec<(i32, i16)> = state
        .open_waits
        .iter()
        .filter(|(_, (_, due_at))| due_at.is_some_and(|due_at| due_at <= db_now))
        .map(|(step_seq, (kind, _))| (*step_seq, *kind))
        .collect();
    let step_seqs: Vec<i32> = due.iter().map(|(step_seq, _)| *step_seq).collect();
    delete_open_waits_in(tx, ctx, state, &step_seqs).await?;
    let mut sleeps: Vec<i32> = Vec::new();
    let mut signal_waits: Vec<i32> = Vec::new();
    for (step_seq, kind) in due {
        let Some(step) = state.steps.row(step_seq) else {
            let step = format!(
                "step {step_seq} of graph run {run_id}, which an open wait of the kind {kind} \
                 names,"
            );
            return Err(ContractBreach::row_missing(step, "the steps of the run").into());
        };
        if step.state != STEP_STARTED {
            continue;
        }
        let end = match kind {
            SLEEP_STEP => {
                sleeps.push(step_seq);
                StepEnd::Succeeded
            }
            SIGNAL_WAIT_STEP => {
                signal_waits.push(step_seq);
                StepEnd::Failed
            }
            other => {
                return Err(ContractBreach::impossible(
                    format!("the open wait of step {step_seq} of graph run {run_id}"),
                    format!(
                        "it has the kind {other}; a graph step waits as a sleep (5) or as a \
                         signal wait (6)"
                    ),
                )
                .into())
            }
        };
        state.steps.end(step_seq, end, db_now);
    }
    let record = record_ended_waits_in(tx, ctx, state, &sleeps, WaitEnd::SleepIsOver);
    let LeafAnswer::Answered(()) = record.await? else {
        return Ok(LeafAnswer::LeafGone);
    };
    record_ended_waits_in(tx, ctx, state, &signal_waits, WaitEnd::NoSignalCame).await
}

/// Deletes the open waits of `step_seqs`, whose steps end; none when it is empty.
///
/// Errors: the statement failed.
pub(super) async fn delete_open_waits_in(
    tx: &mut Transaction<'_>,
    ctx: &SliceContext<'_>,
    state: &mut SliceState,
    step_seqs: &[i32],
) -> Result<(), BrokerError> {
    if step_seqs.is_empty() {
        return Ok(());
    }
    let delete = DELETE_OPEN_WAITS
        .bind()
        .value(&ctx.start.begun.workflow_run_id)
        .value(&step_seqs)
        .finish();
    let _deleted: u64 = execute_in(tx, ctx.start.log, &delete, ctx.start.deadline).await?;
    for step_seq in step_seqs {
        let _open = state.open_waits.remove(step_seq);
    }
    Ok(())
}

/// Records the outcome `end` of each step of `step_seqs`, in one statement; none
/// when it is empty. [`LeafAnswer::LeafGone`]: the leaf of the outcomes is gone.
///
/// Errors: a statement failed.
async fn record_ended_waits_in(
    tx: &mut Transaction<'_>,
    ctx: &SliceContext<'_>,
    state: &mut SliceState,
    step_seqs: &[i32],
    end: WaitEnd,
) -> Result<LeafAnswer<()>, BrokerError> {
    if step_seqs.is_empty() {
        return Ok(LeafAnswer::Answered(()));
    }
    let (outcome_kind, error_code_id, envelope, value): (i16, Option<i32>, Vec<u8>, _) = match end {
        WaitEnd::SleepIsOver => {
            let value = HeldStepValue::Succeeded(encode_plain_null_bytes().into());
            (1, None, encode_plain_null_bytes(), value)
        }
        WaitEnd::NoSignalCame => {
            let code = BuiltInCode::SignalWaitTimedOut.as_str();
            let (log, reg, deadline) = (ctx.start.log, ctx.start.reg, ctx.start.deadline);
            let find = error_code_id_in(tx, log, reg, code, deadline);
            let error_code_id = Box::pin(find).await?;
            let message = Some("graph signal wait timed out");
            let error = encode_step_error_envelope(code, message, None);
            let value = HeldStepValue::Failed(HeldStepError::as_stored(code, message, None));
            (2, Some(error_code_id), error, value)
        }
    };
    let outcome = (outcome_kind, error_code_id, envelope.as_slice());
    let insert = insert_ended_wait_outcomes_in(tx, ctx, step_seqs, outcome);
    let LeafAnswer::Answered(()) = insert.await? else {
        return Ok(LeafAnswer::LeafGone);
    };
    for step_seq in step_seqs {
        state.outcomes.insert(*step_seq, value.clone());
    }
    Ok(LeafAnswer::Answered(()))
}

/// Inserts the outcome (its kind, its error code and its envelope) for each step
/// of `step_seqs`. No outcome of these steps can exist: each of them has not
/// ended, and the slice holds the run row lock and the workflow run lock.
/// [`LeafAnswer::LeafGone`]: the leaf of the outcomes is gone.
///
/// Errors: the statement failed.
async fn insert_ended_wait_outcomes_in(
    tx: &mut Transaction<'_>,
    ctx: &SliceContext<'_>,
    step_seqs: &[i32],
    (outcome_kind, error_code_id, envelope): (i16, Option<i32>, &[u8]),
) -> Result<LeafAnswer<()>, BrokerError> {
    let begun = ctx.start.begun;
    let sql = format!(
        "INSERT INTO perennial.{} ( \
             workflow_run_id, recorded_at, signal_seq, step_seq, \
             error_code_id, outcome_kind, retention_class_id, envelope \
         ) \
         SELECT $1, $2, NULL::bigint, ended.step_seq, $4, $5, $6, $7 \
         FROM unnest($3::int4[]) AS ended(step_seq) \
         ORDER BY ended.step_seq",
        ctx.leaves.outcomes
    );
    let inserted = execute_unnamed_in(
        tx,
        ctx.start.log,
        INSERT_ENDED_WAIT_OUTCOMES,
        &sql,
        &[
            ParameterType::Uuid,
            ParameterType::Timestamptz,
            ParameterType::Int4Array,
            ParameterType::Int4,
            ParameterType::Int2,
            ParameterType::Int2,
            ParameterType::Bytea,
        ],
        &[
            &begun.workflow_run_id,
            &ctx.start.db_now,
            &step_seqs,
            &error_code_id,
            &outcome_kind,
            &begun.retention_class_id,
            &envelope,
        ],
        ctx.start.deadline,
    )
    .await;
    match inserted {
        Ok(()) => Ok(LeafAnswer::Answered(())),
        // The leaf of the outcomes is gone: no end of a wait is written.
        Err(err) if is_undefined_table(&err) => Ok(LeafAnswer::LeafGone),
        Err(err) => Err(BrokerError::Statement(err)),
    }
}
