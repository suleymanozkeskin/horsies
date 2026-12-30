//! What a slice of a graph run decides: the ending of the run, its end, or when
//! its next wake-up is due.
//!
//! A run that fails by its end rule gets its reason twice: when the end rule can
//! hold no more, and when the run ends. The steps that were open between the two
//! have ended by then, so the stored reason names the final states.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, Utc};

use super::root_dispatch::signal_output_in;
use super::run_steps::STEP_SUCCEEDED;
use super::slice::{SliceContext, SliceState, RUN_ACTIVE, RUN_ENDING};
use super::{
    end_join_not_completed, evaluate_end_join, EndDecidedFor, GraphRunEnd, StepRow,
    CALL_ENTER_WORKFLOW_ENDING,
};
use perennial_core_db::db::Transaction;
use perennial_core_model::catalog::{EndingTaskPolicy, WorkflowRunState, WorkflowStateChangeCause};
use perennial_core_store::broker::contract_breach::ContractBreach;
use perennial_core_store::broker::core_rows::query_in;
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::step_value_home::HeldStepValue;
use perennial_core_store::broker::workflow_reads::WorkflowStepState;
use perennial_core_store::workflow_engine::args_merge::{
    decode_step_error_envelope, encode_end_join_not_met_envelope, EndJoinNotMetDetail,
};
use perennial_core_store::workflow_engine::graph_runtime::DecodedGraphShape;
use perennial_core_store::workflow_engine::join_tree::{
    collect_unsatisfied_leaf_steps, GraphJoinTree, JoinEval,
};
use perennial_core_store::workflow_engine::leaf_answer::LeafAnswer;
use perennial_core_store::workflow_engine::quarantine::QuarantineDetail;
use perennial_core_store::workflow_engine::run_ending::EnterEndingAnswer;
use perennial_core_store::workflow_engine::value_refusal::{CodecFailure, ValueRefusal};

/// The cause code that the end function takes for a run whose own steps ended it: a
/// run that went through an ending keeps the cause of that ending, and any other
/// run ends by its own end rule.
const ENDED_WITH_ITS_OWN_CAUSE: i16 = WorkflowStateChangeCause::Ended.to_db_code();

/// The stored state of a failed run.
const RUN_FAILED: i16 = WorkflowRunState::Failed.to_db_code();

/// What a slice decided before its last writes.
#[derive(Debug)]
pub(super) enum SliceDecision {
    /// The run ends, in a transaction after the slice.
    End(GraphRunEnd),
    /// A node cannot start, or the output does not read: the slice quarantines the
    /// run.
    Quarantine(QuarantineDetail),
    /// The value codec failed on a value that the slice needs: the run goes on
    /// after a delay, or when an item reaches its inbox.
    WaitForCodec(CodecFailure),
    /// The run goes on at once: inbox items, ready nodes or open work of an ending
    /// are left for the next slice.
    GoOn,
    /// The run goes on at the first due time of its open waits, or when an item
    /// reaches its inbox.
    GoOnAt(DateTime<Utc>),
    /// The run goes on when an item reaches its inbox.
    WaitForInbox,
}

impl SliceDecision {
    /// The decision of a slice that met the refused value `refusal`. Pure.
    pub fn of_refusal(refusal: ValueRefusal) -> Self {
        match refusal {
            ValueRefusal::Quarantine(detail) => Self::Quarantine(detail),
            ValueRefusal::CodecFailed(failure) => Self::WaitForCodec(failure),
        }
    }
}

/// An ending that a slice moves its run to.
#[derive(Debug, Clone)]
pub(super) struct Ending {
    pub end: WorkflowRunState,
    pub(super) task_policy: EndingTaskPolicy,
    pub cause: WorkflowStateChangeCause,
    /// The stored error of a failed end; `None` when the cause names it.
    pub error: Option<Vec<u8>>,
}

/// Moves the run to `ending`. A run that is in its ending keeps its end, its cause
/// and its error, and takes the wider task policy of `ending`. The caller checked
/// that the ending changes the run.
///
/// Errors: the statement failed, or its answer is not the one of the locked row.
pub(super) async fn enter_ending_in(
    tx: &mut Transaction<'_>,
    ctx: &SliceContext<'_>,
    state: &mut SliceState,
    ending: Ending,
) -> Result<(), BrokerError> {
    let begun = ctx.start.begun;
    let run_id = begun.workflow_run_id;
    // The slice holds the run row locked: its state decides the answer.
    let expected = match state.steps.run.state == RUN_ENDING {
        true => EnterEndingAnswer::PolicyWidened,
        false => EnterEndingAnswer::Entered,
    };
    let end = ending.end.to_db_code();
    let task_policy = ending.task_policy.to_db_code();
    let cause = ending.cause.to_db_code();
    let no_reason: Option<String> = None;
    let no_event_data: Option<Vec<u8>> = None;
    let rows = {
        let call = CALL_ENTER_WORKFLOW_ENDING
            .bind()
            .value(&run_id)
            .value(&begun.retention_class_id)
            .value(&end)
            .value(&task_policy)
            .value(&cause)
            .value(&ending.error)
            .value(&no_reason)
            .value(&no_event_data)
            .value(&ctx.start.db_now)
            .finish();
        query_in(tx, ctx.start.log, &call, ctx.start.deadline).await?
    };
    EnterEndingAnswer::of_rows(rows, &CALL_ENTER_WORKFLOW_ENDING, run_id)?.require(
        expected,
        CALL_ENTER_WORKFLOW_ENDING.name(),
        run_id,
    )?;
    let run = &mut state.steps.run;
    run.ending_task_policy = Some(task_policy);
    if expected == EnterEndingAnswer::Entered {
        run.state = RUN_ENDING;
        run.intended_end = Some(end);
        run.ending_cause = Some(cause);
        run.result_or_error = ending.error;
    }
    Ok(())
}

/// What a slice does with an active run whose end rule can hold no more.
#[derive(Debug)]
pub(super) enum UnmetEndRule {
    /// No step is open: the run ends.
    EndsNow(GraphRunEnd),
    /// The run entered its ending: its open steps end first.
    EndsAfterItsOpenSteps,
}

/// Fails the active run, whose end rule can hold no more: it ends at once when no
/// step is open, and else enters its ending. Its running attempts finish: nobody
/// asked for their stop. A step that has not begun is cancelled.
/// [`LeafAnswer::LeafGone`]: a leaf of the step values is gone, and nothing is written.
///
/// Errors: a statement failed.
pub(super) async fn fail_by_end_rule_in(
    tx: &mut Transaction<'_>,
    ctx: &SliceContext<'_>,
    state: &mut SliceState,
) -> Result<LeafAnswer<UnmetEndRule>, BrokerError> {
    let failure = Box::pin(end_rule_failure_in(tx, ctx, state));
    let LeafAnswer::Answered(error) = failure.await? else {
        return Ok(LeafAnswer::LeafGone);
    };
    if state.steps.run.open_steps == 0 {
        state.steps.skip_unstarted(ctx.start.db_now);
        return Ok(LeafAnswer::Answered(UnmetEndRule::EndsNow(GraphRunEnd {
            end_state: WorkflowRunState::Failed.to_db_code(),
            result_or_error: Some(error),
            ending_task_policy: None,
            ending_cause: WorkflowStateChangeCause::EndingByReturn.to_db_code(),
            steps_recorded: state.steps.recorded,
            decided_for: EndDecidedFor::OpenRun,
        })));
    }
    let ending = Ending {
        end: WorkflowRunState::Failed,
        task_policy: EndingTaskPolicy::WaitingOrClaimedOnly,
        cause: WorkflowStateChangeCause::EndingByReturn,
        error: Some(error),
    };
    Box::pin(enter_ending_in(tx, ctx, state, ending)).await?;
    Ok(LeafAnswer::Answered(UnmetEndRule::EndsAfterItsOpenSteps))
}

/// The decision of a slice whose run is active or paused and has started every node
/// that it can. A paused run starts no node and does not end. Its open waits go on, so
/// its next wake-up is due with the first of them. [`LeafAnswer::LeafGone`]: the end of
/// the run needs a leaf of the step values or of the signals, which is gone.
///
/// Errors: a statement failed.
pub(super) async fn decide_open_run_in(
    tx: &mut Transaction<'_>,
    ctx: &SliceContext<'_>,
    state: &mut SliceState,
) -> Result<LeafAnswer<SliceDecision>, BrokerError> {
    let steps = &state.steps;
    if steps.run.state == RUN_ACTIVE {
        if !steps.ready.is_empty() {
            return Ok(LeafAnswer::Answered(SliceDecision::GoOn));
        }
        let every_step_ended = steps.rows.values().all(|step| step.state >= STEP_SUCCEEDED);
        if steps.run.open_steps == 0 && every_step_ended {
            return Box::pin(end_of_ended_graph_in(tx, ctx, state)).await;
        }
    }
    let due_times = state.open_waits.values().filter_map(|(_, due_at)| *due_at);
    Ok(LeafAnswer::Answered(match due_times.min() {
        Some(due_at) => SliceDecision::GoOnAt(due_at),
        None => SliceDecision::WaitForInbox,
    }))
}

/// The end of an active run whose steps have all ended: completed with the output
/// of the output node when the end rule holds, else failed. [`LeafAnswer::LeafGone`]:
/// that output, or the error of a failed step, is in a leaf that is gone.
///
/// Errors: a statement failed.
async fn end_of_ended_graph_in(
    tx: &mut Transaction<'_>,
    ctx: &SliceContext<'_>,
    state: &mut SliceState,
) -> Result<LeafAnswer<SliceDecision>, BrokerError> {
    let (end, result_or_error) = match evaluate_end_join(ctx.start.shape, &state.steps.rows) {
        JoinEval::Met => match Box::pin(output_of_run_in(tx, ctx, state)).await? {
            LeafAnswer::Answered(Ok(output)) => (WorkflowRunState::Completed, output),
            LeafAnswer::Answered(Err(refusal)) => {
                return Ok(LeafAnswer::Answered(SliceDecision::of_refusal(refusal)))
            }
            LeafAnswer::LeafGone => return Ok(LeafAnswer::LeafGone),
        },
        JoinEval::Impossible | JoinEval::Pending => {
            let failure = Box::pin(end_rule_failure_in(tx, ctx, state));
            let LeafAnswer::Answered(error) = failure.await? else {
                return Ok(LeafAnswer::LeafGone);
            };
            (WorkflowRunState::Failed, Some(error))
        }
    };
    Ok(LeafAnswer::Answered(SliceDecision::End(GraphRunEnd {
        end_state: end.to_db_code(),
        result_or_error,
        ending_task_policy: None,
        ending_cause: ENDED_WITH_ITS_OWN_CAUSE,
        steps_recorded: state.steps.recorded,
        decided_for: EndDecidedFor::OpenRun,
    })))
}

/// The output of a completed run: the stored value of its output node, `None` when
/// the graph names none. The payload of a signal is stored for another codec role
/// and is encoded as an output. [`LeafAnswer::LeafGone`]: a leaf of the step values is
/// gone, or the output is the payload of a signal, and the leaf of the signals is gone.
///
/// Errors: a statement failed (outer); a payload that does not read, or does not
/// encode as an output, answers its refusal (inner).
async fn output_of_run_in(
    tx: &mut Transaction<'_>,
    ctx: &SliceContext<'_>,
    state: &mut SliceState,
) -> Result<LeafAnswer<Result<Option<Vec<u8>>, ValueRefusal>>, BrokerError> {
    let Some(output_node) = ctx.start.shape.policy.output_step_seq else {
        return Ok(LeafAnswer::Answered(Ok(None)));
    };
    let needed = BTreeSet::from([output_node]);
    let read = state.outcomes.read_in(tx, &ctx.start, &needed);
    let LeafAnswer::Answered(()) = read.await? else {
        return Ok(LeafAnswer::LeafGone);
    };
    match state.outcomes.of_step(output_node) {
        Some(HeldStepValue::Succeeded(output)) => {
            Ok(LeafAnswer::Answered(Ok(Some(output.to_vec()))))
        }
        Some(HeldStepValue::TookSignal { signal_seq }) => {
            signal_output_in(tx, &ctx.start, output_node, *signal_seq).await
        }
        // The end rule needs the output node to complete, and the node gives a value.
        Some(HeldStepValue::Failed(_)) | None => {
            let run = ctx.start.begun.workflow_run_id;
            let step = format!("the output step {output_node} of the completed workflow run {run}");
            Err(ContractBreach::fact_missing(step, "result").into())
        }
    }
}

/// The end of a run in its ending whose steps have all ended: the end that the
/// ending stored. A run that failed by its end rule gets its reason from the final
/// states, and a run that a command failed keeps the error that the command stored.
/// [`LeafAnswer::LeafGone`]: that reason needs a leaf of the step values, which is gone.
///
/// Errors: a statement failed, or the run row holds no ending.
pub(super) async fn end_of_drained_run_in(
    tx: &mut Transaction<'_>,
    ctx: &SliceContext<'_>,
    state: &mut SliceState,
) -> Result<LeafAnswer<GraphRunEnd>, BrokerError> {
    let run = &state.steps.run;
    let ending = run.ending_facts()?;
    let end_state = ending.intended_end().to_db_code();
    let by_its_end_rule = WorkflowStateChangeCause::EndingByReturn.to_db_code();
    let failed_by_its_end_rule = run.ending_cause == Some(by_its_end_rule);
    let stored_error = run.result_or_error.clone();
    let result_or_error = match (end_state == RUN_FAILED, stored_error) {
        (true, Some(error)) if !failed_by_its_end_rule => Some(error),
        (true, Some(_) | None) => match Box::pin(end_rule_failure_in(tx, ctx, state)).await? {
            LeafAnswer::Answered(error) => Some(error),
            LeafAnswer::LeafGone => return Ok(LeafAnswer::LeafGone),
        },
        (false, _) => None,
    };
    Ok(LeafAnswer::Answered(GraphRunEnd {
        end_state,
        result_or_error,
        ending_task_policy: Some(ending.task_policy().to_db_code()),
        ending_cause: ENDED_WITH_ITS_OWN_CAUSE,
        steps_recorded: state.steps.recorded,
        decided_for: EndDecidedFor::EndingRun,
    }))
}

/// The stored error of a run whose end rule does not hold (`END_JOIN_NOT_MET`),
/// from the states of its steps:
/// - the end rule members that did not complete, at most 100 of them, with their
///   total;
/// - the code and the message of the failed step that made the rule fail
///   ([`step_that_failed_the_end_rule`]).
///
/// [`LeafAnswer::LeafGone`]: a leaf of the step values, which holds that code, is gone.
///
/// Errors: the statement that reads the outcome of that step failed.
async fn end_rule_failure_in(
    tx: &mut Transaction<'_>,
    ctx: &SliceContext<'_>,
    state: &mut SliceState,
) -> Result<LeafAnswer<Vec<u8>>, BrokerError> {
    let shape = ctx.start.shape;
    let failed_step = step_that_failed_the_end_rule(shape, &state.steps.rows);
    let needed: BTreeSet<i32> = failed_step.into_iter().collect();
    let read = state.outcomes.read_in(tx, &ctx.start, &needed);
    let LeafAnswer::Answered(()) = read.await? else {
        return Ok(LeafAnswer::LeafGone);
    };
    let error = failed_step.and_then(|step_seq| state.outcomes.of_step(step_seq));
    let (code, message) = match error {
        Some(HeldStepValue::Failed(error)) => (Some(error.code.clone()), error.message.clone()),
        Some(HeldStepValue::Succeeded(_) | HeldStepValue::TookSignal { .. }) | None => (None, None),
    };
    let not_completed = end_join_not_completed(shape, &state.steps.rows);
    let detail = EndJoinNotMetDetail::bounded(not_completed, code, message);
    let envelope = encode_end_join_not_met_envelope(&detail);
    Ok(LeafAnswer::Answered(envelope))
}

/// The leaf steps of `tree` in its unsatisfied branches that did not hold. Pure.
fn unsatisfied_steps(tree: &GraphJoinTree, steps: &BTreeMap<i32, StepRow>) -> BTreeSet<i32> {
    let mut unsatisfied = BTreeSet::new();
    collect_unsatisfied_leaf_steps(
        tree,
        &|step_seq: i32| steps.get(&step_seq).map(|step| step.state),
        &mut unsatisfied,
    );
    unsatisfied
}

/// The first failed step, in the order of the nodes, that keeps the end rule from
/// holding: a member of the rule that failed, or a failed step that a skipped member
/// waited for, directly or through other skipped nodes. `None` when no failure keeps
/// it from holding (a cancelled step has no error of its own). Each node is visited
/// once. Pure.
fn step_that_failed_the_end_rule(
    shape: &DecodedGraphShape,
    steps: &BTreeMap<i32, StepRow>,
) -> Option<i32> {
    let mut first: Option<i32> = None;
    let mut visited: BTreeSet<i32> = BTreeSet::new();
    let mut to_visit: Vec<i32> = unsatisfied_steps(&shape.policy.completes_when, steps)
        .into_iter()
        .collect();
    while let Some(step_seq) = to_visit.pop() {
        if !visited.insert(step_seq) {
            continue;
        }
        let state = steps
            .get(&step_seq)
            .and_then(|step| WorkflowStepState::from_db_code(step.state));
        match state {
            Some(WorkflowStepState::Failed) => {
                first = Some(first.map_or(step_seq, |earlier| earlier.min(step_seq)));
            }
            Some(WorkflowStepState::Skipped) => {
                let node = shape.node(step_seq);
                if let Some(waits_for) = node.and_then(|node| node.waits_for.as_ref()) {
                    to_visit.extend(unsatisfied_steps(waits_for, steps));
                }
            }
            Some(
                WorkflowStepState::Pending
                | WorkflowStepState::Ready
                | WorkflowStepState::Started
                | WorkflowStepState::Succeeded
                | WorkflowStepState::Cancelled
                | WorkflowStepState::KeptRunning,
            )
            | None => {}
        }
    }
    first
}

#[cfg(test)]
#[path = "slice_end_tests.rs"]
mod tests;
