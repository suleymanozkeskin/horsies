//! Calls inside a worker: the attempt and its no-wait app, the workflow context, `ChangeOf`, the graph builder, end
//! hook inputs.

use std::time::Duration;

use horsies::NoError;

use chrono::{DateTime, Utc};
use horsies::{
    AllOf, AnyOf, Attempt, AttemptPublishError, CancelScope, ChangeOf, ChangeOfAfterError,
    ChangeOfEndError, ChangeOfReplyError, ChangeOfStateError, ChildAtParentEnd, ChildError,
    CommandNotAllowedInState, DatabaseStepTask, DurableFunction, EndHook, EndRequest, FirstOf1,
    FirstOf2, FirstOf3, FirstOf4, FirstOf5, FirstOf6, FirstOf7, FirstOf8, Graph, GraphBuilder,
    GraphEnd, Join, KeyedRecordedCallError, KeyedSendError, NoWaitCommandError, NodeOutcome, Once,
    OutputWriteError, QuarantineId, QuorumOf, ReadRefusal, RecordedCallError, RecordedCommandError,
    RecordedReadRefusal, RecordedSignalError, RecordedSignalOrStartError, RepeatError,
    RequestEndRefusal, RunEnd, RunEndHookInput, RunEndKind, RunningSteps, SendError, SignalError,
    SignalOrStartError, SignalReceived, StepEndHookInput, StepEndKind, StepError, Task,
    TaskCancelRefusal, UnblockRefusal, ValueReadError, VersionMoveRefusal, WorkflowContext,
    WorkflowResult, WorkflowRunRef, outcomes_of, values_of,
};

use crate::fixtures::*;

pub async fn attempt_calls(attempt: Attempt) -> (String, u64) {
    match attempt.output().write(b"line\n").await {
        Ok(()) => {}
        Err(refusal) => refusals!(refusal, OutputWriteError::{
            AttemptLostClaim, OutputAfterLimit, InlineStepHasNoOutput, InvalidCall, DeployError, TransientError, OutcomeUnknownCallAgain
        }),
    }
    match attempt.publish(PROGRESS, 50).await {
        Ok(()) => {}
        Err(refusal) => refusals!(refusal, AttemptPublishError::{
            AttemptLostClaim, InvalidCall, DeployError, TransientError, OutcomeUnknownCallAgain
        }),
    }
    match attempt.read_published(PROGRESS).await {
        Ok(Some(percent)) => {}
        Ok(None) => {}
        Err(refusal) => refusals!(refusal, ValueReadError::{ValueErased, Refused}),
    }
    let _ = (
        attempt.run(),
        attempt.number(),
        attempt.worker(),
        attempt.origin(),
        attempt.root_origin(),
    );
    if let Some(stop) = attempt.stop_request() {
        let _ = (stop.cause, stop.requested_at);
    }
    (attempt.operation_key().to_string(), attempt.fencing_token())
}

pub async fn no_wait_calls(
    attempt: Attempt,
    order: Order,
    run: WorkflowRunRef<Order, Receipt, OrderError>,
    quarantine: QuarantineId,
) {
    let app = attempt.app();
    match app.send(Charge::call(order.clone())).await {
        Ok(sent) => {
            let _ = (sent.run, sent.replayed);
        }
        Err(refusal) => {
            refusals!(refusal, SendError::{RunLimitFull, OutcomeUnknown, InvalidCall, DeployError, TransientError})
        }
    }
    match app
        .send_keyed(
            Charge::call(order.clone()),
            Once::new("k", Duration::from_secs(60)),
        )
        .await
    {
        Ok(sent) => {}
        Err(refusal) => {
            refusals!(refusal, KeyedSendError::{KeyConflict, RunLimitFull, OutcomeUnknown, InvalidCall, DeployError, TransientError})
        }
    }
    match app.start(Fulfill::call(order.clone())).await {
        Ok(started) => {}
        Err(refusal) => {
            refusals!(refusal, SendError::{RunLimitFull, OutcomeUnknown, InvalidCall, DeployError, TransientError})
        }
    }
    match app
        .start_keyed(Fulfill::call(order.clone()), Once::new("k", Duration::ZERO))
        .await
    {
        Ok(started) => {}
        Err(KeyedSendError::OutcomeUnknown(lost)) => match app.repeat(lost).await {
            Ok(repaired) => {
                let _ = (repaired.answer.run, repaired.first_call_committed);
            }
            Err(refusal) => refusals!(refusal, RepeatError::{
                Refused, RepeatRefusedFirstCallNotCommitted, OutcomeUnknowable, OutcomeUnknown, DeployError, TransientError
            }),
        },
        Err(refusal) => {}
    }
    match app
        .signal(
            &run,
            NUDGE.with(Nudge {
                text: "x".to_string(),
            }),
        )
        .await
    {
        Ok(sent) => {}
        Err(refusal) => refusals!(refusal, SignalError::{
            RunNotFound, RunDroppedByRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition,
            SignalRefusedWorkflowRunEnding, RunAlreadyEnded, SignalBufferFull, SignalDedupKeyConflict,
            OutcomeUnknown, InvalidCall, DeployError, TransientError
        }),
    }
    match app
        .signal_or_start(
            Fulfill::call(order.clone()),
            Once::new("nw", Duration::ZERO),
            NUDGE.with(Nudge {
                text: "y".to_string(),
            }),
        )
        .await
    {
        Ok(done) => {}
        Err(refusal) => refusals!(refusal, SignalOrStartError::{
            KeyConflict, KeyRunEnding, KeyRunEndedInsideWindow, KeyRunEndedKeyKeptForever, RunLimitFull,
            SignalBufferFull, SignalDedupKeyConflict, OutcomeUnknown, InvalidCall, DeployError, TransientError
        }),
    }
    match app.state(&run).await {
        Ok(state) => {}
        Err(refusal) => refusals!(refusal, ReadRefusal::{
            RunNotFound, RunDroppedByRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, InvalidCall, DeployError, TransientError
        }),
    }
    match app.published(&run, STAGE).await {
        Ok(Some(stage)) => {}
        Ok(None) => {}
        Err(refusal) => {}
    }
    let task_run =
        Charge::ref_of(horsies::TaskRunId::parse("x").unwrap_or_else(|_| unreachable!()));
    match app
        .cancel(&task_run, CancelScope::StopIfRunning, "stop")
        .await
    {
        Ok(applied) => {}
        Err(NoWaitCommandError::Command(refusal)) => {
            refusals!(refusal, TaskCancelRefusal::{CancelRefusedTaskRunning, TaskRunIsStepOfWorkflowRun})
        }
        Err(refusal) => {
            refusals!(refusal, NoWaitCommandError::{RunAlreadyEnded, Command, CommandOnOwnRun, OutcomeUnknown, Refused})
        }
    }
    let _ = (
        app.cancel(&run, RunningSteps::StopRunningSteps, "stop")
            .await,
        app.pause(&run, "pause").await,
        app.resume(&run, "resume").await,
        app.fail(&run, RunningSteps::LetRunningStepsFinish, "fail")
            .await,
    );
    match app.unblock(&run, &quarantine, "fixed").await {
        Ok(applied) => {}
        Err(NoWaitCommandError::Command(refusal)) => {
            refusals!(refusal, UnblockRefusal::{CommandNotAllowedInState, NotQuarantined, QuarantineNotCurrent})
        }
        Err(refusal) => {}
    }
    match app.request_end(&run, Duration::from_secs(60), "end").await {
        Ok(recorded) => {}
        Err(NoWaitCommandError::Command(refusal)) => {
            refusals!(refusal, RequestEndRefusal::{CommandNotAllowedInState, GraphRunRefusesEndRequest})
        }
        Err(refusal) => {}
    }
    match app.move_to_version(&run, 2, "move").await {
        Ok(recorded) => {
            let _ = recorded.version;
        }
        Err(NoWaitCommandError::Command(refusal)) => refusals!(refusal, VersionMoveRefusal::{
            CommandNotAllowedInState, VersionMoveOfGraphRun, VersionMoveChangesRunLimit, VersionMoveDropsBufferedSignal
        }),
        Err(refusal) => {}
    }
}

fn step_ended(outcome: Result<Receipt, StepError<ChargeError>>) {
    match outcome {
        Ok(receipt) => {}
        Err(StepError::Failed(ChargeError::CardDeclined { code })) => {}
        Err(StepError::Failed(ChargeError::GatewayTimeout)) => {}
        Err(StepError::BuiltInFailure(failure)) => {}
        Err(StepError::Cancelled(cancelled)) => {}
        Err(StepError::DeadlinePassed(passed)) => {}
    }
}

fn child_ended(end: RunEnd<Receipt, OrderError>) {
    match end {
        RunEnd::Completed(receipt) => {}
        RunEnd::Failed(OrderError::Rejected(reason)) => {}
        RunEnd::BuiltInFailure(failure) => {}
        RunEnd::Cancelled(cancelled) => {}
        RunEnd::DeadlinePassed(passed) => {}
        RunEnd::EndJoinNotMet(not_met) => {}
        RunEnd::ChildStepKeptRunning { child, parent_ended_at } => {}
    }
}

fn change_of_end<V>(answer: Result<V, ChangeOfEndError>) {
    match answer {
        Ok(value) => {}
        Err(ChangeOfEndError::RunEndedValueTooLarge(too_large)) => {}
        Err(ChangeOfEndError::WaitTargetRunsInsideWakeUp(inside)) => {}
        Err(ChangeOfEndError::ValueErased(erased)) => {}
        Err(ChangeOfEndError::Refused(refusal)) => refusals!(refusal, RecordedReadRefusal::{
            RunNotFound, RunDroppedByRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, InvalidCall
        }),
    }
}

fn change_of_state<V>(answer: Result<V, ChangeOfStateError>) {
    match answer {
        Ok(value) => {}
        Err(refusal) => {
            refusals!(refusal, ChangeOfStateError::{WaitTargetRunsInsideWakeUp, Refused})
        }
    }
}

fn change_of_published<V>(answer: Result<V, ValueReadError<ChangeOfStateError>>) {
    match answer {
        Ok(value) => {}
        Err(refusal) => refusals!(refusal, ValueReadError::{ValueErased, Refused}),
    }
}

fn change_of_after<V>(answer: Result<V, ChangeOfAfterError>) {
    match answer {
        Ok(value) => {}
        Err(refusal) => {
            refusals!(refusal, ChangeOfAfterError::{TokenOfAnotherRun, WaitTargetRunsInsideWakeUp, Refused})
        }
    }
}

fn change_of_published_after<V>(answer: Result<V, ValueReadError<ChangeOfAfterError>>) {
    match answer {
        Ok(value) => {}
        Err(refusal) => refusals!(refusal, ValueReadError::{ValueErased, Refused}),
    }
}

fn change_of_reply<V>(answer: Result<V, ChangeOfReplyError>) {
    match answer {
        Ok(value) => {}
        Err(ChangeOfReplyError::ReplyNotComing(not_coming)) => {}
        Err(ChangeOfReplyError::RunDroppedByRetention(dropped)) => {}
        Err(ChangeOfReplyError::ValueErased(erased)) => {}
    }
}

pub async fn workflow_calls(
    ctx: WorkflowContext,
    order: Order,
) -> WorkflowResult<Receipt, OrderError> {
    step_ended(ctx.run_step(Charge::step_call(order.clone())).await);
    let hook = EndHook::task(ChargeStepEnded::definition(), Some(Duration::from_secs(60)));
    step_ended(
        ctx.run_step_with_end_hooks(Charge::step_call(order.clone()), [hook])
            .await,
    );
    let first = ctx.start_step(Charge::step_call(order.clone())).await;
    let many = ctx
        .start_steps(vec![
            Charge::step_call(order.clone()),
            Charge::step_call(order.clone()),
        ])
        .await;
    let hooks = vec![EndHook::task(ChargeStepEnded::definition(), None)];
    let hooked = ctx
        .start_steps_with_end_hooks(vec![(Charge::step_call(order.clone()), hooks)])
        .await;
    ctx.wait_all_list(many)
        .await
        .into_iter()
        .for_each(step_ended);
    ctx.stop_steps_list(hooked).await;
    step_ended(
        ctx.run_inline_step(Charge::inline_call(order.clone()))
            .await,
    );
    match ctx.run_database_step(Ledger::call(order.clone())).await {
        Ok(rows) => {}
        Err(StepError::Failed(never)) => match never {},
        Err(other) => {}
    }
    child_ended(ctx.run_child(Fulfill::child_call(order.clone())).await);
    let child = ctx
        .start_child(
            Fulfill::child_call(order.clone()),
            ChildAtParentEnd::KeepRunning,
        )
        .await;
    let (step, end) = ctx.wait_all((first.clone(), child.clone())).await;
    step_ended(step);
    child_ended(end);
    ctx.stop_steps((first.clone(),)).await;
    ctx.stop_steps_list(vec![first.clone()]).await;
    let all: Vec<Result<Receipt, StepError<ChargeError>>> =
        ctx.wait_all_list(vec![first.clone(), first.clone()]).await;
    let _ = ctx
        .wait_all_list_until(vec![first.clone()], Duration::from_secs(10))
        .await;
    let _ = ctx
        .wait_all_list_or_signal(vec![first], EndRequest::arrival(), Duration::from_secs(10))
        .await;
    match ctx
        .send(Notify::call(Nudge {
            text: "x".to_string(),
        }))
        .await
    {
        Ok(sent) => {}
        Err(refusal) => refusals!(refusal, RecordedCallError::{RunLimitFull, InvalidCall}),
    }
    match ctx
        .send_keyed(Charge::call(order.clone()), Once::new("k", Duration::ZERO))
        .await
    {
        Ok(sent) => {}
        Err(refusal) => {
            refusals!(refusal, KeyedRecordedCallError::{KeyConflict, RunLimitFull, InvalidCall})
        }
    }
    let _ = (
        ctx.start(Fulfill::call(order.clone())).await,
        ctx.start_keyed(
            Batch::call(vec![order.clone()]),
            Once::new("b", Duration::ZERO),
        )
        .await,
    );
    let run =
        Fulfill::ref_of(horsies::WorkflowRunId::parse("x").unwrap_or_else(|_| unreachable!()));
    let sent = match ctx
        .signal(&run, APPROVAL.with(Approval { approved: true }))
        .await
    {
        Ok(sent) => sent,
        Err(refusal) => {
            refusals!(refusal, RecordedSignalError::{
                RunNotFound, RunDroppedByRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition,
                SignalRefusedWorkflowRunEnding, RunAlreadyEnded, SignalBufferFull,
                SignalDedupKeyConflict, InvalidCall
            });
            return WorkflowResult::Failed(OrderError::Rejected("signal".to_string()));
        }
    };
    match ctx
        .signal_or_start(
            Fulfill::call(order.clone()),
            Once::new("s", Duration::ZERO),
            NUDGE.with(Nudge {
                text: "y".to_string(),
            }),
        )
        .await
    {
        Ok(done) => {
            let _ = (done.run, done.started, done.signal);
        }
        Err(refusal) => refusals!(refusal, RecordedSignalOrStartError::{
            KeyConflict, KeyRunEnding, KeyRunEndedInsideWindow, KeyRunEndedKeyKeptForever, RunLimitFull,
            SignalBufferFull, SignalDedupKeyConflict, InvalidCall
        }),
    }
    let _ = (ctx.state(&run).await, ctx.published(&run, STAGE).await);
    match ctx.publish(STAGE, "charging".to_string()).await {
        Ok(()) => {}
        Err(invalid) => {}
    }
    let task_run =
        Charge::ref_of(horsies::TaskRunId::parse("x").unwrap_or_else(|_| unreachable!()));
    match ctx
        .wait_first(
            (
                ChangeOf::end(&run),
                ChangeOf::state(&run),
                ChangeOf::reply(&sent),
            ),
            Duration::from_secs(60),
        )
        .await
    {
        FirstOf3::First(end) => change_of_end(end),
        FirstOf3::Second(state) => change_of_state(state),
        FirstOf3::Third(reply) => change_of_reply(reply),
        FirstOf3::TimeReached(reached) => {}
    }
    match ctx
        .wait_all_or_signal(
            (ChangeOf::end(&task_run), ChangeOf::state(&run)),
            EndRequest::arrival(),
            Duration::from_secs(60),
        )
        .await
    {
        FirstOf2::First((task_end, run_state)) => {
            change_of_end(task_end);
            change_of_state(run_state);
        }
        FirstOf2::Second(_req) => {}
        FirstOf2::TimeReached(_reached) => {}
    }
    let token = horsies::ChangeToken::parse("t").unwrap_or_else(|_| unreachable!());
    match ctx
        .wait_first(
            (
                ChangeOf::state_after(&run, token.clone()),
                ChangeOf::published(&run, STAGE),
                ChangeOf::published_after(&run, STAGE, token),
            ),
            Duration::from_secs(1),
        )
        .await
    {
        FirstOf3::First(state) => change_of_after(state),
        FirstOf3::Second(published) => change_of_published(published),
        FirstOf3::Third(published) => change_of_published_after(published),
        FirstOf3::TimeReached(reached) => {}
    }
    ctx.sleep(Duration::from_secs(60)).await;
    let price: Result<i64, horsies::InvalidCall> = ctx.record(|| 42_i64).await;
    let (now, id, patched, left) = (
        ctx.now().await,
        ctx.new_id().await,
        ctx.patch_applies(NEW_PRICING).await,
        ctx.segment_steps_left(),
    );
    let _ = (ctx.origin(), ctx.root_origin(), price);
    match ctx
        .cancel(&task_run, CancelScope::OnlyIfNotRunning, "stop")
        .await
    {
        Ok(applied) => {}
        Err(refusal) => {
            refusals!(refusal, RecordedCommandError::{RunAlreadyEnded, Command, CommandOnOwnRun, Refused})
        }
    }
    let _ = (
        ctx.cancel(&run, RunningSteps::StopRunningSteps, "stop")
            .await,
        ctx.pause(&run, "pause").await,
        ctx.resume(&run, "resume").await,
        ctx.fail(&run, RunningSteps::StopRunningSteps, "fail").await,
        ctx.request_end(&run, Duration::from_secs(60), "end").await,
        ctx.move_to_version(&run, 2, "move").await,
    );
    let quarantine = QuarantineId::parse("q").unwrap_or_else(|_| unreachable!());
    let _: Result<_, RecordedCommandError<UnblockRefusal>> =
        ctx.unblock(&run, &quarantine, "fixed").await;
    let members = (
        APPROVAL_OF_ORDER.arrival_matching(&order.account),
        EndRequest::arrival(),
    );
    match ctx.wait_first(members, Duration::from_secs(60)).await {
        FirstOf2::First(approval) => {
            let _: &Approval = &approval.payload;
            match ctx.reply(&approval, Ack { accepted: true }).await {
                Ok(()) => {}
                Err(already) => {
                    let _ = already.replied_at;
                }
            }
            WorkflowResult::Completed(Receipt {
                id: "r".to_string(),
            })
        }
        FirstOf2::Second(request) => request.end_run_cancelled(),
        FirstOf2::TimeReached(reached) => match ctx.new_segment::<Fulfill>(order) {
            Ok(seg) => WorkflowResult::NewSegment(seg),
            Err(open) => WorkflowResult::Failed(OrderError::Rejected(format!("{open}"))),
        },
    }
}

/// Every arity of `wait_first` (1 to 8, the arity bound) and of `wait_all`.
pub async fn arities(ctx: WorkflowContext, until: DateTime<Utc>, order: Order) {
    let one: FirstOf1<SignalReceived<Approval, Ack>> =
        ctx.wait_first((APPROVAL.arrival(),), until).await;
    let a = || NUDGE.arrival();
    let two: FirstOf2<_, _> = ctx.wait_first((a(), EndRequest::arrival()), until).await;
    let three: FirstOf3<_, _, _> = ctx.wait_first((a(), a(), a()), until).await;
    let four: FirstOf4<_, _, _, _> = ctx.wait_first((a(), a(), a(), a()), until).await;
    let five: FirstOf5<_, _, _, _, _> = ctx.wait_first((a(), a(), a(), a(), a()), until).await;
    let six: FirstOf6<_, _, _, _, _, _> =
        ctx.wait_first((a(), a(), a(), a(), a(), a()), until).await;
    let seven: FirstOf7<_, _, _, _, _, _, _> = ctx
        .wait_first((a(), a(), a(), a(), a(), a(), a()), until)
        .await;
    match ctx
        .wait_first(
            (a(), a(), a(), a(), a(), a(), a(), EndRequest::arrival()),
            until,
        )
        .await
    {
        FirstOf8::First(nudge)
        | FirstOf8::Second(nudge)
        | FirstOf8::Third(nudge)
        | FirstOf8::Fourth(nudge) => {
            let _: Nudge = nudge.payload;
        }
        FirstOf8::Fifth(nudge) | FirstOf8::Sixth(nudge) | FirstOf8::Seventh(nudge) => {}
        FirstOf8::Eighth(request) => {}
        FirstOf8::TimeReached(reached) => {}
    }
    let p = ctx.start_step(Charge::step_call(order)).await;
    let _ = ctx.wait_all((p.clone(),)).await;
    let _ = ctx
        .wait_all((
            p.clone(),
            p.clone(),
            p.clone(),
            p.clone(),
            p.clone(),
            p.clone(),
            p.clone(),
            p,
        ))
        .await;
}

pub fn build_batch(g: &mut GraphBuilder, input: Vec<Order>) -> GraphEnd<Receipt> {
    let charges: Vec<_> = input
        .iter()
        .enumerate()
        .map(|(i, order)| g.task(format!("charge_{i}"), Charge::node_call(order.clone())))
        .collect();
    let quorum = g.join("quorum", QuorumOf::new(1).all_completed(&charges));
    let outcomes: Vec<NodeOutcome<Receipt, ChargeError>> = outcomes_of(&charges);
    let values: Vec<Receipt> = values_of(&charges);
    let child = g.child(
        "child",
        Fulfill::child_call(Order {
            account: "c".to_string(),
            cents: 1,
        }),
    );
    let late_child = g.child_after(
        "late_child",
        Fulfill::child_call(Order {
            account: "d".to_string(),
            cents: 1,
        }),
        AllOf::new().completed(&quorum),
    );
    let approval = g.signal_wait(
        "approval",
        NUDGE_OF_BATCH.arrival_matching("batch"),
        Duration::from_secs(3_600),
    );
    let late_approval = g.signal_wait_after(
        "late_approval",
        NUDGE.arrival(),
        Duration::from_secs(60),
        AnyOf::new().ended(&child),
    );
    let nap = g.sleep("nap", Duration::from_secs(60));
    let late_nap = g.sleep_after(
        "late_nap",
        Duration::from_secs(60),
        AllOf::new().completed(&nap),
    );
    let first = match charges.first() {
        Some(node) => node.value(),
        None => Receipt {
            id: approval.value().text,
        },
    };
    let join: Join = AllOf::new()
        .completed(&quorum)
        .all_ended(&charges)
        .join(AnyOf::new().all_completed(&charges))
        .into();
    let notify = g.task_after("notify", Notify::node_call(Nudge { text: first.id }), join);
    let last = g.task_after(
        "last",
        Charge::node_call(Order {
            account: "a".to_string(),
            cents: 1,
        }),
        AllOf::new()
            .ended(&notify)
            .ended(&late_child)
            .ended(&late_approval)
            .ended(&late_nap),
    );
    g.publish_as(&last, RECEIPT_VALUE);
    match child.outcome() {
        NodeOutcome::Completed(receipt) => {}
        NodeOutcome::Failed(ChildError::Failed(OrderError::Rejected(reason))) => {}
        NodeOutcome::Failed(ChildError::EndJoinNotMet(not_met)) => {}
        NodeOutcome::BuiltInFailure(failure) => {}
        NodeOutcome::Cancelled(cancelled) => {}
        NodeOutcome::DeadlinePassed(passed) => {}
        NodeOutcome::NodeSkipped(skipped) => {}
    }
    let _ = (g.origin(), g.root_origin(), late_child.value());
    g.end(&last, AllOf::new().completed(&last).completed(&notify))
}

pub fn hook_inputs(
    run_hook: RunEndHookInput<Order, Receipt, OrderError>,
    step_hook: StepEndHookInput<Order, Receipt, ChargeError>,
    graph_hook: RunEndHookInput<Vec<Order>, Receipt, NoError>,
) -> (RunEndKind, StepEndKind, RunEndKind) {
    child_ended(run_hook.end.clone());
    let _ = (
        run_hook.run.id(),
        &run_hook.input,
        step_hook.run.to_text(),
        step_hook.step,
        &step_hook.input,
    );
    (
        run_hook.end_kind(),
        step_hook.end_kind(),
        graph_hook.end_kind(),
    )
}

#[allow(unused_imports)]
use {CommandNotAllowedInState as _, Graph as _};
