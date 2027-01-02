//! Calls inside a worker: a task attempt and its no-wait app, the durable context, wait members, a graph builder and end
//! hook inputs.

use std::time::Duration;

use perennial::*;

use perennial::sets::*;

use crate::app_calls::origin_text;
use crate::fixtures::*;
use crate::{read, read_reason};

fn once(key: &str) -> Once {
    Once::keep(key, Duration::from_secs(60))
}

fn nudge() -> Nudge {
    Nudge {
        text: "x".to_owned(),
    }
}

/// The facts and the calls of a task attempt.
pub async fn attempt_calls(attempt: &Attempt) -> Result<String, AttemptStop<NoError>> {
    attempt.output().write(b"line\n").await;
    attempt.publish(PROGRESS, 50).await;
    match attempt.read_published(PROGRESS).await {
        Ok(PublishedReadAnswer::Published(percent)) => read(percent),
        Ok(PublishedReadAnswer::NotPublishedYet) => {}
        Err(reason) => {
            reasons!(reason, AttemptReadReason::{ValueErased, InvalidCall, DeployError, TransientError})
        }
    }
    match attempt.spawn("side work", async { 1_u8 }) {
        Ok(handle) => read(handle.await.ok()),
        Err(SpawnRefused::AttemptEnded) => {}
        Err(SpawnRefused::TooMuchWork { bound }) => read(bound),
    }
    match attempt.stop_request() {
        StopRequestAnswer::StopRequested(stop) => return Err(stop.into()),
        StopRequestAnswer::NoStopRequest => {}
    }
    let worker = match attempt.worker() {
        AttemptWorker::Worker(id) => id.to_string(),
        AttemptWorker::RanOnTestRuntime => "test runtime".to_owned(),
    };
    let known = (attempt.run_id(), attempt.number(), attempt.fencing_token());
    let origins = (
        origin_text(attempt.origin()),
        origin_text(attempt.root_origin()),
    );
    Ok(format!(
        "{} {worker} {known:?} {origins:?}",
        attempt.operation_key()
    ))
}

/// The wait of a task body for its stop request, and the end of the attempt that follows it.
pub async fn attempt_stop(attempt: &Attempt) -> AttemptStop<NoError> {
    let stop = attempt.wait_stop_request().await;
    read((stop.cause, stop.requested_at));
    stop.into()
}

/// The writes of the no-wait app that make runs. A keyed write may return its `Maybe…` from the body.
pub async fn no_wait_new_runs(attempt: &Attempt, order: Order) -> Result<(), AttemptStop<NoError>> {
    let app = attempt.app();
    match app.send(Charge::call(order.clone())).await {
        SendOutcome::Sent(sent) => read(sent.run),
        SendOutcome::NotSent(reason) => {
            reasons!(reason, NoWaitSendReason::{InvalidCall, RunLimitFull, AttemptLostClaim, DeployError, TransientError})
        }
        SendOutcome::MaybeSent(maybe) => match app.repeat(maybe).await {
            SendOutcome::Sent(sent) => read(sent.run),
            SendOutcome::NotSent(reason) => {
                reasons!(reason, NoWaitRepeatSendReason::{RepeatRefusedFirstCallNotCommitted, RunLimitFull, AttemptLostClaim, InvalidCall, DeployError})
            }
            SendOutcome::MaybeSent(maybe) => read_reason(&maybe.reason),
        },
    }
    match app.send_keyed(Charge::call(order.clone()), once("k")).await {
        KeyedSendOutcome::Sent(sent) => read(sent.run),
        KeyedSendOutcome::AlreadySent(already) => read(already.run),
        KeyedSendOutcome::KeyConflict(conflict) => read(conflict.run),
        KeyedSendOutcome::NotSent(reason) => {
            reasons!(reason, NoWaitKeyedSendReason::{InvalidCall, RunLimitFull, AttemptLostClaim, DeployError, TransientError})
        }
        KeyedSendOutcome::MaybeKeyedSent(maybe) => return Err(maybe.into()),
    }
    match app.send_batch(vec![Charge::call(order.clone())]).await {
        BatchSendOutcome::BatchSent(sent) => read(sent.answers),
        BatchSendOutcome::NotSent(reason) => {
            reasons!(reason, NoWaitBatchSendReason::{BatchItemRefused, BatchItemRunLimitFull, AttemptLostClaim, InvalidCall, DeployError, TransientError})
        }
        BatchSendOutcome::MaybeBatchSent(maybe) => {
            if let BatchSendOutcome::NotSent(reason) = app.repeat(maybe).await {
                reasons!(reason, NoWaitRepeatBatchSendReason::{RepeatRefusedFirstCallNotCommitted, BatchItemRefused, BatchItemRunLimitFull, AttemptLostClaim, InvalidCall, DeployError});
            }
        }
    }
    let items = vec![(Charge::call(order.clone()), once("i"))];
    if let KeyedBatchSendOutcome::NotSent(reason) = app.send_batch_keyed(items).await {
        reasons!(reason, NoWaitKeyedBatchSendReason::{BatchItemRefused, BatchItemKeyConflict, BatchItemRunLimitFull, AttemptLostClaim, InvalidCall, DeployError, TransientError});
    }
    match app.start(Fulfill::call(order.clone())).await {
        StartOutcome::Started(started) => read(started.run),
        StartOutcome::NotStarted(reason) => {
            reasons!(reason, NoWaitStartReason::{InvalidCall, RunLimitFull, AttemptLostClaim, DeployError, TransientError})
        }
        StartOutcome::MaybeStarted(maybe) => {
            if let StartOutcome::NotStarted(reason) = app.repeat(maybe).await {
                reasons!(reason, NoWaitRepeatStartReason::{RepeatRefusedFirstCallNotCommitted, RunLimitFull, AttemptLostClaim, InvalidCall, DeployError});
            }
        }
    }
    let keyed = app
        .start_keyed(Fulfill::call(order.clone()), once("s"))
        .await;
    if let KeyedStartOutcome::NotStarted(reason) = keyed {
        reasons!(reason, NoWaitKeyedStartReason::{InvalidCall, RunLimitFull, AttemptLostClaim, DeployError, TransientError});
    }
    match app.start_batch(vec![Fulfill::call(order.clone())]).await {
        BatchStartOutcome::BatchStarted(started) => read(started.answers),
        BatchStartOutcome::NotStarted(reason) => {
            reasons!(reason, NoWaitBatchStartReason::{BatchItemRefused, BatchItemRunLimitFull, AttemptLostClaim, InvalidCall, DeployError, TransientError})
        }
        BatchStartOutcome::MaybeBatchStarted(maybe) => {
            if let BatchStartOutcome::NotStarted(reason) = app.repeat(maybe).await {
                reasons!(reason, NoWaitRepeatBatchStartReason::{RepeatRefusedFirstCallNotCommitted, BatchItemRefused, BatchItemRunLimitFull, AttemptLostClaim, InvalidCall, DeployError});
            }
        }
    }
    let items = vec![(Fulfill::call(order), once("b"))];
    if let KeyedBatchStartOutcome::NotStarted(reason) = app.start_batch_keyed(items).await {
        reasons!(reason, NoWaitKeyedBatchStartReason::{BatchItemRefused, BatchItemKeyConflict, BatchItemRunLimitFull, AttemptLostClaim, InvalidCall, DeployError, TransientError});
    }
    Ok(())
}

/// The signals, the commands and the reads of the no-wait app.
pub async fn no_wait_other_calls(
    attempt: &Attempt,
    order: Order,
    task_run: TaskRunRef<Order, Receipt, ChargeError>,
    run: DurableRunRef<Order, Receipt, OrderError>,
    quarantine: QuarantineId,
) {
    let app = attempt.app();
    match app.signal(&run, NUDGE.with(nudge())).await {
        SignalOutcome::Signaled(signaled) => read(signaled.run_id),
        SignalOutcome::NotSignaled(reason) => {
            reasons!(reason, NoWaitSignalReason::{RunNotFound, RunDroppedByRetention, RunDroppedOutsideRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, RunAlreadyEnded, SignalRefusedWorkflowRunEnding, SignalBufferFull, SignalDedupKeyConflict, AttemptLostClaim, InvalidCall, DeployError, TransientError})
        }
        SignalOutcome::MaybeSignaled(maybe) => {
            if let SignalOutcome::NotSignaled(reason) = app.repeat(maybe).await {
                reasons!(reason, NoWaitRepeatSignalReason::{RepeatRefusedFirstCallNotCommitted, RunNotFound, RunDroppedByRetention, RunDroppedOutsideRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, RunAlreadyEnded, SignalRefusedWorkflowRunEnding, SignalBufferFull, SignalDedupKeyConflict, AttemptLostClaim, InvalidCall, DeployError});
            }
        }
    }
    let answer = app
        .signal_or_start(Fulfill::call(order.clone()), once("r"), NUDGE.with(nudge()))
        .await;
    if let SignalOrStartOutcome::MaybeSignaledOrStarted(maybe) = answer {
        if let SignalOrStartOutcome::NotSignaledOrStarted(reason) = app.repeat(maybe).await {
            reasons!(reason, NoWaitRepeatSignalOrStartReason::{RepeatRefusedFirstCallNotCommitted, KeyRunEnding, KeyRunEndedInsideWindow, KeyRunEndedKeyKeptForever, RunLimitFull, SignalBufferFull, SignalDedupKeyConflict, AttemptLostClaim, InvalidCall, DeployError});
        }
    }
    let signal = NUDGE.with(nudge()).dedup_key("n-1");
    let answer = app
        .signal_or_start(Fulfill::call(order), once("o"), signal)
        .await;
    if let SignalOrStartOutcome::NotSignaledOrStarted(reason) = answer {
        reasons!(reason, NoWaitSignalOrStartReason::{KeyRunEnding, KeyRunEndedInsideWindow, KeyRunEndedKeyKeptForever, RunLimitFull, SignalBufferFull, SignalDedupKeyConflict, AttemptLostClaim, InvalidCall, DeployError, TransientError});
    }
    let cancel = app
        .cancel(&task_run, CancelScope::StopIfRunning, "stop")
        .await;
    if let CommandOutcome::NotApplied(reason) = cancel {
        reasons!(reason, NoWaitTaskCancelReason::{CancelRefusedTaskRunning, TaskRunIsStepOfWorkflowRun, CommandOnOwnRun, AttemptLostClaim, RunAlreadyEnded, RunNotFound, RunDroppedByRetention, RunDroppedOutsideRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, InvalidCall, DeployError, TransientError});
    }
    let _cancelled = app
        .cancel(&run, RunningSteps::LetRunningStepsFinish, "stop")
        .await;
    if let CommandOutcome::NotApplied(reason) = app.pause(&run, "pause").await {
        reasons!(reason, NoWaitWorkflowCommandReason::{CommandNotAllowedInState, CommandOnOwnRun, AttemptLostClaim, RunAlreadyEnded, RunNotFound, RunDroppedByRetention, RunDroppedOutsideRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, InvalidCall, DeployError, TransientError});
    }
    let _resumed = app.resume(&run, "resume").await;
    let _failed = app.fail(&run, RunningSteps::StopRunningSteps, "fail").await;
    if let CommandOutcome::NotApplied(reason) = app.unblock(&run, &quarantine, "fixed").await {
        reasons!(reason, NoWaitUnblockReason::{CommandNotAllowedInState, NotQuarantined, QuarantineNotCurrent, CommandOnOwnRun, AttemptLostClaim, RunAlreadyEnded, RunNotFound, RunDroppedByRetention, RunDroppedOutsideRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, InvalidCall, DeployError, TransientError});
    }
    let end = app.request_end(&run, Duration::from_secs(60), "end").await;
    if let RequestEndOutcome::NotApplied(reason) = end {
        reasons!(reason, NoWaitRequestEndReason::{CommandNotAllowedInState, CommandOnOwnRun, AttemptLostClaim, RunAlreadyEnded, RunNotFound, RunDroppedByRetention, RunDroppedOutsideRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, InvalidCall, DeployError, TransientError});
    }
    if let VersionMoveOutcome::NotApplied(reason) = app.move_to_version(&run, 2, "move").await {
        reasons!(reason, NoWaitVersionMoveReason::{CommandNotAllowedInState, VersionMoveChangesRunLimit, VersionMoveDropsBufferedSignal, CommandOnOwnRun, AttemptLostClaim, RunAlreadyEnded, RunNotFound, RunDroppedByRetention, RunDroppedOutsideRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, InvalidCall, DeployError, TransientError});
    }
    let _facts = app.state(&run).await;
    let _found = app.workflow_run(run.id()).await;
    let _percent = app.published(&task_run, PROGRESS).await;
}

/// The step calls of a durable body.
pub async fn step_calls(ctx: &WorkflowContext, order: Order) -> Result<(), RunStop<OrderError>> {
    let hook = || EndHook::task(ChargeStepEnded::definition(), Some(Duration::from_secs(60)));
    step_ended(ctx.run_step(Charge::step_call(order.clone())).await);
    step_ended(
        ctx.run_step_with_end_hooks(Charge::step_call(order.clone()), [hook()])
            .await,
    );
    let first = ctx.start_step(Charge::step_call(order.clone())).await;
    let hooked = ctx
        .start_step_with_end_hooks(Charge::step_call(order.clone()), [hook()])
        .await;
    let many = ctx
        .start_steps(vec![Charge::step_call(order.clone())])
        .await;
    let calls = vec![(Charge::step_call(order.clone()), vec![hook()])];
    let many_hooked = ctx.start_steps_with_end_hooks(calls).await;
    step_ended(
        ctx.run_inline_step(Charge::inline_call(order.clone()))
            .await,
    );
    let inline = Charge::inline_call(order.clone());
    step_ended(ctx.run_inline_step_with_end_hooks(inline, [hook()]).await);
    let _rows: u64 = ctx.run_database_step(Ledger::call(order.clone())).await?;
    let no_hooks: Vec<EndHook<StepEndHookInput<Order, u64, NoError>>> = Vec::new();
    let _hooked_rows = ctx
        .run_database_step_with_end_hooks(Ledger::call(order), no_hooks)
        .await;
    let (first, hooked) = ctx.wait_all((first, hooked)).await;
    step_ended(first);
    step_ended(hooked);
    for outcome in ctx.wait_all_list(many).await {
        step_ended(outcome);
    }
    ctx.stop_steps_list(many_hooked).await;
    Ok(())
}

fn step_ended(outcome: StepOutcome<Receipt, ChargeError>) {
    match outcome {
        Ok(receipt) => read(receipt.id),
        Err(StepError::Failed(ChargeError::CardDeclined { code })) => read(code),
        Err(StepError::Failed(ChargeError::GatewayTimeout)) => {}
        Err(StepError::NotCompleted(end)) => {
            reasons!(end.reason, StepEndReason::{BuiltInFailure, FailedOutcomeReturned, Cancelled, DeadlinePassed})
        }
    }
}

/// The child calls of a durable body.
pub async fn child_calls(ctx: &WorkflowContext, order: Order) {
    match ctx.run_child(Fulfill::child_call(order.clone())).await {
        Ok(receipt) => read(receipt.id),
        Err(StepError::Failed(OrderError::Rejected(why))) => read(why),
        Err(StepError::NotCompleted(end)) => {
            reasons!(end.reason, DurableChildEndReason::{BuiltInFailure, FailedOutcomeReturned, Cancelled, DeadlinePassed})
        }
    }
    match ctx.run_child(Batch::child_call(vec![order.clone()])).await {
        Ok(receipt) => read(receipt.id),
        Err(StepError::Failed(never)) => match never {},
        Err(StepError::NotCompleted(end)) => {
            reasons!(end.reason, GraphChildEndReason::{BuiltInFailure, FailedOutcomeReturned, Cancelled, DeadlinePassed, EndJoinNotMet})
        }
    }
    let _hooked = ctx
        .run_child_with_end_hooks(Fulfill::child_call(order.clone()), [])
        .await;
    let child = ctx
        .start_child(Fulfill::child_call(order.clone()), ChildAtParentEnd::Cancel)
        .await;
    let _run: &DurableRunRef<Order, Receipt, OrderError> = &child.run;
    let kept = ChildAtParentEnd::KeepRunning;
    let other = ctx
        .start_child_with_end_hooks(Fulfill::child_call(order), kept, [])
        .await;
    let _ended = ctx.wait_all((child,)).await;
    ctx.stop_steps((other,)).await;
}

/// The recorded writes of a durable body: each gives a certain answer.
pub async fn recorded_writes(
    ctx: &WorkflowContext,
    order: Order,
    task_run: TaskRunRef<Order, Receipt, ChargeError>,
    run: DurableRunRef<Order, Receipt, OrderError>,
    quarantine: QuarantineId,
) -> Result<(), RunStop<OrderError>> {
    match ctx.send(Charge::call(order.clone())).await {
        Ok(sent) => read(sent.run),
        Err(reason) => reasons!(reason, RecordedNewRunReason::{InvalidCall, RunLimitFull}),
    }
    match ctx.send_keyed(Charge::call(order.clone()), once("k")).await {
        Ok(KeyedSent::Sent(sent)) => read(sent.run),
        Ok(KeyedSent::AlreadySent(already)) => read(already.run),
        Ok(KeyedSent::KeyConflict(conflict)) => read(conflict.run),
        Err(reason) => reasons!(reason, RecordedKeyedNewRunReason::{InvalidCall, RunLimitFull}),
    }
    let started = ctx.start(Fulfill::call(order.clone())).await?;
    read(started.run);
    match ctx
        .start_keyed(Fulfill::call(order.clone()), once("s"))
        .await?
    {
        KeyedStarted::Started(started) => read(started.run),
        KeyedStarted::AlreadyStarted(already) => read(already.run),
        KeyedStarted::KeyConflict(conflict) => read(conflict.run),
    }
    match ctx.signal(&run, NUDGE.with(nudge())).await {
        Ok(signaled) => read(signaled.run_id),
        Err(reason) => {
            reasons!(reason, RecordedSignalReason::{RunNotFound, RunDroppedByRetention, RunDroppedOutsideRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, RunAlreadyEnded, SignalRefusedWorkflowRunEnding, SignalBufferFull, SignalDedupKeyConflict, InvalidCall})
        }
    }
    let start = Fulfill::call(order);
    match ctx
        .signal_or_start(start, once("o"), NUDGE.with(nudge()))
        .await
    {
        Ok(SignaledOrStarted::SignaledOpenRun(signaled)) => read(signaled.run),
        Ok(SignaledOrStarted::StartedWithSignal(started)) => read(started.run),
        Err(reason) => {
            reasons!(reason, RecordedSignalOrStartReason::{KeyRunEnding, KeyRunEndedInsideWindow, KeyRunEndedKeyKeptForever, RunLimitFull, SignalBufferFull, SignalDedupKeyConflict, InvalidCall})
        }
    }
    match ctx
        .cancel(&task_run, CancelScope::StopIfRunning, "stop")
        .await
    {
        Ok(CommandApplied::Applied { applied_at }) => read(applied_at),
        Ok(CommandApplied::AlreadyInTargetState) => {}
        Err(reason) => {
            reasons!(reason, RecordedTaskCancelReason::{CancelRefusedTaskRunning, TaskRunIsStepOfWorkflowRun, CommandOnOwnRun, RunAlreadyEnded, RunNotFound, RunDroppedByRetention, RunDroppedOutsideRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, InvalidCall})
        }
    }
    let _cancelled = ctx
        .cancel(&run, RunningSteps::LetRunningStepsFinish, "stop")
        .await?;
    if let Err(reason) = ctx.pause(&run, "pause").await {
        reasons!(reason, RecordedWorkflowCommandReason::{CommandNotAllowedInState, CommandOnOwnRun, RunAlreadyEnded, RunNotFound, RunDroppedByRetention, RunDroppedOutsideRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, InvalidCall});
    }
    let _resumed = ctx.resume(&run, "resume").await?;
    let _failed = ctx
        .fail(&run, RunningSteps::StopRunningSteps, "fail")
        .await?;
    if let Err(reason) = ctx.unblock(&run, &quarantine, "fixed").await {
        reasons!(reason, RecordedUnblockReason::{CommandNotAllowedInState, NotQuarantined, QuarantineNotCurrent, CommandOnOwnRun, RunAlreadyEnded, RunNotFound, RunDroppedByRetention, RunDroppedOutsideRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, InvalidCall});
    }
    match ctx.request_end(&run, Duration::from_secs(60), "end").await {
        Ok(
            EndRequestAnswer::EndRequestRecorded { window_ends_at }
            | EndRequestAnswer::EarlierEndRequestKept { window_ends_at },
        ) => read(window_ends_at),
        Err(reason) => {
            reasons!(reason, RecordedRequestEndReason::{CommandNotAllowedInState, CommandOnOwnRun, RunAlreadyEnded, RunNotFound, RunDroppedByRetention, RunDroppedOutsideRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, InvalidCall})
        }
    }
    match ctx.move_to_version(&run, 2, "move").await {
        Ok(moved) => read(moved.version),
        Err(reason) => {
            reasons!(reason, RecordedVersionMoveReason::{CommandNotAllowedInState, VersionMoveChangesRunLimit, VersionMoveDropsBufferedSignal, CommandOnOwnRun, RunAlreadyEnded, RunNotFound, RunDroppedByRetention, RunDroppedOutsideRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, DeployError, InvalidCall})
        }
    }
    Ok(())
}

/// The recorded reads and values of a durable body.
pub async fn recorded_values(
    ctx: &WorkflowContext,
    run: DurableRunRef<Order, Receipt, OrderError>,
) -> Result<String, RunStop<OrderError>> {
    match ctx.state(&run).await {
        Ok(facts) => read(facts.state),
        Err(reason) => {
            reasons!(reason, RecordedReadReason::{RunNotFound, RunDroppedByRetention, RunDroppedOutsideRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, InvalidCall})
        }
    }
    match ctx.published(&run, STAGE).await {
        Ok(PublishedReadAnswer::Published(stage)) => read(stage),
        Ok(PublishedReadAnswer::NotPublishedYet) => {}
        Err(reason) => {
            reasons!(reason, RecordedPublishedReadReason::{RunNotFound, RunDroppedByRetention, RunDroppedOutsideRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, ValueErased, InvalidCall})
        }
    }
    ctx.publish(STAGE, "packing".to_owned()).await;
    ctx.sleep(Duration::from_secs(1)).await;
    let seven: u32 = ctx.record(|| 7).await?;
    let now = ctx.now().await;
    let id = ctx.new_id().await;
    let applies = ctx.patch_applies(NEW_PRICING).await;
    let origins = (origin_text(ctx.origin()), origin_text(ctx.root_origin()));
    let left = ctx.segment_steps_left();
    Ok(format!("{seven} {now} {id} {applies} {origins:?} {left}"))
}

/// A new segment of the durable function, or the stop of the body with the reason why there is none.
pub fn roll_over(ctx: &WorkflowContext, order: Order) -> RunStop<OrderError> {
    match ctx.new_segment::<Fulfill>(order) {
        Ok(segment) => segment.into(),
        Err(reason) => {
            reasons!(reason.clone(), NewSegmentReason::{NewSegmentWithOpenSteps, InvalidCall});
            RunStop::from(reason)
        }
    }
}

/// The waits of a durable body on signals.
pub async fn signal_waits(ctx: &WorkflowContext) -> Result<(), RunStop<OrderError>> {
    let until = Duration::from_secs(60);
    match ctx.wait(APPROVAL.arrival(), until).await {
        BoundedWaitAnswer::Member(received) => {
            read((received.match_key.clone(), received.sent_at));
            ctx.reply(&received, Ack { accepted: true }).await;
        }
        BoundedWaitAnswer::TimeReached(reached) => read(reached.reached_at),
    }
    wait_first!(ctx, until = until, {
        approval = APPROVAL_OF_ORDER.arrival_matching("a") => read(approval.payload.approved),
        end = EndRequest::arrival() => {
            read((end.requested_at, end.window_ends_at, end.reason.clone()));
            return Err(end.end_run_cancelled());
        },
        timeout(reached) => read(reached.reached_at),
    });
    match ctx.wait_first_list(vec![NUDGE.arrival()], until).await {
        FirstOfList::First { index, answer } => read((index, answer.payload.text)),
        FirstOfList::TimeReached(_) => {}
    }
    Ok(())
}

/// The waits of a durable body on steps, with a time bound or an early signal.
pub async fn step_waits(ctx: &WorkflowContext, order: Order) {
    let until = Duration::from_secs(60);
    let call = || Charge::step_call(order.clone());
    let one = ctx.start_step(call()).await;
    let two = ctx.start_step(call()).await;
    match ctx.wait_all_until((one, two), until).await {
        BoundedWaitAnswer::Member((one, two)) => {
            step_ended(one);
            step_ended(two);
        }
        BoundedWaitAnswer::TimeReached(_) => {}
    }
    let one = ctx.start_step(call()).await;
    match ctx.wait_all_or_signal((one,), NUDGE.arrival(), until).await {
        FirstOf2::First((one,)) => step_ended(one),
        FirstOf2::Second(received) => read(received.payload.text),
        FirstOf2::TimeReached(_) => {}
    }
    let many = ctx.start_steps(vec![call()]).await;
    if let BoundedWaitAnswer::Member(outcomes) = ctx.wait_all_list_until(many, until).await {
        outcomes.into_iter().for_each(step_ended);
    }
    let many = ctx.start_steps(vec![call()]).await;
    let early = (NUDGE.arrival(), EndRequest::arrival());
    match ctx.wait_all_list_or_signal(many, early, until).await {
        FirstOf3::First(outcomes) => outcomes.into_iter().for_each(step_ended),
        FirstOf3::Second(received) => read(received.payload.text),
        FirstOf3::Third(end) => read(end.reason),
        FirstOf3::TimeReached(_) => {}
    }
    let one = ctx.start_step(call()).await;
    wait_first!(ctx, until = until, unfinished = Unfinished::Stop, {
        ended = one => step_ended(ended),
        nudge = NUDGE.arrival() => read(nudge.payload.text),
        timeout => {},
    });
    let one = ctx.start_step(call()).await;
    match ctx.unfinished(Unfinished::Stop).wait(one, until).await {
        BoundedWaitAnswer::Member(ended) => step_ended(ended),
        BoundedWaitAnswer::TimeReached(_) => {}
    }
    let many = ctx.start_steps(vec![call()]).await;
    let _first = ctx
        .unfinished(Unfinished::Stop)
        .wait_first_list(many, until)
        .await;
}

/// The waits of a durable body on another run: every member of `ChangeOf`.
pub async fn change_waits(
    ctx: &WorkflowContext,
    task_run: TaskRunRef<Order, Receipt, ChargeError>,
    run: DurableRunRef<Order, Receipt, OrderError>,
    token: ChangeToken,
) {
    let until = Duration::from_secs(60);
    if let BoundedWaitAnswer::Member(answer) = ctx.wait(ChangeOf::end(&task_run), until).await {
        match answer {
            Ok(RunEndAnswer::Ended(outcome)) => read(outcome.is_ok()),
            Ok(RunEndAnswer::RunEndedValueTooLarge(large)) => read(large.end),
            Err(reason) => {
                reasons!(reason, ChangeOfTaskEndReason::{WaitTargetRunsInsideWakeUp, ValueErased, RunNotFound, RunDroppedByRetention, RunDroppedOutsideRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, InvalidCall})
            }
        }
    }
    let end = ctx.wait(ChangeOf::end(&run), until).await;
    if let BoundedWaitAnswer::Member(Err(reason)) = end {
        reasons!(reason, ChangeOfWorkflowEndReason::{ValueErased, RunNotFound, RunDroppedByRetention, RunDroppedOutsideRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, InvalidCall});
    }
    let state = ctx.wait(ChangeOf::state(&run), until).await;
    if let BoundedWaitAnswer::Member(Ok(seen)) = state {
        read((seen.value.state, seen.token));
    }
    let after = ctx
        .wait(ChangeOf::state_after(&run, token.clone()), until)
        .await;
    if let BoundedWaitAnswer::Member(Err(reason)) = after {
        reasons!(reason, ChangeOfStateAfterReason::{TokenOfAnotherRun, RunNotFound, RunDroppedByRetention, RunDroppedOutsideRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, InvalidCall});
    }
    let value = ctx.wait(ChangeOf::published(&run, STAGE), until).await;
    if let BoundedWaitAnswer::Member(Err(reason)) = value {
        reasons!(reason, ChangeOfPublishedReason::{WaitTargetRunsInsideWakeUp, ValueErased, RunNotFound, RunDroppedByRetention, RunDroppedOutsideRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, InvalidCall});
    }
    let value = ctx
        .wait(ChangeOf::published_after(&run, STAGE, token), until)
        .await;
    if let BoundedWaitAnswer::Member(Err(reason)) = value {
        reasons!(reason, ChangeOfPublishedAfterReason::{TokenOfAnotherRun, WaitTargetRunsInsideWakeUp, ValueErased, RunNotFound, RunDroppedByRetention, RunDroppedOutsideRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, InvalidCall});
    }
    let Ok(signaled) = ctx
        .signal(&run, APPROVAL.with(Approval { approved: true }))
        .await
    else {
        return;
    };
    if let BoundedWaitAnswer::Member(answer) = ctx.wait(ChangeOf::reply(&signaled), until).await {
        match answer {
            Ok(ReplyAnswer::Replied(ack)) => read(ack.accepted),
            Ok(ReplyAnswer::ReplyNotComing(not_coming)) => read(not_coming.receiver_end),
            Err(reason) => {
                reasons!(reason, ChangeOfReplyReason::{RunNotFound, RunDroppedByRetention, RunDroppedOutsideRetention, RunNotFoundMayStillCommit, ValueErased})
            }
        }
    }
}

/// Every node, join and value of a graph builder.
pub fn graph_calls(g: &mut GraphBuilder, orders: Vec<Order>) -> GraphEnd<Receipt> {
    let order = orders.into_iter().next().unwrap_or(Order {
        account: "a".to_owned(),
        cents: 1,
    });
    let hook = || EndHook::task(ChargeStepEnded::definition(), None);
    let charge = || Charge::node_call(order.clone());
    let until = Duration::from_secs(60);
    let first = g.task("first", charge());
    let hooked = g.task_with_end_hooks("hooked", charge(), [hook()]);
    let after = g.task_after("after", charge(), AllOf::new().completed(&first));
    let any = AnyOf::new().ended(&first).completed(&hooked);
    let after_hooked = g.task_after_with_end_hooks("after_hooked", charge(), any, [hook()]);
    let child = g.child("child", Fulfill::child_call(order.clone()));
    let _child_hooked =
        g.child_with_end_hooks("child_hooked", Fulfill::child_call(order.clone()), []);
    let ended = AllOf::new().ended(&child);
    let child_after = g.child_after("child_after", Fulfill::child_call(order.clone()), ended);
    let ended = AllOf::new().ended(&child);
    let last = Fulfill::child_call(order.clone());
    let _last_child = g.child_after_with_end_hooks("child_last", last, ended, []);
    let nudged = g.signal_wait("nudged", NUDGE.arrival(), until);
    let of_batch = NUDGE_OF_BATCH.arrival_matching("b");
    let nudged_after = g.signal_wait_after(
        "nudged_after",
        of_batch,
        until,
        AllOf::new().completed(&first),
    );
    let pause = g.sleep("pause", until);
    let pause_after = g.sleep_after("pause_after", until, AllOf::new().ended(&pause));
    let work = [first, after];
    let quorum = QuorumOf::new(1).all_completed(&work).all_ended(&work);
    let gate = g.join("gate", quorum);
    g.publish_as(&hooked, LAST_RECEIPT);
    read((outcomes_of(&work), values_of(&work)));
    read((
        nudged.value(),
        nudged.outcome(),
        pause.outcome(),
        gate.outcome(),
    ));
    read((
        child_after.value(),
        child.outcome(),
        pause_after.id().to_owned(),
    ));
    read((origin_text(g.origin()), origin_text(g.root_origin())));
    let all = AllOf::new()
        .completed(&nudged_after)
        .join(AnyOf::new().ended(&gate));
    g.end(&after_hooked, all.completed(&after_hooked))
}

/// A published value that a node of a graph gives.
pub const LAST_RECEIPT: PublishedValue<Receipt> = PublishedValue::new("last_receipt");

/// The values that a node input holds in the task that reads them.
pub fn node_inputs(value: NodeValue<Receipt>, outcome: NodeOutcomeValue<Receipt, ChargeError>) {
    read(value.into_inner().id);
    match outcome.into_inner() {
        NodeOutcome::Completed(receipt) => read(receipt.id),
        NodeOutcome::Failed(error) => read(error.code()),
        NodeOutcome::NotCompleted(end) => {
            reasons!(end.reason, NodeEndReason::{BuiltInFailure, FailedOutcomeReturned, Cancelled, DeadlinePassed, NodeSkipped})
        }
        NodeOutcome::NodeNotEnded(open) => read(open.node),
    }
}

/// The outcome of a node that ran a child graph.
pub fn graph_node_input(outcome: NodeOutcomeValue<Receipt, NoError, GraphNodeEndReason>) {
    match outcome.into_inner() {
        NodeOutcome::Completed(receipt) => read(receipt.id),
        NodeOutcome::Failed(never) => match never {},
        NodeOutcome::NotCompleted(end) => {
            reasons!(end.reason, GraphNodeEndReason::{BuiltInFailure, FailedOutcomeReturned, Cancelled, DeadlinePassed, NodeSkipped, EndJoinNotMet})
        }
        NodeOutcome::NodeNotEnded(open) => read(open.node),
    }
}

/// The inputs of the end hooks, made for a check and read by a hook.
pub fn end_hook_inputs(order: Order, receipt: Receipt) -> (RunEndKind, RunEndKind, StepEndKind) {
    let durable: RunEndHookInput<Order, Receipt, OrderError> =
        RunEndHookInput::for_check(order.clone(), Ok(receipt.clone()));
    let graph: GraphRunEndHookInput<Vec<Order>, Receipt> =
        GraphRunEndHookInput::for_check(vec![order.clone()], Ok(receipt.clone()));
    let step: StepEndHookInput<Order, Receipt, ChargeError> =
        StepEndHookInput::for_check(order, StepEnd::Ended(Ok(receipt)));
    let kinds = (durable.end_kind(), graph.end_kind(), step.end_kind());
    match step.end {
        StepEnd::Ended(outcome) => step_ended(outcome),
        StepEnd::ChildKeptRunning {
            child,
            parent_ended_at,
        } => read((child, parent_ended_at)),
    }
    kinds
}
