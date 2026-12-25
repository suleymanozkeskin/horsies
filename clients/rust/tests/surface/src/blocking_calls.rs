//! The blocking forms: each call has the same result as its async form (tested in full there); these tests check each
//! blocking signature by type, and match the blocking-only answers.

use std::convert::Infallible;
use std::time::Duration;

use chrono::{DateTime, Utc};
use chrono_tz::Tz;
use horsies::{
    BatchItem, BlockingDatabaseStepTask, BlockingTask, CallAnswer, CallAnswerError, CancelScope,
    ChildAtParentEnd, CommandApplied, CommandError, CommandNotAllowedInState, Config, Database,
    DurableFunction, EndRequest, FeedStart, FirstOf2, InfrastructureRefusal, KeyedSendError,
    LimitKey, Once, PageRequest, QuarantineId, ReadRefusal, RecordedCallError,
    RecordedCommandError, Retention, RunFilter, RunningSteps, SchedulePattern, SendError, Sent,
    StateWaitError, StepError, Task, TaskRunRef, TransactionCallError, ValueReadError, WorkerId,
    WorkflowResult, WorkflowRunRef, WorkflowRunStateCode, blocking,
};

use crate::definition_calls::registry;
use crate::fixtures::*;

pub fn blocking_client(
    url: &str,
    order: Order,
    task_run: TaskRunRef<Order, Receipt, ChargeError>,
    workflow_run: WorkflowRunRef<Order, Receipt, OrderError>,
    quarantine: QuarantineId,
    at: DateTime<Utc>,
    worker: WorkerId,
) {
    let app =
        match blocking::Client::create(registry(order.clone()), Config::new(Database::new(url))) {
            Ok(app) => app,
            Err(invalid) => return,
        };
    let sent: Result<
        Sent<TaskRunRef<Order, Receipt, ChargeError>>,
        SendError<Sent<TaskRunRef<Order, Receipt, ChargeError>>>,
    > = app.send(Charge::call(order.clone()));
    let keyed: Result<_, KeyedSendError<_>> =
        app.send_keyed(Charge::call(order.clone()), Once::new("k", Duration::ZERO));
    let _ = (
        app.start(Fulfill::call(order.clone())),
        app.start_keyed(Fulfill::call(order.clone()), Once::new("k", Duration::ZERO)),
    );
    let _ = (
        app.send_batch(vec![BatchItem::new(Charge::call(order.clone()))]),
        app.start_batch(vec![BatchItem::new(Fulfill::call(order.clone()))]),
    );
    let _ = app.signal(
        &workflow_run,
        NUDGE.with(Nudge {
            text: "x".to_string(),
        }),
    );
    let _ = app.signal_or_start(
        Fulfill::call(order.clone()),
        Once::new("s", Duration::ZERO),
        NUDGE.with(Nudge {
            text: "y".to_string(),
        }),
    );
    let _ = (
        app.rerun(&task_run, "again"),
        app.rerun_keyed(&workflow_run, Once::new("r", Duration::ZERO), "again"),
    );
    if let Err(SendError::OutcomeUnknown(lost)) = sent {
        let _ = app.repeat(lost);
    }
    let _ = app.run_for_key(Charge::definition(), "k");
    let mut connection = BlockingTestConnection;
    {
        let mut tx = app.transaction(&mut connection);
        let _ = tx.connection();
        let written: Result<Sent<_>, TransactionCallError> =
            tx.now().send(Charge::call(order.clone()));
        let _ = (
            tx.after_commit()
                .send_keyed(Charge::call(order.clone()), Once::new("t", Duration::ZERO)),
            tx.after_commit().start(Fulfill::call(order.clone())),
        );
        let _ = (
            tx.after_commit().signal(
                &workflow_run,
                NUDGE.with(Nudge {
                    text: "z".to_string(),
                }),
            ),
            tx.after_commit().signal_or_start(
                Fulfill::call(order.clone()),
                Once::new("u", Duration::ZERO),
                NUDGE.with(Nudge {
                    text: "w".to_string(),
                }),
            ),
        );
        let _ = (
            tx.now().rerun(&task_run, "again"),
            tx.after_commit()
                .rerun_keyed(&workflow_run, Once::new("rk", Duration::ZERO), "keyed"),
            tx.now().send_batch(vec![Charge::call(order.clone())]),
            tx.after_commit().send_batch_keyed(vec![(
                Charge::call(order.clone()),
                Once::new("bk", Duration::ZERO),
            )]),
            tx.after_commit()
                .start_batch(vec![BatchItem::new(Fulfill::call(order.clone()))]),
        );
        if let Ok(call) = tx
            .after_commit()
            .start_keyed(Fulfill::call(order.clone()), Once::new("v", Duration::ZERO))
        {
            let answer: Result<CallAnswer<_>, CallAnswerError> = app.call_answer(&call);
        }
    }
    let mut outbox = app.transaction_in(&mut connection, "orders");
    let _ = outbox.after_commit().send(Charge::call(order.clone()));
    let _ = (
        app.wait(&task_run, Duration::from_secs(1)),
        app.wait(&workflow_run, Duration::from_secs(1)),
    );
    let token = horsies::ChangeToken::parse("t").unwrap_or_else(|_| unreachable!());
    let change: Result<_, StateWaitError<WorkflowRunStateCode>> =
        app.wait_change(&workflow_run, Duration::from_secs(1));
    let _ = (
        app.wait_change_after(&workflow_run, &token, Duration::from_secs(1)),
        app.wait_published(&task_run, PROGRESS, Duration::from_secs(1)),
        app.wait_published_after(&workflow_run, STAGE, &token, Duration::from_secs(1)),
    );
    let _ = app.wait_output(&task_run, None, Duration::from_secs(1));
    let _ = (
        app.state(&task_run),
        app.input(&task_run),
        app.published(&workflow_run, STAGE),
        app.attempts(&task_run),
    );
    let _ = (
        app.steps(&workflow_run, PageRequest::first(10)),
        app.step(&workflow_run, 3, Charge::definition()),
        app.end_hooks(&workflow_run),
        app.step_end_hooks(&workflow_run, 3),
        app.history(&workflow_run, PageRequest::first(10)),
    );
    let cancelled: Result<
        CommandApplied,
        CommandError<CommandApplied, horsies::TaskCancelRefusal>,
    > = app.cancel(&task_run, CancelScope::StopIfRunning, "stop");
    let _ = (
        app.cancel(&workflow_run, RunningSteps::StopRunningSteps, "stop"),
        app.pause(&workflow_run, "p"),
        app.resume(&workflow_run, "r"),
        app.unblock(&workflow_run, &quarantine, "u"),
        app.fail(&workflow_run, RunningSteps::StopRunningSteps, "f"),
        app.request_end(&workflow_run, Duration::from_secs(60), "e"),
        app.move_to_version(&workflow_run, 2, "m"),
    );
    let schedules = app.schedules();
    let _ = (
        schedules.create(
            "s",
            Charge::call(order.clone()),
            SchedulePattern::daily(1, 0),
            Tz::UTC,
            1,
            Some(Retention::days(7)),
            None,
            None,
            "c",
        ),
        schedules.change(
            "s",
            Charge::call(order),
            SchedulePattern::daily(2, 0),
            Tz::UTC,
            1,
            Some(Retention::days(7)),
            None,
            None,
            "c",
        ),
    );
    let _ = (
        schedules.remove("s", "r"),
        schedules.pause("s", "p"),
        schedules.resume("s", "r"),
        schedules.fire("s", at, "f"),
        schedules.state("s"),
        schedules.fires("s", None, None, PageRequest::first(10)),
    );
    let queue_state: Result<_, InfrastructureRefusal> = app.queues().state("q");
    let _ = (app.queues().pause("q", "p"), app.queues().resume("q", "r"));
    let _ = (
        app.limits().set_max_open("l", 3, "s"),
        app.limits().state("l"),
        app.limits()
            .list_runs("l", LimitKey::All, None, PageRequest::first(10)),
        app.limits()
            .list_runs("l", LimitKey::Text("k"), None, PageRequest::first(10)),
    );
    let position = horsies::FeedPosition::parse("p").unwrap_or_else(|_| unreachable!());
    let _ = (
        app.feed()
            .register("r", FeedStart::Now, Duration::from_secs(60)),
        app.feed().unregister("r"),
        app.feed().acknowledge_and_read("r", &position, Duration::from_secs(1)),
        app.feed().current_position(),
    );
    let ops = app.ops();
    let _ = (
        ops.list_runs(RunFilter::open_task_runs(), PageRequest::first(10)),
        ops.health(),
        ops.drain_worker(&worker, "d"),
        ops.registered_workflow("w", None),
        ops.database_time(),
        ops.check_live(),
        ops.replay_test(10),
    );
    ops.on_notice(|event| {});
    let ui = ops.web_ui(true);
    let _ = app.serve();
    app.close();
}

pub fn blocking_attempt(
    attempt: blocking::Attempt,
    order: Order,
    run: WorkflowRunRef<Order, Receipt, OrderError>,
    quarantine: QuarantineId,
) -> (String, u64) {
    let written: Result<(), horsies::OutputWriteError> = attempt.output().write(b"line\n");
    let published: Result<(), horsies::AttemptPublishError> = attempt.publish(PROGRESS, 10);
    let read: Result<Option<u8>, ValueReadError<InfrastructureRefusal>> =
        attempt.read_published(PROGRESS);
    let _ = (
        attempt.run(),
        attempt.number(),
        attempt.worker(),
        attempt.origin(),
        attempt.root_origin(),
        attempt.stop_request(),
    );
    let app = attempt.app();
    let sent: Result<_, SendError<_>> = app.send(Charge::call(order.clone()));
    let _ = (
        app.send_keyed(Charge::call(order.clone()), Once::new("k", Duration::ZERO)),
        app.start(Fulfill::call(order.clone())),
        app.start_keyed(Fulfill::call(order.clone()), Once::new("k", Duration::ZERO)),
    );
    let _ = (
        app.signal(
            &run,
            NUDGE.with(Nudge {
                text: "x".to_string(),
            }),
        ),
        app.signal_or_start(
            Fulfill::call(order),
            Once::new("so", Duration::ZERO),
            NUDGE.with(Nudge {
                text: "y".to_string(),
            }),
        ),
        app.state(&run),
        app.published(&run, STAGE),
    );
    if let Err(SendError::OutcomeUnknown(lost)) = sent {
        let _ = app.repeat(lost);
    }
    let _ = (
        app.cancel(&run, RunningSteps::StopRunningSteps, "c"),
        app.pause(&run, "p"),
        app.resume(&run, "r"),
        app.unblock(&run, &quarantine, "u"),
        app.fail(&run, RunningSteps::StopRunningSteps, "f"),
        app.request_end(&run, Duration::from_secs(60), "e"),
        app.move_to_version(&run, 2, "m"),
    );
    (attempt.operation_key().to_string(), attempt.fencing_token())
}

pub fn blocking_workflow(
    ctx: blocking::WorkflowContext,
    order: Order,
) -> WorkflowResult<Receipt, OrderError> {
    let step: Result<Receipt, StepError<ChargeError>> =
        ctx.run_step(Charge::step_call(order.clone()));
    let hooked = ctx.run_step_with_end_hooks(
        Charge::step_call(order.clone()),
        [horsies::EndHook::task(
            ChargeStepEnded::definition(),
            Some(Duration::from_secs(60)),
        )],
    );
    let pending = ctx.start_step(Resize::step_call(order.clone()));
    let many = ctx.start_steps(vec![Resize::step_call(order.clone())]);
    ctx.stop_steps_list(many);
    let _ = (
        ctx.run_inline_step(Charge::inline_call(order.clone())),
        ctx.run_child(Fulfill::child_call(order.clone())),
    );
    match ctx.run_database_step(BlockingLedger::call(order.clone())) {
        Ok(rows) => {
            let _: u64 = rows;
        }
        Err(StepError::Failed(never)) => match never {},
        Err(StepError::BuiltInFailure(failure)) => {}
        Err(StepError::Cancelled(cancelled)) => {}
        Err(StepError::DeadlinePassed(passed)) => {}
    }
    let child = ctx.start_child(Fulfill::child_call(order.clone()), ChildAtParentEnd::Cancel);
    let (resized, ended) = ctx.wait_all((pending.clone(), child));
    ctx.stop_steps((pending.clone(),));
    ctx.stop_steps_list(vec![pending.clone()]);
    let _ = ctx.wait_all_list(vec![pending]);
    let sent: Result<_, RecordedCallError> = ctx.send(Charge::call(order.clone()));
    let _ = (
        ctx.send_keyed(Charge::call(order.clone()), Once::new("k", Duration::ZERO)),
        ctx.start(Fulfill::call(order.clone())),
        ctx.start_keyed(Fulfill::call(order.clone()), Once::new("k", Duration::ZERO)),
    );
    let run =
        Fulfill::ref_of(horsies::WorkflowRunId::parse("x").unwrap_or_else(|_| unreachable!()));
    let _ = (
        ctx.signal(
            &run,
            NUDGE.with(Nudge {
                text: "x".to_string(),
            }),
        ),
        ctx.signal_or_start(
            Fulfill::call(order.clone()),
            Once::new("s", Duration::ZERO),
            NUDGE.with(Nudge {
                text: "y".to_string(),
            }),
        ),
    );
    let _ = (
        ctx.state(&run),
        ctx.published(&run, STAGE),
        ctx.publish(STAGE, "s".to_string()),
    );
    ctx.sleep(Duration::from_secs(1));
    let _ = (
        ctx.record(|| 1_u32),
        ctx.now(),
        ctx.new_id(),
        ctx.patch_applies(NEW_PRICING),
        ctx.segment_steps_left(),
        ctx.origin(),
        ctx.root_origin(),
    );
    let task_run =
        Charge::ref_of(horsies::TaskRunId::parse("x").unwrap_or_else(|_| unreachable!()));
    let cancelled: Result<_, RecordedCommandError<horsies::TaskCancelRefusal>> =
        ctx.cancel(&task_run, CancelScope::StopIfRunning, "c");
    let quarantine = QuarantineId::parse("q").unwrap_or_else(|_| unreachable!());
    let _ = (
        ctx.pause(&run, "p"),
        ctx.resume(&run, "r"),
        ctx.unblock(&run, &quarantine, "u"),
        ctx.fail(&run, RunningSteps::StopRunningSteps, "f"),
        ctx.request_end(&run, Duration::from_secs(60), "e"),
        ctx.move_to_version(&run, 2, "m"),
        ctx.cancel(&run, RunningSteps::StopRunningSteps, "c"),
    );
    match ctx.wait_first(
        (APPROVAL.arrival(), EndRequest::arrival()),
        Duration::from_secs(60),
    ) {
        FirstOf2::First(approval) => {
            let _ = ctx.reply(&approval, Ack { accepted: true });
            WorkflowResult::Completed(Receipt {
                id: "r".to_string(),
            })
        }
        FirstOf2::Second(request) => request.end_run_cancelled(),
        FirstOf2::TimeReached(reached) => match ctx.new_segment::<Reconcile>(order) {
            Ok(seg) => WorkflowResult::NewSegment(seg),
            Err(open) => WorkflowResult::Failed(OrderError::Rejected(format!("{open}"))),
        },
    }
}

#[allow(unused_imports)]
use {BlockingTask as _, CommandNotAllowedInState as _, Infallible as _, ReadRefusal as _};
