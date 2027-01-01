//! Calls of the blocking forms: the blocking client, its caller transactions and sub-surfaces, a blocking attempt and a
//! blocking durable body. The outcomes and the reason sets are those of the async forms, which `app_calls` and
//! `context_calls` match.

use std::time::Duration;

use chrono::{DateTime, Utc};
use chrono_tz::Tz;
use perennial::*;

use crate::app_calls::config;
use crate::definition_calls::registry;
use crate::fixtures::*;
use crate::read;

fn once(key: &str) -> Once {
    Once::keep(key, Duration::from_secs(60))
}

fn nudge() -> Nudge {
    Nudge {
        text: "x".to_owned(),
    }
}

/// A durable function with a blocking body.
pub struct Reconcile;

#[perennial::workflow]
impl BlockingDurableFunction for Reconcile {
    const NAME: &'static str = "reconcile";
    const VERSION: u16 = 1;
    type Input = Order;
    type Output = Receipt;
    type Error = NoError;
    fn spec() -> BlockingDurableFunctionSpec<Self> {
        BlockingDurableFunctionSpec::new(Execution::Shared, Duration::from_secs(3_600))
            .queue(QUEUE)
            .signal(NUDGE)
            .publish(STAGE)
    }
    fn run(ctx: blocking::WorkflowContext, input: Order) -> Result<Receipt, RunStop<NoError>> {
        ctx.publish(STAGE, "reconciling".to_owned());
        Ok(Receipt { id: input.account })
    }
}

/// The caller's blocking driver connection of the cases.
pub struct BlockingTestConnection;

impl blocking::CallerConnection for BlockingTestConnection {
    fn execute(&mut self, statement: &str, _params: &[&str]) -> Result<u64, CallerStatementError> {
        Err(CallerStatementError {
            cause: DriverFailureCause::ConnectionLost,
            message: statement.to_owned(),
        })
    }
    fn query(
        &mut self,
        _statement: &str,
        _params: &[&str],
    ) -> Result<Vec<Vec<Option<String>>>, CallerStatementError> {
        Ok(Vec::new())
    }
}

pub fn create(order: Order, url: &str) -> Result<blocking::Client, InvalidConfig> {
    let app = blocking::Client::create(registry(order), config(url))?;
    app.with_give_up_after(Duration::ZERO)
}

/// The writes of a blocking client.
pub fn writes(
    app: &blocking::Client,
    order: Order,
    task_run: TaskRunRef<Order, Receipt, ChargeError>,
    run: DurableRunRef<Order, Receipt, OrderError>,
) {
    let call = || Charge::call(order.clone());
    let start = || Fulfill::call(order.clone());
    if let SendOutcome::MaybeSent(maybe) = app.send(call()) {
        let _repaired = app.repeat(maybe);
    }
    let _keyed = app.send_keyed(call(), once("1"));
    let _batch = app.send_batch(vec![call()]);
    let _keyed_batch = app.send_batch_keyed(vec![(call(), once("2"))]);
    let _start = app.start(start());
    let _keyed_start = app.start_keyed(start(), once("3"));
    let _starts = app.start_batch(vec![start()]);
    let _keyed_starts = app.start_batch_keyed(vec![(start(), once("4"))]);
    let _signal = app.signal(&run, NUDGE.with(nudge()));
    let signal = NUDGE.with(nudge()).dedup_key("n-1");
    let _signal_or_start = app.signal_or_start(start(), once("5"), signal);
    let _rerun = app.rerun(&task_run, "again");
    let _keyed_rerun = app.rerun_keyed(&run, once("6"), "again");
}

/// The calls of a blocking caller transaction on each kind of database.
pub fn transactions(
    app: &blocking::Client,
    connection: &mut BlockingTestConnection,
    order: Order,
    run: DurableRunRef<Order, Receipt, OrderError>,
) {
    let call = || Charge::call(order.clone());
    let start = || Fulfill::call(order.clone());
    {
        let mut tx = app.transaction(connection);
        read(blocking::CallerConnection::execute(tx.connection(), "SELECT 1", &[]).is_ok());
        let _sent = tx.now().send(call());
        let _batch = tx.now().send_batch(vec![call()]);
        let _start = tx.now().start(start());
        let _starts = tx.now().start_batch(vec![start()]);
        let _rerun = tx.now().rerun(&run, "again");
        let _keyed = tx.after_commit().send_keyed(call(), once("1"));
        let _keyed_batch = tx
            .after_commit()
            .send_batch_keyed(vec![(call(), once("2"))]);
        if let Ok(held) = tx.after_commit().start_keyed(start(), once("3")) {
            let _answer = app.held_answer(&held.call);
        }
        let _keyed_starts = tx
            .after_commit()
            .start_batch_keyed(vec![(start(), once("4"))]);
        let _signal = tx.after_commit().signal(&run, NUDGE.with(nudge()));
        let signal = NUDGE.with(nudge());
        let _signal_or_start = tx
            .after_commit()
            .signal_or_start(start(), once("5"), signal);
        let _keyed_rerun = tx.after_commit().rerun_keyed(&run, once("6"), "again");
    }
    let mut outbox = app.transaction_in(connection, "orders");
    read(blocking::CallerConnection::query(outbox.connection(), "SELECT 1", &[]).is_ok());
    let _sent = outbox.after_commit().send(call());
    let _keyed = outbox.after_commit().send_keyed(call(), once("1"));
    let _batch = outbox.after_commit().send_batch(vec![call()]);
    let _keyed_batch = outbox
        .after_commit()
        .send_batch_keyed(vec![(call(), once("2"))]);
    let _started = outbox.after_commit().start(start());
    let _keyed_start = outbox.after_commit().start_keyed(start(), once("3"));
    let _starts = outbox.after_commit().start_batch(vec![start()]);
    let _keyed_starts = outbox
        .after_commit()
        .start_batch_keyed(vec![(start(), once("4"))]);
    let _signal = outbox.after_commit().signal(&run, NUDGE.with(nudge()));
    let signal = NUDGE.with(nudge());
    let _signal_or_start = outbox
        .after_commit()
        .signal_or_start(start(), once("5"), signal);
    let _rerun = outbox.after_commit().rerun(&run, "again");
    let _keyed_rerun = outbox.after_commit().rerun_keyed(&run, once("6"), "again");
}

/// The waits, the reads and the commands of a blocking client.
pub fn waits_reads_and_commands(
    app: &blocking::Client,
    task_run: TaskRunRef<Order, Receipt, ChargeError>,
    run: DurableRunRef<Order, Receipt, OrderError>,
    token: ChangeToken,
    quarantine: QuarantineId,
) {
    let bound = Duration::from_secs(5);
    let page = || PageRequest::first(10);
    let _ended = app.wait(&task_run, bound);
    let _change = app.wait_change(&run, bound);
    let _next_change = app.wait_change_after(&run, &token, bound);
    let _published = app.wait_published(&task_run, PROGRESS, bound);
    let _next_published = app.wait_published_after(&run, STAGE, &token, bound);
    let _output = app.wait_output(&task_run, None, bound);
    let approval = APPROVAL.with(Approval { approved: true });
    if let SignalOutcome::Signaled(signaled) = app.signal(&run, approval) {
        let _reply = app.wait_reply(&signaled, bound);
    }
    let _facts = app.state(&run);
    let _input = app.input(&run);
    let _value = app.published(&task_run, PROGRESS);
    let _attempts = app.attempts(&task_run);
    let _steps = app.steps(&run, page());
    let _step = app.step(&run, 1_u32, Charge::definition());
    let _hooks = app.end_hooks(&run);
    let _step_hooks = app.step_end_hooks(&run, 1_u32);
    let _history = app.history(&run, page());
    let _found = app.workflow_run(run.id());
    let _keyed = app.run_for_key(Charge::definition(), "c");
    let _cancelled = app.cancel(&task_run, CancelScope::StopIfRunning, "stop");
    let _paused = app.pause(&run, "pause");
    let _resumed = app.resume(&run, "resume");
    let _unblocked = app.unblock(&run, &quarantine, "fixed");
    let _failed = app.fail(&run, RunningSteps::StopRunningSteps, "fail");
    let _end = app.request_end(&run, Duration::from_secs(60), "end");
    let _moved = app.move_to_version(&run, 2, "move");
}

/// The sub-surfaces of a blocking client, its worker and its end.
pub fn sub_surfaces(
    app: blocking::Client,
    order: Order,
    position: FeedPosition,
    worker: WorkerId,
    at: DateTime<Utc>,
) {
    let page = || PageRequest::first(10);
    let tenant = || {
        let every_day = SchedulePattern::daily(3, 30);
        Schedule::new(
            "tenant",
            Fulfill::call(order.clone()),
            every_day,
            Tz::UTC,
            1,
        )
    };
    let _created = app.schedules().create(tenant(), "enabled");
    let _changed = app.schedules().change(tenant(), "changed");
    let _paused = app.schedules().pause("tenant", "maintenance");
    let _resumed = app.schedules().resume("tenant", "back");
    let _fired = app.schedules().fire("tenant", at, "by hand");
    let _state = app.schedules().state("tenant");
    let _fires = app.schedules().fires("tenant", None, None, page());
    let _removed = app.schedules().remove("tenant", "removed");
    let _queue = app.queues().state("payments");
    let _queue_paused = app.queues().pause("payments", "incident");
    let _queue_resumed = app.queues().resume("payments", "over");
    let _max_open = app.limits().set_max_open("per_account", 10, "peak");
    let _limit = app.limits().state("per_account");
    let _limit_runs = app
        .limits()
        .list_runs("per_account", LimitKey::All, None, page());
    let _reader = app
        .feed()
        .register("audit", FeedStart::Now, Duration::from_secs(60));
    let _window = app
        .feed()
        .acknowledge_and_read("audit", &position, Duration::from_secs(1));
    let _position = app.feed().current_position();
    let _reader_removed = app.feed().unregister("audit");
    let _runs = app.ops().list_runs(RunFilter::open_task_runs(), page());
    let _health = app.ops().health();
    let _drained = app.ops().drain_worker(&worker, "deploy");
    let _registered = app.ops().registered_workflow("fulfill", None);
    let _now = app.ops().database_time();
    let _checked = app.ops().check_live();
    let _outbox = app.ops().install_outbox("orders");
    let _replayed = app.ops().replay_test(100);
    app.ops().on_notice(|_event| {});
    // The handler of the web UI is async in both clients: a web framework awaits it.
    read(app.ops().web_ui(
        perennial::WebAccess::checked_by(|_| async {
            Ok(perennial::WebAccessLevel::ViewAndCommand)
        }),
        true,
    ));
    let _stopped = app.serve();
    app.close();
}

/// The facts and the calls of a blocking attempt.
pub fn attempt_calls(
    attempt: &blocking::Attempt,
    order: Order,
) -> Result<u64, AttemptStop<NoError>> {
    attempt.output().write(b"line\n");
    attempt.publish(PROGRESS, 50);
    let _progress = attempt.read_published(PROGRESS)?;
    if let StopRequestAnswer::StopRequested(stop) = attempt.stop_request() {
        return Err(stop.into());
    }
    match attempt.app().send_keyed(Charge::call(order), once("k")) {
        KeyedSendOutcome::Sent(sent) => read(sent.run),
        KeyedSendOutcome::AlreadySent(already) => read(already.run),
        KeyedSendOutcome::KeyConflict(conflict) => read(conflict.run),
        KeyedSendOutcome::NotSent(reason) => return Err(reason.into()),
        KeyedSendOutcome::MaybeKeyedSent(maybe) => return Err(maybe.into()),
    }
    read((
        attempt.run_id(),
        attempt.number(),
        attempt.operation_key().to_owned(),
    ));
    read((attempt.worker(), attempt.origin(), attempt.root_origin()));
    Ok(attempt.fencing_token())
}

/// Every other call of the no-wait app of a blocking attempt.
pub fn no_wait_calls(
    attempt: &blocking::Attempt,
    order: Order,
    task_run: TaskRunRef<Order, Receipt, ChargeError>,
    run: DurableRunRef<Order, Receipt, OrderError>,
    quarantine: QuarantineId,
) {
    let app = attempt.app();
    let call = || Charge::call(order.clone());
    let start = || Fulfill::call(order.clone());
    if let SendOutcome::MaybeSent(maybe) = app.send(call()) {
        let _repaired = app.repeat(maybe);
    }
    let _batch = app.send_batch(vec![call()]);
    let _keyed_batch = app.send_batch_keyed(vec![(call(), once("1"))]);
    let _start = app.start(start());
    let _keyed_start = app.start_keyed(start(), once("2"));
    let _starts = app.start_batch(vec![start()]);
    let _keyed_starts = app.start_batch_keyed(vec![(start(), once("3"))]);
    let _signal = app.signal(&run, NUDGE.with(nudge()));
    let signal = NUDGE.with(nudge()).dedup_key("n-1");
    let _signal_or_start = app.signal_or_start(start(), once("4"), signal);
    let _facts = app.state(&run);
    let _found = app.workflow_run(run.id());
    let _percent = app.published(&task_run, PROGRESS);
    let _cancelled = app.cancel(&task_run, CancelScope::StopIfRunning, "stop");
    let _workflow_cancelled = app.cancel(&run, RunningSteps::LetRunningStepsFinish, "stop");
    let _paused = app.pause(&run, "pause");
    let _resumed = app.resume(&run, "resume");
    let _unblocked = app.unblock(&run, &quarantine, "fixed");
    let _failed = app.fail(&run, RunningSteps::StopRunningSteps, "fail");
    let _end = app.request_end(&run, Duration::from_secs(60), "end");
    let _moved = app.move_to_version(&run, 2, "move");
}

/// The steps, the children and the waits of a blocking durable body.
pub fn workflow_calls(
    ctx: &blocking::WorkflowContext,
    order: Order,
) -> Result<bool, RunStop<OrderError>> {
    let until = Duration::from_secs(60);
    let call = || Charge::step_call(order.clone());
    let hook = EndHook::task(ChargeStepEnded::definition(), None);
    let mut completed = ctx.run_step(call()).is_ok();
    completed &= ctx.run_step_with_end_hooks(call(), [hook]).is_ok();
    completed &= ctx
        .run_inline_step(Charge::inline_call(order.clone()))
        .is_ok();
    completed &= ctx.run_database_step(BlockingLedger::call(order.clone()))? > 0;
    completed &= ctx.run_child(Fulfill::child_call(order.clone())).is_ok();
    let pending = ctx.start_step(call());
    let child = ctx.start_child(Fulfill::child_call(order.clone()), ChildAtParentEnd::Cancel);
    let (step, child) = ctx.wait_all((pending, child));
    completed &= step.is_ok() && child.is_ok();
    let many = ctx.start_steps(vec![call()]);
    completed &= ctx.wait_all_list(many).iter().all(Result::is_ok);
    ctx.stop_steps_list(ctx.start_steps(vec![call()]));
    match ctx.wait(APPROVAL.arrival(), until) {
        BoundedWaitAnswer::Member(received) => ctx.reply(&received, Ack { accepted: true }),
        BoundedWaitAnswer::TimeReached(reached) => read(reached.reached_at),
    }
    blocking::wait_first!(ctx, until = until, {
        nudge = NUDGE.arrival() => read(nudge.payload.text),
        end = EndRequest::arrival() => return Err(end.end_run_cancelled()),
        timeout => {},
    });
    Ok(completed)
}

/// The calls of a blocking durable body that take end hooks.
pub fn end_hook_calls(ctx: &blocking::WorkflowContext, order: Order) {
    let call = || Charge::step_call(order.clone());
    let child = || Fulfill::child_call(order.clone());
    let hook = || EndHook::task(ChargeStepEnded::definition(), None);
    let no_hooks: Vec<EndHook<StepEndHookInput<Order, u64, NoError>>> = Vec::new();
    let one = ctx.start_step_with_end_hooks(call(), [hook()]);
    let many = ctx.start_steps_with_end_hooks(vec![(call(), vec![hook()])]);
    let inline = Charge::inline_call(order.clone());
    let _inline = ctx.run_inline_step_with_end_hooks(inline, [hook()]);
    let _rows = ctx.run_database_step_with_end_hooks(Ledger::call(order.clone()), no_hooks);
    let _child = ctx.run_child_with_end_hooks(child(), []);
    let kept = ChildAtParentEnd::KeepRunning;
    let started = ctx.start_child_with_end_hooks(child(), kept, []);
    ctx.stop_steps((one, started));
    ctx.stop_steps_list(many);
}

/// The waits of a blocking durable body with a time bound, an early signal or a stop of the other members.
pub fn bounded_waits(ctx: &blocking::WorkflowContext, order: Order) {
    let until = Duration::from_secs(60);
    let step = || ctx.start_step(Charge::step_call(order.clone()));
    let steps = || ctx.start_steps(vec![Charge::step_call(order.clone())]);
    let _all = ctx.wait_all_until((step(), step()), until);
    let _all_or_signal = ctx.wait_all_or_signal((step(),), NUDGE.arrival(), until);
    let _list = ctx.wait_all_list_until(steps(), until);
    let _list_or_signal = ctx.wait_all_list_or_signal(steps(), NUDGE.arrival(), until);
    let _first_of_list = ctx.wait_first_list(steps(), until);
    blocking::wait_first!(ctx, until = until, unfinished = Unfinished::Stop, {
        ended = step() => read(ended.is_ok()),
        nudge = NUDGE.arrival() => read(nudge.payload.text),
        timeout => {},
    });
    let _stopped = ctx.unfinished(Unfinished::Stop).wait(step(), until);
    let _first_of_list_and_stop = ctx
        .unfinished(Unfinished::Stop)
        .wait_first_list(steps(), until);
}

/// The recorded commands and the keyed writes of a blocking durable body.
pub fn recorded_commands(
    ctx: &blocking::WorkflowContext,
    order: Order,
    task_run: TaskRunRef<Order, Receipt, ChargeError>,
    run: DurableRunRef<Order, Receipt, OrderError>,
    quarantine: QuarantineId,
) -> Result<(), RunStop<OrderError>> {
    let start = || Fulfill::call(order.clone());
    let _sent = ctx.send_keyed(Charge::call(order.clone()), once("1"))?;
    let _started = ctx.start_keyed(start(), once("2"))?;
    let _signaled = ctx.signal_or_start(start(), once("3"), NUDGE.with(nudge()))?;
    let _cancelled = ctx.cancel(&task_run, CancelScope::StopIfRunning, "stop")?;
    let _workflow_cancelled = ctx.cancel(&run, RunningSteps::LetRunningStepsFinish, "stop")?;
    let _resumed = ctx.resume(&run, "resume")?;
    let _unblocked = ctx.unblock(&run, &quarantine, "fixed")?;
    let _failed = ctx.fail(&run, RunningSteps::StopRunningSteps, "fail")?;
    let _end = ctx.request_end(&run, Duration::from_secs(60), "end")?;
    let _moved = ctx.move_to_version(&run, 2, "move")?;
    read((ctx.origin(), ctx.root_origin()));
    Ok(())
}

/// The recorded calls and values of a blocking durable body.
pub fn recorded_calls(
    ctx: &blocking::WorkflowContext,
    order: Order,
    run: DurableRunRef<Order, Receipt, OrderError>,
) -> Result<String, RunStop<OrderError>> {
    read(ctx.send(Charge::call(order.clone()))?.run);
    read(ctx.start(Fulfill::call(order.clone()))?.run);
    read(ctx.signal(&run, NUDGE.with(nudge()))?.run_id);
    read(ctx.state(&run)?.state);
    let _stage = ctx.published(&run, STAGE)?;
    let _paused = ctx.pause(&run, "pause")?;
    ctx.sleep(Duration::from_secs(1));
    let seven: u32 = ctx.record(|| 7)?;
    if ctx.patch_applies(NEW_PRICING) && ctx.segment_steps_left() == 0 {
        return Err(ctx.new_segment::<Reconcile>(order)?.into());
    }
    Ok(format!("{seven} {} {}", ctx.now(), ctx.new_id()))
}
