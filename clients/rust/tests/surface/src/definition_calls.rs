//! Calls of definitions and values: ids, refs, codes, retry, keys, start bounds, signals, calls, schedules, the
//! definitions of a program, `check`, and the parsers of stored texts.

use std::time::Duration;

use chrono::{DateTime, Utc};
use chrono_tz::Tz;
use perennial::{
    AnyHeldCall, BlockingDatabaseStepTask, BlockingDurableFunction, BlockingTask, Cap, ChangeToken,
    CheckPassed, DatabaseStepTask, Definitions, DurableFunction, DurableRunRef, EndRequest,
    FeedPosition, Graph, GraphRunRef, InvalidCall, InvalidConfig, LostCall, Once, PageCursor,
    PerennialError, ProblemLocation, QuarantineId, ReasonCode, RefFact, Retention, RetryCondition,
    RunDeadline, RunId, RunRef, SUPPORTED_EXECUTION_KINDS, Schedule, SchedulePattern, ScheduleSet,
    StartBy, Task, TaskRunId, TaskRunRef, TraceLink, Weekday, WorkerId, WorkflowRunId, check,
    sets::{FireTimesInvalid, ParseHeldCallInvalid, ParseInvalid},
};

use crate::blocking_calls::Reconcile;
use crate::fixtures::*;

/// Each id reads its own text and writes it again.
pub fn ids(text: &str) -> Vec<String> {
    let mut texts = Vec::new();
    match text.parse::<TaskRunId>() {
        Ok(id) => texts.push(id.to_string()),
        Err(InvalidCall { code, field, .. }) => texts.push(format!("{code} {field}")),
    }
    let others: [Result<String, InvalidCall<ParseInvalid>>; 7] = [
        text.parse::<WorkflowRunId>().map(|id| id.to_string()),
        text.parse::<QuarantineId>().map(|id| id.to_string()),
        text.parse::<WorkerId>().map(|id| id.to_string()),
        text.parse::<FeedPosition>().map(|id| id.to_string()),
        text.parse::<ChangeToken>().map(|id| id.to_string()),
        text.parse::<PageCursor>().map(|id| id.to_string()),
        text.parse::<TraceLink>().map(|link| link.to_string()),
    ];
    texts.extend(others.into_iter().filter_map(Result::ok));
    texts
}

/// The names that a ref of a definition carries, and the ones that a ref made from an id does not know.
pub fn refs(task_run: TaskRunId, workflow_run: WorkflowRunId) -> Vec<String> {
    let charge = Charge::ref_of(task_run.clone());
    let resize = Resize::ref_of(task_run.clone());
    let fulfill = Fulfill::ref_of(workflow_run.clone());
    let reconcile = Reconcile::ref_of(workflow_run.clone());
    let batch = Batch::ref_of(workflow_run.clone());
    let task_by_id = TaskRunRef::of_id(task_run);
    let durable_by_id = DurableRunRef::of_id(workflow_run.clone());
    let graph_by_id = GraphRunRef::of_id(workflow_run);
    let names = [
        charge.task_name(),
        resize.task_name(),
        fulfill.workflow_name(),
        reconcile.workflow_name(),
        batch.workflow_name(),
        task_by_id.task_name(),
        durable_by_id.workflow_name(),
        graph_by_id.workflow_name(),
    ];
    let mut texts: Vec<String> = names
        .into_iter()
        .map(|name| match name {
            RefFact::Known(name) => name.to_owned(),
            RefFact::NotKnown => "not known".to_owned(),
        })
        .collect();
    texts.push(format!("{:?}", batch.workflow_version().known()));
    texts.push(format!("{}", fulfill.workflow_version().is_known()));
    texts.push(id_text(&charge));
    texts.push(id_text(&batch));
    texts
}

fn id_text<R: RunRef>(run: &R) -> String {
    run.id().to_string()
}

pub fn codes(code: ReasonCode, retry: RetryCondition, run: RunId) -> String {
    let run = match run {
        RunId::Task(id) => id.to_string(),
        RunId::Workflow(id) => id.to_string(),
    };
    format!("{} {} {run}", code.text(), retry.text())
}

pub fn error_codes(error: &ChargeError) -> (&'static str, &'static [&'static str], &'static str) {
    (
        error.code(),
        ChargeError::CODES,
        ChargeError::CARD_DECLINED.text(),
    )
}

/// The names of the definition values, and one value of each kind of key, retention and cap.
pub fn values() -> (Vec<&'static str>, usize) {
    let names = vec![
        QUEUE.name(),
        PROGRESS.name(),
        STAGE.name(),
        LIMIT.name(),
        APPROVAL.name(),
        NEW_PRICING.name(),
    ];
    let _keys = (
        Once::keep("order-1", Duration::from_secs(60)),
        Once::forever("order-forever"),
    );
    let _kept = (Retention::days(30), Retention::forever());
    let _caps = (Cap::Unlimited, Cap::AtMost(4));
    (names, SUPPORTED_EXECUTION_KINDS.len())
}

/// Every option of each call type, and each wait member that a signal gives.
pub fn calls(order: Order, approval: Approval, nudge: Nudge, at: DateTime<Utc>) {
    let _task = Charge::call(order.clone())
        .start_by(StartBy::EveryAttempt(Duration::from_secs(60)))
        .delay(Duration::from_secs(10))
        .priority(2)
        .queue(QUEUE)
        .retention(Retention::days(1));
    let _blocking_task = Resize::call(order.clone())
        .start_by(StartBy::FirstAttempt(at))
        .delay(at);
    let _step = Charge::step_call(order.clone())
        .start_by(StartBy::EveryAttempt(at))
        .priority(2)
        .among([Charge::definition()]);
    let _node = Charge::node_call(order.clone())
        .start_by(StartBy::FirstAttempt(Duration::from_secs(60)))
        .priority(2)
        .queue(QUEUE)
        .among([Charge::definition()]);
    let _inline = Charge::inline_call(order.clone()).among([Charge::definition()]);
    let _blocking_inline = Resize::inline_call(order.clone());
    let _database_step = Ledger::call(order.clone()).among([Ledger::definition()]);
    let _blocking_database_step = BlockingLedger::call(order.clone());
    let _durable = Fulfill::call(order.clone())
        .deadline(RunDeadline::After(Duration::from_secs(600)))
        .delay(at)
        .priority(3)
        .retention(Retention::days(2));
    let _durable_child = Fulfill::child_call(order.clone())
        .deadline(RunDeadline::After(Duration::from_secs(600)))
        .priority(3)
        .among([Fulfill::definition()]);
    let _blocking_durable = Reconcile::call(order.clone()).deadline(RunDeadline::NoDeadline);
    let _graph = Batch::call(vec![order.clone()])
        .delay(Duration::from_secs(1))
        .priority(4);
    let _graph_child = Batch::child_call(vec![order])
        .deadline(RunDeadline::NoDeadline)
        .priority(4)
        .among([Batch::definition()]);
    let _keyed_signal = APPROVAL_OF_ORDER
        .with_match_key(approval, "order-1")
        .dedup_key("approval-1");
    let _signal = NUDGE.with(nudge);
    let _members = (
        APPROVAL.arrival(),
        APPROVAL_OF_ORDER.arrival_matching("order-1"),
        NUDGE.arrival(),
        EndRequest::arrival(),
    );
}

/// The parsers of a stored lost call and of a stored held call.
pub fn stored_calls(text: &str) -> Vec<String> {
    let mut texts = Vec::new();
    if let Ok(lost) = Charge::parse_lost_send(text) {
        texts.push(lost.to_text());
    }
    if let Ok(lost) = Resize::parse_lost_send(text) {
        texts.push(lost.to_text());
    }
    if let Ok(lost) = Fulfill::parse_lost_start(text) {
        texts.push(lost.to_text());
    }
    if let Ok(lost) = Reconcile::parse_lost_start(text) {
        texts.push(lost.to_text());
    }
    if let Ok(lost) = Batch::parse_lost_start(text) {
        texts.push(lost.to_text());
    }
    if let Ok(lost) = text.parse::<LostCall>() {
        texts.push(lost_call_text(&lost));
    }
    let held: Result<AnyHeldCall, InvalidCall<ParseHeldCallInvalid>> = text.parse();
    if let Ok(held) = held {
        texts.push(held_call_text(&held));
    }
    texts
}

fn lost_call_text(lost: &LostCall) -> String {
    match lost {
        LostCall::Send(lost) => lost.to_text(),
        LostCall::SendBatch(lost) => lost.to_text(),
        LostCall::StartDurable(lost) => lost.to_text(),
        LostCall::StartGraph(lost) => lost.to_text(),
        LostCall::StartBatchDurable(lost) => lost.to_text(),
        LostCall::StartBatchGraph(lost) => lost.to_text(),
        LostCall::Signal(lost) => lost.to_text(),
        LostCall::SignalOrStartDurable(lost) => lost.to_text(),
        LostCall::SignalOrStartGraph(lost) => lost.to_text(),
        LostCall::RerunTask(lost) => lost.to_text(),
        LostCall::RerunDurable(lost) => lost.to_text(),
        LostCall::RerunGraph(lost) => lost.to_text(),
        LostCall::KeyedSend(lost) => lost.to_text(),
        LostCall::KeyedSendBatch(lost) => lost.to_text(),
        LostCall::KeyedStartDurable(lost) => lost.to_text(),
        LostCall::KeyedStartGraph(lost) => lost.to_text(),
        LostCall::KeyedStartBatchDurable(lost) => lost.to_text(),
        LostCall::KeyedStartBatchGraph(lost) => lost.to_text(),
        LostCall::KeyedSignal(lost) => lost.to_text(),
        LostCall::KeyedRerunTask(lost) => lost.to_text(),
        LostCall::KeyedRerunDurable(lost) => lost.to_text(),
        LostCall::KeyedRerunGraph(lost) => lost.to_text(),
    }
}

fn held_call_text(held: &AnyHeldCall) -> String {
    match held {
        AnyHeldCall::Send(call) => call.to_string(),
        AnyHeldCall::SendKeyed(call) => call.to_string(),
        AnyHeldCall::SendBatch(call) => call.to_string(),
        AnyHeldCall::SendBatchKeyed(call) => call.to_string(),
        AnyHeldCall::Start(call) => call.to_string(),
        AnyHeldCall::StartKeyed(call) => call.to_string(),
        AnyHeldCall::StartBatch(call) => call.to_string(),
        AnyHeldCall::StartBatchKeyed(call) => call.to_string(),
        AnyHeldCall::Signal(call) => call.to_string(),
        AnyHeldCall::SignalOrStart(call) => call.to_string(),
        AnyHeldCall::RerunTask(call) => call.to_string(),
        AnyHeldCall::RerunWorkflow(call) => call.to_string(),
        AnyHeldCall::RerunKeyedTask(call) => call.to_string(),
        AnyHeldCall::RerunKeyedWorkflow(call) => call.to_string(),
    }
}

/// Every schedule pattern, and the fire times of one.
pub fn patterns(at: DateTime<Utc>) -> Result<Vec<DateTime<Utc>>, InvalidCall<FireTimesInvalid>> {
    let _patterns = [
        SchedulePattern::daily(2, 30),
        SchedulePattern::interval(Duration::from_secs(60)),
        SchedulePattern::hourly(15, 0),
        SchedulePattern::weekly(&[Weekday::Monday, Weekday::Thursday], 9, 0),
        SchedulePattern::monthly(1, 6, 0),
    ];
    SchedulePattern::cron("0 * * * *").fire_times(Tz::UTC, at, at, 10)
}

/// Every definition of the fixtures, with two code schedules and the cluster settings.
pub fn registry(order: Order) -> Definitions {
    let daily = Schedule::new(
        "daily",
        Fulfill::call(order.clone()),
        SchedulePattern::daily(2, 30),
        Tz::UTC,
        1,
    )
    .retention(Retention::days(30));
    let every = Schedule::new(
        "every",
        Charge::call(order),
        SchedulePattern::interval(Duration::from_secs(60)),
        Tz::UTC,
        1,
    )
    .retention(Retention::days(7))
    .start_within(Duration::from_secs(300))
    .priority(5);
    let set = ScheduleSet::new(daily.name().to_owned());
    Definitions::new()
        .task::<Charge>()
        .task::<Notify>()
        .task::<FulfillEnded>()
        .task::<ChargeStepEnded>()
        .task::<BatchEnded>()
        .blocking_task::<Resize>()
        .database_step_task::<Ledger>()
        .blocking_database_step_task::<BlockingLedger>()
        .durable_function::<Fulfill>()
        .blocking_durable_function::<Reconcile>()
        .graph::<Batch>()
        .schedules(set.schedule(daily).schedule(every))
        .cluster(crate::app_calls::cluster())
        .default_retention(Retention::days(30))
}

/// The facts of a passed check, or the text of each problem.
pub fn static_check(order: Order) -> Vec<String> {
    match check(&registry(order)) {
        Ok(CheckPassed {
            definitions,
            builders_run,
            findings,
            defaults,
            ..
        }) => {
            let mut texts = vec![format!("{definitions} {builders_run} {}", findings.len())];
            for of_definition in defaults {
                for used in &of_definition.used {
                    let subject = &of_definition.subject.text;
                    texts.push(format!("{} {subject} {}", used.option.text(), used.value));
                }
            }
            texts
        }
        Err(InvalidConfig { problems, .. }) => problems
            .iter()
            .map(|problem| {
                let place = match &problem.location {
                    ProblemLocation::AtSource(at) => {
                        format!("{}:{}:{}", at.file, at.line, at.column)
                    }
                    ProblemLocation::NoSource(cause) => format!("{cause:?}"),
                };
                format!("{} {place} {}", problem.code.text(), problem.detail)
            })
            .collect(),
    }
}
