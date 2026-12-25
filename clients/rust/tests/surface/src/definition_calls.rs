//! Calls of definitions and values: ids, refs, codes, executions, retry, keys, deadlines, signals, definition values,
//! calls, specs, schedules, the registry, `check`, the parsers of stored texts.

use std::time::Duration;

use chrono::{DateTime, Utc};
use chrono_tz::Tz;
use horsies::{
    BlockingDurableFunction, BlockingTask, ChangeToken, DatabaseStepTask, StartBy, AnyHeldCall,
    Definitions, DurableFunction, EncodedValue, EndRequest, Execution, ExecutionKind, FeedPosition,
    Graph, HorsiesError, InvalidCall, InvalidConfig, Once, OutcomeUnknown, PageCursor,
    QuarantineId, RefusalCode, Retention, RetryCondition, RunId, SUPPORTED_EXECUTION_KINDS,
    Schedule, SchedulePattern, ScheduleSet, StepAddress, Task, TaskRunId, TaskRunRef, Weekday,
    WorkerId, WorkflowRunId, WorkflowRunRef, check,
};

use crate::fixtures::*;

pub fn ids(text: &str) -> Vec<String> {
    let mut texts = Vec::new();
    match TaskRunId::parse(text) {
        Ok(id) => texts.push(id.to_text()),
        Err(InvalidCall { code, field, .. }) => texts.push(format!("{code:?} {field}")),
    }
    if let Ok(id) = WorkflowRunId::parse(text) {
        texts.push(id.to_text());
    }
    if let Ok(id) = QuarantineId::parse(text) {
        texts.push(id.to_text());
    }
    if let Ok(id) = WorkerId::parse(text) {
        texts.push(id.to_text());
    }
    if let Ok(position) = FeedPosition::parse(text) {
        texts.push(position.to_text());
    }
    if let Ok(token) = ChangeToken::parse(text) {
        texts.push(token.to_text());
    }
    if let Ok(cursor) = PageCursor::parse(text) {
        texts.push(cursor.to_text());
    }
    texts
}

pub fn refs(task_run: TaskRunId, workflow_run: WorkflowRunId) -> (String, String, u16) {
    let charge = Charge::ref_of(task_run.clone());
    let resize = Resize::ref_of(task_run.clone());
    let fulfill = Fulfill::ref_of(workflow_run.clone());
    let reconcile = Reconcile::ref_of(workflow_run.clone());
    let batch = Batch::ref_of(workflow_run.clone());
    let by_id: TaskRunRef<EncodedValue, EncodedValue, horsies::EncodedError> =
        TaskRunRef::of_id(task_run);
    let workflow_by_id = WorkflowRunRef::of_id(workflow_run);
    let _ = (
        charge.id(),
        fulfill.id(),
        batch.id(),
        charge.clone(),
        resize,
        reconcile,
        by_id.task_name(),
        workflow_by_id.workflow_name(),
    );
    let horsies::RefFact::Known(task_name) = charge.task_name() else {
        panic!("task ref from definition carries its name");
    };
    let horsies::RefFact::Known(workflow_name) = fulfill.workflow_name() else {
        panic!("durable ref from definition carries its name");
    };
    let horsies::RefFact::Known(workflow_version) = batch.workflow_version() else {
        panic!("graph ref from definition carries its version");
    };
    (
        task_name.to_string(),
        workflow_name.to_string(),
        workflow_version,
    )
}

pub fn codes(code: RefusalCode, retry: RetryCondition, run: RunId) -> String {
    format!("{} {} {}", code.as_text(), retry.as_text(), run.to_text())
}

pub fn error_codes(error: ChargeError) -> (&'static str, &'static [&'static str], &'static str) {
    (
        error.code(),
        ChargeError::CODES,
        ChargeError::CARD_DECLINED.text(),
    )
}

pub fn values(
    at: DateTime<Utc>,
) -> (
    StartBy<Duration>,
    StartBy<DateTime<Utc>>,
    Once,
    Retention,
    Retention,
    StepAddress,
    StepAddress,
) {
    let execution = execution();
    let _: (&str, ExecutionKind, &str, &str, &str, &str, &str, usize) = (
        execution.queue().name(),
        execution.kind(),
        PROGRESS.name(),
        STAGE.name(),
        LIMIT.name(),
        APPROVAL.name(),
        NEW_PRICING.name(),
        SUPPORTED_EXECUTION_KINDS.len(),
    );
    let isolated = Execution::isolated(
        QUEUE,
        Duration::from_secs(1),
        horsies::OnStopRequest::LeaveToBody,
    );
    let as_async: Execution<horsies::AsyncBody> = isolated.into();
    let as_blocking: Execution<horsies::BlockingBody> = Execution::isolated(
        QUEUE,
        Duration::from_secs(1),
        horsies::OnStopRequest::KillAfterGrace,
    )
    .into();
    let _forever = Once::forever("order-forever");
    let _caps = (horsies::Cap::Unlimited, horsies::Cap::at_most(4));
    (
        StartBy::FirstAttempt(Duration::from_secs(60)),
        StartBy::EveryAttempt(at),
        Once::new("order-1", Duration::ZERO),
        Retention::days(30),
        Retention::forever(),
        StepAddress::from("charge_0"),
        StepAddress::from(3),
    )
}

pub fn calls(order: Order, approval: Approval, nudge: Nudge, at: DateTime<Utc>) {
    let charge = Charge::call(order.clone())
        .start_by(StartBy::EveryAttempt(Duration::from_secs(60)))
        .delay(Duration::from_secs(10))
        .priority(2)
        .queue(QUEUE)
        .retention(Retention::days(1));
    let resize = Resize::call(order.clone()).delay(at);
    let ledger = Ledger::call(order.clone());
    let fulfill = Fulfill::call(order.clone())
        .deadline(Duration::from_secs(600))
        .delay(at)
        .priority(3);
    let reconcile = Reconcile::call(order.clone());
    let batch = Batch::call(vec![order]);
    let with_reply = APPROVAL_OF_ORDER
        .with_match_key(approval, "order-1")
        .dedup_key("approval-1");
    let without_reply = NUDGE.with(nudge);
    let members = (
        APPROVAL.arrival(),
        APPROVAL_OF_ORDER.arrival_matching("order-1"),
        NUDGE.arrival(),
        EndRequest::arrival(),
    );
}

pub fn lost_and_deferred(text: &str) {
    let lost_send: Result<
        OutcomeUnknown<horsies::Sent<TaskRunRef<Order, Receipt, ChargeError>>>,
        InvalidCall,
    > = Charge::parse_lost_send(text);
    let lost_resize = Resize::parse_lost_send(text);
    let lost_start = Fulfill::parse_lost_start(text);
    let lost_reconcile = Reconcile::parse_lost_start(text);
    let lost_batch = Batch::parse_lost_start(text);
    let any: Result<OutcomeUnknown<EncodedValue>, InvalidCall> = OutcomeUnknown::parse(text);
    let deferred: Result<AnyHeldCall<EncodedValue>, InvalidCall> = text.parse::<AnyHeldCall>();
    if let Ok(lost) = any {
        let _ = (lost.to_text(), lost.new_runs);
    }
}

pub fn patterns(at: DateTime<Utc>) -> Result<Vec<DateTime<Utc>>, InvalidCall> {
    let _ = (
        SchedulePattern::daily(2, 30),
        SchedulePattern::interval(Duration::from_secs(60)),
        SchedulePattern::hourly(15, 0),
        SchedulePattern::weekly(&[Weekday::Monday, Weekday::Thursday], 9, 0),
        SchedulePattern::monthly(1, 6, 0),
    );
    SchedulePattern::cron("0 * * * *").fire_times(Tz::UTC, at, at, 10)
}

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
    let _ = daily.name();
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
        .schedules(ScheduleSet::new("test").schedule(daily).schedule(every))
        .cluster(crate::app_calls::cluster())
}

pub fn static_check(order: Order) -> u32 {
    match check(&registry(order)) {
        Ok(passed) => passed.definitions + passed.builders_run,
        Err(InvalidConfig { problems, .. }) => problems.len() as u32,
    }
}
