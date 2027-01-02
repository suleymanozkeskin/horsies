//! Live PostgreSQL tests of waits on more other runs than one transaction
//! locks: the call, the groups of the wake-ups after it, what comes first, and
//! the values that one answer records.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::json;
use uuid::Uuid;

use super::answers::{AnswerInserts, AnsweredWait, MemberPosition};
use super::*;
use crate::durable::journal_state::StoredChangeAnswer;
use crate::durable::{
    run_durable_wake_up, DurableBodyResult, DurableContext, DurableRunOptions, DurableTurnOutcome,
};
use crate::durable_test_support::graph_harness::{
    plain_stored, DurableBodyFuture, GraphTestHarness, HarnessConfig, TaskHandlerOutcome,
    WorkflowSpecConfig,
};
use perennial_core_db::db::{IsolationLevel, TypedStatement};
use perennial_core_db::db_test_support::errors::test_deadline;
use perennial_core_model::catalog::QuarantineReason;
use perennial_core_model::core::declarations::{WaitTarget, WorkflowForm};
use perennial_core_model::core::defaults::BATCH_ITEM_MAXIMUM;
use perennial_core_store::broker::core_rows::{checkout_batch, StatementLog};
use perennial_core_store::broker::enqueue_task::{
    send_task_batch, NoticeDrain, SendItemOutcome, SendMode,
};
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::history::enqueue::{
    prepare_task_send_batch, PrepareSendConfig, TaskSendBatch, TaskSendItem,
};
use perennial_core_store::history::identity::uuid7::{mint_task_id, mint_workflow_id};
use perennial_core_store::test_support::{connect, LogCapture};
use perennial_core_store::workflow_engine::change_waiters::confirm::{
    confirm_unchanged_targets_on, WaitedFact,
};
use perennial_core_store::workflow_engine::change_waiters::{
    register_change_waiters_in_tx, run_change_waiter_pass, ChangeWaiterRegistration,
    TaskEndOutcome, TaskRunFact, TaskRunLocation, WorkflowRunFact,
};
use perennial_core_store::workflow_engine::signals::{
    prepare_signal, send_signal, SignalDedup, SignalSendRequest, SignalSender,
};
use perennial_core_store::workflow_engine::stored_run::StoredObservedFact;

static TEST_CHECKOUT: TypedStatement =
    TypedStatement::new("many_runs_tests_checkout", "SELECT 1", &[]);

/// The durable function that waits.
pub(super) const WAITER: &str = "dur.many";

/// The least count of other runs that one transaction does not lock.
pub(super) const MANY: usize = FRONTIER_TARGETS_MAXIMUM + 1;

pub(super) const CHANGE_ITEMS: &str =
    "SELECT count(*) FROM perennial.perennial_workflow_run_inbox \
     WHERE workflow_run_id = $1 AND kind = 5";
const WAITER_ROWS: &str =
    "SELECT count(*) FROM perennial.perennial_run_change_waiters WHERE waiter_run_id = $1";
const STORED_ANSWERS: &str =
    "SELECT count(*) FROM perennial.perennial_workflow_run_wait_answers WHERE workflow_run_id = $1";
const STEPS: &str =
    "SELECT count(*) FROM perennial.perennial_workflow_run_steps WHERE workflow_run_id = $1";

fn waiter() -> WorkflowSpecConfig {
    WorkflowSpecConfig {
        form: WorkflowForm::DurableFunction,
        ..WorkflowSpecConfig::graph(WAITER).with_signal("ask", 4)
    }
}

pub(super) async fn harness() -> GraphTestHarness {
    let cfg = HarnessConfig::default()
        .with_workflow(waiter())
        .observing_all_definitions();
    GraphTestHarness::new(cfg).await
}

pub(super) async fn count(h: &GraphTestHarness, sql: &str, run: Uuid) -> i64 {
    h.db.client()
        .query_one(sql, &[&run])
        .await
        .expect("count")
        .get(0)
}

/// Sends `count` task runs of `task`. No worker claims them.
pub(super) async fn send_tasks(
    h: &GraphTestHarness,
    task: &str,
    count: usize,
) -> Vec<TaskRunLocation> {
    let item = TaskSendItem::new(task, h.task_class_id, b"\"x\"".to_vec());
    let mut sent = Vec::with_capacity(count);
    while sent.len() < count {
        let size = (count - sent.len()).min(BATCH_ITEM_MAXIMUM);
        let batch = TaskSendBatch::new(vec![item.clone(); size]);
        let prepared =
            prepare_task_send_batch(&batch, &PrepareSendConfig::default()).expect("prepared");
        let answer = send_task_batch(
            &h.pool,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prepared,
            SendMode::Fresh,
        )
        .await
        .expect("sent");
        for outcome in answer.items {
            match outcome {
                SendItemOutcome::Sent { task_run_id, .. } => sent.push(TaskRunLocation {
                    task_run_id,
                    retention_class_id: h.task_class_id,
                }),
                SendItemOutcome::Replayed { .. } => panic!("a send with no key is a new run"),
            }
        }
    }
    sent
}

/// Claims `count` task runs and ends each with its own id as its result. Gives
/// their ids.
pub(super) async fn end_tasks(h: &GraphTestHarness, count: usize) -> Vec<Uuid> {
    let mut ended = Vec::with_capacity(count);
    for _ in 0..count {
        let running = h.claim_and_begin_one_task().await.expect("a task is due");
        let result = TaskHandlerOutcome::ok_json(&json!(running.ctx.task_run_id));
        h.finish_running_attempt(&running, result, None).await;
        ended.push(running.ctx.task_run_id);
    }
    ended
}

/// Runs the change-waiter pass until it delivers nothing.
async fn deliver_changes(h: &GraphTestHarness) {
    loop {
        let report = run_change_waiter_pass(&h.pool, StatementLog::Off)
            .await
            .expect("the change-waiter pass");
        if report.waiters_woken == 0 {
            return;
        }
    }
}

pub(super) fn end_of(run: TaskRunLocation) -> WaitMemberRequest {
    WaitMemberRequest::Change(ChangeOfMemberRequest::Observe {
        watched: WatchedFactRequest::TaskRun {
            run: TaskRunTarget::Known(run),
            expected: RefDefinition::NotKnown,
            fact: TaskFactOfMember::End,
        },
        after: AfterOfMember::Seen(SeenToken::NotSeenYet),
    })
}

fn end_of_task_id(id: Uuid) -> WaitMemberRequest {
    WaitMemberRequest::Change(ChangeOfMemberRequest::Observe {
        watched: WatchedFactRequest::TaskRun {
            run: TaskRunTarget::NotKnown(id),
            expected: RefDefinition::NotKnown,
            fact: TaskFactOfMember::End,
        },
        after: AfterOfMember::Seen(SeenToken::NotSeenYet),
    })
}

fn end_of_workflow_id(id: Uuid) -> WaitMemberRequest {
    WaitMemberRequest::Change(ChangeOfMemberRequest::Observe {
        watched: WatchedFactRequest::WorkflowRun {
            run: WorkflowRunTarget::NotKnown(id),
            expected: ExpectedWorkflowRun::any(),
            fact: WorkflowFactOfMember::End,
        },
        after: AfterOfMember::Seen(SeenToken::NotSeenYet),
    })
}

fn ask(match_key: SignalMatchKey) -> WaitMemberRequest {
    WaitMemberRequest::Signal(SignalArrival::Declared {
        name: "ask".to_owned(),
        match_key,
    })
}

fn until_hour() -> WaitUntil {
    WaitUntil::Bound(GraphTimerTarget::after_duration(Duration::from_secs(3600)))
}

pub(super) type SeenAll = Arc<Mutex<Option<WaitAllAnswer>>>;
pub(super) type SeenFirst = Arc<Mutex<Option<WaitFirstAnswer>>>;

async fn waits_for_all(
    ctx: &mut DurableContext,
    members: Vec<WaitMemberRequest>,
    seen: SeenAll,
) -> Result<DurableBodyResult, DurableBodyError> {
    let answer = ctx.wait_all_at_target(&members, &[], until_hour()).await?;
    *seen.lock().expect("seen") = Some(answer);
    Ok(DurableBodyResult::Completed(b"null".to_vec()))
}

pub(super) fn all_of(
    members: &[WaitMemberRequest],
    seen: &SeenAll,
) -> impl for<'a> FnOnce(&'a mut DurableContext) -> DurableBodyFuture<'a> {
    let (members, seen) = (members.to_vec(), Arc::clone(seen));
    move |ctx| Box::pin(waits_for_all(ctx, members, seen))
}

async fn waits_for_first(
    ctx: &mut DurableContext,
    members: Vec<WaitMemberRequest>,
    seen: SeenFirst,
) -> Result<DurableBodyResult, DurableBodyError> {
    let answer = ctx
        .wait_first_at_target(&members, until_hour(), OtherMembers::LetRun)
        .await?;
    *seen.lock().expect("seen") = Some(answer);
    Ok(DurableBodyResult::Completed(b"null".to_vec()))
}

pub(super) fn first_of(
    members: &[WaitMemberRequest],
    seen: &SeenFirst,
) -> impl for<'a> FnOnce(&'a mut DurableContext) -> DurableBodyFuture<'a> {
    let (members, seen) = (members.to_vec(), Arc::clone(seen));
    move |ctx| Box::pin(waits_for_first(ctx, members, seen))
}

/// Runs the next due wake-up of the waiter with `body` as its code: its end, or
/// the text of the failure that ends the child process.
async fn wake_up<F>(
    h: &GraphTestHarness,
    log: StatementLog,
    body: F,
) -> Result<DurableTurnOutcome, String>
where
    F: for<'a> FnOnce(&'a mut DurableContext) -> DurableBodyFuture<'a> + Send,
{
    let begun = h.begin_next_wake_up_of(WAITER).await;
    let options = DurableRunOptions::for_test_url(h.db.url());
    let pool = Arc::clone(&h.pool);
    Box::pin(run_durable_wake_up(pool, log, &begun, &options, body))
        .await
        .map(|report| report.outcome)
        .map_err(|error| format!("{error:?}"))
}

/// A wake-up of the waiter that ends with its wait open.
pub(super) async fn suspends<F>(h: &GraphTestHarness, body: F)
where
    F: for<'a> FnOnce(&'a mut DurableContext) -> DurableBodyFuture<'a> + Send,
{
    let outcome = wake_up(h, StatementLog::Off, body).await;
    assert!(
        matches!(outcome, Ok(DurableTurnOutcome::Suspend { .. })),
        "expected a suspend, got {outcome:?}"
    );
}

/// A wake-up of the waiter whose wait has its answer.
pub(super) async fn completes<F>(h: &GraphTestHarness, body: F)
where
    F: for<'a> FnOnce(&'a mut DurableContext) -> DurableBodyFuture<'a> + Send,
{
    let outcome = wake_up(h, StatementLog::Off, body).await;
    assert!(
        matches!(outcome, Ok(DurableTurnOutcome::Completed { .. })),
        "expected the end of the function, got {outcome:?}"
    );
}

async fn send_ask(h: &GraphTestHarness, run: Uuid) {
    let request = SignalSendRequest {
        target: WorkflowRunLocation {
            workflow_run_id: run,
            retention_class_id: h.workflow_class_id,
        },
        expected: perennial_core_store::workflow_engine::expected_run::ExpectedWorkflowRun::named(
            WAITER.to_owned(),
        ),
        signal_name: "ask".to_owned(),
        payload: b"1".to_vec(),
        match_key: SignalMatchKey::NoKey,
        dedup: SignalDedup::ByRequestId,
        request_id: mint_workflow_id().expect("a request id"),
    };
    let prepared = prepare_signal(request, SignalSender::Caller).expect("a valid signal");
    let _answer = send_signal(&h.pool, StatementLog::Off, None, None, &prepared)
        .await
        .expect("the run takes the signal");
}

#[tokio::test]
async fn a_wait_for_all_on_more_runs_than_one_transaction_locks_gives_the_answer_of_each() {
    let h = harness().await;
    let runs = send_tasks(&h, "t.echo", MANY).await;
    let members: Vec<WaitMemberRequest> = runs.iter().copied().map(end_of).collect();
    let many = i64::try_from(MANY).expect("a small count");
    let run = h.start_graph(WAITER, 1, b"{}").await;
    let seen = SeenAll::default();

    suspends(&h, all_of(&members, &seen)).await;
    assert_eq!(count(&h, CHANGE_ITEMS, run).await, many, "one of each");
    assert_eq!(count(&h, WAITER_ROWS, run).await, many);

    suspends(&h, all_of(&members, &seen)).await;
    assert_eq!(count(&h, CHANGE_ITEMS, run).await, 0, "no run changed");
    assert_eq!(count(&h, WAITER_ROWS, run).await, many);
    assert_eq!(count(&h, STORED_ANSWERS, run).await, 0);

    let ended: BTreeSet<Uuid> = end_tasks(&h, MANY).await.into_iter().collect();
    let sent: BTreeSet<Uuid> = runs.iter().map(|run| run.task_run_id).collect();
    assert_eq!(ended, sent);
    deliver_changes(&h).await;
    assert_eq!(count(&h, CHANGE_ITEMS, run).await, many);

    suspends(&h, all_of(&members, &seen)).await;
    assert_eq!(count(&h, STORED_ANSWERS, run).await, many - 1);
    assert_eq!(count(&h, CHANGE_ITEMS, run).await, 1, "left for the next");
    completes(&h, all_of(&members, &seen)).await;

    let answer = seen.lock().expect("seen").take();
    let Some(WaitAllAnswer::AllEnded { members: answers }) = answer else {
        panic!("expected every answer, got {answer:?}");
    };
    let results: Vec<Option<Vec<u8>>> = answers.into_iter().map(result_of_ended_task).collect();
    let expected: Vec<Option<Vec<u8>>> = runs
        .iter()
        .map(|run| Some(plain_stored(json!(run.task_run_id).to_string().as_bytes())))
        .collect();
    assert_eq!(results, expected, "each member has the result of its run");
}

/// The stored result of a member whose task run completed.
fn result_of_ended_task(answer: WaitAllMemberAnswer) -> Option<Vec<u8>> {
    match answer {
        WaitAllMemberAnswer::Change(ChangeAnswer::Observed(ObservedFact::TaskEnded {
            outcome: TaskEndOutcome::Completed,
            stored_result,
            ..
        })) => stored_result,
        other @ (WaitAllMemberAnswer::Step(_) | WaitAllMemberAnswer::Change(_)) => {
            panic!("expected the end of a completed task run, got {other:?}")
        }
    }
}

/// The time of the wait passes after its call. The members that nobody read yet
/// come before it.
#[tokio::test]
async fn a_wait_for_all_reads_its_absent_runs_in_groups_before_its_time_answers() {
    let h = harness().await;
    h.install_test_clock().await;
    let members: Vec<WaitMemberRequest> = (0..MANY)
        .flat_map(|_| {
            [
                end_of_workflow_id(mint_workflow_id().expect("an id")),
                end_of_task_id(mint_task_id().expect("an id")),
            ]
        })
        .collect();
    let run = h.start_graph(WAITER, 1, b"{}").await;
    let seen = SeenAll::default();
    let group = i64::try_from(FRONTIER_TARGETS_MAXIMUM).expect("a small count");

    suspends(&h, all_of(&members, &seen)).await;
    assert_eq!(count(&h, WAITER_ROWS, run).await, 0, "an absent run");
    h.advance_clock(7200).await;
    suspends(&h, all_of(&members, &seen)).await;
    assert_eq!(count(&h, STORED_ANSWERS, run).await, group);
    suspends(&h, all_of(&members, &seen)).await;
    assert_eq!(count(&h, STORED_ANSWERS, run).await, 2 * group);
    completes(&h, all_of(&members, &seen)).await;

    let answer = seen.lock().expect("seen").take();
    let Some(WaitAllAnswer::AllEnded { members: answers }) = answer else {
        panic!("expected every refusal before the time, got {answer:?}");
    };
    assert_eq!(answers.len(), members.len());
    for answer in answers {
        assert_eq!(answer, WaitAllMemberAnswer::Change(MAY_STILL_COMMIT));
    }
}

/// A wait on many runs reads their definitions in bulk. A ref that names another
/// task gets its refusal, and the other member of the same run gets the end.
#[tokio::test]
async fn a_ref_of_another_definition_is_refused_in_a_wait_on_many_runs() {
    let h = harness().await;
    let runs = send_tasks(&h, "t.echo", MANY).await;
    let mut members: Vec<WaitMemberRequest> = runs.iter().copied().map(end_of).collect();
    members.push(WaitMemberRequest::Change(ChangeOfMemberRequest::Observe {
        watched: WatchedFactRequest::TaskRun {
            run: TaskRunTarget::NotKnown(runs[0].task_run_id),
            expected: RefDefinition::Named("t.other".to_owned()),
            fact: TaskFactOfMember::End,
        },
        after: AfterOfMember::Seen(SeenToken::NotSeenYet),
    }));
    let _run = h.start_graph(WAITER, 1, b"{}").await;
    let seen = SeenFirst::default();
    suspends(&h, first_of(&members, &seen)).await;
    completes(&h, first_of(&members, &seen)).await;
    let answer = seen.lock().expect("seen").take();
    let Some(WaitFirstAnswer::Changed {
        member,
        answer: ChangeAnswer::Refused(ChangeMemberRefusal::RunOfAnotherDefinition { found }),
    }) = answer
    else {
        panic!("expected the refusal of the last member, got {answer:?}");
    };
    assert_eq!((member, found.as_str()), (MANY, "t.echo"));
}

/// The answer of a member whose run has no row while its id range is open.
const MAY_STILL_COMMIT: ChangeAnswer =
    ChangeAnswer::Refused(ChangeMemberRefusal::RunNotFoundMayStillCommit);

#[tokio::test]
async fn a_run_that_ended_before_the_call_answers_before_a_signal_that_was_in_the_buffer() {
    let h = harness().await;
    let runs = send_tasks(&h, "t.echo", MANY).await;
    let ended = end_tasks(&h, 1).await;
    let position = runs
        .iter()
        .position(|run| ended.contains(&run.task_run_id))
        .expect("the ended run is a member");
    let mut members = vec![ask(SignalMatchKey::NoKey)];
    members.extend(runs.iter().copied().map(end_of));
    let run = h.start_graph(WAITER, 1, b"{}").await;
    send_ask(&h, run).await;
    let seen = SeenFirst::default();

    suspends(&h, first_of(&members, &seen)).await;
    completes(&h, first_of(&members, &seen)).await;
    let answer = seen.lock().expect("seen").take();
    assert!(
        matches!(
            answer,
            Some(WaitFirstAnswer::Changed {
                member,
                answer: ChangeAnswer::Observed(ObservedFact::TaskEnded { .. }),
            }) if member == position + 1
        ),
        "expected the end of member {}, got {answer:?}",
        position + 1
    );
}

#[tokio::test]
async fn a_signal_answers_a_wait_on_many_runs_that_did_not_change() {
    let h = harness().await;
    let runs = send_tasks(&h, "t.echo", MANY).await;
    let mut members: Vec<WaitMemberRequest> = runs.iter().copied().map(end_of).collect();
    members.push(ask(SignalMatchKey::NoKey));
    for arrives_before_the_call in [true, false] {
        let run = h.start_graph(WAITER, 1, b"{}").await;
        let seen = SeenFirst::default();
        if arrives_before_the_call {
            send_ask(&h, run).await;
        }
        suspends(&h, first_of(&members, &seen)).await;
        if !arrives_before_the_call {
            send_ask(&h, run).await;
        }
        completes(&h, first_of(&members, &seen)).await;
        let answer = seen.lock().expect("seen").take();
        assert!(
            matches!(
                answer,
                Some(WaitFirstAnswer::SignalReceived { member, .. }) if member == MANY
            ),
            "before the call: {arrives_before_the_call}: got {answer:?}"
        );
        assert_eq!(count(&h, WAITER_ROWS, run).await, 0);
    }
}

/// A run that is purged after the call and before anybody read it: its member
/// gets the refusal, and no wake-up fails.
#[tokio::test]
async fn a_run_that_goes_away_between_the_call_and_its_read_answers_with_its_refusal() {
    let h = harness().await;
    let runs = send_tasks(&h, "t.echo", MANY).await;
    let members: Vec<WaitMemberRequest> = runs.iter().copied().map(end_of).collect();
    let _run = h.start_graph(WAITER, 1, b"{}").await;
    let seen = SeenFirst::default();
    suspends(&h, first_of(&members, &seen)).await;
    let gone = MANY / 2;
    for statement in [
        "DELETE FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
        "DELETE FROM perennial.perennial_task_runs WHERE id = $1",
    ] {
        let deleted =
            h.db.client()
                .execute(statement, &[&runs[gone].task_run_id])
                .await
                .expect("delete the run");
        assert_eq!(deleted, 1);
    }
    completes(&h, first_of(&members, &seen)).await;
    assert_eq!(
        seen.lock().expect("seen").take(),
        Some(WaitFirstAnswer::Changed {
            member: gone,
            answer: MAY_STILL_COMMIT,
        })
    );
}

#[tokio::test]
async fn a_wait_on_an_absent_task_run_that_is_named_by_its_id_answers_with_its_refusal() {
    let h = harness().await;
    let members = [end_of_task_id(mint_task_id().expect("an id"))];
    let _run = h.start_graph(WAITER, 1, b"{}").await;
    let seen = SeenFirst::default();
    completes(&h, first_of(&members, &seen)).await;
    assert_eq!(
        seen.lock().expect("seen").take(),
        Some(WaitFirstAnswer::Changed {
            member: 0,
            answer: MAY_STILL_COMMIT,
        })
    );
}

#[tokio::test]
async fn a_wait_on_many_runs_with_one_outside_observed_definitions_quarantines_and_writes_no_step()
{
    let observed = waiter().with_observed(WaitTarget::Task("t.echo".to_owned()));
    let h = GraphTestHarness::new(HarnessConfig::default().with_workflow(observed)).await;
    let mut runs = send_tasks(&h, "t.echo", MANY).await;
    runs.extend(send_tasks(&h, "t.a", 1).await);
    let members: Vec<WaitMemberRequest> = runs
        .iter()
        .map(|run| end_of_task_id(run.task_run_id))
        .collect();
    let run = h.start_graph(WAITER, 1, b"{}").await;
    let seen = SeenFirst::default();
    let outcome = wake_up(&h, StatementLog::Off, first_of(&members, &seen)).await;
    assert!(
        matches!(
            outcome,
            Ok(DurableTurnOutcome::Quarantined {
                reason: QuarantineReason::ObservedRunNotInDefinitions,
                ..
            })
        ),
        "got {outcome:?}"
    );
    assert_eq!(count(&h, STEPS, run).await, 0);
}

/// The statements of the call and of the wake-up after it, for a wait on
/// `other_runs` runs of which every second one is named by its id only.
async fn statements_of_wait_on(h: &GraphTestHarness, other_runs: usize) -> u64 {
    let runs = send_tasks(h, "t.echo", other_runs).await;
    let members: Vec<WaitMemberRequest> = runs
        .iter()
        .enumerate()
        .map(|(index, run)| match index % 2 {
            0 => end_of(*run),
            _ => end_of_task_id(run.task_run_id),
        })
        .collect();
    let run = h.start_graph(WAITER, 1, b"{}").await;
    let seen = SeenFirst::default();
    let before = h.pool.statements_sent();
    suspends(h, first_of(&members, &seen)).await;
    suspends(h, first_of(&members, &seen)).await;
    let sent = h.pool.statements_sent() - before;
    assert_eq!(count(h, CHANGE_ITEMS, run).await, 0);
    sent
}

#[tokio::test]
async fn the_round_trips_of_a_wait_do_not_grow_with_its_other_runs() {
    let h = harness().await;
    // The first wait fills the caches of the pool.
    let _with_cold_caches = statements_of_wait_on(&h, MANY).await;
    let few = statements_of_wait_on(&h, MANY).await;
    let more = statements_of_wait_on(&h, 10 * MANY).await;
    assert_eq!(few, more, "{MANY} and {} other runs", 10 * MANY);
}

#[tokio::test]
async fn a_wait_for_first_takes_the_member_maximum_of_other_runs() {
    let h = harness().await;
    let runs = send_tasks(&h, "t.echo", WAIT_MEMBER_MAXIMUM).await;
    let members: Vec<WaitMemberRequest> = runs.iter().copied().map(end_of).collect();
    let run = h.start_graph(WAITER, 1, b"{}").await;
    let seen = SeenFirst::default();
    suspends(&h, first_of(&members, &seen)).await;
    suspends(&h, first_of(&members, &seen)).await;
    assert_eq!(count(&h, CHANGE_ITEMS, run).await, 0);
    assert_eq!(
        usize::try_from(count(&h, WAITER_ROWS, run).await),
        Ok(WAIT_MEMBER_MAXIMUM)
    );

    let ended = end_tasks(&h, 1).await;
    deliver_changes(&h).await;
    completes(&h, first_of(&members, &seen)).await;
    let answer = seen.lock().expect("seen").take();
    let Some(WaitFirstAnswer::Changed { member, .. }) = answer else {
        panic!("expected the end of a run, got {answer:?}");
    };
    assert_eq!(vec![runs[member].task_run_id], ended);
}

/// More members than one byte counts.
const MORE_THAN_ONE_BYTE_COUNTS: usize = 256;

#[tokio::test]
async fn a_wait_for_all_records_a_value_of_each_of_more_runs_than_one_byte_counts() {
    let h = harness().await;
    let runs = send_tasks(&h, "t.echo", MORE_THAN_ONE_BYTE_COUNTS).await;
    let members: Vec<WaitMemberRequest> = runs.iter().copied().map(end_of).collect();
    let run = h.start_graph(WAITER, 1, b"{}").await;
    let seen = SeenAll::default();
    suspends(&h, all_of(&members, &seen)).await;
    store_an_answer_of_each(&h, run, runs.len()).await;
    completes(&h, all_of(&members, &seen)).await;

    let answer = seen.lock().expect("seen").take();
    let Some(WaitAllAnswer::AllEnded { members: answers }) = answer else {
        panic!("expected every answer, got {answer:?}");
    };
    let results: Vec<Option<Vec<u8>>> = answers.into_iter().map(result_of_ended_task).collect();
    assert_eq!(results, vec![Some(plain_stored(b"1")); runs.len()]);
}

/// Stores the end with a value of each of the `members` members of wait step 1.
async fn store_an_answer_of_each(h: &GraphTestHarness, run: Uuid, members: usize) {
    let deadline = test_deadline();
    let now = Utc::now();
    let answer = StoredChangeAnswer::Observed(StoredObservedFact::TaskEnded {
        outcome: TaskEndOutcome::Completed,
        ended_at: now,
        cancel_cause: None,
        deadline_cause: None,
        failure: None,
        stored_result: Some(plain_stored(b"1")),
        codec_root: perennial_core_model::core::value_codec::CodecRoot::task_run(uuid::Uuid::nil()),
    });
    let mut conn = checkout_batch(&h.pool, &TEST_CHECKOUT, deadline)
        .await
        .expect("a pool connection");
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("a transaction");
    let mut inserts = AnswerInserts::of(AnsweredWait {
        workflow_run_id: run,
        step_seq: 1,
        answered_at: now,
    });
    for member in 0..members {
        let member = MemberPosition::of_index(member).expect("a member position");
        let _bytes = inserts
            .add_in(&mut tx, StatementLog::Off, member, &answer, deadline)
            .await
            .expect("add the answer");
    }
    inserts
        .finish_in(&mut tx, StatementLog::Off, deadline)
        .await
        .expect("store the answers");
    tx.commit(deadline).await.expect("commit");
}

/// A run whose row a writer holds is not waited for, and a run with no waiter
/// row is not confirmed: the change-waiter pass deleted the row for a change
/// that nobody read.
#[tokio::test]
async fn a_target_is_confirmed_only_when_it_is_unchanged_and_free_and_has_its_waiter_row() {
    let h = harness().await;
    let tasks = send_tasks(&h, "t.echo", 3).await;
    let [free, held, without_row] = [tasks[0], tasks[1], tasks[2]];
    let waiter = WorkflowRunLocation {
        workflow_run_id: h.start_graph(WAITER, 1, b"{}").await,
        retention_class_id: h.workflow_class_id,
    };
    let mut targets = Vec::new();
    for _ in 0..2 {
        targets.push(WorkflowRunLocation {
            workflow_run_id: h.start_graph(WAITER, 1, b"{}").await,
            retention_class_id: h.workflow_class_id,
        });
    }
    let state_after = |run: WorkflowRunLocation, seen: i32| WaitedFact {
        watched: WatchedFact::WorkflowRun {
            run,
            fact: WorkflowRunFact::State,
        },
        token: SeenToken::StateChangeSeq(seen),
    };
    let end = |run: TaskRunLocation| WaitedFact {
        watched: WatchedFact::TaskRun {
            run,
            fact: TaskRunFact::End,
        },
        token: SeenToken::NotSeenYet,
    };
    let with_row = [
        end(free),
        end(held),
        state_after(targets[0], 1),
        state_after(targets[1], 1),
    ];
    register(&h, waiter, &with_row).await;
    let _changed =
        h.db.client()
            .execute(
                "UPDATE perennial.perennial_workflow_runs SET state_change_seq = 2 WHERE id = $1",
                &[&targets[1].workflow_run_id],
            )
            .await
            .expect("change the state count");
    let mut facts = with_row.to_vec();
    facts.push(end(without_row));

    let mut writer = connect(h.db.url()).await;
    let open = writer.transaction().await.expect("the writer begins");
    let _held = open
        .query(
            "SELECT 1 FROM perennial.perennial_attempt_queue WHERE task_run_id = $1 FOR UPDATE",
            &[&held.task_run_id],
        )
        .await
        .expect("the writer holds the entry");
    let confirmed = confirm(&h, waiter, &facts).await;
    let unchanged = [free.task_run_id, targets[0].workflow_run_id];
    assert_eq!(confirmed, BTreeSet::from(unchanged));

    open.rollback().await.expect("the writer gives up");
    let confirmed = confirm(&h, waiter, &facts).await;
    let unchanged = [
        free.task_run_id,
        held.task_run_id,
        targets[0].workflow_run_id,
    ];
    assert_eq!(confirmed, BTreeSet::from(unchanged));
}

async fn register(h: &GraphTestHarness, waiter: WorkflowRunLocation, facts: &[WaitedFact]) {
    let registrations: Vec<ChangeWaiterRegistration> = facts
        .iter()
        .map(|fact| ChangeWaiterRegistration {
            watched: fact.watched,
            token: fact.token,
            waiter,
            waiter_step_seq: 1,
        })
        .collect();
    let deadline = test_deadline();
    let mut conn = checkout_batch(&h.pool, &TEST_CHECKOUT, deadline)
        .await
        .expect("a pool connection");
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("a transaction");
    register_change_waiters_in_tx(&mut tx, StatementLog::Off, &registrations, deadline)
        .await
        .expect("the waiter rows");
    tx.commit(deadline).await.expect("commit");
}

async fn confirm(
    h: &GraphTestHarness,
    waiter: WorkflowRunLocation,
    facts: &[WaitedFact],
) -> BTreeSet<Uuid> {
    let deadline = test_deadline();
    let mut conn = checkout_batch(&h.pool, &TEST_CHECKOUT, deadline)
        .await
        .expect("a pool connection");
    confirm_unchanged_targets_on(
        &mut conn,
        StatementLog::Off,
        waiter.workflow_run_id,
        facts,
        deadline,
    )
    .await
    .expect("the confirmation")
}

#[tokio::test]
async fn a_wait_on_many_keys_of_one_signal_looks_its_name_up_once() {
    let h = harness().await;
    let members: Vec<WaitMemberRequest> = (0..3)
        .map(|key| ask(SignalMatchKey::Key(format!("key {key}"))))
        .collect();
    let _run = h.start_graph(WAITER, 1, b"{}").await;
    let seen = SeenFirst::default();
    let capture = LogCapture::new();
    let outcome = {
        let _capturing = capture.set_default();
        wake_up(&h, StatementLog::Info, first_of(&members, &seen)).await
    };
    assert!(
        matches!(outcome, Ok(DurableTurnOutcome::Suspend { .. })),
        "got {outcome:?}"
    );
    let lookups = capture
        .events()
        .iter()
        .filter(|event| event.field("statement") == Some("durable_waits_lookup_signal_name"))
        .count();
    assert_eq!(lookups, 1);
}
