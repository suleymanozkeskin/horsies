//! Live PostgreSQL tests of the held workflow calls of a caller's transaction,
//! the recorded calls of a durable function (send, start, read,
//! signal-or-start), the stored answers of a wait for all, the change waits on
//! a workflow run's state and published value, the race of a change wait with
//! a task publish, and the key-run refusals of signal-or-start.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use uuid::Uuid;

use super::tests::{
    approval, at, begin_next, count, durable, finish_step_tasks, request, send, state_of, turn,
    until_hour, waits_for_ask, BodyFuture,
};
use super::*;
use crate::broker::core_rows::{checkout_batch, StatementLog};
use crate::broker::enqueue_task::{send_task, NoticeDrain, SendMode};
use crate::broker::outbox::{
    call_answer_perennial, start_batch_in_caller_tx, start_in_caller_tx, AppliedCommandOutcome,
    CallAnswerOutcome, CallRefusedAtApply,
};
use crate::broker::published_values::{
    publish_task_value, PublishTaskValueOutcome, PublishTaskValueRequest,
};
use crate::durable::inline_step::InlineStepConfig;
use crate::durable::recorded_calls::{
    DurableSignalOrStartRequest, RecordedRead, RecordedReadRefusal, RecordedReadTarget,
    RecordedReadWhat, RecordedRunRefusal, RecordedSend, RecordedSignalOrStart, RecordedStart,
};
use crate::durable::waits::{
    ChangeAnswer, ChangeOfMember, SignalArrival, WaitAllAnswer, WaitAllMemberAnswer,
    WaitFirstAnswer, WaitMember, WaitUntil,
};
use crate::durable::{
    DurableBodyError, DurableBodyResult, DurableContext, DurableTaskRequest, DurableTurnOutcome,
};
use crate::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
use crate::history::identity::uuid7::mint_workflow_id;
use crate::worker::relay::relay_same_db_commands;
use crate::workflow_engine::change_waiters::{
    read_change_fact_in_tx, register_change_waiters_in_tx, run_change_waiter_pass,
    ChangeMemberRefusal, ChangeWaiterRegistration, MemberFactRead, ObservedFact, SeenToken,
    TaskRunFact, TaskRunLocation, WatchedFact, WorkflowRunFact,
};
use crate::workflow_engine::graph_runtime::GraphTimerTarget;
use crate::workflow_engine::port_tests::support::{
    GraphTestHarness, HarnessConfig, RunningTestAttempt,
};
use crate::workflow_engine::start::{prepare_workflow_start, WorkflowStartItem};
use perennial_core_db::db::{IsolationLevel, TypedStatement};
use perennial_core_model::catalog::{TaskRunStateCode, WorkflowRunState};
use perennial_core_model::core::config::app_databases::AppDatabaseName;
use perennial_core_model::core::defaults::RELAY_BATCH;
use perennial_core_model::core::lifecycle::AttemptFence;
use perennial_core_model::core::task::send_types::SendOnce;

static TEST_CHECKOUT: TypedStatement = TypedStatement::new("calls_tests_checkout", "SELECT 1", &[]);

/// The workflows of these tests: `dur.sig` (signals approval and ask),
/// `dur.peer` (signal ask) and `dur.pub` (signal ask, published value progress).
async fn calls_fixture() -> GraphTestHarness {
    let cfg = HarnessConfig::default()
        .with_workflow(
            durable("dur.sig")
                .with_signal("approval", 2)
                .with_signal("ask", 4),
        )
        .with_workflow(
            durable("dur.peer")
                .with_signal("ask", 4)
                .with_published_value("stage"),
        )
        .with_workflow(
            durable("dur.pub")
                .with_signal("ask", 4)
                .with_published_value("progress"),
        )
        .observing_all_definitions();
    GraphTestHarness::new(cfg).await
}

async fn scalar_uuid(h: &GraphTestHarness, sql: &str, run: Uuid) -> Option<Uuid> {
    let client = crate::test_support::connect(h.db.url()).await;
    client
        .query_opt(sql, &[&run])
        .await
        .expect("query")
        .map(|row| row.get(0))
}

pub(super) async fn execute(h: &GraphTestHarness, sql: &str, run: Uuid) {
    let client = crate::test_support::connect(h.db.url()).await;
    let _rows = client.execute(sql, &[&run]).await.expect("execute");
}

pub(super) async fn pass(h: &GraphTestHarness) -> usize {
    run_change_waiter_pass(&h.pool, StatementLog::Off)
        .await
        .expect("pass")
        .waiters_woken
}

fn keyed_start(h: &GraphTestHarness, workflow: &str, key: &str, input: &[u8]) -> WorkflowStartItem {
    let mut item = WorkflowStartItem::new(workflow, Some(1), h.workflow_class_id, input.to_vec());
    item.once = Some(SendOnce::new(key, 3600).expect("once"));
    item
}

pub(super) fn state_member(
    h: &GraphTestHarness,
    run: Uuid,
    seen_state_change_seq: i32,
) -> WaitMember {
    WaitMember::Change(ChangeOfMember::Observe {
        watched: WatchedFact::WorkflowRun {
            run: at(h, run),
            fact: WorkflowRunFact::State,
        },
        after: SeenToken::StateChangeSeq(seen_state_change_seq),
    })
}

pub(super) fn end_member(h: &GraphTestHarness, run: Uuid) -> WaitMember {
    WaitMember::Change(ChangeOfMember::Observe {
        watched: WatchedFact::WorkflowRun {
            run: at(h, run),
            fact: WorkflowRunFact::End,
        },
        after: SeenToken::NotSeenYet,
    })
}

/// A state change of a run with its change notice, as an operator pause or
/// resume writes it (the pause and resume commands are not part of these tests).
async fn set_paused(h: &GraphTestHarness, run: Uuid, paused: bool) {
    let set = if paused {
        "UPDATE perennial.perennial_workflow_runs SET state = 2, state_change_seq = state_change_seq + 1, pause_reason = 1, pause_event_seq = 1 WHERE id = $1"
    } else {
        "UPDATE perennial.perennial_workflow_runs SET state = 1, state_change_seq = state_change_seq + 1, pause_reason = NULL, pause_event_seq = NULL WHERE id = $1"
    };
    execute(h, set, run).await;
    execute(
        h,
        "INSERT INTO perennial.perennial_run_change_notices (target_id, noticed_at, value_name_id, target_kind, fact_kind) \
         SELECT DISTINCT w.target_id, now(), 0, 2, 2 FROM perennial.perennial_run_change_waiters w \
         WHERE w.target_id = $1 AND w.fact_kind = 2 ON CONFLICT DO NOTHING",
        run,
    )
    .await;
}

pub(super) async fn park<F>(h: &GraphTestHarness, body: F)
where
    F: for<'a> FnOnce(&'a mut DurableContext) -> BodyFuture<'a> + Send,
{
    let parked = turn(h, body).await;
    assert!(
        matches!(parked.outcome, DurableTurnOutcome::Suspend { .. }),
        "expected a suspend, got {:?}",
        parked.outcome
    );
}

// ---------------------------------------------------------------------------
// The stored answers of a wait for all
// ---------------------------------------------------------------------------

async fn waits_for_all(
    ctx: &mut DurableContext,
    members: Vec<WaitMember>,
    seen: Arc<Mutex<Vec<WaitAllAnswer>>>,
) -> Result<DurableBodyResult, DurableBodyError> {
    let answer = ctx.wait_all(&members, &[], until_hour()).await?;
    seen.lock().expect("seen").push(answer);
    ctx.wait_first(&[approval()], until_hour()).await?;
    Ok(DurableBodyResult::Completed(b"null".to_vec()))
}

fn all_turn(
    members: &[WaitMember],
    seen: &Arc<Mutex<Vec<WaitAllAnswer>>>,
) -> impl for<'a> FnOnce(&'a mut DurableContext) -> BodyFuture<'a> {
    let (members, seen) = (members.to_vec(), Arc::clone(seen));
    move |ctx| Box::pin(waits_for_all(ctx, members, seen))
}

#[tokio::test]
async fn a_change_member_answered_and_then_changed_back_still_counts_its_row_goes_when_the_step_ends_and_replay_reads_the_outcome(
) {
    let h = calls_fixture().await;
    let target = h.start_graph("dur.peer", 1, b"{}").await;
    park(&h, |ctx| Box::pin(waits_for_ask(ctx))).await;
    let other = h.start_graph("dur.peer", 1, b"{}").await;
    park(&h, |ctx| Box::pin(waits_for_ask(ctx))).await;
    let waiter = h.start_graph("dur.sig", 1, b"{}").await;
    let members = vec![state_member(&h, target, 1), end_member(&h, other)];
    let seen = Arc::new(Mutex::new(Vec::new()));
    park(&h, all_turn(&members, &seen)).await;
    let answers =
        "SELECT count(*) FROM perennial.perennial_workflow_run_wait_answers WHERE workflow_run_id = $1";
    assert_eq!(count(&h, answers, waiter).await, 0);

    set_paused(&h, target, true).await;
    assert_eq!(pass(&h).await, 1);
    park(&h, all_turn(&members, &seen)).await;
    assert_eq!(
        count(&h, answers, waiter).await,
        1,
        "the state change is stored"
    );
    set_paused(&h, target, false).await;

    send(&h, request(&h, other, "dur.peer", "ask", b"1"))
        .await
        .expect("delivered");
    let _other_done = turn(&h, |ctx| Box::pin(waits_for_ask(ctx))).await;
    assert_eq!(pass(&h).await, 1);
    park(&h, all_turn(&members, &seen)).await;
    assert_eq!(
        count(&h, answers, waiter).await,
        0,
        "the step end deletes the rows"
    );
    send(&h, request(&h, waiter, "dur.sig", "approval", b"1"))
        .await
        .expect("delivered");
    let done = turn(&h, all_turn(&members, &seen)).await;
    assert!(matches!(done.outcome, DurableTurnOutcome::Completed { .. }));

    let seen = seen.lock().expect("seen").clone();
    assert_eq!(seen.len(), 2, "the answer and its replay");
    assert_eq!(seen[0], seen[1], "the replay reads the recorded outcome");
    let WaitAllAnswer::AllEnded { members: answered } = &seen[0] else {
        panic!("expected AllEnded, got {:?}", seen[0]);
    };
    assert!(matches!(
        answered.as_slice(),
        [
            WaitAllMemberAnswer::Change(ChangeAnswer::Observed(ObservedFact::WorkflowState {
                state,
                ..
            })),
            WaitAllMemberAnswer::Change(ChangeAnswer::Observed(ObservedFact::WorkflowEnded {
                state: WorkflowRunState::Completed,
                ended_at: _,
                cancel_cause: None,
                deadline_cause: None,
                failure: None,
                ..
            })),
        ] if state.run.state == WorkflowRunState::Paused
    ));
}

// ---------------------------------------------------------------------------
// Live change waits on a workflow run's state and published value
// ---------------------------------------------------------------------------

async fn waits_on(
    ctx: &mut DurableContext,
    member: WaitMember,
    seen: Arc<Mutex<Option<WaitFirstAnswer>>>,
) -> Result<DurableBodyResult, DurableBodyError> {
    let answer = ctx.wait_first(&[member], until_hour()).await?;
    *seen.lock().expect("seen") = Some(answer);
    Ok(DurableBodyResult::Completed(b"null".to_vec()))
}

fn first_turn(
    member: &WaitMember,
    seen: &Arc<Mutex<Option<WaitFirstAnswer>>>,
) -> impl for<'a> FnOnce(&'a mut DurableContext) -> BodyFuture<'a> {
    let (member, seen) = (member.clone(), Arc::clone(seen));
    move |ctx| Box::pin(waits_on(ctx, member, seen))
}

/// Waits for `ask`, starts a step, waits for the second `ask` (keyed
/// "second") and returns: with the step running, the run enters ending.
pub(super) async fn asks_then_ends_with_an_open_step(
    ctx: &mut DurableContext,
) -> Result<DurableBodyResult, DurableBodyError> {
    waits_for_ask_only(ctx).await?;
    let _open = ctx
        .start_task(DurableTaskRequest::new("t.echo", b"\"x\"".to_vec()))
        .await?;
    ctx.wait_first(&[second_ask()], until_hour()).await?;
    Ok(DurableBodyResult::Completed(b"null".to_vec()))
}

/// Sends the second `ask` (match key "second") to a run.
async fn send_second_ask(h: &GraphTestHarness, run: Uuid, workflow: &str) {
    let mut second = request(h, run, workflow, "ask", b"2");
    second.match_key = SignalMatchKey::Key("second".to_owned());
    let _delivered = send(h, second).await.expect("delivered");
}

/// Drives a parked `asks_then_ends_with_an_open_step` run into ending: its
/// step task begins, then the second `ask` lets the body return.
pub(super) async fn drive_into_ending(
    h: &GraphTestHarness,
    run: Uuid,
    workflow: &str,
) -> RunningTestAttempt {
    park(h, |ctx| Box::pin(asks_then_ends_with_an_open_step(ctx))).await;
    let running = h
        .claim_and_begin_one_task()
        .await
        .expect("the step task is due");
    send_second_ask(h, run, workflow).await;
    let ending = turn(h, |ctx| Box::pin(asks_then_ends_with_an_open_step(ctx))).await;
    assert!(
        matches!(ending.outcome, DurableTurnOutcome::Ending { .. }),
        "expected ending, got {:?}",
        ending.outcome
    );
    running
}

async fn waits_for_ask_only(ctx: &mut DurableContext) -> Result<(), DurableBodyError> {
    let ask = WaitMember::Signal(SignalArrival::Declared {
        name: "ask".to_owned(),
        match_key: SignalMatchKey::NoKey,
    });
    ctx.wait_first(&[ask], until_hour()).await?;
    Ok(())
}

#[tokio::test]
async fn a_live_state_wait_on_a_workflow_run_is_answered_by_its_change_to_ending() {
    let h = calls_fixture().await;
    let target = h.start_graph("dur.peer", 1, b"{}").await;
    park(&h, |ctx| Box::pin(asks_then_ends_with_an_open_step(ctx))).await;
    let _waiter = h.start_graph("dur.sig", 1, b"{}").await;
    let member = state_member(&h, target, 1);
    let seen = Arc::new(Mutex::new(None));
    park(&h, first_turn(&member, &seen)).await;
    send(&h, request(&h, target, "dur.peer", "ask", b"1"))
        .await
        .expect("delivered");
    let _running = drive_into_ending(&h, target, "dur.peer").await;
    assert_eq!(state_of(&h, target).await, WorkflowRunState::Ending);
    assert_eq!(pass(&h).await, 1);
    let _woken = turn(&h, first_turn(&member, &seen)).await;
    assert!(matches!(
        seen.lock().expect("seen").clone(),
        Some(WaitFirstAnswer::Changed {
            answer: ChangeAnswer::Observed(ObservedFact::WorkflowState {
                state,
                ..
            }),
            ..
        }) if state.run.state == WorkflowRunState::Ending
    ));
}

async fn publishes_progress(
    ctx: &mut DurableContext,
) -> Result<DurableBodyResult, DurableBodyError> {
    waits_for_ask_only(ctx).await?;
    ctx.publish("progress", b"7").await?;
    ctx.wait_first(&[second_ask()], until_hour()).await?;
    Ok(DurableBodyResult::Completed(b"null".to_vec()))
}

fn second_ask() -> WaitMember {
    WaitMember::Signal(SignalArrival::Declared {
        name: "ask".to_owned(),
        match_key: SignalMatchKey::Key("second".to_owned()),
    })
}

/// Waits for `ask` for a day: its wake-up is not due when the wait of another
/// run reaches its hour.
async fn waits_for_ask_for_a_day(
    ctx: &mut DurableContext,
) -> Result<DurableBodyResult, DurableBodyError> {
    let ask = WaitMember::Signal(SignalArrival::Declared {
        name: "ask".to_owned(),
        match_key: SignalMatchKey::NoKey,
    });
    let a_day = WaitUntil::Bound(GraphTimerTarget::after_duration(Duration::from_secs(
        86_400,
    )));
    ctx.wait_first(&[ask], a_day).await?;
    Ok(DurableBodyResult::Completed(b"null".to_vec()))
}

#[tokio::test]
async fn a_change_member_on_a_run_that_never_changes_returns_time_reached_at_its_until() {
    let h = calls_fixture().await;
    h.install_test_clock().await;
    let target = h.start_graph("dur.peer", 1, b"{}").await;
    park(&h, |ctx| Box::pin(waits_for_ask_for_a_day(ctx))).await;
    let _waiter = h.start_graph("dur.sig", 1, b"{}").await;
    let member = end_member(&h, target);
    let seen = Arc::new(Mutex::new(None));
    park(&h, first_turn(&member, &seen)).await;
    assert!(
        begin_next(&h).await.is_none(),
        "no wake-up is due before the until of the wait"
    );
    assert!(seen.lock().expect("seen").is_none(), "the wait is open");

    h.advance_clock(3_601).await;
    let done = turn(&h, first_turn(&member, &seen)).await;
    assert!(matches!(done.outcome, DurableTurnOutcome::Completed { .. }));
    assert!(matches!(
        seen.lock().expect("seen").clone(),
        Some(WaitFirstAnswer::TimeReached { .. })
    ));
}

#[tokio::test]
async fn a_live_published_value_wait_on_a_workflow_run_is_answered_by_its_publish() {
    let h = calls_fixture().await;
    let target = h.start_graph("dur.pub", 1, b"{}").await;
    park(&h, |ctx| Box::pin(publishes_progress(ctx))).await;
    let client = crate::test_support::connect(h.db.url()).await;
    let value_name_id: i32 = client
        .query_one(
            "SELECT value_name_id FROM perennial.perennial_value_names WHERE owner_kind = 2 AND name = 'progress'",
            &[],
        )
        .await
        .expect("value name")
        .get(0);
    let _waiter = h.start_graph("dur.sig", 1, b"{}").await;
    let member = WaitMember::Change(ChangeOfMember::Observe {
        watched: WatchedFact::WorkflowRun {
            run: at(&h, target),
            fact: WorkflowRunFact::PublishedValue { value_name_id },
        },
        after: SeenToken::NotSeenYet,
    });
    let seen = Arc::new(Mutex::new(None));
    park(&h, first_turn(&member, &seen)).await;
    send(&h, request(&h, target, "dur.pub", "ask", b"1"))
        .await
        .expect("delivered");
    park(&h, |ctx| Box::pin(publishes_progress(ctx))).await;
    assert_eq!(pass(&h).await, 1);
    let _woken = turn(&h, first_turn(&member, &seen)).await;
    assert!(matches!(
        seen.lock().expect("seen").clone(),
        Some(WaitFirstAnswer::Changed {
            answer: ChangeAnswer::Observed(ObservedFact::WorkflowPublished { .. }),
            ..
        })
    ));
}

#[tokio::test]
async fn a_change_wait_on_the_task_run_of_an_inline_step_is_refused_as_running_inside_a_wake_up() {
    let h = calls_fixture().await;
    let owner = h.start_graph("dur.peer", 1, b"{}").await;
    park(&h, |ctx| {
        Box::pin(async move {
            let _out = ctx
                .inline_step(
                    "t.echo",
                    b"\"in\"".to_vec(),
                    InlineStepConfig::default(),
                    &[],
                    |input| async move { Ok(input) },
                )
                .await?;
            waits_for_ask_only(ctx).await?;
            Ok(DurableBodyResult::Completed(b"null".to_vec()))
        })
    })
    .await;
    let client = crate::test_support::connect(h.db.url()).await;
    let row = client
        .query_one(
            "SELECT id, retention_class_id FROM perennial.perennial_task_runs WHERE workflow_run_id = $1 AND invocation = 2",
            &[&owner],
        )
        .await
        .expect("the inline step's task run");
    let member = WaitMember::Change(ChangeOfMember::Observe {
        watched: WatchedFact::TaskRun {
            run: TaskRunLocation {
                task_run_id: row.get(0),
                retention_class_id: row.get(1),
            },
            fact: TaskRunFact::End,
        },
        after: SeenToken::NotSeenYet,
    });
    let _waiter = h.start_graph("dur.sig", 1, b"{}").await;
    let seen = Arc::new(Mutex::new(None));
    let answered = turn(&h, first_turn(&member, &seen)).await;
    assert!(matches!(
        answered.outcome,
        DurableTurnOutcome::Completed { .. }
    ));
    assert!(matches!(
        seen.lock().expect("seen").clone(),
        Some(WaitFirstAnswer::Changed {
            answer: ChangeAnswer::Refused(ChangeMemberRefusal::WaitTargetRunsInsideWakeUp),
            ..
        })
    ));
}

// ---------------------------------------------------------------------------
// The race of a change wait with a task publish
// ---------------------------------------------------------------------------

async fn running_task_with_value(h: &GraphTestHarness) -> (RunningTestAttempt, i32) {
    let item = TaskSendItem::new("t.echo", h.task_class_id, b"\"x\"".to_vec());
    let prepared = prepare_task_send(&item, &PrepareSendConfig::default()).expect("prepared");
    let _sent = send_task(
        &h.pool,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepared,
        SendMode::Fresh,
    )
    .await
    .expect("sent");
    let running = h.claim_and_begin_one_task().await.expect("a task is due");
    let client = crate::test_support::connect(h.db.url()).await;
    let _named = client
        .execute(
            "INSERT INTO perennial.perennial_value_names (value_name_id, owner_kind, task_name_id, name) \
             VALUES (9101, 1, $1, 'progress')",
            &[&running.claimed.task_name_id],
        )
        .await
        .expect("value name");
    (running, 9101)
}

fn publish_request(
    running: &RunningTestAttempt,
    worker_id: i32,
    value_name_id: i32,
) -> PublishTaskValueRequest {
    PublishTaskValueRequest {
        fence: AttemptFence {
            task_run_id: running.claimed.task_run_id,
            claim_generation: running.claimed.claim_generation,
            worker_id,
            attempt: running.claimed.attempt,
        },
        retention_class_id: running.claimed.retention_class_id,
        value_name_id,
        value: b"1".to_vec(),
        codec_root: running.ctx.tree_root,
        stored_value_limit: None,
    }
}

/// Waits (bounded) until one session of the test database waits on a lock.
pub(super) async fn wait_for_lock_waiter(h: &GraphTestHarness) -> bool {
    let client = crate::test_support::connect(h.db.url()).await;
    for _poll in 0..100 {
        let waiting: i64 = client
            .query_one(
                "SELECT count(*) FROM pg_stat_activity \
                 WHERE datname = current_database() AND wait_event_type = 'Lock'",
                &[],
            )
            .await
            .expect("activity")
            .get(0);
        if waiting > 0 {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    false
}

/// The registration of a published value wait in its own transaction: the
/// fact read under the entry's `FOR SHARE`, then a waiter row when it waits.
async fn register_publish_wait(
    pool: Arc<perennial_core_db::db::CorePool>,
    watched: WatchedFact,
    token: SeenToken,
    waiter: WorkflowRunLocation,
) -> MemberFactRead {
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(&pool, &TEST_CHECKOUT, deadline)
        .await
        .expect("checkout");
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let read = read_change_fact_in_tx(&mut tx, StatementLog::Off, watched, token, deadline)
        .await
        .expect("read");
    if let MemberFactRead::Unchanged(seen) = read {
        let registration = ChangeWaiterRegistration {
            watched,
            token: seen,
            waiter,
            waiter_step_seq: 1,
        };
        register_change_waiters_in_tx(&mut tx, StatementLog::Off, &[registration], deadline)
            .await
            .expect("register");
    }
    tx.commit(deadline).await.expect("commit");
    read
}

#[tokio::test]
async fn a_change_wait_and_a_task_publish_serialize_on_the_entry_lock_in_both_orders() {
    let h = calls_fixture().await;
    let (running, value_name_id) = running_task_with_value(&h).await;
    let watched = WatchedFact::TaskRun {
        run: TaskRunLocation {
            task_run_id: running.claimed.task_run_id,
            retention_class_id: running.claimed.retention_class_id,
        },
        fact: TaskRunFact::PublishedValue { value_name_id },
    };
    let waiter = at(&h, mint_workflow_id().expect("waiter id"));
    registration_first_then_publish(&h, &running, value_name_id, waiter).await;
    publish_first_then_registration(&h, &running, watched, waiter).await;
}

/// The registration holds the entry FOR SHARE first: the publish waits for it,
/// and its later statement sees the waiter row and writes the notice.
async fn registration_first_then_publish(
    h: &GraphTestHarness,
    running: &RunningTestAttempt,
    value_name_id: i32,
    waiter: WorkflowRunLocation,
) {
    let client = crate::test_support::connect(h.db.url()).await;
    client.batch_execute("BEGIN").await.expect("begin");
    let _locked = client
        .execute(
            "SELECT state FROM perennial.perennial_attempt_queue WHERE task_run_id = $1 FOR SHARE",
            &[&running.claimed.task_run_id],
        )
        .await
        .expect("for share");
    let _row = client
        .execute(
            "INSERT INTO perennial.perennial_run_change_waiters VALUES ($1, $2, 1, $3, NULL, 0, $4, 1, 3)",
            &[
                &running.claimed.task_run_id,
                &waiter.workflow_run_id,
                &value_name_id,
                &waiter.retention_class_id,
            ],
        )
        .await
        .expect("waiter row");
    let pool = Arc::clone(&h.pool);
    let publish_call = publish_request(running, h.ids.worker_id, value_name_id);
    let publish = tokio::spawn(async move {
        publish_task_value(
            &pool,
            StatementLog::Off,
            crate::broker::enqueue_task::NoticeDrain::LeaveInOutbox,
            &publish_call,
            None,
        )
        .await
    });
    assert!(
        wait_for_lock_waiter(h).await,
        "the publish waits for the registration"
    );
    client.batch_execute("COMMIT").await.expect("commit");
    let published = publish.await.expect("join").expect("publish");
    assert!(matches!(
        published,
        PublishTaskValueOutcome::Published {
            publish_count: 1,
            change_notice_emitted: true,
            ..
        }
    ));
}

/// The publish holds the entry FOR NO KEY UPDATE first: the registration waits
/// for it, and its read sees the new value past its token.
async fn publish_first_then_registration(
    h: &GraphTestHarness,
    running: &RunningTestAttempt,
    watched: WatchedFact,
    waiter: WorkflowRunLocation,
) {
    let client = crate::test_support::connect(h.db.url()).await;
    client.batch_execute("BEGIN").await.expect("begin");
    let _locked = client
        .execute(
            "SELECT state FROM perennial.perennial_attempt_queue WHERE task_run_id = $1 FOR NO KEY UPDATE",
            &[&running.claimed.task_run_id],
        )
        .await
        .expect("for no key update");
    let _bumped = client
        .execute(
            "UPDATE perennial.perennial_task_run_published_values SET publish_count = publish_count + 1 \
             WHERE task_run_id = $1",
            &[&running.claimed.task_run_id],
        )
        .await
        .expect("publish again");
    let registration = tokio::spawn(register_publish_wait(
        Arc::clone(&h.pool),
        watched,
        SeenToken::PublishCount(1),
        waiter,
    ));
    assert!(
        wait_for_lock_waiter(h).await,
        "the registration waits for the publish"
    );
    client.batch_execute("COMMIT").await.expect("commit");
    let read = registration.await.expect("join");
    let WatchedFact::TaskRun {
        fact: TaskRunFact::PublishedValue { value_name_id },
        ..
    } = watched
    else {
        panic!("the watched fact is a published value of a task run");
    };
    assert!(
        matches!(
            &read,
            MemberFactRead::Changed(
                crate::workflow_engine::stored_run::StoredObservedFact::TaskPublished {
                    publish_count: 2,
                    value_name_id: read_id,
                    ..
                }
            ) if *read_id == value_name_id
        ),
        "the read names the value name of its watch: {read:?}"
    );
}

// ---------------------------------------------------------------------------
// Signal-or-start: the key's run is ending, or ended inside its window
// ---------------------------------------------------------------------------

fn keyed_signal_or_start(h: &GraphTestHarness) -> PreparedSignalOrStart {
    signal_or_start_with_key_window(h, "peer-1", KeyWindow::Timed)
}

/// How long the key of a keyed signal-or-start is kept after its run ends.
#[derive(Clone, Copy)]
enum KeyWindow {
    /// Kept for a bounded time.
    Timed,
    /// Kept forever.
    Forever,
}

fn signal_or_start_with_key_window(
    h: &GraphTestHarness,
    key: &str,
    window: KeyWindow,
) -> PreparedSignalOrStart {
    let mut item = keyed_start(h, "dur.peer", key, b"{}");
    if let KeyWindow::Forever = window {
        item.once = Some(SendOnce::forever(key).expect("a forever key"));
    }
    prepared_ask(&item, SignalDedup::ByRequestId)
}

/// The signal `ask` with the keyed start `item`.
fn prepared_ask(item: &WorkflowStartItem, dedup: SignalDedup) -> PreparedSignalOrStart {
    let start = prepare_workflow_start(item, &Default::default()).expect("start");
    prepare_signal_or_start(
        SignalOrStartRequest {
            start,
            signal_name: "ask".to_owned(),
            payload: b"1".to_vec(),
            match_key: SignalMatchKey::NoKey,
            dedup,
        },
        SignalSender::Caller,
    )
    .expect("prepared")
}

#[tokio::test]
async fn signal_or_start_refuses_a_key_run_that_is_ending_and_one_that_ended_inside_its_window() {
    let h = calls_fixture().await;
    let first = signal_or_start(
        &h.pool,
        StatementLog::Off,
        None,
        None,
        &keyed_signal_or_start(&h),
    )
    .await
    .expect("started");
    let SignalOrStartAnswer::StartedWithSignal {
        workflow_run_id: run,
        ..
    } = first
    else {
        panic!("expected StartedWithSignal, got {first:?}");
    };
    let running = drive_into_ending(&h, run, "dur.peer").await;
    let refused = signal_or_start(
        &h.pool,
        StatementLog::Off,
        None,
        None,
        &keyed_signal_or_start(&h),
    )
    .await;
    assert!(
        matches!(refused, Err(SignalOrStartError::Refused(SignalOrStartRefusal::KeyRunEnding { workflow_run_id })) if workflow_run_id == run),
        "got {refused:?}"
    );
    let echoed = running.ctx.raw_input[1..].to_vec();
    let outcome =
        crate::workflow_engine::port_tests::support::TaskHandlerOutcome::Completed(echoed);
    h.finish_running_attempt(&running, outcome, None).await;
    let _ended = turn(&h, |ctx| Box::pin(asks_then_ends_with_an_open_step(ctx))).await;
    assert_eq!(state_of(&h, run).await, WorkflowRunState::Completed);
    let refused = signal_or_start(
        &h.pool,
        StatementLog::Off,
        None,
        None,
        &keyed_signal_or_start(&h),
    )
    .await;
    assert!(
        matches!(refused, Err(SignalOrStartError::Refused(SignalOrStartRefusal::KeyRunEndedInsideWindow { workflow_run_id, window_ends_at: Some(_) })) if workflow_run_id == run),
        "got {refused:?}"
    );
}

/// The same call with its dedup key again, while the run of the key ends and after
/// it ended inside the window of the key: a duplicate each time.
#[tokio::test]
async fn the_same_signal_or_start_is_a_duplicate_while_its_key_refuses_a_new_start() {
    let h = calls_fixture().await;
    let call = || {
        prepared_ask(
            &keyed_start(&h, "dur.peer", "peer-1", b"{}"),
            SignalDedup::ByKey("ask-1".to_owned()),
        )
    };
    let first = signal_or_start(&h.pool, StatementLog::Off, None, None, &call())
        .await
        .expect("started");
    let SignalOrStartAnswer::StartedWithSignal {
        workflow_run_id: run,
        ..
    } = first
    else {
        panic!("expected StartedWithSignal, got {first:?}");
    };
    let is_duplicate = |answer: &Result<SignalOrStartAnswer, SignalOrStartError>| {
        matches!(
            answer,
            Ok(SignalOrStartAnswer::SignaledOpenRun {
                workflow_run_id,
                signal: SignalSendAnswer::Duplicate { .. },
                ..
            }) if *workflow_run_id == run
        )
    };
    let running = drive_into_ending(&h, run, "dur.peer").await;
    let again = signal_or_start(&h.pool, StatementLog::Off, None, None, &call()).await;
    assert!(is_duplicate(&again), "the run ends: {again:?}");

    let echoed = running.ctx.raw_input[1..].to_vec();
    let outcome =
        crate::workflow_engine::port_tests::support::TaskHandlerOutcome::Completed(echoed);
    h.finish_running_attempt(&running, outcome, None).await;
    let _ended = turn(&h, |ctx| Box::pin(asks_then_ends_with_an_open_step(ctx))).await;
    assert_eq!(state_of(&h, run).await, WorkflowRunState::Completed);
    let again = signal_or_start(&h.pool, StatementLog::Off, None, None, &call()).await;
    assert!(is_duplicate(&again), "inside the window: {again:?}");
    h.teardown().await;
}

#[tokio::test]
async fn signal_or_start_meets_an_ended_run_with_a_forever_key_and_the_call_refuses_it_by_name() {
    use crate::client_calls::refusal_of::RefusalOf;
    use perennial_core_model::core::call_name::CallName;
    use perennial_core_model::core::call_site::{CallSite, LostReplyRepair, StatementAccess};
    use perennial_core_model::refusal::{Failure, RefusalKind};
    let h = calls_fixture().await;
    let call = || signal_or_start_with_key_window(&h, "peer-forever", KeyWindow::Forever);
    let first = signal_or_start(&h.pool, StatementLog::Off, None, None, &call())
        .await
        .expect("started");
    let SignalOrStartAnswer::StartedWithSignal {
        workflow_run_id: run,
        ..
    } = first
    else {
        panic!("expected StartedWithSignal, got {first:?}");
    };
    let running = drive_into_ending(&h, run, "dur.peer").await;
    let echoed = running.ctx.raw_input[1..].to_vec();
    let outcome =
        crate::workflow_engine::port_tests::support::TaskHandlerOutcome::Completed(echoed);
    h.finish_running_attempt(&running, outcome, None).await;
    let _ended = turn(&h, |ctx| Box::pin(asks_then_ends_with_an_open_step(ctx))).await;
    assert_eq!(state_of(&h, run).await, WorkflowRunState::Completed);
    let refused = signal_or_start(&h.pool, StatementLog::Off, None, None, &call())
        .await
        .expect_err("the key of the ended run is kept forever");
    let site = CallSite {
        call: CallName::SignalOrStart,
        access: StatementAccess::Writes,
        lost_reply: LostReplyRepair::ReadOnly,
    };
    let Failure::Refused { kind, .. } = refused.failure(&site) else {
        panic!("a refusal, not a defect");
    };
    assert_eq!(
        kind,
        RefusalKind::KeyRunEndedKeyKeptForever {
            ended_run: perennial_core_model::refusal::WorkflowRunId::new(run)
        }
    );
}

// ---------------------------------------------------------------------------
// Held workflow starts of a caller's transaction
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_held_start_writes_one_queued_command_and_the_relay_starts_the_run_after_the_commit() {
    let h = calls_fixture().await;
    let database = AppDatabaseName::parse("main").expect("name");
    let item = keyed_start(&h, "dur.peer", "held-1", b"{}");
    let prepared = prepare_workflow_start(&item, &Default::default()).expect("prepared");
    let run = prepared.workflow_run_id;
    let deadline = h.pool.caller_work_deadline();
    let mut conn = checkout_batch(&h.pool, &TEST_CHECKOUT, deadline)
        .await
        .expect("checkout");
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let rolled = start_in_caller_tx(
        &mut tx,
        StatementLog::Off,
        database.clone(),
        &prepared,
        deadline,
    )
    .await
    .expect("held");
    crate::broker::core_rows::roll_back(tx, deadline)
        .await
        .expect("rollback");
    let commands = "SELECT count(*) FROM perennial.perennial_caller_commands WHERE command_id = $1";
    assert_eq!(
        count(&h, commands, rolled.call.command_id).await,
        0,
        "a rollback leaves no row"
    );

    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let held = start_in_caller_tx(
        &mut tx,
        StatementLog::Off,
        database.clone(),
        &prepared,
        deadline,
    )
    .await
    .expect("held");
    let runs = "SELECT count(*) FROM perennial.perennial_workflow_runs WHERE id = $1";
    assert_eq!(
        count(&h, runs, run).await,
        0,
        "the start is held, not written"
    );
    tx.commit(deadline).await.expect("commit");
    let answer = call_answer_perennial(&h.pool, StatementLog::Off, &database, &held.call)
        .await
        .expect("answer");
    assert_eq!(answer, CallAnswerOutcome::NotYetApplied);

    let report = relay_same_db_commands(&h.pool, StatementLog::Off, None, None, RELAY_BATCH)
        .await
        .expect("relay");
    assert_eq!(report.applied, 1);
    assert_eq!(count(&h, runs, run).await, 1);
    let answer = call_answer_perennial(&h.pool, StatementLog::Off, &database, &held.call)
        .await
        .expect("answer");
    assert_eq!(
        answer,
        CallAnswerOutcome::Applied(AppliedCommandOutcome::WorkflowStarted {
            workflow_run_id: run
        })
    );
}

#[tokio::test]
async fn a_held_start_batch_applies_all_or_none_and_a_key_conflict_is_stored_as_its_answer() {
    let h = calls_fixture().await;
    let database = AppDatabaseName::parse("main").expect("name");
    let items = vec![
        keyed_start(&h, "dur.peer", "batch-a", b"{}"),
        keyed_start(&h, "dur.peer", "batch-b", b"{}"),
    ];
    let batch = crate::workflow_engine::start::prepare_workflow_start_batch(
        &crate::workflow_engine::start::WorkflowStartBatch::new(items),
        &Default::default(),
    )
    .expect("batch");
    let deadline = h.pool.caller_work_deadline();
    let mut conn = checkout_batch(&h.pool, &TEST_CHECKOUT, deadline)
        .await
        .expect("checkout");
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let held = start_batch_in_caller_tx(
        &mut tx,
        StatementLog::Off,
        database.clone(),
        &batch,
        None,
        deadline,
    )
    .await
    .expect("held batch");
    let conflicting = prepare_workflow_start(
        &keyed_start(&h, "dur.peer", "batch-a", b"{\"other\":1}"),
        &Default::default(),
    )
    .expect("prepared");
    let conflict = start_in_caller_tx(
        &mut tx,
        StatementLog::Off,
        database.clone(),
        &conflicting,
        deadline,
    )
    .await
    .expect("held conflict");
    tx.commit(deadline).await.expect("commit");

    let report = relay_same_db_commands(&h.pool, StatementLog::Off, None, None, RELAY_BATCH)
        .await
        .expect("relay");
    assert_eq!((report.applied, report.refused.len()), (1, 1));
    let batch_answer = call_answer_perennial(&h.pool, StatementLog::Off, &database, &held.call)
        .await
        .expect("answer");
    assert!(matches!(
        batch_answer,
        CallAnswerOutcome::Applied(AppliedCommandOutcome::WorkflowBatchApplied {
            item_count: 2,
            started_count: 2,
            replayed_count: 0,
            items: _,
        })
    ));
    let conflict_answer =
        call_answer_perennial(&h.pool, StatementLog::Off, &database, &conflict.call)
            .await
            .expect("answer");
    assert!(matches!(
        conflict_answer,
        CallAnswerOutcome::RefusedAtApply(CallRefusedAtApply::WorkflowKeyConflict { existing_workflow_run_id, .. })
            if existing_workflow_run_id == batch.items[0].workflow_run_id
    ));
}

// ---------------------------------------------------------------------------
// Recorded calls of a durable function
// ---------------------------------------------------------------------------

type Seen<T> = Arc<Mutex<Vec<T>>>;

async fn sends_then_waits(
    ctx: &mut DurableContext,
    item: TaskSendItem,
    seen: Seen<RecordedSend>,
) -> Result<DurableBodyResult, DurableBodyError> {
    let sent = ctx.send(item).await?;
    seen.lock().expect("seen").push(sent);
    ctx.wait_first(&[approval()], until_hour()).await?;
    Ok(DurableBodyResult::Completed(b"null".to_vec()))
}

fn send_turn(
    item: &TaskSendItem,
    seen: &Seen<RecordedSend>,
) -> impl for<'a> FnOnce(&'a mut DurableContext) -> BodyFuture<'a> {
    let (item, seen) = (item.clone(), Arc::clone(seen));
    move |ctx| Box::pin(sends_then_waits(ctx, item, seen))
}

#[tokio::test]
async fn a_recorded_send_makes_one_task_run_sent_by_the_run_and_its_replay_sends_nothing_again() {
    let h = calls_fixture().await;
    let sender = h.start_graph("dur.sig", 1, b"{}").await;
    let seen = Arc::new(Mutex::new(Vec::new()));
    let item = TaskSendItem::new("t.echo", h.task_class_id, b"\"sent\"".to_vec());
    park(&h, send_turn(&item, &seen)).await;
    let sent_rows = "SELECT count(*) FROM perennial.perennial_task_runs \
                     WHERE sent_by_workflow_run_id = $1 AND origin = 7 AND sent_by_step_seq IS NOT NULL";
    assert_eq!(count(&h, sent_rows, sender).await, 1);
    let step = "SELECT task_run_id FROM perennial.perennial_workflow_run_steps \
                WHERE workflow_run_id = $1 AND kind = 18 AND state = 4";
    let recorded_run = scalar_uuid(&h, step, sender)
        .await
        .expect("the send step names its run");
    send(&h, request(&h, sender, "dur.sig", "approval", b"1"))
        .await
        .expect("delivered");
    let done = turn(&h, send_turn(&item, &seen)).await;
    assert!(matches!(done.outcome, DurableTurnOutcome::Completed { .. }));
    assert_eq!(
        count(&h, sent_rows, sender).await,
        1,
        "the replay sends nothing again"
    );
    let seen = seen.lock().expect("seen").clone();
    assert_eq!(seen.len(), 2);
    assert_eq!(seen[0], seen[1]);
    assert!(
        matches!(seen[0], RecordedSend::Sent { task_run_id, .. } if task_run_id == recorded_run)
    );
    let events = crate::feed::support::assert_pending_events_known(h.db.url()).await;
    assert!(
        events.iter().any(|event| matches!(
            event,
            crate::feed::event::FeedEvent::TaskRun(crate::feed::event::TaskRunEvent::Sent {
                origin: crate::feed::event::RunOrigin::SentByRun {
                    run: perennial_core_model::refusal::RunId::Workflow(run),
                    step: Some(_),
                },
                ..
            }) if run.uuid() == sender
        )),
        "a recorded send packs its run and its step: {events:?}"
    );
}

/// A deploy changes the retry policy, the priority and the retention of the
/// task that a waiting run sent. The body is the same, so its replay makes the
/// same call.
#[tokio::test]
async fn a_replay_after_a_deploy_that_changed_the_options_of_the_sent_task_makes_the_same_call() {
    let h = calls_fixture().await;
    let sender = h.start_graph("dur.sig", 1, b"{}").await;
    let seen = Arc::new(Mutex::new(Vec::new()));
    let item = TaskSendItem::new("t.echo", h.task_class_id, b"\"sent\"".to_vec());
    park(&h, send_turn(&item, &seen)).await;
    send(&h, request(&h, sender, "dur.sig", "approval", b"1"))
        .await
        .expect("delivered");
    let after_the_deploy = TaskSendItem {
        priority: 9,
        max_attempts: 3,
        retention_class_id: i16::MAX,
        ..item
    };
    let done = turn(&h, send_turn(&after_the_deploy, &seen)).await;
    assert!(
        matches!(done.outcome, DurableTurnOutcome::Completed { .. }),
        "{:?}",
        done.outcome
    );
    let seen = seen.lock().expect("seen").clone();
    assert_eq!(seen.len(), 2);
    assert_eq!(seen[0], seen[1]);
}

async fn starts_twice_then_waits(
    ctx: &mut DurableContext,
    items: (WorkflowStartItem, WorkflowStartItem),
    seen: Seen<(RecordedStart, RecordedStart)>,
) -> Result<DurableBodyResult, DurableBodyError> {
    let started = ctx.start(items.0).await?;
    let conflict = ctx.start(items.1).await?;
    seen.lock().expect("seen").push((started, conflict));
    ctx.wait_first(&[approval()], until_hour()).await?;
    Ok(DurableBodyResult::Completed(b"null".to_vec()))
}

fn start_turn(
    items: &(WorkflowStartItem, WorkflowStartItem),
    seen: &Seen<(RecordedStart, RecordedStart)>,
) -> impl for<'a> FnOnce(&'a mut DurableContext) -> BodyFuture<'a> {
    let (items, seen) = (items.clone(), Arc::clone(seen));
    move |ctx| Box::pin(starts_twice_then_waits(ctx, items, seen))
}

#[tokio::test]
async fn a_recorded_start_makes_one_root_run_started_by_the_run_and_a_key_conflict_is_recorded_failed(
) {
    let h = calls_fixture().await;
    let starter = h.start_graph("dur.sig", 1, b"{}").await;
    let seen = Arc::new(Mutex::new(Vec::new()));
    let items = (
        keyed_start(&h, "dur.peer", "rec-start", b"{}"),
        keyed_start(&h, "dur.peer", "rec-start", b"{\"other\":1}"),
    );
    park(&h, start_turn(&items, &seen)).await;
    let started_rows = "SELECT count(*) FROM perennial.perennial_workflow_runs \
                        WHERE started_by_workflow_run_id = $1 AND origin = 5";
    assert_eq!(count(&h, started_rows, starter).await, 1);
    let failed = "SELECT count(*) FROM perennial.perennial_workflow_run_steps s \
                  JOIN perennial.perennial_workflow_run_step_outcomes o \
                    ON o.workflow_run_id = s.workflow_run_id AND o.step_seq = s.step_seq \
                  JOIN perennial.perennial_error_codes c ON c.error_code_id = o.error_code_id \
                  WHERE s.workflow_run_id = $1 AND s.kind = 19 AND s.state = 5 AND c.code = 'KEY_CONFLICT'";
    assert_eq!(count(&h, failed, starter).await, 1);
    // The started run has been due longer than the starter, which the signal wakes.
    park(&h, |ctx| Box::pin(waits_for_ask(ctx))).await;
    send(&h, request(&h, starter, "dur.sig", "approval", b"1"))
        .await
        .expect("delivered");
    let done = turn(&h, start_turn(&items, &seen)).await;
    assert!(matches!(done.outcome, DurableTurnOutcome::Completed { .. }));
    assert_eq!(
        count(&h, started_rows, starter).await,
        1,
        "the replay starts nothing again"
    );
    let seen = seen.lock().expect("seen").clone();
    assert_eq!(seen.len(), 2);
    assert_eq!(seen[0], seen[1]);
    let (
        RecordedStart::Started {
            workflow_run_id, ..
        },
        RecordedStart::Refused(RecordedRunRefusal::KeyConflict {
            existing_run_id, ..
        }),
    ) = &seen[0]
    else {
        panic!("expected a start and a key conflict, got {:?}", seen[0]);
    };
    assert_eq!(workflow_run_id, existing_run_id);
    let events = crate::feed::support::assert_pending_events_known(h.db.url()).await;
    assert!(
        events.iter().any(|event| matches!(
            event,
            crate::feed::event::FeedEvent::WorkflowRun(
                crate::feed::event::WorkflowRunEvent::Started {
                    origin: crate::feed::event::RunOrigin::SentByRun {
                        run: perennial_core_model::refusal::RunId::Workflow(run),
                        step: Some(_),
                    },
                    ..
                }
            ) if run.uuid() == starter
        )),
        "a recorded start packs its run and its step: {events:?}"
    );
}

async fn reads_then_waits(
    ctx: &mut DurableContext,
    peer: WorkflowRunLocation,
    seen: Seen<Vec<RecordedRead>>,
) -> Result<DurableBodyResult, DurableBodyError> {
    let as_peer = RecordedReadTarget::WorkflowRun {
        run: peer,
        workflow_name: "dur.peer".to_owned(),
    };
    let as_other = RecordedReadTarget::WorkflowRun {
        run: peer,
        workflow_name: "dur.sig".to_owned(),
    };
    let unpublished = RecordedReadWhat::PublishedValue {
        value_name: "stage".to_owned(),
    };
    let reads = vec![
        ctx.read_other_run(as_peer.clone(), RecordedReadWhat::State)
            .await?,
        ctx.read_other_run(as_other, RecordedReadWhat::State)
            .await?,
        ctx.read_other_run(as_peer, unpublished).await?,
    ];
    seen.lock().expect("seen").push(reads);
    ctx.wait_first(&[approval()], until_hour()).await?;
    Ok(DurableBodyResult::Completed(b"null".to_vec()))
}

fn read_turn(
    peer: WorkflowRunLocation,
    seen: &Seen<Vec<RecordedRead>>,
) -> impl for<'a> FnOnce(&'a mut DurableContext) -> BodyFuture<'a> {
    let seen = Arc::clone(seen);
    move |ctx| Box::pin(reads_then_waits(ctx, peer, seen))
}

#[tokio::test]
async fn a_recorded_read_records_a_state_a_refusal_and_an_unpublished_value_once_and_replays_them()
{
    let h = calls_fixture().await;
    let target = h.start_graph("dur.peer", 1, b"{}").await;
    park(&h, |ctx| Box::pin(waits_for_ask(ctx))).await;
    let reader = h.start_graph("dur.sig", 1, b"{}").await;
    let seen = Arc::new(Mutex::new(Vec::new()));
    park(&h, read_turn(at(&h, target), &seen)).await;
    send(&h, request(&h, target, "dur.peer", "ask", b"1"))
        .await
        .expect("delivered");
    let _peer_done = turn(&h, |ctx| Box::pin(waits_for_ask(ctx))).await;
    assert_eq!(state_of(&h, target).await, WorkflowRunState::Completed);
    send(&h, request(&h, reader, "dur.sig", "approval", b"1"))
        .await
        .expect("delivered");
    let done = turn(&h, read_turn(at(&h, target), &seen)).await;
    assert!(matches!(done.outcome, DurableTurnOutcome::Completed { .. }));
    let seen = seen.lock().expect("seen").clone();
    assert_eq!(seen.len(), 2);
    assert_eq!(
        seen[0], seen[1],
        "the replay reads the record, not the target"
    );
    assert!(
        matches!(
            seen[0].as_slice(),
            [
                RecordedRead::WorkflowState { state },
                RecordedRead::Refused(RecordedReadRefusal::RunOfAnotherDefinition { found }),
                RecordedRead::NotPublished,
            ] if state.run.workflow_run_id == target
                && state.run.workflow_name == "dur.peer"
                && state.run.state == WorkflowRunState::Active
                && found.as_str() == "dur.peer"
        ),
        "unexpected recorded reads: {:?}",
        seen[0]
    );
    let reads =
        "SELECT count(*) FROM perennial.perennial_workflow_run_steps WHERE workflow_run_id = $1 AND kind = 11";
    assert_eq!(count(&h, reads, reader).await, 3);
}

async fn sends_a_task_and_reads_its_state(
    ctx: &mut DurableContext,
    class: i16,
    seen: Seen<RecordedRead>,
) -> Result<DurableBodyResult, DurableBodyError> {
    let item = TaskSendItem::new("t.echo", class, b"\"read me\"".to_vec());
    let RecordedSend::Sent { task_run_id, .. } = ctx.send(item).await? else {
        panic!("expected a sent task run");
    };
    let target = RecordedReadTarget::TaskRun {
        run: TaskRunLocation {
            task_run_id,
            retention_class_id: class,
        },
        task_name: "t.echo".to_owned(),
    };
    let read = ctx.read_other_run(target, RecordedReadWhat::State).await?;
    seen.lock().expect("seen").push(read);
    ctx.wait_first(&[approval()], until_hour()).await?;
    Ok(DurableBodyResult::Completed(b"null".to_vec()))
}

fn task_read_turn(
    class: i16,
    seen: &Seen<RecordedRead>,
) -> impl for<'a> FnOnce(&'a mut DurableContext) -> BodyFuture<'a> {
    let seen = Arc::clone(seen);
    move |ctx| Box::pin(sends_a_task_and_reads_its_state(ctx, class, seen))
}

#[tokio::test]
async fn a_recorded_read_of_a_task_run_records_its_state_and_a_replay_keeps_it_after_the_run_ends()
{
    let h = calls_fixture().await;
    let reader = h.start_graph("dur.sig", 1, b"{}").await;
    let seen = Arc::new(Mutex::new(Vec::new()));
    let class = h.task_class_id;
    park(&h, task_read_turn(class, &seen)).await;
    finish_step_tasks(&h, 1).await;
    send(&h, request(&h, reader, "dur.sig", "approval", b"1"))
        .await
        .expect("delivered");
    let done = turn(&h, task_read_turn(class, &seen)).await;
    assert!(matches!(done.outcome, DurableTurnOutcome::Completed { .. }));
    let seen = seen.lock().expect("seen").clone();
    assert_eq!(seen.len(), 2);
    assert_eq!(
        seen[0], seen[1],
        "the replay reads the recorded full task state, not the ended task"
    );
    assert!(
        matches!(
            &seen[0],
            RecordedRead::TaskState { state }
                if state.run.task_name == "t.echo"
                    && state.state.state_code() == TaskRunStateCode::Waiting
        ),
        "unexpected recorded task state: {:?}",
        seen[0]
    );
}

async fn signals_or_starts_twice_then_waits(
    ctx: &mut DurableContext,
    start: WorkflowStartItem,
    seen: Seen<(RecordedSignalOrStart, RecordedSignalOrStart)>,
) -> Result<DurableBodyResult, DurableBodyError> {
    let call = |payload: &[u8]| DurableSignalOrStartRequest {
        start: start.clone(),
        signal_name: "ask".to_owned(),
        payload: payload.to_vec(),
        match_key: SignalMatchKey::NoKey,
        dedup: SignalDedup::ByRequestId,
    };
    let first = ctx.signal_or_start(call(b"1")).await?;
    let second = ctx.signal_or_start(call(b"2")).await?;
    seen.lock().expect("seen").push((first, second));
    ctx.wait_first(&[approval()], until_hour()).await?;
    Ok(DurableBodyResult::Completed(b"null".to_vec()))
}

fn signal_or_start_turn(
    start: &WorkflowStartItem,
    seen: &Seen<(RecordedSignalOrStart, RecordedSignalOrStart)>,
) -> impl for<'a> FnOnce(&'a mut DurableContext) -> BodyFuture<'a> {
    let (start, seen) = (start.clone(), Arc::clone(seen));
    move |ctx| Box::pin(signals_or_starts_twice_then_waits(ctx, start, seen))
}

#[tokio::test]
async fn a_recorded_signal_or_start_starts_one_run_with_the_signal_then_signals_it_and_replays_both(
) {
    let h = calls_fixture().await;
    let caller = h.start_graph("dur.sig", 1, b"{}").await;
    let start = keyed_start(&h, "dur.peer", "rec-sos", b"{}");
    let seen = Arc::new(Mutex::new(Vec::new()));
    park(&h, signal_or_start_turn(&start, &seen)).await;
    let started = "SELECT count(*) FROM perennial.perennial_workflow_runs \
                   WHERE started_by_workflow_run_id = $1 AND origin = 5";
    assert_eq!(count(&h, started, caller).await, 1);
    // The started run has been due longer than the caller, which the signal wakes.
    let started_done = turn(&h, |ctx| Box::pin(waits_for_ask(ctx))).await;
    assert!(matches!(
        started_done.outcome,
        DurableTurnOutcome::Completed { .. }
    ));
    send(&h, request(&h, caller, "dur.sig", "approval", b"1"))
        .await
        .expect("delivered");
    let done = turn(&h, signal_or_start_turn(&start, &seen)).await;
    assert!(matches!(done.outcome, DurableTurnOutcome::Completed { .. }));
    assert_eq!(
        count(&h, started, caller).await,
        1,
        "the replay starts nothing again"
    );
    let seen = seen.lock().expect("seen").clone();
    assert_eq!(seen.len(), 2);
    assert_eq!(seen[0], seen[1]);
    let (
        RecordedSignalOrStart::StartedWithSignal {
            workflow_run_id: started_run,
            delivery: started_delivery,
            buffered: started_buffered,
            ..
        },
        RecordedSignalOrStart::SignaledOpenRun {
            workflow_run_id: signalled_run,
            ..
        },
    ) = &seen[0]
    else {
        panic!("expected a start then a signal, got {:?}", seen[0]);
    };
    assert_eq!(started_run, signalled_run);
    // The record of the start keeps what the send path answered for the new
    // run: the signal waits in the buffer of a run that has no wait yet.
    assert_eq!(
        (*started_delivery, *started_buffered),
        (crate::workflow_engine::signals::SignalDelivery::Buffered, 1)
    );
    let signals =
        "SELECT count(*) FROM perennial.perennial_workflow_run_signals WHERE workflow_run_id = $1";
    assert_eq!(count(&h, signals, *started_run).await, 2);
}

#[tokio::test]
async fn a_recorded_send_of_a_task_that_is_not_registered_quarantines_the_run_and_writes_no_step() {
    let h = calls_fixture().await;
    let sender = h.start_graph("dur.sig", 1, b"{}").await;
    let seen = Arc::new(Mutex::new(Vec::new()));
    let item = TaskSendItem::new("t.not_registered", h.task_class_id, b"\"x\"".to_vec());
    let quarantined = turn(&h, send_turn(&item, &seen)).await;
    assert!(
        matches!(
            quarantined.outcome,
            DurableTurnOutcome::Quarantined {
                reason: perennial_core_model::catalog::QuarantineReason::SentRunNotInDefinitions,
                ..
            }
        ),
        "got {:?}",
        quarantined.outcome
    );
    let steps =
        "SELECT count(*) FROM perennial.perennial_workflow_run_steps WHERE workflow_run_id = $1 AND kind = 18";
    assert_eq!(count(&h, steps, sender).await, 0);
    assert!(seen.lock().expect("seen").is_empty());
}

const STEP_ROWS: &str =
    "SELECT count(*) FROM perennial.perennial_workflow_run_steps WHERE workflow_run_id = $1";

/// `dur.blind` observes only `dur.seen`; `dur.unseen` is outside its list.
async fn blind_fixture() -> GraphTestHarness {
    let cfg = HarnessConfig::default()
        .with_workflow(
            durable("dur.blind")
                .with_signal("approval", 2)
                .with_observed(
                    perennial_core_model::core::declarations::WaitTarget::Workflow(
                        "dur.seen".to_owned(),
                    ),
                ),
        )
        .with_workflow(durable("dur.seen"))
        .with_workflow(durable("dur.unseen"));
    GraphTestHarness::new(cfg).await
}

fn assert_quarantined_observed(report: &crate::durable::DurableWakeUpReport) {
    assert!(
        matches!(
            report.outcome,
            DurableTurnOutcome::Quarantined {
                reason:
                    perennial_core_model::catalog::QuarantineReason::ObservedRunNotInDefinitions,
                ..
            }
        ),
        "expected the observed-definitions quarantine, got {:?}",
        report.outcome
    );
}

#[tokio::test]
async fn a_read_or_a_change_wait_outside_observed_definitions_quarantines_the_run_and_writes_no_step(
) {
    let h = blind_fixture().await;
    let unseen = h.start_graph("dur.unseen", 1, b"{}").await;
    let ended = turn(&h, |_ctx| {
        Box::pin(async move { Ok(DurableBodyResult::Completed(b"null".to_vec())) })
    })
    .await;
    assert!(matches!(
        ended.outcome,
        DurableTurnOutcome::Completed { .. }
    ));
    let target = at(&h, unseen);

    let reader = h.start_graph("dur.blind", 1, b"{}").await;
    let report = turn(&h, move |ctx| {
        Box::pin(async move {
            let read = RecordedReadTarget::WorkflowRun {
                run: target,
                workflow_name: "dur.unseen".to_owned(),
            };
            let _read = ctx.read_other_run(read, RecordedReadWhat::State).await?;
            Ok(DurableBodyResult::Completed(b"null".to_vec()))
        })
    })
    .await;
    assert_quarantined_observed(&report);
    assert_eq!(state_of(&h, reader).await, WorkflowRunState::Quarantined);
    assert_eq!(count(&h, STEP_ROWS, reader).await, 0);

    let waiter = h.start_graph("dur.blind", 1, b"{}").await;
    let member = WaitMember::Change(ChangeOfMember::Observe {
        watched: WatchedFact::WorkflowRun {
            run: target,
            fact: WorkflowRunFact::End,
        },
        after: SeenToken::NotSeenYet,
    });
    let report = turn(&h, move |ctx| {
        Box::pin(async move {
            let _answer = ctx.wait_first(&[member], until_hour()).await?;
            Ok(DurableBodyResult::Completed(b"null".to_vec()))
        })
    })
    .await;
    assert_quarantined_observed(&report);
    assert_eq!(count(&h, STEP_ROWS, waiter).await, 0);
}

#[tokio::test]
async fn a_read_of_a_definition_in_observed_definitions_is_recorded() {
    let h = blind_fixture().await;
    let reader = h.start_graph("dur.blind", 1, b"{}").await;
    let absent = WorkflowRunLocation {
        workflow_run_id: mint_workflow_id().expect("id"),
        retention_class_id: h.workflow_class_id,
    };
    let report = turn(&h, move |ctx| {
        Box::pin(async move {
            let read = RecordedReadTarget::WorkflowRun {
                run: absent,
                workflow_name: "dur.seen".to_owned(),
            };
            let _read = ctx.read_other_run(read, RecordedReadWhat::State).await?;
            Ok(DurableBodyResult::Completed(b"null".to_vec()))
        })
    })
    .await;
    assert!(matches!(
        report.outcome,
        DurableTurnOutcome::Completed { .. }
    ));
    assert_eq!(
        count(&h, STEP_ROWS, reader).await,
        1,
        "the read is recorded"
    );
}

async fn read_and_wait_causes_body(
    ctx: &mut DurableContext,
    done_wf_loc: WorkflowRunLocation,
    doomed_wf_loc: WorkflowRunLocation,
    task_class: i16,
    reads: Seen<(RecordedRead, RecordedRead)>,
    waits: Seen<WaitAllAnswer>,
) -> Result<DurableBodyResult, DurableBodyError> {
    use crate::broker::task_run_cancel::CancelScope;
    use crate::workflow_engine::lifecycle::WorkflowRunCommandAction;
    use perennial_core_model::catalog::EndingTaskPolicy;

    let item = TaskSendItem::new("t.echo", task_class, b"\"task-done\"".to_vec());
    let RecordedSend::Sent { task_run_id, .. } = ctx.send(item).await? else {
        panic!("expected sent task");
    };
    let task_loc = TaskRunLocation {
        task_run_id,
        retention_class_id: task_class,
    };
    let _ = ctx
        .cancel_task_run(task_loc, CancelScope::OnlyIfNotRunning, "cancel task")
        .await?;
    let _ = ctx
        .command_workflow_run(
            doomed_wf_loc,
            WorkflowRunCommandAction::Cancel {
                running_steps: EndingTaskPolicy::IncludeRunning,
            },
            "cancel peer",
        )
        .await?;
    let wf_read = ctx
        .read_other_run(
            RecordedReadTarget::WorkflowRun {
                run: done_wf_loc,
                workflow_name: "dur.peer".to_owned(),
            },
            RecordedReadWhat::State,
        )
        .await?;
    let task_read = ctx
        .read_other_run(
            RecordedReadTarget::TaskRun {
                run: task_loc,
                task_name: "t.echo".to_owned(),
            },
            RecordedReadWhat::State,
        )
        .await?;
    reads.lock().expect("reads").push((wf_read, task_read));
    let wait_members = vec![
        WaitMember::Change(ChangeOfMember::Observe {
            watched: WatchedFact::WorkflowRun {
                run: doomed_wf_loc,
                fact: WorkflowRunFact::End,
            },
            after: SeenToken::NotSeenYet,
        }),
        WaitMember::Change(ChangeOfMember::Observe {
            watched: WatchedFact::TaskRun {
                run: task_loc,
                fact: TaskRunFact::End,
            },
            after: SeenToken::NotSeenYet,
        }),
    ];
    let waited = ctx.wait_all(&wait_members, &[], until_hour()).await?;
    waits.lock().expect("waits").push(waited);
    ctx.wait_first(&[approval()], until_hour()).await?;
    Ok(DurableBodyResult::Completed(b"null".to_vec()))
}

fn assert_full_reads_and_wait_causes(
    done_wf: Uuid,
    reads: &[(RecordedRead, RecordedRead)],
    waits: &[WaitAllAnswer],
) {
    use crate::broker::public_state::{PublicTaskRunLifecycle, PublicWorkflowRunEnd};
    use crate::history::reads::detail::DecodedValue;
    use crate::workflow_engine::change_waiters::TaskEndOutcome;
    use perennial_core_model::catalog::{CancelCause, RunEndKind};

    assert_eq!(reads.len(), 3);
    assert_eq!(reads[0], reads[1]);
    assert_eq!(reads[0], reads[2]);
    let RecordedRead::WorkflowState { state: wf } = &reads[0].0 else {
        panic!("expected WorkflowState, got {:?}", reads[0].0);
    };
    assert_eq!(wf.run.workflow_run_id, done_wf);
    assert_eq!(wf.run.workflow_name, "dur.peer");
    assert_eq!(wf.run.version, 1);
    assert_eq!(wf.run.state, WorkflowRunState::Completed);
    assert!(matches!(
        &wf.end,
        Some(PublicWorkflowRunEnd::Completed {
            value: Some(DecodedValue::Decoded(bytes)),
            ..
        }) if bytes == b"\"peer-done\""
    ));
    let RecordedRead::TaskState { state: task } = &reads[0].1 else {
        panic!("expected TaskState, got {:?}", reads[0].1);
    };
    assert_eq!(task.run.task_name, "t.echo");
    assert!(matches!(
        &task.state,
        PublicTaskRunLifecycle::Ended(end) if end.outcome == RunEndKind::Cancelled
    ));
    assert_eq!(waits.len(), 2, "live wait_all answer and its replay");
    assert_eq!(waits[0], waits[1], "replay preserves full wait_all answer");
    let WaitAllAnswer::AllEnded { members } = &waits[0] else {
        panic!("expected AllEnded, got {:?}", waits[0]);
    };
    assert!(
        matches!(
            members.as_slice(),
            [
                WaitAllMemberAnswer::Change(ChangeAnswer::Observed(ObservedFact::WorkflowEnded {
                    state: WorkflowRunState::Cancelled,
                    cancel_cause: Some(CancelCause::CancelledByRun),
                    deadline_cause: None,
                    failure: None,
                    ..
                })),
                WaitAllMemberAnswer::Change(ChangeAnswer::Observed(ObservedFact::TaskEnded {
                    outcome: TaskEndOutcome::Cancelled,
                    cancel_cause: Some(CancelCause::CancelledByRun),
                    deadline_cause: None,
                    failure: None,
                    ..
                })),
            ]
        ),
        "unexpected wait_all members: {members:?}"
    );
}

#[tokio::test]
async fn durable_read_and_wait_change_replay_full_state_and_ended_causes() {
    let h = calls_fixture().await;
    let done_wf = h.start_graph("dur.peer", 1, b"{}").await;
    let done_wf_turn = turn(&h, |_ctx| {
        Box::pin(async move { Ok(DurableBodyResult::Completed(b"\"peer-done\"".to_vec())) })
    })
    .await;
    assert!(matches!(
        done_wf_turn.outcome,
        DurableTurnOutcome::Completed { .. }
    ));
    let doomed_wf = h.start_graph("dur.peer", 1, b"{}").await;
    park(&h, |ctx| {
        Box::pin(async move {
            waits_for_ask_only(ctx).await?;
            Ok(DurableBodyResult::Completed(b"null".to_vec()))
        })
    })
    .await;
    let reader = h.start_graph("dur.sig", 1, b"{}").await;
    let (done_loc, doomed_loc, task_class) = (at(&h, done_wf), at(&h, doomed_wf), h.task_class_id);
    let reads_seen: Seen<(RecordedRead, RecordedRead)> = Arc::new(Mutex::new(Vec::new()));
    let waits_seen: Seen<WaitAllAnswer> = Arc::new(Mutex::new(Vec::new()));

    let (r1, w1) = (Arc::clone(&reads_seen), Arc::clone(&waits_seen));
    park(&h, move |ctx| {
        Box::pin(read_and_wait_causes_body(
            ctx, done_loc, doomed_loc, task_class, r1, w1,
        ))
    })
    .await;
    let doomed_end = turn(&h, |_ctx| {
        Box::pin(async move { panic!("ending run runs no code") })
    })
    .await;
    assert!(matches!(
        doomed_end.outcome,
        DurableTurnOutcome::Cancelled { .. }
    ));
    assert!(pass(&h).await >= 1);

    let (r2, w2) = (Arc::clone(&reads_seen), Arc::clone(&waits_seen));
    park(&h, move |ctx| {
        Box::pin(read_and_wait_causes_body(
            ctx, done_loc, doomed_loc, task_class, r2, w2,
        ))
    })
    .await;
    send(&h, request(&h, reader, "dur.sig", "approval", b"1"))
        .await
        .expect("delivered");
    let (r3, w3) = (Arc::clone(&reads_seen), Arc::clone(&waits_seen));
    let finished = turn(&h, move |ctx| {
        Box::pin(read_and_wait_causes_body(
            ctx, done_loc, doomed_loc, task_class, r3, w3,
        ))
    })
    .await;
    assert!(matches!(
        finished.outcome,
        DurableTurnOutcome::Completed { .. }
    ));
    assert_full_reads_and_wait_causes(
        done_wf,
        &reads_seen.lock().expect("reads"),
        &waits_seen.lock().expect("waits"),
    );
    h.teardown().await;
}
