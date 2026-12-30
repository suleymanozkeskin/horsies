//! Races of a change wait's registration against the change it waits for:
//! the state of a workflow run against a pause and a resume, and its end
//! against the run end, in both orders. Each order gives the wake: a
//! registration first is followed by a change notice that the change-waiter
//! pass delivers; a change first is read by the registration, which then
//! answers at once and leaves no waiter row. A wait on a task run against a
//! retry, which replaces the entry that the registration locks: the
//! registration holds the entry of the next attempt.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use tokio_postgres::types::ToSql;
use tokio_postgres::Client;
use uuid::Uuid;

use super::harness::{count, wait_until_blocked_by, Holder, LockWait};
use super::support::{at, checkout_statement, pid_in, signals_fixture, DURABLE, GRAPH};
use perennial_core_db::db::{IsolationLevel, Transaction, WorkDeadline};
use perennial_core_durable::durable_test_support::graph_harness::GraphTestHarness;
use perennial_core_durable::durable_test_support::graph_harness::{
    RunningTestAttempt, TaskHandlerOutcome,
};
use perennial_core_model::catalog::{SeatEndCode, WorkflowRunState};
use perennial_core_model::core::lifecycle::AttemptFence;
use perennial_core_model::core::value_codec::{CodecRoot, CODEC_HEADER_PLAIN};
use perennial_core_store::broker::core_rows::{checkout_batch, StatementLog};
use perennial_core_store::broker::terminalization::{
    end_task_run_batch_in_tx, EndBatchOptions, EndTaskRunItem, EndTaskRunRetry,
};
use perennial_core_store::history::identity::uuid7::mint_workflow_id;
use perennial_core_store::workflow_engine::change_waiters::{
    read_change_fact_in_tx, register_change_waiters_in_tx, run_change_waiter_pass,
    ChangeWaiterRegistration, EndFailure, FailureMessage, MemberFactRead, ObservedFact, SeenToken,
    TaskEndFailure, TaskEndOutcome, TaskRunFact, TaskRunLocation, WatchedFact, WorkflowRunFact,
};
use perennial_core_store::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
};
use perennial_core_store::workflow_engine::lifecycle::{
    run_command_locked_in_tx, run_workflow_run_command, CommandAnswer, CommandIssuer,
    CommandOutcome, WorkflowRunCommand, WorkflowRunCommandAction,
};
use perennial_core_store::workflow_engine::signals::{lock_runs_in_key_order_in, RunLockMode};
use perennial_core_store::workflow_engine::stored_run::StoredObservedFact;

/// The body of a wait's registration in the waiter's frontier: lock S of a
/// watched workflow run (the fact read holds the entry of a watched task run),
/// the fact read against the token, and the waiter row when nothing changed past
/// the token.
pub(super) async fn register_in(
    tx: &mut Transaction<'_>,
    watched: WatchedFact,
    token: SeenToken,
    waiter: Uuid,
    h: &GraphTestHarness,
    deadline: WorkDeadline,
) -> MemberFactRead {
    if let Some(run) = watched.workflow_run() {
        lock_runs_in_key_order_in(
            tx,
            StatementLog::Off,
            &[(run.workflow_run_id, RunLockMode::Shared)],
            deadline,
        )
        .await
        .expect("lock S of the watched run");
    }
    let read = read_change_fact_in_tx(tx, StatementLog::Off, watched, token, deadline)
        .await
        .expect("the fact read");
    if let MemberFactRead::Unchanged(seen) = read {
        let registration = ChangeWaiterRegistration {
            watched,
            token: seen,
            waiter: at(h, waiter),
            waiter_step_seq: 1,
        };
        register_change_waiters_in_tx(tx, StatementLog::Off, &[registration], deadline)
            .await
            .expect("the waiter row");
    }
    read
}

/// A registration in its own transaction, as a frontier commits it.
pub(super) async fn register(
    h: &GraphTestHarness,
    watched: WatchedFact,
    token: SeenToken,
    waiter: Uuid,
) -> MemberFactRead {
    let deadline = h.pool.caller_work_deadline();
    let mut conn = checkout_batch(&h.pool, checkout_statement(), deadline)
        .await
        .expect("a connection");
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let read = register_in(&mut tx, watched, token, waiter, h, deadline).await;
    tx.commit(deadline).await.expect("commit the registration");
    read
}

pub(super) fn command(
    h: &GraphTestHarness,
    run: Uuid,
    action: WorkflowRunCommandAction,
) -> WorkflowRunCommand {
    WorkflowRunCommand {
        target: at(h, run),
        command_id: mint_workflow_id().expect("a command id"),
        operator_reason: "a race test".to_owned(),
        issuer: CommandIssuer::Operator,
        action,
    }
}

pub(super) fn watched(h: &GraphTestHarness, run: Uuid, fact: WorkflowRunFact) -> WatchedFact {
    WatchedFact::WorkflowRun {
        run: at(h, run),
        fact,
    }
}

/// Counts of one target: waiter rows, change notices of `fact_kind`.
pub(super) async fn waiters_and_notices(
    h: &GraphTestHarness,
    target: Uuid,
    fact_kind: i16,
) -> (i64, i64) {
    let observer = h.db.connect().await;
    let params: [&(dyn ToSql + Sync); 2] = [&target, &fact_kind];
    let waiters = count(
        &observer,
        "SELECT count(*) FROM perennial.perennial_run_change_waiters WHERE target_id = $1 AND fact_kind = $2",
        &params,
    )
    .await;
    let notices = count(
        &observer,
        "SELECT count(*) FROM perennial.perennial_run_change_notices WHERE target_id = $1 AND fact_kind = $2",
        &params,
    )
    .await;
    (waiters, notices)
}

/// Runs one change-waiter pass and counts the items it gave `waiter`.
pub(super) async fn pass_delivers(
    h: &GraphTestHarness,
    waiter: Uuid,
    fact_kind: i16,
) -> (usize, i64) {
    let report = run_change_waiter_pass(&h.pool, StatementLog::Off)
        .await
        .expect("the pass");
    let observer = h.db.connect().await;
    let items = count(
        &observer,
        "SELECT count(*) FROM perennial.perennial_workflow_run_inbox \
         WHERE workflow_run_id = $1 AND kind = 5 AND fact_kind = $2",
        &[&waiter, &fact_kind],
    )
    .await;
    (report.waiters_woken, items)
}

/// Holds a registration of `watched` on `token`, runs `change` while it
/// waits for the registration's lock of kind `held` (lock S of a workflow
/// run, the entry row of a task run), and commits the registration.
pub(super) async fn registration_first<F, T>(
    h: &GraphTestHarness,
    watched: WatchedFact,
    token: SeenToken,
    waiter: Uuid,
    change: F,
    held: LockWait,
) -> T
where
    F: std::future::Future<Output = T>,
{
    let observer = h.db.connect().await;
    let deadline = h.pool.caller_work_deadline();
    let mut conn = checkout_batch(&h.pool, checkout_statement(), deadline)
        .await
        .expect("a connection");
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let registrar = pid_in(&mut tx, deadline).await;
    let read = register_in(&mut tx, watched, token, waiter, h, deadline).await;
    assert!(matches!(read, MemberFactRead::Unchanged(_)), "got {read:?}");
    let (changed, ()) = tokio::join!(change, async {
        let _change_waits = wait_until_blocked_by(&observer, registrar, held).await;
        tx.commit(deadline).await.expect("commit the registration");
    });
    changed
}

#[tokio::test]
async fn a_pause_that_waits_for_a_state_wait_registration_writes_the_notice_and_the_pass_wakes_the_waiter(
) {
    let h = signals_fixture().await;
    let target = h.start_graph(DURABLE, 1, b"{}").await;
    let waiter = h.start_graph(DURABLE, 1, b"{}").await;
    let pause = command(&h, target, WorkflowRunCommandAction::Pause);
    let paused = registration_first(
        &h,
        watched(&h, target, WorkflowRunFact::State),
        SeenToken::StateChangeSeq(1),
        waiter,
        run_workflow_run_command(&h.pool, StatementLog::Off, None, &pause),
        LockWait::Advisory,
    )
    .await;
    assert!(
        matches!(paused, Ok(CommandAnswer::Applied { .. })),
        "got {paused:?}"
    );
    assert_eq!(waiters_and_notices(&h, target, 2).await, (1, 1));
    assert_eq!(pass_delivers(&h, waiter, 2).await, (1, 1));
    h.teardown().await;
}

#[tokio::test]
async fn a_state_wait_registration_that_waits_for_a_resume_answers_the_change_and_leaves_no_row() {
    let h = signals_fixture().await;
    let target = h.start_graph(DURABLE, 1, b"{}").await;
    let waiter = h.start_graph(DURABLE, 1, b"{}").await;
    let pause = command(&h, target, WorkflowRunCommandAction::Pause);
    let _paused = run_workflow_run_command(&h.pool, StatementLog::Off, None, &pause)
        .await
        .expect("the pause");
    let observer = h.db.connect().await;
    let resume = command(&h, target, WorkflowRunCommandAction::Resume);
    let deadline = h.pool.caller_work_deadline();
    let mut conn = checkout_batch(&h.pool, checkout_statement(), deadline)
        .await
        .expect("a connection");
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let resumer = pid_in(&mut tx, deadline).await;
    let resumed = run_command_locked_in_tx(&mut tx, StatementLog::Off, &resume, deadline)
        .await
        .expect("the resume");
    assert!(
        matches!(resumed, CommandOutcome::Written(_)),
        "got {resumed:?}"
    );
    let state = watched(&h, target, WorkflowRunFact::State);
    let paused_token = SeenToken::StateChangeSeq(2);
    let (read, ()) = tokio::join!(register(&h, state, paused_token, waiter), async {
        let _registration_waits =
            wait_until_blocked_by(&observer, resumer, LockWait::Advisory).await;
        tx.commit(deadline).await.expect("commit the resume");
    });
    assert!(
        matches!(
            &read,
            MemberFactRead::Changed(
                perennial_core_store::workflow_engine::stored_run::StoredObservedFact::WorkflowState {
                    state,
                    ..
                }
            ) if state.run.state == WorkflowRunState::Active
        ),
        "got {read:?}"
    );
    assert_eq!(waiters_and_notices(&h, target, 2).await, (0, 0));
    h.teardown().await;
}

/// Runs the run end function of `run` (completed) in `holder`'s open
/// transaction.
pub(super) async fn end_in(h: &GraphTestHarness, holder: &Holder, run: Uuid) {
    let class = h.workflow_class_id;
    let params: [&(dyn ToSql + Sync); 2] = [&run, &class];
    let status: String = holder
        .query(
            "SELECT write_status FROM perennial.perennial_end_workflow_run($1, $2, 7::smallint)",
            &params,
        )
        .await
        .first()
        .map(|row| row.get(0))
        .expect("a status");
    assert_eq!(status, "ENDED");
}

#[tokio::test]
async fn a_run_end_that_waits_for_an_end_wait_registration_writes_the_notice_and_the_pass_wakes_the_waiter(
) {
    let h = signals_fixture().await;
    let target = h.start_graph(DURABLE, 1, b"{}").await;
    let waiter = h.start_graph(DURABLE, 1, b"{}").await;
    let ender = Holder::connect(h.db.url()).await;
    ender.begin().await;
    registration_first(
        &h,
        watched(&h, target, WorkflowRunFact::End),
        SeenToken::NotSeenYet,
        waiter,
        end_in(&h, &ender, target),
        LockWait::Advisory,
    )
    .await;
    ender.commit().await;
    assert_eq!(waiters_and_notices(&h, target, 1).await, (1, 1));
    assert_eq!(pass_delivers(&h, waiter, 1).await, (1, 1));
    h.teardown().await;
}

#[tokio::test]
async fn an_end_wait_registration_that_waits_for_the_run_end_answers_the_end_and_leaves_no_row() {
    let h = signals_fixture().await;
    let target = h.start_graph(DURABLE, 1, b"{}").await;
    let waiter = h.start_graph(DURABLE, 1, b"{}").await;
    let observer = h.db.connect().await;
    let ender = Holder::connect(h.db.url()).await;
    ender.begin().await;
    end_in(&h, &ender, target).await;
    let end = watched(&h, target, WorkflowRunFact::End);
    let (read, ()) = tokio::join!(register(&h, end, SeenToken::NotSeenYet, waiter), async {
        let _registration_waits =
            wait_until_blocked_by(&observer, ender.pid(), LockWait::Advisory).await;
        ender.commit().await;
    });
    assert!(
        matches!(
            &read,
            MemberFactRead::Changed(
                perennial_core_store::workflow_engine::stored_run::StoredObservedFact::WorkflowEnded {
                    state: WorkflowRunState::Completed,
                    ended_at: _,
                    cancel_cause: None,
                    deadline_cause: None,
                    failure: None,
                    ..
                }
            )
        ),
        "got {read:?}"
    );
    assert_eq!(waiters_and_notices(&h, target, 1).await, (0, 0));
    h.teardown().await;
}

#[tokio::test]
async fn a_workflow_run_that_an_operator_failed_answers_its_end_with_its_failure_code_and_message()
{
    let h = signals_fixture().await;
    let target = h.start_graph(GRAPH, 1, b"{}").await;
    let fail = command(
        &h,
        target,
        WorkflowRunCommandAction::Fail {
            running_steps: perennial_core_model::catalog::EndingTaskPolicy::IncludeRunning,
        },
    );
    let failed = run_workflow_run_command(&h.pool, StatementLog::Off, None, &fail).await;
    assert!(
        matches!(failed, Ok(CommandAnswer::Applied { .. })),
        "got {failed:?}"
    );
    let _ = h.pump_one_wake_up(None).await;
    let _ = h.drive_until_quiescent(None, 30).await;
    let read = register(
        &h,
        watched(&h, target, WorkflowRunFact::End),
        SeenToken::NotSeenYet,
        target,
    )
    .await;
    let MemberFactRead::Changed(StoredObservedFact::WorkflowEnded { state, failure, .. }) = read
    else {
        panic!("the end fact, got {read:?}");
    };
    assert_eq!(state, WorkflowRunState::Failed);
    assert_eq!(
        failure,
        Some(EndFailure {
            code: "FAILED_BY_OPERATOR".to_owned(),
            message: FailureMessage::Given("a race test".to_owned()),
        })
    );
    h.teardown().await;
}

async fn failed_task_end(h: &GraphTestHarness, outcome: TaskHandlerOutcome) -> MemberFactRead {
    use perennial_core_store::broker::enqueue_task::{send_task, NoticeDrain, SendMode};
    use perennial_core_store::history::enqueue::{
        prepare_task_send, PrepareSendConfig, TaskSendItem,
    };
    let registered =
        h.db.connect()
            .await
            .execute(
                "INSERT INTO perennial.perennial_error_codes (error_code_id, code) \
             VALUES (900902, 'MY_ERROR') ON CONFLICT (code) DO NOTHING",
                &[],
            )
            .await;
    assert!(registered.is_ok(), "{registered:?}");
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
    h.finish_running_attempt(&running, outcome, None).await;
    let waiter = h.start_graph(DURABLE, 1, b"{}").await;
    let end = WatchedFact::TaskRun {
        run: TaskRunLocation {
            task_run_id: running.claimed.task_run_id,
            retention_class_id: running.claimed.retention_class_id,
        },
        fact: TaskRunFact::End,
    };
    register(h, end, SeenToken::NotSeenYet, waiter).await
}

/// The task run of a graph node stores its result on the outcome row of its
/// step, and its own end row holds none. The end fact answers the result, and the root
/// of its codec: the graph run.
#[tokio::test]
async fn a_completed_step_task_run_answers_its_end_with_its_result() {
    let mut h = signals_fixture().await;
    h.register_builder("wf.main", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::task(
                1,
                "only",
                GraphTaskNodeSpec::new("t.a"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });
    let graph = h.start_graph("wf.main", 1, b"{}").await;
    let _built = h.pump_one_wake_up(None).await.expect("the graph starts");
    let running = h.claim_and_begin_one_task().await.expect("the step is due");
    let answer = TaskHandlerOutcome::Completed(b"42".to_vec());
    h.finish_running_attempt(&running, answer, None).await;
    let waiter = h.start_graph(DURABLE, 1, b"{}").await;
    let end = WatchedFact::TaskRun {
        run: TaskRunLocation {
            task_run_id: running.claimed.task_run_id,
            retention_class_id: running.claimed.retention_class_id,
        },
        fact: TaskRunFact::End,
    };
    let read = register(&h, end, SeenToken::NotSeenYet, waiter).await;
    let MemberFactRead::Changed(StoredObservedFact::TaskEnded {
        outcome,
        stored_result,
        codec_root,
        ..
    }) = read
    else {
        panic!("the end fact, got {read:?}");
    };
    assert_eq!(outcome, TaskEndOutcome::Completed);
    assert_eq!(codec_root, CodecRoot::workflow_run(graph));
    let mut stored = vec![CODEC_HEADER_PLAIN];
    stored.extend_from_slice(b"42");
    assert_eq!(stored_result, Some(stored));
    h.teardown().await;
}

#[tokio::test]
async fn a_failed_task_run_answers_its_end_with_its_code_and_a_given_message() {
    let h = signals_fixture().await;
    let read = failed_task_end(&h, TaskHandlerOutcome::fail("MY_ERROR", "it broke")).await;
    let MemberFactRead::Changed(StoredObservedFact::TaskEnded {
        outcome, failure, ..
    }) = read
    else {
        panic!("the end fact, got {read:?}");
    };
    assert_eq!(outcome, TaskEndOutcome::Failed);
    assert_eq!(
        failure,
        Some(TaskEndFailure {
            failure: EndFailure {
                code: "MY_ERROR".to_owned(),
                message: FailureMessage::Given("it broke".to_owned()),
            },
            stored_error_data: None,
        })
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_failed_task_run_answers_its_end_with_its_declared_error_data() {
    let h = signals_fixture().await;
    let data = br#"{"reason":"declined"}"#.to_vec();
    let read = failed_task_end(
        &h,
        TaskHandlerOutcome::Failed {
            code: "MY_ERROR".to_owned(),
            message: Some("it broke".to_owned()),
            data: Some(data.clone()),
            retry_delay: None,
        },
    )
    .await;
    let MemberFactRead::Changed(StoredObservedFact::TaskEnded { failure, .. }) = read else {
        panic!("the end fact, got {read:?}");
    };
    let mut stored = vec![CODEC_HEADER_PLAIN];
    stored.extend_from_slice(&data);
    assert_eq!(
        failure,
        Some(TaskEndFailure {
            failure: EndFailure {
                code: "MY_ERROR".to_owned(),
                message: FailureMessage::Given("it broke".to_owned()),
            },
            stored_error_data: Some(stored),
        })
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_failed_task_run_without_a_message_answers_its_end_with_not_given() {
    let h = signals_fixture().await;
    let read = failed_task_end(
        &h,
        TaskHandlerOutcome::Failed {
            code: "MY_ERROR".to_owned(),
            message: None,
            data: None,
            retry_delay: None,
        },
    )
    .await;
    let MemberFactRead::Changed(StoredObservedFact::TaskEnded { failure, .. }) = read else {
        panic!("the end fact, got {read:?}");
    };
    assert_eq!(
        failure,
        Some(TaskEndFailure {
            failure: EndFailure {
                code: "MY_ERROR".to_owned(),
                message: FailureMessage::NotGiven,
            },
            stored_error_data: None,
        })
    );
    h.teardown().await;
}

/// A begun first attempt of a new task run that has one attempt left.
pub(super) async fn begun_attempt_with_a_retry_left(h: &GraphTestHarness) -> RunningTestAttempt {
    use perennial_core_store::broker::enqueue_task::{send_task, NoticeDrain, SendMode};
    use perennial_core_store::history::enqueue::{
        prepare_task_send, PrepareSendConfig, TaskSendItem,
    };
    let mut item = TaskSendItem::new("t.echo", h.task_class_id, b"\"x\"".to_vec());
    item.max_attempts = 2;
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
    h.claim_and_begin_one_task().await.expect("a task is due")
}

/// The fact `fact` of the task run of `running`, as a wait watches it.
fn task_fact(running: &RunningTestAttempt, fact: TaskRunFact) -> WatchedFact {
    WatchedFact::TaskRun {
        run: TaskRunLocation {
            task_run_id: running.claimed.task_run_id,
            retention_class_id: running.claimed.retention_class_id,
        },
        fact,
    }
}

/// Runs `waiter` while a retry of the begun attempt `running` holds its entry
/// with the change not committed; commits the retry, due at once, when
/// `waiter` waits for it. Returns the waiter's output.
async fn beside_a_held_retry<T>(
    h: &GraphTestHarness,
    running: &RunningTestAttempt,
    waiter: impl std::future::Future<Output = T>,
) -> T {
    let claimed = &running.claimed;
    let fence = AttemptFence::new(
        claimed.task_run_id,
        claimed.claim_generation,
        h.ids.worker_id,
        claimed.attempt,
    )
    .expect("a valid fence");
    let retry = EndTaskRunItem::worker_failed(
        fence,
        claimed.retention_class_id,
        SeatEndCode::BodyEnded,
        None,
        "TEMP_ERR",
        None,
        None,
        Some(EndTaskRunRetry {
            delay: Duration::ZERO,
            retry_route_id: None,
            next_suspect_count: None,
        }),
    );
    let deadline = h.pool.caller_work_deadline();
    let mut conn = checkout_batch(&h.pool, checkout_statement(), deadline)
        .await
        .expect("a connection");
    let mut tx = conn
        .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let retrier = pid_in(&mut tx, deadline).await;
    let written = end_task_run_batch_in_tx(
        &mut tx,
        StatementLog::Off,
        None,
        std::slice::from_ref(&retry),
        EndBatchOptions::default(),
        deadline,
    )
    .await
    .expect("the retry");
    assert!(written
        .results
        .iter()
        .all(|(_, outcome)| outcome.is_retry()));
    let observer = h.db.connect().await;
    let (output, ()) = tokio::join!(waiter, async {
        let _waits = wait_until_blocked_by(&observer, retrier, LockWait::Row).await;
        tx.commit(deadline).await.expect("commit the retry");
    });
    output
}

/// An end wait whose registration waits for a retry waits for the end of the
/// task run: the end of the next attempt wakes the waiter.
#[tokio::test]
async fn an_end_wait_registration_that_waits_for_a_retry_is_woken_by_the_next_attempt() {
    let h = signals_fixture().await;
    let running = begun_attempt_with_a_retry_left(&h).await;
    let target = running.claimed.task_run_id;
    let waiter = h.start_graph(DURABLE, 1, b"{}").await;
    let end = task_fact(&running, TaskRunFact::End);

    let registration = register(&h, end, SeenToken::NotSeenYet, waiter);
    let read = beside_a_held_retry(&h, &running, registration).await;

    assert!(
        matches!(read, MemberFactRead::Unchanged(SeenToken::NotSeenYet)),
        "got {read:?}"
    );
    let next = h
        .claim_and_begin_one_task()
        .await
        .expect("the next attempt is due");
    assert_eq!(
        (next.claimed.task_run_id, next.claimed.attempt),
        (target, 2)
    );
    let completed = TaskHandlerOutcome::Completed(b"1".to_vec());
    h.finish_running_attempt(&next, completed, None).await;
    assert_eq!(waiters_and_notices(&h, target, 1).await, (1, 1));
    assert_eq!(pass_delivers(&h, waiter, 1).await, (1, 1));
    h.teardown().await;
}

/// The entries of `task_run` that a publish of its attempt could lock now.
async fn entries_free_for_a_publish(observer: &Client, task_run: Uuid) -> i64 {
    count(
        observer,
        "SELECT count(*) FROM ( \
             SELECT 1 FROM perennial.perennial_attempt_queue WHERE task_run_id = $1 \
             FOR NO KEY UPDATE SKIP LOCKED \
         ) AS free",
        &[&task_run],
    )
    .await
}

/// A value wait whose registration waits for a retry holds the entry of the
/// next attempt: a publish of that attempt comes before the read of the value
/// or after the waiter row, never between them.
#[tokio::test]
async fn a_value_wait_registration_that_waits_for_a_retry_holds_the_next_attempt() {
    let h = signals_fixture().await;
    let running = begun_attempt_with_a_retry_left(&h).await;
    let target = running.claimed.task_run_id;
    let waiter = h.start_graph(DURABLE, 1, b"{}").await;
    let value = task_fact(&running, TaskRunFact::PublishedValue { value_name_id: 1 });
    let observer = h.db.connect().await;

    let registration = async {
        let deadline = h.pool.caller_work_deadline();
        let mut conn = checkout_batch(&h.pool, checkout_statement(), deadline)
            .await
            .expect("a connection");
        let mut tx = conn
            .begin(IsolationLevel::ReadCommitted, deadline)
            .await
            .expect("begin");
        let read = register_in(&mut tx, value, SeenToken::NotSeenYet, waiter, &h, deadline).await;
        let free = entries_free_for_a_publish(&observer, target).await;
        tx.commit(deadline).await.expect("commit the registration");
        (read, free)
    };
    let (read, free) = beside_a_held_retry(&h, &running, registration).await;

    assert!(
        matches!(read, MemberFactRead::Unchanged(SeenToken::PublishCount(0))),
        "got {read:?}"
    );
    assert_eq!(free, 0, "a publish can come between the read and the row");
    assert_eq!(entries_free_for_a_publish(&observer, target).await, 1);
    h.teardown().await;
}
