//! Races of a change wait's registration against the change it waits for:
//! the state of a workflow run against a pause and a resume, and its end
//! against the run end, in both orders. Each order gives the wake: a
//! registration first is followed by a change notice that the change-waiter
//! pass delivers; a change first is read by the registration, which then
//! answers at once and leaves no waiter row.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use tokio_postgres::types::ToSql;
use uuid::Uuid;

use super::harness::{count, wait_until_blocked_by, Holder, LockWait};
use super::support::{at, checkout_statement, pid_in, signals_fixture, DURABLE, GRAPH};
use crate::broker::core_rows::{checkout_batch, StatementLog};
use crate::catalog::WorkflowRunState;
use crate::core::history::identity::uuid7::mint_workflow_id;
use crate::core::value_codec::CODEC_HEADER_PLAIN;
use crate::db::{IsolationLevel, Transaction, WorkDeadline};
use crate::workflow_engine::change_waiters::{
    read_change_fact_in_tx, register_change_waiter_in_tx, run_change_waiter_pass,
    ChangeWaiterRegistration, EndFailure, FailureMessage, MemberFactRead, ObservedFact, SeenToken,
    TaskEndFailure, TaskEndOutcome, TaskRunFact, TaskRunLocation, WatchedFact, WorkflowRunFact,
};
use crate::workflow_engine::durable::journal_state::StoredObservedFact;
use crate::workflow_engine::lifecycle::{
    run_command_locked_in_tx, run_workflow_run_command, CommandAnswer, CommandIssuer,
    CommandOutcome, WorkflowRunCommand, WorkflowRunCommandAction,
};
use crate::workflow_engine::port_tests::support::GraphTestHarness;
use crate::workflow_engine::port_tests::support::TaskHandlerOutcome;
use crate::workflow_engine::signals::{lock_runs_in_key_order_in, RunLockMode};

/// The body of a wait's registration in the waiter's frontier: lock S of a
/// watched workflow run (the fact read locks a watched task run's entry
/// `FOR SHARE`), the fact read against the token, and the waiter row when
/// nothing changed past the token.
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
        register_change_waiter_in_tx(tx, StatementLog::Off, &registration, deadline)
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
        "SELECT count(*) FROM horsies.horsies_run_change_waiters WHERE target_id = $1 AND fact_kind = $2",
        &params,
    )
    .await;
    let notices = count(
        &observer,
        "SELECT count(*) FROM horsies.horsies_run_change_notices WHERE target_id = $1 AND fact_kind = $2",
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
        "SELECT count(*) FROM horsies.horsies_workflow_run_inbox \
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
                crate::workflow_engine::durable::journal_state::StoredObservedFact::WorkflowState {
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
            "SELECT write_status FROM horsies.horsies_end_workflow_run($1, $2, 7::smallint)",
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
                crate::workflow_engine::durable::journal_state::StoredObservedFact::WorkflowEnded {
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
            running_steps: crate::catalog::EndingTaskPolicy::IncludeRunning,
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
    use crate::broker::enqueue_task::{send_task, NoticeDrain, SendMode};
    use crate::core::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
    let registered =
        h.db.connect()
            .await
            .execute(
                "INSERT INTO horsies.horsies_error_codes (error_code_id, code) \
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
