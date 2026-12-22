//! The end of a run that waits for an isolated child on a worker that has
//! none: a wake-up of the run killed its child process.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use uuid::Uuid;

use super::{
    assert_nothing_left, assert_stopped_clean, confirmation_worker, ended_workflow_run,
    entry_and_records, json, session_core_pool_for_test_url, start_when_open, until,
    use_a_child_once, workflow_class, Children, CorePool, ExecutionMode, SeatEndCode, StatementLog,
    TestDatabase, TestDir, WorkflowRunState, CRASH_ONCE_FLOW, END_WAIT,
};
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::catalog::EndingTaskPolicy;
use crate::core::history::identity::uuid7::mint_workflow_id;
use crate::workflow_engine::lifecycle::{
    run_workflow_run_command, CommandAnswer, CommandIssuer, WorkflowRunCommand,
    WorkflowRunCommandAction,
};

/// The children of a worker that has no isolated one.
const ONE_SHARED_CHILD: Children = Children {
    isolated: 0,
    shared_async: 1,
    shared_thread: 0,
};

/// Starts a run whose first wake-up kills its child process, and returns it
/// when it waits on its `ISOLATED` route with the wake-up record `loss`.
async fn run_waiting_for_an_isolated_child(
    database: &TestDatabase,
    pool: &CorePool,
    class: i16,
    loss: SeatEndCode,
) -> Uuid {
    let flags = TestDir::new();
    let flag = flags.file("crash-once");
    std::fs::write(&flag, b"").expect("write the crash flag");
    let input = json!({ "crash_flag": flag }).to_string();
    let run = start_when_open(pool, CRASH_ONCE_FLOW, class, input.as_bytes()).await;
    let waiting = (Some((1, ExecutionMode::Isolated.to_db_code())), vec![loss]);
    until("the run waits on its ISOLATED route", END_WAIT, || async {
        entry_and_records(database, run).await == waiting
    })
    .await;
    run
}

/// Cancels `run`, as an operator does.
async fn cancel(pool: &CorePool, class: i16, run: Uuid) {
    let command = WorkflowRunCommand {
        target: WorkflowRunLocation {
            workflow_run_id: run,
            retention_class_id: class,
        },
        command_id: mint_workflow_id().expect("a command id"),
        operator_reason: "no isolated child will come".to_owned(),
        issuer: CommandIssuer::Operator,
        action: WorkflowRunCommandAction::Cancel {
            running_steps: EndingTaskPolicy::IncludeRunning,
        },
    };
    let answer = run_workflow_run_command(pool, StatementLog::Off, None, &command).await;
    assert!(
        matches!(answer, Ok(CommandAnswer::Applied { .. })),
        "the cancel applies: {answer:?}"
    );
}

/// A wake-up lost in a reused child asks for a fresh isolated child for the
/// next one. A cancel ends the run on a worker with no isolated child: the
/// ending runs none of the run's code.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cancel_ends_a_run_that_waits_for_an_isolated_child_on_a_worker_with_none() {
    let database = TestDatabase::create_empty().await;
    let pids = TestDir::new();
    let worker = confirmation_worker(&database, &pids, &ONE_SHARED_CHILD);
    let class = workflow_class(&database).await;
    let pool = session_core_pool_for_test_url(database.url(), 2);
    use_a_child_once(&pool, class).await;
    let loss = SeatEndCode::LostInReusedChildProcess;
    let run = run_waiting_for_an_isolated_child(&database, &pool, class, loss).await;

    cancel(&pool, class, run).await;

    let detail = ended_workflow_run(&pool, run).await;
    assert_eq!(detail.run.state, WorkflowRunState::Cancelled);
    pool.close();
    let stopped = worker.stop().await;
    assert_stopped_clean(&stopped);
    let _children = assert_nothing_left(pids.path(), &database).await;
    database.drop().await;
}

/// A wake-up that crashed alone in a fresh child sends every later wake-up that
/// runs code of its run to an isolated child. A cancel ends such a run too on a
/// worker with no isolated child.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cancel_ends_a_run_that_crashed_a_fresh_child_on_a_worker_with_no_isolated_child() {
    let database = TestDatabase::create_empty().await;
    let pids = TestDir::new();
    let worker = confirmation_worker(&database, &pids, &ONE_SHARED_CHILD);
    let class = workflow_class(&database).await;
    let pool = session_core_pool_for_test_url(database.url(), 2);
    let loss = SeatEndCode::CrashedAloneInFreshChildProcess;
    let run = run_waiting_for_an_isolated_child(&database, &pool, class, loss).await;

    cancel(&pool, class, run).await;

    let detail = ended_workflow_run(&pool, run).await;
    assert_eq!(detail.run.state, WorkflowRunState::Cancelled);
    pool.close();
    let stopped = worker.stop().await;
    assert_stopped_clean(&stopped);
    let _children = assert_nothing_left(pids.path(), &database).await;
    database.drop().await;
}
