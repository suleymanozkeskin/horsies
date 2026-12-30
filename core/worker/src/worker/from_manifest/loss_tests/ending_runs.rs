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
    lose_a_wake_up, lose_a_wake_up_in_a_reused_child, session_core_pool_for_test_url, Children,
    CorePool, StatementLog, TestDatabase, UseBeforeTheLoss, WorkflowRunState,
};
use perennial_core_model::catalog::EndingTaskPolicy;
use perennial_core_model::model_test_support::test_dir::TestDir;
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::history::identity::uuid7::mint_workflow_id;
use perennial_core_store::workflow_engine::lifecycle::{
    run_workflow_run_command, CommandAnswer, CommandIssuer, WorkflowRunCommand,
    WorkflowRunCommandAction,
};

/// The children of a worker that has no isolated one.
const ONE_SHARED_CHILD: Children = Children {
    isolated: 0,
    shared_async: 1,
    shared_thread: 0,
};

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
/// next one. A cancel ends the run on the shared child of a worker with no
/// isolated child: the ending runs none of the run's code, so the worker starts
/// no isolated child for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cancel_ends_a_run_that_waits_for_an_isolated_child_on_a_worker_with_none() {
    let database = TestDatabase::create_empty().await;
    let pool = session_core_pool_for_test_url(database.url(), 2);
    let (run, class) = lose_a_wake_up_in_a_reused_child(&database, &pool).await;
    cancel(&pool, class, run).await;
    let pids = TestDir::new();

    let worker = confirmation_worker(&database, &pids, &ONE_SHARED_CHILD);

    let detail = ended_workflow_run(&pool, run).await;
    assert_eq!(detail.run.state, WorkflowRunState::Cancelled);
    pool.close();
    let stopped = worker.stop().await;
    assert_stopped_clean(&stopped);
    let children = assert_nothing_left(pids.path(), &database).await;
    assert_eq!(children, 1, "the shared child ended the run");
    database.drop().await;
}

/// A wake-up that crashed alone in a fresh child sends every later wake-up that
/// runs code of its run to an isolated child. A cancel ends such a run too on a
/// worker with no isolated child.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cancel_ends_a_run_that_crashed_a_fresh_child_on_a_worker_with_no_isolated_child() {
    let database = TestDatabase::create_empty().await;
    let pool = session_core_pool_for_test_url(database.url(), 2);
    let (run, class) = lose_a_wake_up(&database, &pool, UseBeforeTheLoss::Nothing).await;
    cancel(&pool, class, run).await;
    let pids = TestDir::new();

    let worker = confirmation_worker(&database, &pids, &ONE_SHARED_CHILD);

    let detail = ended_workflow_run(&pool, run).await;
    assert_eq!(detail.run.state, WorkflowRunState::Cancelled);
    pool.close();
    let stopped = worker.stop().await;
    assert_stopped_clean(&stopped);
    let children = assert_nothing_left(pids.path(), &database).await;
    assert_eq!(children, 1, "the shared child ended the run");
    database.drop().await;
}
