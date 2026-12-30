//! Work that must run alone in a child process, on a worker that has no
//! isolated child: a run whose wake-up killed its shared child, and a task
//! whose attempt killed it.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use super::{
    app_definitions, assert_nothing_left, assert_stopped_clean, confirmation_worker, ended_run,
    ended_workflow_run, json, registered_class, send_attempts_when_open,
    session_core_pool_for_test_url, start_when_open, workflow_class, Children, RunEndKind,
    TestDatabase, TestWorker, WorkflowRunState, ABORT_ONCE_TASK, CRASH_ONCE_FLOW,
};
use perennial_core_model::core::declarations::TaskOptionsSpec;
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::model_test_support::test_dir::TestDir;

/// The children of a worker that has no isolated one.
const ONE_SHARED_CHILD: Children = Children {
    isolated: 0,
    shared_async: 1,
    shared_thread: 0,
};

/// The longest time from the loss of a child to the end of the work that it
/// held: the start of a child process and one more run of the work.
const ENDS_WITHIN: Duration = Duration::from_secs(40);

/// The stored options of a shared async task that runs again after each loss of
/// its child process.
const RETRIES_EACH_LOSS_OF_ITS_CHILD: &str = r#"{"retry_policy":{"max_retries":2,"intervals_micros":[1000000,1000000],"backoff_strategy":"fixed","jitter_percent":0,"max_delay_micros":null,"retry_for":["ATTEMPT_CRASHED_ITS_CHILD_PROCESS","ATTEMPT_LOST_WHEN_REUSED_CHILD_PROCESS_DIED","ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS"]},"good_until":null,"timeout_micros":30000000,"execution":"SHARED_ASYNC","cancel_grace_micros":1000000}"#;

/// The input that makes a body end its child process once: the file `name` of
/// `flags`, which the body removes first, under the key `key`.
fn input_with_a_flag(flags: &TestDir, name: &str, key: &str) -> String {
    let flag = flags.file(name);
    std::fs::write(&flag, b"").expect("write the flag");
    json!({ key: flag }).to_string()
}

/// A wake-up of a run kills the shared child that it runs in, so the next
/// wake-up of the run must run alone. The run ends on the same worker, which
/// has no isolated child.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_run_whose_wake_up_killed_its_child_ends_on_a_worker_with_no_isolated_child() {
    let database = TestDatabase::create_empty().await;
    let pids = TestDir::new();
    let worker = confirmation_worker(&database, &pids, &ONE_SHARED_CHILD);
    let class = workflow_class(&database).await;
    let pool = session_core_pool_for_test_url(database.url(), 2);
    let flags = TestDir::new();
    let input = input_with_a_flag(&flags, "crash-once", "crash_flag");
    let run = start_when_open(&pool, CRASH_ONCE_FLOW, class, input.as_bytes()).await;

    let ended = tokio::time::timeout(ENDS_WITHIN, ended_workflow_run(&pool, run))
        .await
        .expect("the run ends on the worker on which its wake-up killed a child");

    assert_eq!(ended.run.state, WorkflowRunState::Completed);
    pool.close();
    let stopped = worker.stop().await;
    assert_stopped_clean(&stopped);
    let _children = assert_nothing_left(pids.path(), &database).await;
    database.drop().await;
}

/// The attempt of a task kills the shared child that it runs in. Its retry
/// policy lists each loss of a child process, so the task runs again, alone, on
/// the same worker, which has no isolated child.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_task_that_killed_its_child_runs_again_on_a_worker_with_no_isolated_child() {
    let tasks = [(ABORT_ONCE_TASK, ExecutionMode::SharedAsync)];
    let mut definitions = app_definitions(&tasks, Vec::new());
    for task in &mut definitions.tasks {
        task.options =
            TaskOptionsSpec::from_encoded(RETRIES_EACH_LOSS_OF_ITS_CHILD.as_bytes().to_vec());
    }
    let worker = TestWorker::start_with(&ONE_SHARED_CHILD, &tasks, definitions).await;
    let class = registered_class(&worker.database).await;
    let flags = TestDir::new();
    let input = input_with_a_flag(&flags, "abort-once", "abort_flag");
    let run =
        send_attempts_when_open(&worker.pool, ABORT_ONCE_TASK, class, input.as_bytes(), 3).await;

    let ended = tokio::time::timeout(ENDS_WITHIN, ended_run(&worker.pool, run))
        .await
        .expect("the task runs again on the worker on which it killed a child");

    assert_eq!(ended.outcome, RunEndKind::Completed);
    let (_stopped, _children) = worker.stop().await;
}
