//! A deploy that changes a task from an async body to a blocking one while a
//! run of the task waits, on PostgreSQL 18.2 with the core test child (real
//! processes). The run keeps the route of the build that sent it, and the worker
//! of the new build claims that route for another task. No async child gets the
//! blocking body: the run completes in the isolated child, and the async runs of
//! the route go on.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use serde_json::json;

use super::loss_tests::{send_attempts_when_open, until_begun};
use super::test_child::loss_bodies::BLOCKING_TASK;
use super::test_child::PAUSE_TASK;
use super::tests::{ended_run, registered_class};
use super::wake_up_seat_tests::{app_definitions, Children, TestWorker};
use super::AppDefinitions;
use crate::broker::registries::{
    register_worker, ExecutionMode, QueueDeclaration, RegistrationRequest, WorkerIdentity,
};
use crate::catalog::RunEndKind;
use crate::test_support::TestDatabase;

/// The pause of the async run beside the run of the old build.
const NEIGHBOUR_PAUSE_MICROS: u64 = 2_000_000;

/// Registers a worker of the build with `definitions`, with no process: the next
/// send reads its declaration.
async fn register_a_build(database: &TestDatabase, definitions: AppDefinitions) {
    let (mut client, connection) = tokio_postgres::connect(database.url(), tokio_postgres::NoTls)
        .await
        .expect("connect for the registration of the build");
    let driver = tokio::spawn(connection);
    let request = RegistrationRequest {
        worker: WorkerIdentity {
            pid: 1,
            hostname: "old-build-host".to_owned(),
            process_name: "horsies-worker".to_owned(),
            capabilities: vec![1, 2, 3],
        },
        prefetch_buffer: 0,
        retention_classes: definitions.retention_classes,
        error_codes: definitions.error_codes,
        queues: vec![QueueDeclaration {
            name: "default".to_owned(),
            priority: 50,
            permit_limit: None,
            stripe_count: None,
        }],
        run_limits: definitions.run_limits,
        tasks: definitions.tasks,
        workflows: Vec::new(),
        workflow_versions: Vec::new(),
        code_schedules: Vec::new(),
        cluster_settings: definitions.cluster_settings,
    };
    let _ids = register_worker(&mut client, &request)
        .await
        .expect("the build registers");
    drop(client);
    let _driven = driver.await;
}

/// The old build declares [`BLOCKING_TASK`] as an async shared task, and a run of
/// it waits on the `SHARED_ASYNC` route. The worker of the new build has a
/// blocking body for it and serves the route for [`PAUSE_TASK`]. The run
/// completes, a paused run on the async child beside it completes too, and no
/// child was replaced.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_run_sent_before_its_task_became_blocking_completes_beside_the_async_runs_of_its_route() {
    let old_build = [
        (PAUSE_TASK, ExecutionMode::SharedAsync),
        (BLOCKING_TASK, ExecutionMode::SharedAsync),
    ];
    let new_build = [
        (PAUSE_TASK, ExecutionMode::SharedAsync),
        (BLOCKING_TASK, ExecutionMode::SharedThread),
    ];
    let children = Children {
        isolated: 1,
        shared_async: 1,
        shared_thread: 1,
    };
    let worker = TestWorker::start(&children, &new_build, Vec::new()).await;
    let class = registered_class(&worker.database).await;
    let input = json!({ "micros": NEIGHBOUR_PAUSE_MICROS }).to_string();
    let neighbour =
        send_attempts_when_open(&worker.pool, PAUSE_TASK, class, input.as_bytes(), 1).await;
    until_begun(&worker.database, neighbour).await;
    register_a_build(&worker.database, app_definitions(&old_build, Vec::new())).await;
    let old_run = send_attempts_when_open(&worker.pool, BLOCKING_TASK, class, b"{}", 1).await;

    let old_end = ended_run(&worker.pool, old_run).await;
    let neighbour_end = ended_run(&worker.pool, neighbour).await;

    assert_eq!(
        (old_end.outcome, old_end.error_code.as_deref()),
        (RunEndKind::Completed, None)
    );
    assert_eq!(
        (neighbour_end.outcome, neighbour_end.error_code.as_deref()),
        (RunEndKind::Completed, None)
    );
    let (_stopped, children) = worker.stop().await;
    assert_eq!(children, 3, "one child of each kind, and none was replaced");
}
