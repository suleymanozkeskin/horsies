//! The registry refresh of a serving worker on PostgreSQL 18.2, with the
//! core test child (real processes): a later registration of another worker
//! writes its own values into the task name row and the cluster settings
//! row; while that worker is live the serving worker leaves the rows as
//! they are; once it is declared dead, the next refresh of the serving
//! worker writes its own declaration again. The serving worker runs in this
//! test process; the other worker is a registration with no process.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use super::test_child::ECHO_TASK;
use super::tests::{registered_class, until};
use super::wake_up_seat_tests::{app_definitions, Children, TestWorker};
use super::AppDefinitions;
use crate::broker::registries::{
    register_worker, ExecutionMode, QueueDeclaration, RegistrationRequest, TaskOptionsSpec,
    WorkerIdentity, REGISTRY_REFRESH_INTERVAL, TEST_DEATH_SPAN,
};
use crate::test_support::TestDatabase;

/// The stored options of the task in the registration of the other worker:
/// they differ from the serving worker's.
const OTHER_OPTIONS: &[u8] = br#"{"timeout_micros": 60000000}"#;

/// The batches at once of the other worker's cluster settings: they differ
/// from the serving worker's.
const OTHER_BATCHES_AT_ONCE: i32 = 7;

/// The time past a refresh interval that a check of the refresh waits.
const REFRESH_MARGIN: Duration = Duration::from_secs(3);

/// The registrant of the task name row of [`ECHO_TASK`] and of the cluster
/// settings row.
async fn registrants(database: &TestDatabase) -> (i32, i32) {
    let row = database
        .client()
        .query_one(
            "SELECT (SELECT registered_by FROM horsies.horsies_task_names WHERE name = $1), \
                    (SELECT registered_by FROM horsies.horsies_cluster_settings)",
            &[&ECHO_TASK],
        )
        .await
        .expect("read the registrants");
    (row.get(0), row.get(1))
}

/// The id of the one live worker.
async fn serving_worker_id(database: &TestDatabase) -> i32 {
    database
        .client()
        .query_one(
            "SELECT worker_id FROM horsies.horsies_workers WHERE dead_at IS NULL",
            &[],
        )
        .await
        .expect("read the serving worker")
        .get(0)
}

/// Registers another worker, with no process, whose declaration of
/// [`ECHO_TASK`] and cluster settings differ from `serving`'s; gives its
/// worker id.
async fn register_other_worker(database: &TestDatabase, serving: &AppDefinitions) -> i32 {
    let (mut client, connection) = tokio_postgres::connect(database.url(), tokio_postgres::NoTls)
        .await
        .expect("connect for the other registration");
    let driver = tokio::spawn(connection);
    let mut tasks = serving.tasks.clone();
    for task in &mut tasks {
        task.options = TaskOptionsSpec::from_encoded(OTHER_OPTIONS.to_vec());
    }
    let mut cluster_settings = serving.cluster_settings.clone();
    cluster_settings.batches_at_once = OTHER_BATCHES_AT_ONCE;
    let request = RegistrationRequest {
        worker: WorkerIdentity {
            pid: 1,
            hostname: "another-host".to_owned(),
            process_name: "horsies-worker".to_owned(),
            capabilities: vec![1],
            death_span: TEST_DEATH_SPAN,
        },
        prefetch_buffer: 0,
        retention_classes: serving.retention_classes.clone(),
        error_codes: Vec::new(),
        queues: vec![QueueDeclaration {
            name: "default".to_owned(),
            priority: 50,
            permit_limit: None,
            stripe_count: None,
        }],
        run_limits: Vec::new(),
        tasks,
        workflows: Vec::new(),
        workflow_versions: Vec::new(),
        code_schedules: Vec::new(),
        cluster_settings,
    };
    let ids = register_worker(&mut client, &request)
        .await
        .expect("the other worker registers");
    drop(client);
    let _driven = driver.await;
    ids.worker_id
}

/// A later registration of another worker writes its values into the task
/// name row and the cluster settings row. While that worker is live, the
/// refresh of the serving worker leaves both rows to it; once the reaper's
/// mark declares it dead, the next refresh of the serving worker writes its
/// own declaration again into both rows (the compare-and-swap on
/// `registered_by`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_registry_refresh_takes_over_the_rows_of_a_dead_registrant_and_never_of_a_live_one() {
    let tasks = [(ECHO_TASK, ExecutionMode::Isolated)];
    let children = Children {
        isolated: 1,
        shared_async: 0,
        shared_thread: 0,
    };
    let definitions = app_definitions(&tasks, Vec::new());
    let view = definitions.clone();
    let worker = TestWorker::start_with(&children, &tasks, definitions).await;
    let _class = registered_class(&worker.database).await;
    let serving = serving_worker_id(&worker.database).await;
    assert_eq!(registrants(&worker.database).await, (serving, serving));

    let other = register_other_worker(&worker.database, &view).await;
    assert_eq!(registrants(&worker.database).await, (other, other));
    tokio::time::sleep(REGISTRY_REFRESH_INTERVAL + REFRESH_MARGIN).await;
    assert_eq!(
        registrants(&worker.database).await,
        (other, other),
        "a live registrant keeps its rows"
    );

    let marked = worker
        .database
        .client()
        .execute(
            "UPDATE horsies.horsies_workers SET dead_at = horsies.horsies_now() WHERE worker_id = $1",
            &[&other],
        )
        .await
        .expect("declare the other worker dead");
    assert_eq!(marked, 1);
    until(
        "the serving worker takes the rows over",
        REGISTRY_REFRESH_INTERVAL * 2 + REFRESH_MARGIN,
        || async { registrants(&worker.database).await == (serving, serving) },
    )
    .await;
    let batches: i32 = worker
        .database
        .client()
        .query_one(
            "SELECT batches_at_once FROM horsies.horsies_cluster_settings",
            &[],
        )
        .await
        .expect("read the cluster settings")
        .get(0);
    assert_eq!(batches, view.cluster_settings.batches_at_once);
    let _stopped = worker.stop().await;
}
