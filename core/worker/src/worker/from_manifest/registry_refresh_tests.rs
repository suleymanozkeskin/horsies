//! The registry refresh of a serving worker on PostgreSQL 18.2.
//!
//! - With the core test child (real processes): a later registration of another
//!   worker writes its own values into the task name row and the cluster
//!   settings row; while that worker is live the serving worker leaves the rows
//!   as they are; once it is declared dead, the next refresh of the serving
//!   worker writes its own declaration again. The serving worker runs in this
//!   test process; the other worker is a registration with no process.
//! - The cost of a pass that has nothing to write.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::num::NonZeroU32;
use std::sync::Arc;
use std::time::Duration;

use tokio_util::sync::CancellationToken;

use super::boot::{register, register_until_it_stays, RegistrationEnd};
use super::registry_refresh::{refresh_registrations, RefreshFailed, RegistryRefresh};
use super::test_child::ECHO_TASK;
use super::tests::{registered_class, until};
use super::wake_up_seat_tests::{app_definitions, Children, TestWorker};
use super::RegistrationRefused;
use crate::worker::backoff::StartRetrySchedule;
use perennial_core_db::db::{CheckoutClass, CorePool};
use perennial_core_model::core::declarations::AppDefinitions;
use perennial_core_model::core::declarations::{QueueDeclaration, TaskOptionsSpec};
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::pools::{
    session_core_pool_for_test_url, transaction_mode_core_pool_for_test_url,
};
use perennial_core_store::broker::registries::refresh::{
    RefreshDone, ScheduleSetWrite, WrittenRows,
};
use perennial_core_store::broker::registries::{
    register_worker, RegistrationRequest, WorkerIdentity, REGISTRY_ORDER_LOCK_KEY1,
    REGISTRY_ORDER_LOCK_KEY2, REGISTRY_REFRESH_INTERVAL, TEST_CLAIM_LEASE, TEST_DEATH_SPAN,
    TEST_SETTLE_SPAN,
};
use perennial_core_store::test_support::registries::registration_on;
use perennial_core_store::test_support::TestDatabase;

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
            "SELECT (SELECT registered_by FROM perennial.perennial_task_names WHERE name = $1), \
                    (SELECT registered_by FROM perennial.perennial_cluster_settings)",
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
            "SELECT worker_id FROM perennial.perennial_workers WHERE dead_at IS NULL",
            &[],
        )
        .await
        .expect("read the serving worker")
        .get(0)
}

/// The declaration of a worker whose options of [`ECHO_TASK`] and cluster
/// settings differ from `serving`'s.
fn other_declaration(serving: &AppDefinitions) -> RegistrationRequest {
    let mut tasks = serving.tasks.clone();
    for task in &mut tasks {
        task.options = TaskOptionsSpec::from_encoded(OTHER_OPTIONS.to_vec());
    }
    let mut cluster_settings = serving.cluster_settings.clone();
    cluster_settings.batches_at_once = OTHER_BATCHES_AT_ONCE;
    RegistrationRequest {
        worker: WorkerIdentity {
            pid: 1,
            hostname: "another-host".to_owned(),
            process_name: "perennial-worker".to_owned(),
            capabilities: vec![1],
            death_span: TEST_DEATH_SPAN,
            settle_span: TEST_SETTLE_SPAN,
            claim_lease: TEST_CLAIM_LEASE,
            configuration:
                perennial_core_store::broker::registries::StartedConfiguration::NoProfile,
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
        code_schedules: perennial_core_model::core::declarations::CodeSchedules::NoSet,
        cluster_settings,
    }
}

/// Registers a worker of [`other_declaration`], with no process; gives its
/// worker id.
async fn register_other_worker(database: &TestDatabase, serving: &AppDefinitions) -> i32 {
    let (mut client, connection) = tokio_postgres::connect(database.url(), tokio_postgres::NoTls)
        .await
        .expect("connect for the other registration");
    let driver = tokio::spawn(connection);
    let ids = register_worker(&mut client, &other_declaration(serving))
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
/// own declaration again into both rows.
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
            "UPDATE perennial.perennial_workers SET dead_at = perennial.perennial_now() WHERE worker_id = $1",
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
            "SELECT batches_at_once FROM perennial.perennial_cluster_settings",
            &[],
        )
        .await
        .expect("read the cluster settings")
        .get(0);
    assert_eq!(batches, view.cluster_settings.batches_at_once);
    let _stopped = worker.stop().await;
}

/// The longest time of a pass that must not wait for the registry lock.
const NO_WAIT_LIMIT: Duration = Duration::from_secs(10);

/// A pass runs in every worker of a fleet at each interval, so a pass with
/// nothing to write takes no lock that a registration waits for, and its cost
/// does not grow with the tasks of the worker.
#[tokio::test]
async fn a_refresh_pass_with_nothing_to_write_is_one_statement_beside_a_held_registry_lock() {
    let database = perennial_core_store::test_support::installed_database().await;
    let tasks = [
        ("first", ExecutionMode::Isolated),
        ("second", ExecutionMode::Isolated),
        ("third", ExecutionMode::Isolated),
    ];
    let declaration = other_declaration(&app_definitions(&tasks, Vec::new()));
    let mut client = database.connect().await;
    let ids = register_worker(&mut client, &declaration)
        .await
        .expect("the worker registers");
    let refresh = RegistryRefresh {
        main: Arc::new(session_core_pool_for_test_url(database.url(), 1)),
        session_work: Arc::new(session_core_pool_for_test_url(database.url(), 1)),
        log: StatementLog::Off,
        registration: registration_on(&client, ids.worker_id).await,
        declaration: Arc::new(declaration),
        codec: None,
    };
    let held = client.transaction().await.expect("begin");
    let _locked = held
        .execute(
            "SELECT pg_advisory_xact_lock($1, $2)",
            &[&REGISTRY_ORDER_LOCK_KEY1, &REGISTRY_ORDER_LOCK_KEY2],
        )
        .await
        .expect("hold the registry lock");

    for pass in ["the first pass", "a later pass"] {
        let before = refresh.main.statements_sent();
        let done = tokio::time::timeout(NO_WAIT_LIMIT, refresh_registrations(&refresh))
            .await
            .unwrap_or_else(|_elapsed| panic!("{pass} waited for the registry lock"))
            .unwrap_or_else(|failed| panic!("{pass}: {failed}"));
        assert!(
            matches!(
                done,
                RefreshDone::Done {
                    rows: WrittenRows::NoRow,
                    schedule_set: ScheduleSetWrite::NotOwed,
                }
            ),
            "{pass}: {done:?}"
        );
        assert_eq!(refresh.main.statements_sent() - before, 1, "{pass}");
    }
    refresh.main.close();
}

/// A worker with a separate session database: its main pool can be behind PgBouncer in
/// transaction mode, where the names of the prepared statements of two processes meet on
/// one server connection. The refresh writes the declaration on the session pool.
#[tokio::test]
async fn a_refresh_that_writes_takes_the_session_pool() {
    let database = perennial_core_store::test_support::installed_database().await;
    let tasks = [(ECHO_TASK, ExecutionMode::Isolated)];
    let serving = app_definitions(&tasks, Vec::new());
    let declaration = other_declaration(&serving);
    let mut client = database.connect().await;
    let ids = register_worker(&mut client, &declaration)
        .await
        .expect("the worker registers");
    let other = register_other_worker(&database, &serving).await;
    let _marked = client
        .execute(
            "UPDATE perennial.perennial_workers SET dead_at = perennial.perennial_now() WHERE worker_id = $1",
            &[&other],
        )
        .await
        .expect("declare the other worker dead");
    let refresh = RegistryRefresh {
        main: Arc::new(transaction_mode_core_pool_for_test_url(database.url(), 1)),
        session_work: Arc::new(session_core_pool_for_test_url(database.url(), 1)),
        log: StatementLog::Off,
        registration: registration_on(&client, ids.worker_id).await,
        declaration: Arc::new(declaration),
        codec: None,
    };

    let done = refresh_registrations(&refresh).await.expect("the refresh");

    assert!(
        matches!(
            done,
            RefreshDone::Done {
                rows: WrittenRows::WholeDeclaration,
                schedule_set: ScheduleSetWrite::NotOwed,
            }
        ),
        "{done:?}"
    );
    assert_eq!(registrants(&database).await, (ids.worker_id, ids.worker_id));
    refresh.main.close();
    refresh.session_work.close();
}

/// The server process of the one connection of `pool`.
async fn backend_of(pool: &CorePool) -> i32 {
    let mut connection = pool
        .checkout(CheckoutClass::Batch)
        .await
        .expect("a checkout");
    let row = connection
        .session_client_mut()
        .query_one("SELECT pg_backend_pid()", &[])
        .await
        .expect("read the backend");
    row.get(0)
}

/// The registration and the refresh run their statements on the driver client, by names that
/// the driver counts. A trigger gives the refusal of a lost name (`26000`) for each of them:
/// the connection does not go back to the pool.
#[tokio::test]
async fn a_lost_statement_name_ends_the_connection_of_a_registration_and_of_a_refresh() {
    let database = perennial_core_store::test_support::installed_database().await;
    let serving = app_definitions(&[(ECHO_TASK, ExecutionMode::Isolated)], Vec::new());
    let declaration = other_declaration(&serving);
    let mut client = database.connect().await;
    let ids = register_worker(&mut client, &declaration)
        .await
        .expect("the worker registers");
    let other = register_other_worker(&database, &serving).await;
    client
        .batch_execute(&format!(
            "UPDATE perennial.perennial_workers SET dead_at = perennial.perennial_now() \
             WHERE worker_id = {other}; \
             CREATE FUNCTION test_lose_a_name() RETURNS trigger LANGUAGE plpgsql AS $$ \
             BEGIN RAISE EXCEPTION 'a name is lost' USING ERRCODE = '26000'; END $$; \
             CREATE TRIGGER test_lose_a_name BEFORE INSERT OR UPDATE \
             ON perennial.perennial_task_names \
             FOR EACH ROW EXECUTE FUNCTION test_lose_a_name()"
        ))
        .await
        .expect("each write of a task name loses a statement name");
    let session_work = Arc::new(session_core_pool_for_test_url(database.url(), 1));

    let before = backend_of(&session_work).await;
    let refused = register(&session_work, &declaration, None).await;
    assert!(
        matches!(refused, Err(RegistrationRefused::Refused(_))),
        "the trigger refuses the registration"
    );
    let after_the_registration = backend_of(&session_work).await;
    assert_ne!(after_the_registration, before);

    let refresh = RegistryRefresh {
        main: Arc::new(transaction_mode_core_pool_for_test_url(database.url(), 1)),
        session_work: Arc::clone(&session_work),
        log: StatementLog::Off,
        registration: registration_on(&client, ids.worker_id).await,
        declaration: Arc::new(declaration),
        codec: None,
    };
    let failed = refresh_registrations(&refresh).await;
    assert!(matches!(failed, Err(RefreshFailed::Write(_))), "{failed:?}");
    assert_ne!(backend_of(&session_work).await, after_the_registration);
    refresh.main.close();
    session_work.close();
}

/// Makes the first `times` registrations of `database` fail with the SQLSTATE `code`, in the
/// transaction of the registration. A sequence counts them: a rollback does not undo it.
async fn fail_the_first_registrations(database: &TestDatabase, times: i64, code: &str) {
    database
        .client()
        .batch_execute(&format!(
            "CREATE SEQUENCE public.test_registrations; \
             CREATE FUNCTION test_fail_a_registration() RETURNS trigger LANGUAGE plpgsql AS $$ \
             BEGIN \
                 IF nextval('public.test_registrations') <= {times} THEN \
                     RAISE EXCEPTION 'forced by the test' USING ERRCODE = '{code}'; \
                 END IF; \
                 RETURN NEW; \
             END $$; \
             CREATE TRIGGER test_fail_a_registration BEFORE INSERT ON perennial.perennial_workers \
             FOR EACH ROW EXECUTE FUNCTION test_fail_a_registration()"
        ))
        .await
        .expect("the trigger");
}

/// The registrations that reached the trigger, and the rows that stayed.
async fn tries_and_rows(database: &TestDatabase) -> (i64, i64) {
    let row = database
        .client()
        .query_one(
            "SELECT (SELECT last_value FROM public.test_registrations), \
                    (SELECT count(*) FROM perennial.perennial_workers)",
            &[],
        )
        .await
        .expect("the count");
    (row.get(0), row.get(1))
}

/// Registers on `database` with at most two retries that wait `wait` each.
async fn register_with_two_retries(
    database: &TestDatabase,
    wait: Duration,
    stop: &CancellationToken,
) -> Result<RegistrationEnd, RegistrationRefused> {
    let session_work = session_core_pool_for_test_url(database.url(), 1);
    let request = other_declaration(&app_definitions(
        &[(ECHO_TASK, ExecutionMode::Isolated)],
        Vec::new(),
    ));
    let two = NonZeroU32::new(2).expect("two");
    let schedule = StartRetrySchedule::of_values(wait, wait, two);
    let ended = register_until_it_stays(&session_work, &request, None, &schedule, stop).await;
    session_work.close();
    ended
}

/// The server rolls the first registration back for a deadlock or for a serialization
/// failure: the second one stays, and the worker has one row.
#[tokio::test]
async fn a_registration_that_the_server_rolled_back_registers_again() {
    for code in ["40P01", "40001"] {
        let database = perennial_core_store::test_support::installed_database().await;
        fail_the_first_registrations(&database, 1, code).await;
        let never = CancellationToken::new();

        let ended = register_with_two_retries(&database, Duration::from_millis(1), &never).await;

        assert!(
            matches!(ended, Ok(RegistrationEnd::Registered(_))),
            "{code}: {ended:?}"
        );
        assert_eq!(tries_and_rows(&database).await, (2, 1), "{code}");
    }
}

/// The schedule bounds the registrations, and the last cause is the one of the refusal.
#[tokio::test]
async fn a_registration_that_the_server_always_rolls_back_ends_with_its_cause() {
    let database = perennial_core_store::test_support::installed_database().await;
    fail_the_first_registrations(&database, 100, "40P01").await;
    let never = CancellationToken::new();

    let ended = register_with_two_retries(&database, Duration::from_millis(1), &never).await;

    match ended {
        Err(refused) => assert!(refused.server_rolled_it_back(), "{refused:?}"),
        Ok(ended) => panic!("the registration ended as {ended:?}"),
    }
    assert_eq!(tries_and_rows(&database).await, (3, 0));
}

/// Another refusal ends the start at once.
#[tokio::test]
async fn a_registration_that_fails_for_another_cause_is_not_repeated() {
    let database = perennial_core_store::test_support::installed_database().await;
    fail_the_first_registrations(&database, 100, "23514").await;
    let never = CancellationToken::new();

    let ended = register_with_two_retries(&database, Duration::from_millis(1), &never).await;

    assert!(
        matches!(ended, Err(RegistrationRefused::Refused(_))),
        "{ended:?}"
    );
    assert_eq!(tries_and_rows(&database).await, (1, 0));
}

/// A stop ends the wait between two registrations: the worker is not registered.
#[tokio::test]
async fn a_stop_ends_the_wait_before_the_next_registration() {
    let database = perennial_core_store::test_support::installed_database().await;
    fail_the_first_registrations(&database, 100, "40P01").await;
    let stop = CancellationToken::new();
    stop.cancel();

    let hour = Duration::from_secs(3_600);
    let ended = register_with_two_retries(&database, hour, &stop).await;

    assert!(
        matches!(ended, Ok(RegistrationEnd::StoppedDuringWait { .. })),
        "{ended:?}"
    );
    assert_eq!(tries_and_rows(&database).await, (1, 0));
}
