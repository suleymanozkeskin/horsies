//! A Rust worker behind a PgBouncer transaction pooler with a direct session URL runs a task and a graph to their
//! results, and a worker whose LISTEN goes through the pooler refuses its start. The tests require
//! `HORSIES_TEST_DATABASE_URL_TRANSACTION`; the PgBouncer fixture sets it.

use std::process::ExitStatus;
use std::time::Duration;

use horsies::{Graph, Task};
use horsies_test_support::database::{TRANSACTION_POOL_URL_VARIABLE, TestDatabase, Topology};
use horsies_test_worker::harness::{Must, READY_LIMIT, Suite, succeeded};
use horsies_test_worker::instance::{
    APP_DATABASE_URL_ENV, APP_SESSION_DATABASE_URL_ENV, Instance, Profile, SESSION_DATABASE_URL_ENV,
};
use horsies_test_worker::tasks::topology::{DoubleGraph, DoubleTask};
use serial_test::serial;

const BIN: &str = env!("CARGO_BIN_EXE_horsies-test-worker");
const RESULT_WAIT: Duration = Duration::from_secs(30);

#[tokio::test]
#[serial]
async fn a_worker_behind_a_transaction_pooler_with_a_direct_session_url_runs_a_task_and_a_graph_to_their_results()
 {
    let pooler_url = std::env::var(TRANSACTION_POOL_URL_VARIABLE).unwrap_or_else(|_| {
        panic!("{TRANSACTION_POOL_URL_VARIABLE} must be set for the pooler live test")
    });
    assert!(
        !pooler_url.trim().is_empty(),
        "{TRANSACTION_POOL_URL_VARIABLE} must not be empty for the pooler live test"
    );
    let suite = Suite::start(BIN, Instance::Default).await;
    match suite.db.topology() {
        Topology::TransactionPool { pool_url } => assert!(
            pool_url.contains(&format!("/{}", suite.db.name())),
            "the pool URL does not name the test database: {pool_url}"
        ),
        Topology::Direct => {
            panic!("{TRANSACTION_POOL_URL_VARIABLE} is set, but the suite used a direct connection")
        }
    }
    assert!(
        suite.connection().session_database_url.is_some(),
        "the suite has no direct session database URL"
    );
    let _worker = suite.worker(Profile::Isolated1).await;

    let sent = suite
        .app
        .send(DoubleTask::call(21))
        .await
        .must("send e2e_pooler_double");
    let started = suite
        .app
        .start(DoubleGraph::call(21))
        .await
        .must("start e2e_pooler_double_graph");
    assert_eq!(succeeded(&suite.app, &sent.run, RESULT_WAIT).await, 42);
    assert_eq!(succeeded(&suite.app, &started.run, RESULT_WAIT).await, 42);
}

/// The URL of `database` through the transaction pooler.
fn through_the_pooler(database: &TestDatabase) -> &str {
    match database.topology() {
        Topology::TransactionPool { pool_url } => pool_url,
        Topology::Direct => {
            panic!("{TRANSACTION_POOL_URL_VARIABLE} must be set for the pooler live test")
        }
    }
}

/// How the start of a worker with the extra environment `extra` was decided, and what the worker wrote: its exit status,
/// or none for a worker that still runs when the wait ends (it is stopped then).
async fn start_of_a_worker(suite: &Suite, extra: &[(&str, &str)]) -> (Option<ExitStatus>, String) {
    let mut worker = suite.spawn_with_env(
        "worker that listens through the pooler",
        &["worker", "--profile", Profile::Isolated1.name()],
        extra,
    );
    let ended = worker.wait_exit_with_output(READY_LIMIT).await;
    (ended, worker.logs().join("\n"))
}

/// The pooler accepts a LISTEN and drops it at the end of its transaction, so no notice arrives. The worker finds that at
/// its start and exits: for its own LISTEN on the horsies database, and for the LISTEN of the relay of an app database.
/// The same relay with a direct session URL of the app database starts.
#[tokio::test]
#[serial]
async fn a_worker_whose_listen_goes_through_a_transaction_pooler_refuses_its_start() {
    let suite = Suite::start(BIN, Instance::Default).await;
    let own_listen = [(SESSION_DATABASE_URL_ENV, through_the_pooler(&suite.db))];
    let (ended, output) = start_of_a_worker(&suite, &own_listen).await;
    // guarantee: O20p
    assert!(
        ended.is_some_and(|status| !status.success()),
        "a worker that listens through the pooler: {ended:?}; {output}"
    );
    // guarantee: O20p
    assert!(
        output.contains("SESSION_URL_KEEPS_NO_SESSION_STATE"),
        "{output}"
    );

    let app_database = TestDatabase::create().await;
    let relayed = (APP_DATABASE_URL_ENV, through_the_pooler(&app_database));
    let (ended, output) = start_of_a_worker(&suite, &[relayed]).await;
    // guarantee: O20p
    assert!(
        ended.is_some_and(|status| !status.success()),
        "a relay that listens through the pooler: {ended:?}; {output}"
    );
    // guarantee: O20p
    assert!(
        output.contains("APP_DATABASE_RELAY_LISTEN_NOT_DELIVERED"),
        "{output}"
    );

    let direct = (APP_SESSION_DATABASE_URL_ENV, app_database.url());
    let _worker = suite
        .worker_with_env(Profile::Isolated1, &[relayed, direct])
        .await;
}
