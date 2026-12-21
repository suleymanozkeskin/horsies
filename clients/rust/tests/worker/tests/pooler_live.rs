//! A Rust worker behind a PgBouncer transaction pooler with a direct session URL runs a task and a graph to their
//! results. The test requires `HORSIES_TEST_DATABASE_URL_TRANSACTION`; the PgBouncer fixture sets it.

use std::time::Duration;

use horsies::{Graph, Task};
use horsies_test_support::database::{TRANSACTION_POOL_URL_VARIABLE, Topology};
use horsies_test_worker::harness::{Must, Suite, succeeded};
use horsies_test_worker::instance::{Instance, Profile};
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
