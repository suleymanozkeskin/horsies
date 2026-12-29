//! A Rust worker behind a PgBouncer transaction pooler with a direct session URL runs a task and a graph to their
//! results. A worker whose LISTEN goes through the pooler refuses its start, and an app refuses its calls. The tests require
//! `PERENNIAL_TEST_DATABASE_URL_TRANSACTION`; the PgBouncer fixture sets it.

use std::collections::BTreeSet;
use std::process::ExitStatus;
use std::time::Duration;

use perennial::{
    Graph, SendOutcome, Task,
    sets::{SendDeploy, SendReason},
};
use perennial_test_support::database::{
    TRANSACTION_POOL_URL_VARIABLE, TestDatabase, Topology, connect, url_with_query_parameter,
};
use perennial_test_support::tokio_postgres::SimpleQueryMessage;
use perennial_test_worker::build_sender_client;
use perennial_test_worker::harness::{Must, READY_LIMIT, Suite, succeeded};
use perennial_test_worker::instance::{
    APP_DATABASE_URL_ENV, APP_SESSION_DATABASE_URL_ENV, Connection, Instance, Profile,
    SESSION_DATABASE_URL_ENV,
};
use perennial_test_worker::tasks::topology::{DoubleGraph, DoubleTask};
use serial_test::serial;

const BIN: &str = env!("CARGO_BIN_EXE_perennial-test-worker");
const RESULT_WAIT: Duration = Duration::from_secs(30);
/// `default_pool_size` of the transaction pool of the PgBouncer fixture: its server connections for one database.
const SERVER_CONNECTIONS: usize = 10;
/// More statement names than the start of a worker uses: the driver counts them from `s0` in each process.
const STATEMENT_NAMES: usize = 1_000;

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
/// its start and exits: for its own LISTEN on the Perennial database, and for the LISTEN of the relay of an app database.
/// The same relay with a direct session URL of the app database starts.
#[tokio::test]
#[serial]
async fn a_worker_whose_listen_goes_through_a_transaction_pooler_refuses_its_start() {
    let suite = Suite::start(BIN, Instance::Default).await;
    // `create` refuses the same text for both URLs, so the session URL names another application. It still goes through
    // the pooler, and only the start of the worker can find that.
    let session_url = url_with_query_parameter(
        through_the_pooler(&suite.db),
        "application_name",
        "perennial_listen",
    );
    let own_listen = [(SESSION_DATABASE_URL_ENV, session_url.as_str())];
    // A supervisor starts a refused worker again and again. The user must read the same reason each time: no start may
    // leave a statement name on the server connections of the pooler, or meet the name of an earlier start.
    for start in 1..=3 {
        let (ended, output) = start_of_a_worker(&suite, &own_listen).await;
        // guarantee: O20p
        assert!(
            ended.is_some_and(|status| !status.success()),
            "start {start} of a worker that listens through the pooler: {ended:?}; {output}"
        );
        // guarantee: O20p
        assert!(
            output.contains("SESSION_URL_KEEPS_NO_SESSION_STATE"),
            "start {start}: {output}"
        );
    }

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

/// An app that runs no worker checks its session URL at its first call. Without the check, a wait of the app would listen
/// on a session that the pooler takes away, and no notice would wake it. The check reads and writes no row, so the same
/// call with a direct session URL sends the one run.
#[tokio::test]
#[serial]
async fn an_app_whose_listen_goes_through_a_transaction_pooler_refuses_its_calls() {
    let suite = Suite::start(BIN, Instance::Default).await;
    let _worker = suite.worker(Profile::Isolated1).await;
    let listens_through_the_pooler = Connection {
        database_url: suite.connection().database_url.clone(),
        session_database_url: Some(url_with_query_parameter(
            through_the_pooler(&suite.db),
            "application_name",
            "perennial_listen",
        )),
    };
    let app = build_sender_client(Instance::Default, &listens_through_the_pooler)
        .expect("the two URLs differ, so `create` takes them");
    for call in 1..=2 {
        let outcome = app.send(DoubleTask::call(21)).await;
        // guarantee: O20p
        assert!(
            matches!(&outcome, SendOutcome::NotSent(SendReason::DeployError(error))
                if error.code == SendDeploy::SessionUrlKeepsNoSessionState),
            "call {call}: {outcome:?}"
        );
    }
    app.close().await;

    let sent = suite
        .app
        .send(DoubleTask::call(21))
        .await
        .must("send e2e_pooler_double");
    assert_eq!(succeeded(&suite.app, &sent.run, RESULT_WAIT).await, 42);
}

/// Leaves a prepared statement under each name `s0`, `s1`, .. on every server connection of the pool, as an earlier
/// process that sent named statements would.
async fn leave_statement_names_on_every_server_connection(pool_url: &str) {
    let names: String = (0..STATEMENT_NAMES)
        .map(|number| format!("PREPARE s{number} AS SELECT 1;"))
        .collect();
    let mut clients = Vec::with_capacity(SERVER_CONNECTIONS);
    let mut servers = BTreeSet::new();
    for _connection in 0..SERVER_CONNECTIONS {
        let client = connect(pool_url).await;
        // The open transaction keeps the server connection, so the next client gets another one.
        client
            .batch_execute(&format!("BEGIN; DEALLOCATE ALL; {names}"))
            .await
            .expect("prepare the names in an open transaction");
        let pid = client
            .simple_query("SELECT pg_backend_pid()")
            .await
            .expect("read the server process")
            .into_iter()
            .find_map(|message| match message {
                SimpleQueryMessage::Row(row) => row.get(0).map(str::to_owned),
                _ => None,
            })
            .expect("one server process");
        servers.insert(pid);
        clients.push(client);
    }
    assert_eq!(servers.len(), SERVER_CONNECTIONS, "{servers:?}");
    for client in &clients {
        client.batch_execute("COMMIT").await.expect("commit");
    }
}

/// Behind a transaction pooler the processes share the server connections, so a statement name of one process can be
/// there when another process starts. A worker starts and runs a task then, and so does the worker after it.
#[tokio::test]
#[serial]
async fn a_worker_behind_a_transaction_pooler_starts_on_server_connections_that_hold_statements_of_another_process()
 {
    let suite = Suite::start(BIN, Instance::Default).await;
    for start in ["the first worker", "the worker after a restart"] {
        leave_statement_names_on_every_server_connection(through_the_pooler(&suite.db)).await;
        let _worker = suite.worker(Profile::Isolated1).await;
        let sent = suite
            .app
            .send(DoubleTask::call(21))
            .await
            .must("send e2e_pooler_double");
        assert_eq!(
            succeeded(&suite.app, &sent.run, RESULT_WAIT).await,
            42,
            "{start}"
        );
    }
}
