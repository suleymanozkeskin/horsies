//! Database topologies on live Rust workers: a worker that the database refuses at start exits with an error that names
//! the family of the database, and a worker whose database does not answer keeps running, logs that it tries again,
//! and stops with exit code 0 at SIGTERM.

use std::path::Path;
use std::time::Duration;

use perennial_test_support::process::{StopEnd, TestProcess};
use perennial_test_worker::harness::Suite;
use perennial_test_worker::instance::{DATABASE_URL_ENV, Instance, Profile};
use serial_test::serial;

const BIN: &str = env!("CARGO_BIN_EXE_perennial-test-worker");
const UNREACHABLE_DATABASE_URL: &str =
    "postgresql://postgres@127.0.0.1:1/perennial_closed?connect_timeout=1";
const EXIT_WAIT: Duration = Duration::from_secs(60);

#[tokio::test]
#[serial]
async fn a_worker_that_the_database_refuses_at_start_exits_with_an_error_naming_the_family() {
    let suite = Suite::start(BIN, Instance::Default).await;
    let mut setup = suite.worker(Profile::Isolated1).await;
    let _stopped = setup.stop().await;

    let db = suite.client().await;
    let _updated = db
        .execute(
            "UPDATE perennial.perennial_client_family SET family = 'PYTHON'",
            &[],
        )
        .await
        .expect("set the client family of the database to PYTHON");

    let mut refused = suite.spawn(
        "refused by database family",
        &["worker", "--profile", Profile::Isolated1.name()],
    );
    let status = refused
        .wait_exit_with_output(EXIT_WAIT)
        .await
        .unwrap_or_else(|| panic!("the refused worker did not exit\n{}", refused.report()));
    assert!(
        !status.success(),
        "the worker started on a database of another client family: {}",
        refused.report()
    );
    let logs = refused.logs().join("\n");
    assert!(
        logs.contains("DATABASE_OF_OTHER_CLIENT_FAMILY")
            || (logs.contains("PYTHON") && logs.contains("RUST")),
        "the refusal does not name the family of the database: {logs}"
    );
}

#[tokio::test]
#[serial]
async fn a_worker_whose_database_does_not_answer_tries_again_and_stops_at_sigterm() {
    let suite = Suite::start(BIN, Instance::Default).await;
    let env: Vec<(&'static str, String)> = suite
        .process_env()
        .into_iter()
        .map(|(name, value)| {
            if name == DATABASE_URL_ENV {
                (name, UNREACHABLE_DATABASE_URL.to_owned())
            } else {
                (name, value)
            }
        })
        .collect();
    let mut process = TestProcess::spawn(
        "worker on an unreachable database",
        Path::new(BIN),
        ["worker", "--profile", Profile::Isolated1.name()],
        &env,
    );
    process.wait_for_log("tries again", EXIT_WAIT).await;
    assert!(
        process.exit_status().is_none(),
        "the worker exited instead of trying again: {}",
        process.report()
    );
    let stop = process.stop().await;
    match stop {
        StopEnd::Exited(status) | StopEnd::AlreadyExited(status) => {
            assert_eq!(
                status.code(),
                Some(0),
                "the worker did not exit with code 0 after SIGTERM: {}",
                process.report()
            );
        }
        other => panic!(
            "the worker did not stop on SIGTERM: {other:?}\n{}",
            process.report()
        ),
    }
    let logs = process.logs().join("\n");
    assert!(
        logs.contains("Connection refused")
            || logs.contains("could not")
            || logs.contains("refused"),
        "no refused connection in the log: {logs}"
    );
}
