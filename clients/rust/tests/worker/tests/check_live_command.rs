//! `<binary> check-live` as a process on the v0.9 Rust client (`Client::create`
//! + `client.ops().check_live()`).

use std::path::Path;
use std::time::Duration;

use horsies_test_support::process::TestProcess;
use horsies_test_worker::harness::Suite;
use horsies_test_worker::instance::{DATABASE_URL_ENV, Instance, Profile};
use serial_test::serial;

const BIN: &str = env!("CARGO_BIN_EXE_horsies-test-worker");
const CHECK_LIMIT: Duration = Duration::from_secs(60);
const UNREACHABLE_DATABASE_URL: &str = "postgresql://postgres:unused@127.0.0.1:1/horsies";

struct CheckEnd {
    code: Option<i32>,
    output: String,
}

async fn run_check_live(env: &[(&'static str, String)]) -> CheckEnd {
    let mut process = TestProcess::spawn("check-live", Path::new(BIN), ["check-live"], env);
    match process.wait_exit_with_output(CHECK_LIMIT).await {
        Some(status) => CheckEnd {
            code: status.code(),
            output: process.logs().join("\n"),
        },
        None => panic!(
            "check-live did not end within {CHECK_LIMIT:?}\n{}",
            process.report()
        ),
    }
}

fn env_with_database_url(suite: &Suite, database_url: &str) -> Vec<(&'static str, String)> {
    suite
        .process_env()
        .into_iter()
        .map(|(name, value)| match name {
            DATABASE_URL_ENV => (name, database_url.to_owned()),
            _ => (name, value),
        })
        .collect()
}

fn with_driver_scheme(url: &str) -> String {
    let (_scheme, rest) = url.split_once("://").expect("database URL has a scheme");
    format!("postgresql+psycopg://{rest}")
}

fn with_query_parameter(url: &str, parameter: &str) -> String {
    match url.contains('?') {
        true => format!("{url}&{parameter}"),
        false => format!("{url}?{parameter}"),
    }
}

#[tokio::test]
#[serial]
async fn test_check_live_on_the_test_database_passes() {
    let suite = Suite::start(BIN, Instance::Default).await;
    // Configure the ephemeral test database with an idle-in-transaction timeout so
    // check_live reports zero blocking Problem items on the local Postgres instance.
    let db_client = suite.client().await;
    let db_name = suite.db.name();
    db_client
        .batch_execute(&format!(
            "ALTER DATABASE \"{db_name}\" SET idle_in_transaction_session_timeout = '30s'"
        ))
        .await
        .expect("set idle_in_transaction_session_timeout on test database");
    // Start a worker once so the v0.9 schema is installed on the test database.
    let _worker = suite.worker(Profile::Isolated1).await;

    let end = run_check_live(&suite.process_env()).await;
    assert_eq!(end.code, Some(0), "{}", end.output);
    assert!(
        end.output.contains("ok: all validations passed"),
        "{}",
        end.output
    );
}

#[tokio::test]
#[serial]
async fn test_check_live_refuses_a_url_that_names_a_driver_before_any_connect() {
    let suite = Suite::start(BIN, Instance::Default).await;
    let driver_named_url = with_driver_scheme(&suite.connection().database_url);

    let end = run_check_live(&env_with_database_url(&suite, &driver_named_url)).await;
    assert_eq!(end.code, Some(1), "{}", end.output);
    assert!(
        !end.output.contains("broker connectivity check failed"),
        "{}",
        end.output
    );
    assert!(
        !end.output.contains("ok: all validations passed"),
        "{}",
        end.output
    );
}

#[tokio::test]
#[serial]
async fn test_check_live_reports_a_refused_url_setting_as_a_connectivity_failure() {
    let suite = Suite::start(BIN, Instance::Default).await;
    let refused_setting_url =
        with_query_parameter(&suite.connection().database_url, "keepalives=1");

    let end = run_check_live(&env_with_database_url(&suite, &refused_setting_url)).await;
    assert_eq!(end.code, Some(1), "{}", end.output);
    assert!(
        !end.output.contains("ok: all validations passed"),
        "{}",
        end.output
    );
}

#[tokio::test]
#[serial]
async fn test_check_live_reports_a_port_with_no_server_as_a_connectivity_failure() {
    let suite = Suite::start(BIN, Instance::Default).await;

    let end = run_check_live(&env_with_database_url(&suite, UNREACHABLE_DATABASE_URL)).await;
    assert_eq!(end.code, Some(1), "{}", end.output);
    assert!(
        end.output.contains("broker connectivity check failed"),
        "{}",
        end.output
    );
    assert!(
        !end.output.contains("ok: all validations passed"),
        "{}",
        end.output
    );
}
