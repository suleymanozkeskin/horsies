//! Layer 8: health, database time, and web UI reads against live workers.

use std::time::Duration;

use perennial_test_support::poll;
use perennial_test_worker::harness::{Must, Suite};
use perennial_test_worker::instance::{Instance, Profile};
use serial_test::serial;

const BIN: &str = env!("CARGO_BIN_EXE_perennial-test-worker");
const SNAPSHOT_WAIT: Duration = Duration::from_secs(20);

/// The time of the database, read on a connection of the test.
async fn database_clock(suite: &Suite) -> chrono::DateTime<chrono::Utc> {
    suite
        .client()
        .await
        .query_one("SELECT perennial.perennial_now()", &[])
        .await
        .expect("read the clock of the database")
        .get(0)
}

#[tokio::test]
#[serial]
async fn test_database_time_is_the_clock_of_the_database() {
    let suite = Suite::start(BIN, Instance::Default).await;
    let _worker = suite.worker(Profile::Isolated1).await;
    let before = database_clock(&suite).await;
    let now = suite
        .app
        .ops()
        .database_time()
        .await
        .must("read database time");
    let after = database_clock(&suite).await;
    assert!(
        before <= now && now <= after,
        "{now} is not between {before} and {after}"
    );
}

#[tokio::test]
#[serial]
async fn test_health_report_lists_both_live_workers_and_web_ui_serves() {
    let suite = Suite::start(BIN, Instance::Recovery).await;
    let _first = suite.worker(Profile::Isolated1).await;
    let _second = suite.worker(Profile::Isolated1).await;

    let report = poll::poll_until(SNAPSHOT_WAIT, "health lists both workers", async || {
        let report = suite.app.ops().health().await.ok()?;
        (report.workers.len() >= 2).then_some(report)
    })
    .await;
    assert!(
        report.workers.len() >= 2,
        "expected >= 2 workers: {report:?}"
    );

    let web = suite.app.ops().web_ui(
        perennial::WebAccess::checked_by(|_| async {
            Ok(perennial::WebAccessLevel::ViewAndCommand)
        }),
        false,
    );
    let answer = web.handle(perennial::WebUiRequest::get("/")).await;
    assert_eq!(answer.status, 200);
}
