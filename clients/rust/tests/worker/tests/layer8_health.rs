//! Layer 8: health, database time, and web UI reads against live v0.9 workers.

use std::time::Duration;

use horsies_test_support::poll;
use horsies_test_worker::harness::{Must, Suite};
use horsies_test_worker::instance::{Instance, Profile};
use serial_test::serial;

const BIN: &str = env!("CARGO_BIN_EXE_horsies-test-worker");
const SNAPSHOT_WAIT: Duration = Duration::from_secs(20);

#[tokio::test]
#[serial]
async fn test_database_time_returns_valid_timestamp() {
    let suite = Suite::start(BIN, Instance::Default).await;
    let _worker = suite.worker(Profile::Isolated1).await;
    let now = suite
        .app
        .ops()
        .database_time()
        .await
        .must("read database time");
    assert!(now.timestamp() > 0);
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

    let web = suite.app.ops().web_ui(false);
    let answer = web.handle(horsies::WebUiRequest::get("/")).await;
    assert_eq!(answer.status, 200);
}
