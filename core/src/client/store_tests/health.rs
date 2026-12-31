//! The tests of `broker::ops::health_tests` that use the layer core.

use crate::live_check::findings::tests::send_plain_task;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::ops::health::{
    read_health, HealthCheck, HealthCheckName, HealthReadSettings, HealthReport, HealthStatus,
};
use perennial_core_store::broker::ops::health_facts::FeedSequencerWatch;
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;

/// A task that waits on a queue that no live worker serves fails the report.
#[tokio::test]
async fn a_task_that_waits_with_no_live_worker_fails_the_health_report() {
    let fixture = TaskSendFixture::new().await;
    let _sent = send_plain_task(&fixture).await;
    let watch = FeedSequencerWatch::new();
    let report = read_health(&fixture.core, StatementLog::Off, settings(&watch, 0))
        .await
        .expect("read the health");
    let check = check_named(&report, HealthCheckName::UnservedRoutes);
    assert_eq!(check.status, HealthStatus::Failing, "{}", check.detail);
}

fn settings(watch: &FeedSequencerWatch, ranges_required: u32) -> HealthReadSettings<'_> {
    HealthReadSettings {
        sequencer_watch: watch,
        ranges_required,
    }
}

fn check_named(report: &HealthReport, name: HealthCheckName) -> &HealthCheck {
    report
        .checks
        .iter()
        .find(|check| check.name == name)
        .unwrap_or_else(|| panic!("check {name:?} in the report"))
}
