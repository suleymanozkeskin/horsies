//! Helpers of the tests of `broker::round_trip_ceilings`.

use crate::broker::core_rows::StatementLog;
use crate::broker::enqueue_task::{send_task, NoticeDrain, SendItemOutcome, SendMode};
use crate::broker::round_trip_ceilings::RoundTrips;
use crate::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
use crate::test_support::task_send_fixture::TaskSendFixture;
use perennial_core_db::db::CorePool;
use std::future::Future;
use uuid::Uuid;

/// The statement log of the counted calls: it names the statements in the
/// report of each count.
pub(crate) const LOG: StatementLog = StatementLog::Info;

/// Runs `work` and gives the statements that the connections of `pool` sent
/// meanwhile, with its answer.
pub(crate) async fn counted<T, F: Future<Output = T>>(pool: &CorePool, work: F) -> (RoundTrips, T) {
    let (count, _names, answer) = counted_named(pool, work).await;
    (count, answer)
}

/// As [`counted`], with the names of the statements that the log of the
/// work shows (a transaction command has no name there).
pub(crate) async fn counted_named<T, F: Future<Output = T>>(
    pool: &CorePool,
    work: F,
) -> (RoundTrips, Vec<String>, T) {
    let capture = crate::test_support::LogCapture::new();
    let _installed = capture.set_default();
    let before = pool.statements_sent();
    let answer = work.await;
    let count = pool.statements_sent() - before;
    let names: Vec<String> = capture
        .events()
        .iter()
        .filter(|event| event.target == "perennial.sql")
        .filter_map(|event| event.field("statement").map(str::to_owned))
        .collect();
    eprintln!("STATEMENTS {names:?}");
    (count, names, answer)
}

/// Pins `count` under `ceiling` and prints the pair for the report.
pub(crate) fn within(path: &str, count: RoundTrips, ceiling: RoundTrips) {
    eprintln!("ROUND_TRIPS {path} = {count} (ceiling {ceiling})");
    assert!(
        count <= ceiling,
        "{path} took {count} round trips; its signed ceiling is {ceiling}"
    );
}

pub(crate) async fn send_item(fx: &TaskSendFixture, item: &TaskSendItem) -> Uuid {
    let prepared = prepare_task_send(item, &PrepareSendConfig::default()).expect("prepare send");
    let answer = send_task(
        &fx.core,
        LOG,
        NoticeDrain::LeaveInOutbox,
        &prepared,
        SendMode::Fresh,
    )
    .await
    .expect("send");
    match answer.item {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other => panic!("expected Sent, got {other:?}"),
    }
}
