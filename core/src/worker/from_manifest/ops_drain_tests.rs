//! The operator drain of a served worker: `drain_worker` sets the request,
//! the worker closes its claim gate at its next beat, stops by itself and
//! ends the attempt that it still runs, at the end of its shutdown wait,
//! with seat end 7 (`WORKER_SHUTDOWN_DRAIN_BOUND`). The worker runs in this
//! test process; its child is a real scripted process.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::path::Path;

use super::loss_tests::until_begun;
use super::serve_tests::RunningWorker;
use super::tests::{definitions, ended_run, registered_class, send_when_open, worker_document_on};
use super::*;
use crate::worker::executor::slots::scripted::{child_holding_its_first_run, process_ended};
use crate::worker::executor::slots::PoolStopReport;
use perennial_core_model::catalog::{RunEndKind, SeatEndCode};
use perennial_core_model::model_test_support::test_dir::TestDir;
use perennial_core_model::model_test_support::worker_manifests::parsed;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::ops::drain::{drain_worker, DrainOutcome, DrainWorkerRequest};
use perennial_core_store::broker::pools::session_core_pool_for_test_url;
use perennial_core_store::history::identity::uuid7::mint_workflow_id;
use perennial_core_store::test_support::TestDatabase;

/// The worker row that the booted worker registered.
async fn worker_id_of(database: &TestDatabase) -> i32 {
    database
        .client()
        .query_one(
            "SELECT worker_id FROM perennial.perennial_workers ORDER BY worker_id DESC LIMIT 1",
            &[],
        )
        .await
        .expect("read the worker")
        .get(0)
}

/// A drain request ends the worker with no stop signal; the attempt that it
/// still runs ends with seat end 7 when its shutdown wait passes, and the
/// worker's child process ends.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn remote_drain_triggers_graceful_stop() {
    let database = TestDatabase::create_empty().await;
    let dir = TestDir::new();
    let pid_file = dir.file("child.pid");
    let command = child_holding_its_first_run(Path::new(&pid_file));
    let manifest = parsed(&worker_document_on(database.url(), &command));
    let worker = RunningWorker::start(manifest, definitions());

    let class = registered_class(&database).await;
    let pool = session_core_pool_for_test_url(database.url(), 2);
    let run = send_when_open(&pool, class, br#"{"n":1}"#).await;
    until_begun(&database, run).await;

    let request = DrainWorkerRequest {
        worker_id: worker_id_of(&database).await,
        command_id: mint_workflow_id().expect("a command id"),
        operator_reason: "drain the served worker".to_owned(),
    };
    let outcome = drain_worker(&pool, StatementLog::Off, &request)
        .await
        .expect("drain the worker");
    assert!(
        matches!(outcome, DrainOutcome::Applied { .. }),
        "{outcome:?}"
    );

    let ended = worker.end_by_itself().await;
    let WorkerRunEnd::Stopped(stopped) = ended else {
        panic!("the worker ends as Stopped, got {ended:?}")
    };
    assert_eq!(
        stopped.children.report,
        PoolStopReport::KilledAtDrainDeadline { killed: vec![run] },
        "the running attempt is the one that the shutdown wait ends"
    );
    let record = ended_run(&pool, run).await;
    assert_eq!(record.outcome, RunEndKind::Failed);
    assert_eq!(
        record.ended_how,
        Some(SeatEndCode::WorkerShutdownDrainBound),
        "seat end 7"
    );
    let pid = std::fs::read_to_string(&pid_file)
        .expect("the child named its pid")
        .trim()
        .parse()
        .expect("a pid");
    assert!(process_ended(pid), "the child {pid} ended");
    let row = database
        .client()
        .query_one(
            "SELECT drain_requested_at IS NOT NULL, dead_at IS NULL FROM perennial.perennial_workers \
             WHERE worker_id = $1",
            &[&request.worker_id],
        )
        .await
        .expect("read the worker row");
    assert!(row.get::<_, bool>(0), "the request stays on the worker row");
    assert!(
        row.get::<_, bool>(1),
        "the drained worker was never declared dead"
    );
    pool.close();
    database.drop().await;
}
