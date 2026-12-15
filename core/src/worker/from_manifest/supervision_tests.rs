//! The supervision of the service loops of a worker built by `run_worker`,
//! on PostgreSQL 18.2 with a scripted child (a real process): a loop that
//! panics stops the worker with that loop named, for each loop; a stop of
//! the worker is no death.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::path::Path;

use super::serve_tests::{assert_nothing_left, assert_stopped_clean, RunningWorker};
use super::supervision::LoopFault;
use super::tests::{
    definitions, ended_run, parsed, registered_class, send_when_open, worker_document_on,
};
use super::*;
use crate::broker::pools::session_core_pool_for_test_url;
use crate::catalog::RunEndKind;
use crate::test_support::TestDatabase;
use crate::worker::error::WorkerError;
use crate::worker::executor::slots::scripted::{child_answering_every_run, TestDir};
use crate::worker::executor::slots::PoolStopReport;
use crate::worker::worker::EndsAtStop;

/// A loop that panics when it starts stops the worker, and the end names
/// that loop, the text of its panic, and the error of the death; the stop
/// itself is graceful (the child ends, the pools and the end path stop).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_loop_that_panics_stops_the_worker_with_that_loop_named() {
    for service in ServiceLoop::SUPERVISED {
        let database = TestDatabase::create_empty().await;
        let dir = TestDir::new();
        let pid_file = dir.file("child.pid");
        let command = child_answering_every_run(Path::new(&pid_file), 7);
        let manifest = parsed(&worker_document_on(database.url(), &command));
        let worker = RunningWorker::start_with_fault(
            manifest,
            definitions(),
            LoopFault::panicking_in(service),
        );
        let end = worker.end_by_itself().await;
        let WorkerRunEnd::ServiceLoopDied { death, stopped } = end else {
            panic!("the worker ends with the death of the {service:?}: {end:?}");
        };
        assert_eq!(death.service, service);
        let ServiceLoopCause::Panicked(text) = &death.cause else {
            panic!("the cause is the panic: {death:?}");
        };
        assert!(text.contains(service.name()), "{text}");
        match death.clone().into_error() {
            WorkerError::ServiceLoopDied {
                service: named,
                reason,
            } => {
                assert_eq!(named, service.name());
                assert!(reason.contains(text.as_str()), "{reason}");
            }
            other @ (WorkerError::Broker(_)
            | WorkerError::History(_)
            | WorkerError::Registration(_)
            | WorkerError::Beat(_)
            | WorkerError::LivenessTiming(_)
            | WorkerError::WorkerState(_)
            | WorkerError::SelfStopped { .. }
            | WorkerError::LivenessThreadStart(_)
            | WorkerError::Config(_)
            | WorkerError::StartTimedOut { .. }
            | WorkerError::CoverageGateBusy { .. }
            | WorkerError::PlacementRefused(_)
            | WorkerError::SpawnerStart(_)
            | WorkerError::PreloadRefused { .. }
            | WorkerError::ChildHookFailed
            | WorkerError::ChildrenStartFailed(_)
            | WorkerError::PoolFailed(_)
            | WorkerError::BaselineOverLimit(_)
            | WorkerError::SessionCheck(_)
            | WorkerError::Listener(_)) => {
                panic!("the death is a ServiceLoopDied error: {other:?}")
            }
        }
        assert_eq!(stopped.children.report, PoolStopReport::Drained);
        assert_eq!(stopped.end_path.ends, EndsAtStop::AllSettled);
        assert_nothing_left(Path::new(&pid_file), &[&database]).await;
        database.drop().await;
    }
}

/// A stop of the worker ends every loop with no death: the end is
/// `Stopped`, and each loop reports that it ran until the stop.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_of_the_worker_ends_every_loop_with_no_death() {
    let database = TestDatabase::create_empty().await;
    let dir = TestDir::new();
    let pid_file = dir.file("child.pid");
    let command = child_answering_every_run(Path::new(&pid_file), 7);
    let manifest = parsed(&worker_document_on(database.url(), &command));
    let worker = RunningWorker::start(manifest, definitions());
    // Wait for boot + service loops to serve a real task instead of a fixed sleep.
    let class = registered_class(&database).await;
    let pool = session_core_pool_for_test_url(database.url(), 2);
    let run = send_when_open(&pool, class, b"{}").await;
    let record = ended_run(&pool, run).await;
    assert_eq!(record.outcome, RunEndKind::Completed);
    pool.close();
    let stopped = worker.stop().await;
    assert_stopped_clean(&stopped);
    assert_nothing_left(Path::new(&pid_file), &[&database]).await;
    database.drop().await;
}
