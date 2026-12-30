//! The supervision of the service loops of a worker built by `run_worker`,
//! on PostgreSQL 18.2 with a scripted child (a real process): a loop that
//! panics stops the worker with that loop named, for each loop, and so does
//! a task that settles an end and panics, with its run named; a stop of the
//! worker is no death. A unit of work that a loop runs on its own task
//! does not run under the stack of the loop, and its panic is the loop's.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::path::Path;
use std::sync::Arc;

use tokio_util::sync::CancellationToken;

use super::serve_tests::{assert_nothing_left, assert_stopped_clean, RunningWorker};
use super::snapshots::SnapshotLoop;
use super::supervision::{on_own_task, LoopFault};
use super::tests::{
    definitions, ended_run, registered_class, send_when_open, until, worker_document_on, END_WAIT,
};
use super::*;
use crate::worker::error::WorkerError;
use crate::worker::executor::slots::scripted::child_answering_every_run;
use crate::worker::executor::slots::PoolStopReport;
use crate::worker::worker::EndsAtStop;
use perennial_core_db::process_runtime::RUNTIME_THREAD_STACK_BYTES;
use perennial_core_model::catalog::RunEndKind;
use perennial_core_model::model_test_support::test_dir::TestDir;
use perennial_core_model::model_test_support::worker_manifests::parsed;
use perennial_core_store::broker::pools::session_core_pool_for_test_url;
use perennial_core_store::test_support::TestDatabase;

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

/// The task that settles the end of a dispatched attempt panics. The worker
/// stops with the end settlement named, and the cause names the run: a live
/// worker that lost the task would keep its run begun, and no recovery pass
/// takes a run that a live worker holds.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_task_that_settles_an_end_and_panics_stops_the_worker_with_its_run_named() {
    let database = TestDatabase::create_empty().await;
    let dir = TestDir::new();
    let pid_file = dir.file("child.pid");
    let command = child_answering_every_run(Path::new(&pid_file), 7);
    let worker = RunningWorker::start_with_fault(
        parsed(&worker_document_on(database.url(), &command)),
        definitions(),
        LoopFault::panicking_in(ServiceLoop::EndSettlement),
    );
    let class = registered_class(&database).await;
    let pool = session_core_pool_for_test_url(database.url(), 2);
    let run = send_when_open(&pool, class, b"{}").await;
    pool.close();

    let end = worker.end_by_itself().await;

    let WorkerRunEnd::ServiceLoopDied { death, stopped } = end else {
        panic!("the worker ends with the death of the settle task: {end:?}");
    };
    assert_eq!(death.service, ServiceLoop::EndSettlement);
    let ServiceLoopCause::Panicked(text) = &death.cause else {
        panic!("the cause is the panic: {death:?}");
    };
    assert!(text.contains(&run.to_string()), "{text}");
    assert_eq!(stopped.children.report, PoolStopReport::Drained);
    assert_nothing_left(Path::new(&pid_file), &[&database]).await;
    database.drop().await;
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

/// The stack that the loop holds while it waits for its unit of work: five
/// eighths of a runtime thread's stack ([`RUNTIME_THREAD_STACK_BYTES`]), a
/// model of the serve frames that a worker holds under its service loops.
const LOOP_STACK_BYTES: usize = RUNTIME_THREAD_STACK_BYTES / 8 * 5;
/// The stack that the unit of work needs: half of a runtime thread's stack.
/// Under the loop's stack it overflows the thread; alone it fits.
const WORK_STACK_BYTES: usize = RUNTIME_THREAD_STACK_BYTES / 2;

/// Polls its future under [`LOOP_STACK_BYTES`] of stack, as the serve
/// frames of a worker hold the stack under its service loops.
struct UnderLoopStack<F>(std::pin::Pin<Box<F>>);

impl<F: std::future::Future> std::future::Future for UnderLoopStack<F> {
    type Output = F::Output;

    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<F::Output> {
        poll_under_loop_stack(self.0.as_mut(), cx)
    }
}

#[inline(never)]
fn poll_under_loop_stack<F: std::future::Future>(
    future: std::pin::Pin<&mut F>,
    cx: &mut std::task::Context<'_>,
) -> std::task::Poll<F::Output> {
    let mut held = [0_u8; LOOP_STACK_BYTES];
    std::hint::black_box(&mut held);
    let polled = future.poll(cx);
    std::hint::black_box(&held);
    polled
}

/// A unit of work that uses [`WORK_STACK_BYTES`] of stack when it is
/// polled; gives the bytes that it used.
async fn work_with_a_deep_stack() -> usize {
    use_the_stack_of_the_work()
}

#[inline(never)]
fn use_the_stack_of_the_work() -> usize {
    let mut used = [0_u8; WORK_STACK_BYTES];
    std::hint::black_box(&mut used);
    used.len()
}

/// A unit of work on its own task runs at the bottom of a runtime thread's
/// stack, not under the stack of the loop that waits for it: the loop holds
/// five eighths of the stack and the work needs half of it, so the work
/// overflows the thread when the loop polls it itself.
#[test]
fn a_unit_of_work_on_its_own_task_does_not_run_under_the_stack_of_its_loop() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .thread_stack_size(RUNTIME_THREAD_STACK_BYTES)
        .enable_all()
        .build()
        .expect("a runtime");
    let used = runtime.block_on(async {
        let the_loop = UnderLoopStack(Box::pin(on_own_task(work_with_a_deep_stack())));
        tokio::spawn(the_loop).await.expect("the loop ends")
    });
    assert_eq!(used, WORK_STACK_BYTES);
}

/// A panic of a unit of work on its own task is the panic of the loop that
/// waits for it, with its text: the supervision of the loop records it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_panic_of_a_unit_of_work_on_its_own_task_is_the_panic_of_its_loop() {
    let ended = perennial_core_model::caught_future::caught(on_own_task(async {
        panic!("the unit of work failed");
    }))
    .await;
    let Err(perennial_core_model::caught_future::Panicked(text)) = ended else {
        panic!("the panic of the unit of work reached its loop: {ended:?}");
    };
    assert!(text.contains("the unit of work failed"), "{text}");
}

/// A service loop that `on_own_task` wraps owns its state: its future is
/// `Send + 'static`. The bound fails to compile when a loop borrows its
/// state again.
fn assert_loop_owns_its_state<Output, Loop, Start>(_start: Start)
where
    Loop: std::future::Future<Output = Output> + Send + 'static,
    Start: FnOnce(SnapshotLoop, CancellationToken) -> Loop,
{
}

/// The worker state snapshot loop and the linger wake router own their
/// state, so the serve runs each on its own task like the other service
/// loops.
#[test]
fn the_snapshot_loop_owns_its_state() {
    assert_loop_owns_its_state(SnapshotLoop::run);
}

/// The linger wake router, run on its own task under the stack of a loop,
/// ends at the serve stop with its routes: a unit of work of the router does
/// not run under the loop's stack.
#[test]
fn the_linger_wake_router_runs_on_its_own_task_under_the_stack_of_its_loop() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .thread_stack_size(RUNTIME_THREAD_STACK_BYTES)
        .enable_all()
        .build()
        .expect("a runtime");
    let stop = CancellationToken::new();
    stop.cancel();
    let end = runtime.block_on(async {
        let router = on_own_task(crate::worker::linger_wakes::route_linger_wakes(
            Arc::new(crate::worker::linger_wakes::LingerWakeNotices::of_no_route()),
            crate::worker::cancel_router::LiveWakeUps::default(),
            stop,
        ));
        let the_loop = UnderLoopStack(Box::pin(router));
        tokio::spawn(the_loop).await.expect("the loop ends")
    });
    assert!(matches!(
        end,
        crate::worker::linger_wakes::LingerWakeEnd::RanUntilTheStop(_)
    ));
}

/// The loops whose first unit of work runs within the wait of
/// [`every_service_loop_runs_its_work_outside_the_task_of_the_serve`]: the
/// worker of that test has no separate app database (no outbox relay) and
/// holds no command (no held command pass).
const LOOPS_THAT_RUN_A_UNIT_AT_ONCE: [ServiceLoop; 10] = [
    ServiceLoop::ClaimLoop,
    ServiceLoop::RecoveryTurns,
    ServiceLoop::PurgeTurns,
    ServiceLoop::ClaimRenewal,
    ServiceLoop::RegistryRefresh,
    ServiceLoop::WaitingRunWakes,
    ServiceLoop::Scheduler,
    ServiceLoop::WorkerStateSnapshots,
    ServiceLoop::FeedSequencer,
    ServiceLoop::LingerWakes,
];

/// Every service loop of a serving worker runs its work outside the task of
/// the serve: no unit of work of a loop is polled under the frames of the
/// serve chain. The worker runs the scheduler, turns its recovery at the
/// shortest beat interval and renews held claims at a short claim lease, so
/// each loop of [`LOOPS_THAT_RUN_A_UNIT_AT_ONCE`] runs a unit within the
/// wait. The probe counts the units of every worker of this test process,
/// so the test reads the counts before its worker starts, waits until its
/// worker served a task, and then until each count rose past its start. A
/// unit of any worker in a serve's task fails the test.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_service_loop_runs_its_work_outside_the_task_of_the_serve() {
    use super::fresh_child_tests::SHORT_CLAIM_LEASE_MICROS;
    use super::loop_tasks::units_of;
    use perennial_core_model::core::config::recovery::BEAT_INTERVAL_MIN_MICROS;

    let database = TestDatabase::create_empty().await;
    let dir = TestDir::new();
    let pid_file = dir.file("child.pid");
    let command = child_answering_every_run(Path::new(&pid_file), 7);
    let mut document = worker_document_on(database.url(), &command);
    document["scheduler"] =
        serde_json::json!({"kind": "RUN_SCHEDULER", "check_interval_seconds": 1});
    document["recovery"]["beat_interval_micros"] = serde_json::json!(BEAT_INTERVAL_MIN_MICROS);
    document["claim"]["claim_lease"] =
        serde_json::json!({"kind": "MICROSECONDS", "micros": SHORT_CLAIM_LEASE_MICROS});
    let at_start = LOOPS_THAT_RUN_A_UNIT_AT_ONCE.map(|service| units_of(service).ran);
    let worker = RunningWorker::start(parsed(&document), definitions());
    let class = registered_class(&database).await;
    let pool = session_core_pool_for_test_url(database.url(), 2);
    let run = send_when_open(&pool, class, b"{}").await;
    assert_eq!(ended_run(&pool, run).await.outcome, RunEndKind::Completed);
    pool.close();
    until(
        "each loop runs a unit of work while the worker serves",
        END_WAIT,
        || async {
            LOOPS_THAT_RUN_A_UNIT_AT_ONCE
                .iter()
                .zip(at_start)
                .all(|(service, ran)| units_of(*service).ran > ran)
        },
    )
    .await;
    let stopped = worker.stop().await;
    assert_stopped_clean(&stopped);
    for service in ServiceLoop::SUPERVISED {
        assert_eq!(
            units_of(service).in_a_serve_task,
            0,
            "a unit of work of the {service:?} ran in the task of a serve"
        );
    }
    assert_nothing_left(Path::new(&pid_file), &[&database]).await;
    database.drop().await;
}
