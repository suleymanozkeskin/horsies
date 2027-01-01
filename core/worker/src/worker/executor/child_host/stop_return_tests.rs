//! A body that returns `RawTaskResult::StopRequested` in a Rust child: what
//! the child reports for each stop that reached the run.
//!
//! - A worker drain: the end `stopped_at_drain`, which releases the begun
//!   attempt (no retry used), in an isolated run and in a shared async and a
//!   shared thread seat.
//! - An operator cancel: the run ends cancelled, as for any body that returns
//!   after the cancel (`run_cancelled`, or the seat end cancelled).
//! - No stop: the body saw a stop that no one requested, so the attempt ends
//!   with the task error `UNHANDLED_EXCEPTION`.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::mpsc;
use uuid::Uuid;

use super::cancel_tests::{
    async_task, async_work, begun_attempt, blocking_task, context_with, dispatch, run_frame,
    shared_run_frame, thread_work, ChildFrames, LONG_TIMEOUT_MICROS,
};
use super::run::checked_stop_return;
use super::run_work::{run_cancel_state, CancelCause, RunCancelState, SignalState};
use super::seats::{
    seat_threads_for_test, serve_isolated, serve_shared_async, serve_shared_thread, PollWatch,
    TaskServeEnd,
};
use crate::worker::executor::protocol::{
    CancelRunCause, CancelTarget, CancelledBody, ChildFrame, ParentFrame, RunEnd, RunLease, RunRef,
    SeatEnd,
};
use perennial_core_model::core::task::fn_trait::{AsyncTaskFn, BlockingTaskFn, RawTaskResult};
use perennial_core_model::events::AttemptStart;

/// The polls of a body that waits for a stop, and the time between two.
const STOP_POLLS: u32 = 400;
const STOP_POLL_INTERVAL: Duration = Duration::from_millis(25);

/// Whether a body started: the test sends its stop only after that, so the
/// stop reaches a body that runs.
#[derive(Clone, Default)]
struct Started(Arc<AtomicBool>);

impl Started {
    fn mark(&self) {
        self.0.store(true, Ordering::Release);
    }

    async fn wait(&self) {
        for _ in 0..STOP_POLLS {
            match self.0.load(Ordering::Acquire) {
                true => return,
                false => tokio::time::sleep(STOP_POLL_INTERVAL).await,
            }
        }
        panic!("no body started");
    }
}

/// An async body that returns `StopRequested` once a stop reached its run.
struct ReturnsStopRequestedAtAStop(Started);

impl AsyncTaskFn for ReturnsStopRequestedAtAStop {
    fn execute(&self, _args: Vec<u8>) -> Pin<Box<dyn Future<Output = RawTaskResult> + Send + '_>> {
        Box::pin(async move {
            self.0.mark();
            for _ in 0..STOP_POLLS {
                match run_cancel_state() {
                    RunCancelState::Requested { .. } => break,
                    RunCancelState::NotRequested | RunCancelState::NotInARun => {
                        tokio::time::sleep(STOP_POLL_INTERVAL).await;
                    }
                }
            }
            RawTaskResult::StopRequested
        })
    }
}

/// A blocking body that does what [`ReturnsStopRequestedAtAStop`] does.
struct BlockingReturnsStopRequestedAtAStop(Started);

impl BlockingTaskFn for BlockingReturnsStopRequestedAtAStop {
    fn execute(&self, _args: Vec<u8>) -> RawTaskResult {
        self.0.mark();
        for _ in 0..STOP_POLLS {
            match run_cancel_state() {
                RunCancelState::Requested { .. } => break,
                RunCancelState::NotRequested | RunCancelState::NotInARun => {
                    std::thread::sleep(STOP_POLL_INTERVAL);
                }
            }
        }
        RawTaskResult::StopRequested
    }
}

/// An async body that returns `StopRequested` at once, with no stop.
struct ReturnsStopRequestedAtOnce;

impl AsyncTaskFn for ReturnsStopRequestedAtOnce {
    fn execute(&self, _args: Vec<u8>) -> Pin<Box<dyn Future<Output = RawTaskResult> + Send + '_>> {
        Box::pin(async move { RawTaskResult::StopRequested })
    }
}

// ---------------------------------------------------------------------------
// Pure: the check of a stop return against the signal
// ---------------------------------------------------------------------------

/// A stop request returned after a worker drain stands.
#[test]
fn a_stop_return_after_a_drain_stands() {
    let checked = checked_stop_return(
        "app.tasks.start",
        RawTaskResult::StopRequested,
        SignalState::Fired {
            cause: CancelCause::WorkerDraining,
        },
    );
    assert!(
        matches!(checked, RawTaskResult::StopRequested),
        "{checked:?}"
    );
}

/// A stop request returned after another stop stands too: the run ends by
/// that stop and drops what the body returned.
#[test]
fn a_stop_return_after_an_operator_cancel_stands() {
    let checked = checked_stop_return(
        "app.tasks.start",
        RawTaskResult::StopRequested,
        SignalState::Fired {
            cause: CancelCause::Operator,
        },
    );
    assert!(
        matches!(checked, RawTaskResult::StopRequested),
        "{checked:?}"
    );
}

/// A stop request returned while no stop reached the run is a defect of the
/// body, in both states of an unfired signal.
#[test]
fn a_stop_return_with_no_stop_is_an_unhandled_exception() {
    for signal in [SignalState::NotFired, SignalState::EndPath] {
        let checked = checked_stop_return("app.tasks.start", RawTaskResult::StopRequested, signal);
        match checked {
            RawTaskResult::Err(error) => {
                assert_eq!(error.error_code.to_string(), "UNHANDLED_EXCEPTION");
                let message = error.message.unwrap_or_default();
                assert!(message.contains("app.tasks.start"), "{message}");
            }
            other => panic!("expected the task error, got {other:?}"),
        }
    }
}

/// A result that is not a stop request passes the check as it came.
#[test]
fn a_result_that_is_not_a_stop_return_passes_the_check() {
    let checked = checked_stop_return(
        "app.tasks.start",
        super::cancel_tests::returns_one(),
        SignalState::NotFired,
    );
    assert!(matches!(checked, RawTaskResult::Ok(_)), "{checked:?}");
}

// ---------------------------------------------------------------------------
// The child: isolated run
// ---------------------------------------------------------------------------

/// The frame of an isolated run whose body returns a stop request, after the
/// parent sent `signal` (or none).
async fn isolated_frame(
    body: impl AsyncTaskFn,
    started: &Started,
    signal: Option<CancelRunCause>,
    task_id: Uuid,
) -> ChildFrame {
    let (_id, begun_at) = begun_attempt();
    let (context, mut child) = context_with(async_task(body));
    let (parent, mut frames) = mpsc::channel(16);
    let serve = serve_isolated(context, &mut frames);
    let script = async {
        parent
            .send(ParentFrame::Run {
                run: run_frame(task_id, begun_at),
                run_lease: RunLease::NotEnforced,
            })
            .await
            .expect("the serve loop reads");
        if let Some(cause) = signal {
            started.wait().await;
            parent
                .send(ParentFrame::CancelRun {
                    target: CancelTarget::Isolated { task_id },
                    cause,
                })
                .await
                .expect("the serve loop reads");
        }
        let frame = child.next().await;
        parent
            .send(ParentFrame::Stop)
            .await
            .expect("the serve loop reads");
        frame
    };
    let (end, frame) = tokio::join!(serve, script);
    assert_eq!(end, TaskServeEnd::Stopped);
    frame
}

/// An isolated body that returns `StopRequested` after a worker drain ends
/// its run with the end that releases the attempt: the start of the attempt
/// is reported.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_isolated_body_that_returns_a_stop_request_at_a_drain_stops_at_the_drain() {
    let task_id = Uuid::new_v4();
    let started = Started::default();
    let frame = isolated_frame(
        ReturnsStopRequestedAtAStop(started.clone()),
        &started,
        Some(CancelRunCause::WorkerDraining),
        task_id,
    )
    .await;
    match frame {
        ChildFrame::Result(result) => {
            assert_eq!(result.task_id, task_id);
            assert_eq!(result.end, RunEnd::StoppedAtDrain);
            assert!(matches!(result.started_at, AttemptStart::Reported { .. }));
        }
        other => panic!("expected the result of the run, got {other:?}"),
    }
}

/// An isolated body that returns `StopRequested` after an operator cancel
/// ends its run cancelled: what it returned is dropped, as for every body
/// that returns after a cancel.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_isolated_body_that_returns_a_stop_request_at_a_cancel_ends_cancelled() {
    let task_id = Uuid::new_v4();
    let started = Started::default();
    let frame = isolated_frame(
        ReturnsStopRequestedAtAStop(started.clone()),
        &started,
        Some(CancelRunCause::Operator),
        task_id,
    )
    .await;
    match frame {
        ChildFrame::RunCancelled(cancelled) => {
            assert_eq!(cancelled.task_id, task_id);
            assert_eq!(cancelled.body, CancelledBody::Ran);
        }
        other => panic!("expected run_cancelled, got {other:?}"),
    }
}

/// An isolated body that returns `StopRequested` with no stop ends the
/// attempt with the task error `UNHANDLED_EXCEPTION`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_isolated_body_that_returns_a_stop_request_with_no_stop_ends_unhandled() {
    let task_id = Uuid::new_v4();
    let frame = isolated_frame(
        ReturnsStopRequestedAtOnce,
        &Started::default(),
        None,
        task_id,
    )
    .await;
    match frame {
        ChildFrame::Result(result) => match result.end {
            RunEnd::Result(envelope) => {
                let text = envelope.to_envelope_text();
                assert!(text.contains("UNHANDLED_EXCEPTION"), "{text}");
                assert!(text.contains("no stop request reached its run"), "{text}");
            }
            other => panic!("expected a result envelope, got {other:?}"),
        },
        other => panic!("expected the result of the run, got {other:?}"),
    }
}

// ---------------------------------------------------------------------------
// The child: shared seats
// ---------------------------------------------------------------------------

/// The end frame of a shared run whose body returns a stop request after the
/// parent sent `cause` (the `cancel_fired` frame that an operator cancel
/// sends first is skipped).
async fn shared_end(
    context_and_child: (super::run::HostContext, ChildFrames),
    started: &Started,
    thread: bool,
    cause: CancelRunCause,
) -> SeatEndSeen {
    let (context, mut child) = context_and_child;
    let (task_id, begun_at) = begun_attempt();
    let run = RunRef {
        dispatch: dispatch(5),
        task_id,
    };
    let (parent, mut frames) = mpsc::channel(16);
    let work = match thread {
        true => thread_work(LONG_TIMEOUT_MICROS),
        false => async_work(LONG_TIMEOUT_MICROS),
    };
    let serve = async {
        match thread {
            true => serve_shared_thread(context, &mut frames, 2, seat_threads_for_test(2)).await,
            false => {
                serve_shared_async(
                    context,
                    PollWatch::without_thread(std::time::Instant::now()),
                    &mut frames,
                    2,
                )
                .await
            }
        }
    };
    let script = async {
        parent
            .send(ParentFrame::SharedRun {
                run: shared_run_frame(run, begun_at, work),
                run_lease: RunLease::NotEnforced,
            })
            .await
            .expect("the serve loop reads");
        started.wait().await;
        parent
            .send(ParentFrame::CancelRun {
                target: CancelTarget::Shared(run),
                cause,
            })
            .await
            .expect("the serve loop reads");
        let mut seen = child.next().await;
        if matches!(seen, ChildFrame::CancelFired(_)) {
            seen = child.next().await;
        }
        parent
            .send(ParentFrame::Stop)
            .await
            .expect("the serve loop reads");
        seen
    };
    let (end, frame) = tokio::join!(serve, script);
    assert_eq!(end, TaskServeEnd::Stopped);
    match frame {
        ChildFrame::SharedResult(result) => {
            assert_eq!(result.run, run);
            SeatEndSeen {
                end: result.end,
                started: result.started_at,
            }
        }
        other => panic!("expected the end of the run, got {other:?}"),
    }
}

/// The seat end of a shared run and its reported start.
struct SeatEndSeen {
    end: SeatEnd,
    started: AttemptStart,
}

/// A shared async body that returns `StopRequested` at a worker drain
/// releases its attempt.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shared_async_body_that_returns_a_stop_request_at_a_drain_stops_at_the_drain() {
    let started = Started::default();
    let seen = shared_end(
        context_with(async_task(ReturnsStopRequestedAtAStop(started.clone()))),
        &started,
        false,
        CancelRunCause::WorkerDraining,
    )
    .await;
    assert_eq!(seen.end, SeatEnd::Finished(RunEnd::StoppedAtDrain));
    assert!(matches!(seen.started, AttemptStart::Reported { .. }));
}

/// A shared thread body that returns `StopRequested` at a worker drain
/// releases its attempt.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shared_thread_body_that_returns_a_stop_request_at_a_drain_stops_at_the_drain() {
    let started = Started::default();
    let seen = shared_end(
        context_with(blocking_task(BlockingReturnsStopRequestedAtAStop(
            started.clone(),
        ))),
        &started,
        true,
        CancelRunCause::WorkerDraining,
    )
    .await;
    assert_eq!(seen.end, SeatEnd::Finished(RunEnd::StoppedAtDrain));
    assert!(matches!(seen.started, AttemptStart::Reported { .. }));
}

/// A shared async body that returns `StopRequested` at an operator cancel
/// ends the seat cancelled.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shared_async_body_that_returns_a_stop_request_at_a_cancel_ends_cancelled() {
    let started = Started::default();
    let seen = shared_end(
        context_with(async_task(ReturnsStopRequestedAtAStop(started.clone()))),
        &started,
        false,
        CancelRunCause::Operator,
    )
    .await;
    assert_eq!(seen.end, SeatEnd::Cancelled(CancelledBody::Ran));
}

/// A shared thread body that returns `StopRequested` at an operator cancel
/// ends the seat cancelled.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shared_thread_body_that_returns_a_stop_request_at_a_cancel_ends_cancelled() {
    let started = Started::default();
    let seen = shared_end(
        context_with(blocking_task(BlockingReturnsStopRequestedAtAStop(
            started.clone(),
        ))),
        &started,
        true,
        CancelRunCause::Operator,
    )
    .await;
    assert_eq!(seen.end, SeatEnd::Cancelled(CancelledBody::Ran));
}

/// Every cancel run cause keeps its own child stop cause in both the signal
/// mapper and the thread run gate.
#[test]
fn each_cancel_run_cause_keeps_its_own_stop_cause() {
    use super::seats::{cancel_cause_of, BodyStart, GateCancel, GateEnd, RunGate};
    use perennial_core_durable::host::running_body::end_path::EndPathEntry;

    let cases = [
        (CancelRunCause::Operator, CancelCause::Operator),
        (CancelRunCause::WorkflowEnding, CancelCause::WorkflowEnding),
        (
            CancelRunCause::WorkflowStopSteps,
            CancelCause::WorkflowStopSteps,
        ),
        (CancelRunCause::RunCancel, CancelCause::RunCancel),
    ];
    for (wire, expected) in cases {
        assert_eq!(cancel_cause_of(wire), expected, "{wire:?}");

        let gate = RunGate::new();
        assert_eq!(gate.begin_body(), BodyStart::Start);
        assert_eq!(gate.cancel(wire), GateCancel::BodyRunning);
        assert_eq!(
            gate.enter_end_path(),
            EndPathEntry::AlreadyStopped { cause: expected }
        );
        assert_eq!(gate.finish(), GateEnd::CancelFired { cause: wire });
    }
}
