//! The engine task of one run of a wake-up body, as a task of the runtime
//! or on a seat thread of the child.
//!
//! - A body on a shared thread seat is a blocking function: it runs on a
//!   seat thread that the child started at boot ([`SeatThreads`]), so a
//!   body that blocks its thread holds no thread of the runtime. A body
//!   that blocked a runtime thread can hold the thread that last turned the
//!   timer and I/O driver of the runtime while the other runtime threads
//!   sleep, so the host's time limit and cancel grace would not fire and
//!   the child would send no `wake_up_stuck`.
//! - Every other body runs as a task of the runtime. In a shared async
//!   child its polls are timed by the poll watch of the child
//!   ([`TimedBodies`]), as the polls of a task body are.
//! - [`BodyTask::abort`] drops the body at its next await in both places. A
//!   thread cannot be stopped from outside, so a body on a seat thread is
//!   dropped by its own select on the abort token when its thread comes
//!   back to the runtime.
//! - A body that cannot start (the process has no seat threads, or none is
//!   alive) ends at once as an engine panic with its cause, so the child
//!   ends itself.
//! - Effects: it starts one task, or queues one job for a seat thread, per
//!   run of a body; it writes nothing.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::task::{Context, Poll};

use tokio::sync::oneshot;
use tokio::task::{JoinError, JoinHandle};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::body_hosting::{
    process_body_hosting, BodyFuture, BodyHosting, SeatJob, SeatThreads, TimedBodies,
};
use super::WakeUpBodyDecision;
use crate::worker::executor::protocol::DispatchNumber;

/// Where the engine of a wake-up body runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum WakeUpBodyPlace {
    /// A task of the runtime: an isolated seat, or a shared async seat.
    RuntimeTask,
    /// A seat thread of the child: a shared thread seat.
    BlockingThread,
}

/// How a run of a body ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum BodyEnd {
    Decided(WakeUpBodyDecision),
    /// The engine panicked with this message, or a fixed text for a payload
    /// that is not text.
    Panicked(String),
    /// The body was dropped at an abort.
    Aborted,
}

/// The join of the engine of one run of a body.
enum BodyJoin {
    Runtime(JoinHandle<WakeUpBodyDecision>),
    SeatThread {
        ended: oneshot::Receiver<BodyEnd>,
        abort: CancellationToken,
    },
    /// The body did not start: this is its end, taken at the first poll.
    NotStarted(Option<BodyEnd>),
}

/// The engine task of one run of a wake-up body.
pub(super) struct BodyTask {
    join: BodyJoin,
}

impl BodyTask {
    /// Starts `body` at `place` of this process's hosting. `dispatch` names
    /// the wake-up of a shared child. `workflow_run_id` is the run of the
    /// wake-up. Must run inside the child's runtime.
    pub(super) fn start<F>(
        place: WakeUpBodyPlace,
        dispatch: Option<DispatchNumber>,
        workflow_run_id: Uuid,
        body: F,
    ) -> Self
    where
        F: Future<Output = WakeUpBodyDecision> + Send + 'static,
    {
        Self::start_in(
            &process_body_hosting(),
            place,
            (dispatch, workflow_run_id),
            body,
        )
    }

    /// [`Self::start`] in `hosting`.
    pub(super) fn start_in<F>(
        hosting: &BodyHosting,
        place: WakeUpBodyPlace,
        (dispatch, workflow_run_id): (Option<DispatchNumber>, Uuid),
        body: F,
    ) -> Self
    where
        F: Future<Output = WakeUpBodyDecision> + Send + 'static,
    {
        let join = match (place, hosting) {
            (WakeUpBodyPlace::RuntimeTask, BodyHosting::TimedRuntimeTasks(timing)) => {
                BodyJoin::Runtime(tokio::spawn(timed_or_plain(
                    timing.as_ref(),
                    (dispatch, workflow_run_id),
                    body,
                )))
            }
            (
                WakeUpBodyPlace::RuntimeTask,
                BodyHosting::RuntimeTasks | BodyHosting::SeatThreads(_),
            ) => BodyJoin::Runtime(tokio::spawn(body)),
            (WakeUpBodyPlace::BlockingThread, BodyHosting::SeatThreads(threads)) => {
                on_seat_thread(threads, body)
            }
            (
                WakeUpBodyPlace::BlockingThread,
                BodyHosting::RuntimeTasks | BodyHosting::TimedRuntimeTasks(_),
            ) => BodyJoin::NotStarted(Some(BodyEnd::Panicked(
                "a wake-up body of a thread seat started in a child that has no seat threads"
                    .to_owned(),
            ))),
        };
        Self { join }
    }

    /// Asks the body to be dropped at its next await.
    pub(super) fn abort(&self) {
        match &self.join {
            BodyJoin::Runtime(join) => join.abort(),
            BodyJoin::SeatThread { abort, .. } => abort.cancel(),
            BodyJoin::NotStarted(_) => {}
        }
    }
}

/// `body` with its polls timed by `timing` when the wake-up has a dispatch
/// number (a shared child); else `body`. Pure apart from the registration.
fn timed_or_plain<F>(
    timing: &dyn TimedBodies,
    (dispatch, workflow_run_id): (Option<DispatchNumber>, Uuid),
    body: F,
) -> BodyFuture
where
    F: Future<Output = WakeUpBodyDecision> + Send + 'static,
{
    match dispatch {
        Some(dispatch) => timing.timed(dispatch, workflow_run_id, Box::pin(body)),
        None => Box::pin(body),
    }
}

/// Queues the engine of `body` for a seat thread: the thread blocks on the
/// runtime for the body, which is dropped at the abort token. A panic of
/// the engine gives its text as the end.
fn on_seat_thread<F>(threads: &SeatThreads, body: F) -> BodyJoin
where
    F: Future<Output = WakeUpBodyDecision> + Send + 'static,
{
    let runtime = tokio::runtime::Handle::current();
    let abort = CancellationToken::new();
    let dropped_at = abort.clone();
    let (report, ended) = oneshot::channel();
    let job: SeatJob = Box::new(move || {
        let run = std::panic::catch_unwind(AssertUnwindSafe(|| {
            runtime.block_on(async move {
                tokio::select! {
                    biased;
                    () = dropped_at.cancelled() => None,
                    decision = body => Some(decision),
                }
            })
        }));
        let end = match run {
            Ok(Some(decision)) => BodyEnd::Decided(decision),
            Ok(None) => BodyEnd::Aborted,
            Err(payload) => BodyEnd::Panicked(panic_text(payload.as_ref())),
        };
        // The receiver is gone when the host dropped the task: no one waits.
        let _unread = report.send(end);
    });
    match threads.run(job) {
        Ok(()) => BodyJoin::SeatThread { ended, abort },
        Err(refused) => BodyJoin::NotStarted(Some(BodyEnd::Panicked(refused.to_string()))),
    }
}

impl Future for BodyTask {
    type Output = BodyEnd;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<BodyEnd> {
        match &mut self.get_mut().join {
            BodyJoin::Runtime(join) => Pin::new(join).poll(cx).map(|joined| match joined {
                Ok(decision) => BodyEnd::Decided(decision),
                Err(failed) => end_of_failed_join(failed),
            }),
            BodyJoin::SeatThread { ended, .. } => Pin::new(ended).poll(cx).map(|received| {
                received.unwrap_or_else(|_job_dropped| {
                    BodyEnd::Panicked("the seat thread ended before it gave an end".to_owned())
                })
            }),
            BodyJoin::NotStarted(end) => match end.take() {
                Some(end) => Poll::Ready(end),
                None => Poll::Pending,
            },
        }
    }
}

/// The end of a join that failed: a panic of the engine, or a cancel (an
/// abort, or the stop of the runtime). Pure.
fn end_of_failed_join(failed: JoinError) -> BodyEnd {
    match failed.try_into_panic() {
        Ok(payload) => BodyEnd::Panicked(panic_text(payload.as_ref())),
        Err(_cancelled) => BodyEnd::Aborted,
    }
}

/// The text of a panic payload, or a fixed text for a payload that is not
/// text. Pure.
fn panic_text(payload: &(dyn std::any::Any + Send)) -> String {
    match (
        payload.downcast_ref::<&str>(),
        payload.downcast_ref::<String>(),
    ) {
        (Some(text), _) => (*text).to_owned(),
        (None, Some(text)) => text.clone(),
        (None, None) => "the panic payload is not text".to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use super::*;

    /// A body that awaits, blocks its thread for `held`, then awaits again
    /// (as the engine does after a body returns) and yields.
    async fn blocking_body(held: Duration) -> WakeUpBodyDecision {
        tokio::time::sleep(Duration::from_millis(20)).await;
        std::thread::sleep(held);
        tokio::time::sleep(Duration::from_millis(1)).await;
        WakeUpBodyDecision::Yield { steps_recorded: 0 }
    }

    /// A body whose engine panics.
    async fn panicking_body() -> WakeUpBodyDecision {
        panic!("engine defect")
    }

    /// The hosting of a shared thread child with two seat threads.
    fn thread_hosting() -> BodyHosting {
        let seats = std::num::NonZeroUsize::new(2).expect("2 is above 0");
        BodyHosting::SeatThreads(SeatThreads::start(seats, "body-test").expect("threads start"))
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_timer_of_the_host_fires_while_a_body_on_a_seat_thread_blocks_it() {
        let started = Instant::now();
        let body = BodyTask::start_in(
            &thread_hosting(),
            WakeUpBodyPlace::BlockingThread,
            (None, Uuid::nil()),
            blocking_body(Duration::from_secs(4)),
        );
        tokio::pin!(body);
        let fired_first = tokio::select! {
            biased;
            _ended = &mut body => false,
            () = tokio::time::sleep(Duration::from_millis(500)) => true,
        };
        assert!(fired_first, "the body ended before the timer");
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "{:?}",
            started.elapsed()
        );
        body.abort();
        assert_eq!(
            body.await,
            BodyEnd::Aborted,
            "dropped when its thread came back"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_body_on_either_place_gives_its_decision_and_a_panic_gives_its_text() {
        let hosting = thread_hosting();
        for place in [
            WakeUpBodyPlace::RuntimeTask,
            WakeUpBodyPlace::BlockingThread,
        ] {
            let decided = BodyTask::start_in(
                &hosting,
                place,
                (None, Uuid::nil()),
                blocking_body(Duration::ZERO),
            )
            .await;
            assert_eq!(
                decided,
                BodyEnd::Decided(WakeUpBodyDecision::Yield { steps_recorded: 0 })
            );
            let panicked =
                BodyTask::start_in(&hosting, place, (None, Uuid::nil()), panicking_body()).await;
            assert_eq!(panicked, BodyEnd::Panicked("engine defect".to_owned()));
        }
    }

    /// A thread-seat body in a process with no seat threads does not run:
    /// it ends as an engine panic that names the cause.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_thread_seat_body_in_a_child_with_no_seat_threads_ends_with_its_cause() {
        let ended = BodyTask::start_in(
            &BodyHosting::RuntimeTasks,
            WakeUpBodyPlace::BlockingThread,
            (None, Uuid::nil()),
            blocking_body(Duration::ZERO),
        )
        .await;
        match ended {
            BodyEnd::Panicked(cause) => assert!(cause.contains("no seat threads"), "{cause}"),
            other @ (BodyEnd::Decided(_) | BodyEnd::Aborted) => {
                panic!("the body must not run: {other:?}")
            }
        }
    }

    /// A timing that records the dispatch numbers it was given.
    struct Recording {
        dispatches: std::sync::Mutex<Vec<(DispatchNumber, Uuid)>>,
    }

    impl TimedBodies for Recording {
        fn timed(
            &self,
            dispatch: DispatchNumber,
            workflow_run_id: Uuid,
            body: BodyFuture,
        ) -> BodyFuture {
            self.dispatches
                .lock()
                .expect("the test lock")
                .push((dispatch, workflow_run_id));
            body
        }
    }

    /// The body of a wake-up of a shared async child is timed under its
    /// dispatch number; a body with no dispatch number (an isolated seat)
    /// is not timed.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_runtime_body_of_a_shared_async_child_is_timed_under_its_dispatch_number() {
        let timing = Arc::new(Recording {
            dispatches: std::sync::Mutex::new(Vec::new()),
        });
        let hosting = BodyHosting::TimedRuntimeTasks(Arc::clone(&timing) as Arc<dyn TimedBodies>);
        let dispatch = DispatchNumber::new(7).expect("7 is a dispatch number");
        let run = Uuid::from_u128(77);
        let timed = BodyTask::start_in(
            &hosting,
            WakeUpBodyPlace::RuntimeTask,
            (Some(dispatch), run),
            blocking_body(Duration::ZERO),
        )
        .await;
        let plain = BodyTask::start_in(
            &hosting,
            WakeUpBodyPlace::RuntimeTask,
            (None, run),
            blocking_body(Duration::ZERO),
        )
        .await;
        let decided = BodyEnd::Decided(WakeUpBodyDecision::Yield { steps_recorded: 0 });
        assert_eq!((timed, plain), (decided.clone(), decided));
        assert_eq!(
            *timing.dispatches.lock().expect("the test lock"),
            [(dispatch, run)]
        );
    }
}
