//! The seat of the host that a blocking body needs before it starts.
//!
//! The thread seat of a child runs the body of a task. A client whose bodies
//! run in a thread of its own runtime (a worker thread of JavaScript) has a
//! seat of its own beside it, which starts with its first run. The start is a
//! stage before the body: no time limit of the run counts it, a cancel ends
//! the run in it, and it has the bound [`SEAT_START_BOUND`].

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use crate::catalog::BuiltInCode;
use crate::core::task::error::TaskError;
use crate::core::task::fn_trait::{BlockingTaskFn, HostSeat, HostSeatStart};
use crate::worker::executor::child_host::run_work::RunCancelSignal;

/// The longest start of a seat of the host. Engine tuning: far below the time
/// that a worker gives a child to report ready (`CHILD_READY_TIMEOUT`), which
/// loads the same program. A seat that needs longer ends the attempt of its
/// run with `ATTEMPT_LOST_SEAT_START_TIMED_OUT`; the attempt is not blamed.
pub(super) const SEAT_START_BOUND: Duration = Duration::from_secs(30);

/// The seat of the host that one run holds. Its drop gives the seat back.
pub(super) struct TakenHostSeat<'a> {
    task: &'a dyn BlockingTaskFn,
}

impl Drop for TakenHostSeat<'_> {
    fn drop(&mut self) {
        self.task.return_host_seat();
    }
}

/// What the stage before a body gave.
pub(super) enum HostSeatStage<'a> {
    /// The run holds its seat, or its body needs none.
    Taken(TakenHostSeat<'a>),
    /// A cancel of the run came first. The run holds no seat.
    CancelCameFirst,
    /// The seat did not start: the attempt ends with this error, and no body ran.
    NotStarted(TaskError),
}

/// Takes the seat of the host for one run of `task`, and waits for its start
/// when no seat is ready, for at most `bound`. Blocks the calling thread, a
/// thread seat; `runtime` is the runtime of the child. A drain of the worker
/// does not end the wait.
pub(super) fn take_host_seat<'a>(
    runtime: &tokio::runtime::Handle,
    task: &'a dyn BlockingTaskFn,
    signal: &RunCancelSignal,
    bound: Duration,
) -> HostSeatStage<'a> {
    let start = match task.take_host_seat() {
        HostSeat::NotNeeded | HostSeat::Ready => {
            return HostSeatStage::Taken(TakenHostSeat { task })
        }
        HostSeat::Starting(start) => start,
    };
    match runtime.block_on(started_within(start, signal, bound)) {
        StartEnd::Started => HostSeatStage::Taken(TakenHostSeat { task }),
        StartEnd::Cancelled => HostSeatStage::CancelCameFirst,
        StartEnd::Refused { cause } => HostSeatStage::NotStarted(TaskError::from_built_in_code(
            BuiltInCode::AttemptLostSeatStartFailed,
            format!("the seat of the run did not start: {cause}"),
        )),
        StartEnd::BoundPassed => HostSeatStage::NotStarted(TaskError::from_built_in_code(
            BuiltInCode::AttemptLostSeatStartTimedOut,
            format!(
                "the seat of the run did not start within {} s",
                bound.as_secs()
            ),
        )),
    }
}

/// How the wait for the start of a seat ended.
enum StartEnd {
    Started,
    Refused { cause: String },
    Cancelled,
    BoundPassed,
}

/// Waits for `start`, for a cancel of the run, or for `bound`. A start that
/// came is asked first: a seat that is ready is not lost to a bound that
/// passed in the same moment.
async fn started_within(
    start: HostSeatStart,
    signal: &RunCancelSignal,
    bound: Duration,
) -> StartEnd {
    tokio::select! {
        biased;
        started = start => match started {
            Ok(()) => StartEnd::Started,
            Err(refused) => StartEnd::Refused { cause: refused.cause },
        },
        _cause = signal.cancelling_cause() => StartEnd::Cancelled,
        () = tokio::time::sleep(bound) => StartEnd::BoundPassed,
    }
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Mutex;

    use super::*;
    use crate::core::task::fn_trait::{HostSeatRefused, RawTaskResult};
    use crate::worker::executor::child_host::run_work::CancelCause;

    /// Far above the time that a test step needs.
    const NO_BOUND_REACHED: Duration = Duration::from_secs(60);

    /// A body that never runs, with the answer that the test gives to the ask
    /// for a seat, and the count of the seats that came back.
    struct SeatedBody {
        seat: Mutex<Option<HostSeat>>,
        returned: AtomicUsize,
    }

    impl SeatedBody {
        fn with(seat: HostSeat) -> Self {
            Self {
                seat: Mutex::new(Some(seat)),
                returned: AtomicUsize::new(0),
            }
        }

        fn starting(
            start: impl Future<Output = Result<(), HostSeatRefused>> + Send + 'static,
        ) -> Self {
            Self::with(HostSeat::Starting(Box::pin(start)))
        }

        fn returned(&self) -> usize {
            self.returned.load(Ordering::SeqCst)
        }
    }

    impl BlockingTaskFn for SeatedBody {
        fn execute(&self, _args: &[u8]) -> RawTaskResult {
            unreachable!("the stage before the body runs no body")
        }

        fn take_host_seat(&self) -> HostSeat {
            let mut seat = self.seat.lock().expect("the lock of the test seat");
            seat.take().expect("a run asks once for its seat")
        }

        fn return_host_seat(&self) {
            let _before = self.returned.fetch_add(1, Ordering::SeqCst);
        }
    }

    fn runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_time()
            .build()
            .expect("the runtime of the test")
    }

    fn not_started(stage: HostSeatStage<'_>) -> TaskError {
        match stage {
            HostSeatStage::NotStarted(error) => error,
            HostSeatStage::Taken(_) => panic!("the run took a seat"),
            HostSeatStage::CancelCameFirst => panic!("no cancel came"),
        }
    }

    #[test]
    fn a_ready_seat_and_a_started_seat_belong_to_the_run_until_it_gives_them_back() {
        let runtime = runtime();
        for body in [
            SeatedBody::with(HostSeat::Ready),
            SeatedBody::starting(async { Ok(()) }),
        ] {
            let signal = RunCancelSignal::new();
            let stage = take_host_seat(runtime.handle(), &body, &signal, NO_BOUND_REACHED);
            let HostSeatStage::Taken(seat) = stage else {
                panic!("the run takes the seat")
            };
            assert_eq!(body.returned(), 0);
            drop(seat);
            assert_eq!(body.returned(), 1);
        }
    }

    #[test]
    fn a_start_past_its_bound_ends_the_attempt_with_the_code_of_the_bound() {
        let runtime = runtime();
        let body = SeatedBody::starting(std::future::pending());
        let signal = RunCancelSignal::new();
        let bound = Duration::from_millis(20);
        let error = not_started(take_host_seat(runtime.handle(), &body, &signal, bound));
        assert_eq!(
            error.error_code.as_built_in_code(),
            Some(BuiltInCode::AttemptLostSeatStartTimedOut)
        );
        assert_eq!(body.returned(), 0, "the run never held a seat");
    }

    #[test]
    fn a_seat_that_cannot_start_ends_the_attempt_with_its_own_code_and_its_cause() {
        let runtime = runtime();
        let body = SeatedBody::starting(async {
            Err(HostSeatRefused {
                cause: "the program does not load".to_owned(),
            })
        });
        let signal = RunCancelSignal::new();
        let stage = take_host_seat(runtime.handle(), &body, &signal, NO_BOUND_REACHED);
        let error = not_started(stage);
        assert_eq!(
            error.error_code.as_built_in_code(),
            Some(BuiltInCode::AttemptLostSeatStartFailed)
        );
        let message = error.message.expect("the error names its cause");
        assert!(message.contains("the program does not load"), "{message}");
        assert_eq!(body.returned(), 0, "the run never held a seat");
    }

    #[test]
    fn a_cancel_ends_the_wait_and_a_drain_of_the_worker_does_not() {
        let runtime = runtime();
        let cancelled = SeatedBody::starting(std::future::pending());
        let signal = RunCancelSignal::new();
        let _fired = signal.fire(CancelCause::Operator);
        let stage = take_host_seat(runtime.handle(), &cancelled, &signal, NO_BOUND_REACHED);
        assert!(matches!(stage, HostSeatStage::CancelCameFirst));
        assert_eq!(cancelled.returned(), 0, "the run never held a seat");

        let draining = SeatedBody::starting(async {
            tokio::time::sleep(Duration::from_millis(20)).await;
            Ok(())
        });
        let signal = RunCancelSignal::new();
        let _fired = signal.fire(CancelCause::WorkerDraining);
        let stage = take_host_seat(runtime.handle(), &draining, &signal, NO_BOUND_REACHED);
        assert!(matches!(stage, HostSeatStage::Taken(_)));
    }
}
