//! The seat of the host that a blocking body needs before it starts.
//!
//! The thread seat of a child runs the body of a task. A client whose bodies
//! run in a thread of its own runtime (a worker thread of JavaScript) has a
//! seat of its own beside it, which starts with its first run. The start is a
//! stage before the body: no time limit of the run counts it, a cancel ends
//! the run in it, and it has the bound [`HOST_SEAT_START_BOUND`]. The child
//! tells its worker about a start with `host_seat` frames, because the worker
//! holds clocks of the run too.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use perennial_core_model::core::body_in_process::note_a_body_began;
use std::time::Duration;

use super::run_work::RunCancelSignal;
use perennial_core_model::catalog::BuiltInCode;
use perennial_core_model::core::task::error::TaskError;
use perennial_core_model::core::task::fn_trait::{
    BlockingTaskFn, HostSeat, HostSeatStart, RawTaskResult,
};

/// How the start of the seat of a run stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HostSeatReport {
    /// The seat starts, and the body waits for it.
    Starting,
    /// The seat is ready: the body begins now.
    Ready,
}

impl HostSeatReport {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Starting => "starting",
            Self::Ready => "ready",
        }
    }
}

/// The longest start of a seat of the host (`host_seat`). The child ends the
/// attempt of a run whose seat needs longer with
/// `ATTEMPT_LOST_SEAT_START_TIMED_OUT`; the attempt is not blamed. The parent
/// waits this long and one margin for the word of the child. Engine tuning:
/// far below the time that a worker gives a child to report ready
/// (`CHILD_READY_TIMEOUT`), which loads the same program.
pub const HOST_SEAT_START_BOUND: Duration = Duration::from_secs(30);

/// Who hands a run to its body.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BodyHand {
    /// The core calls the body itself, on the thread that took the seat.
    Core,
    /// A seat of the host runs the body. The host notes the body when it posts
    /// the run to its seat.
    HostSeat,
}

/// The seat of the host that one run holds. Its drop gives the seat back.
pub struct TakenHostSeat<'a> {
    task: &'a dyn BlockingTaskFn,
    hand: BodyHand,
}

impl TakenHostSeat<'_> {
    /// Notes in the process that a body of a run begins now, when the core
    /// hands the run to its body. The caller calls it right before the body,
    /// after every check that can still keep the body from running (a cancel
    /// that came first). A seat of the host notes its body itself.
    pub fn note_the_body_begins(&self) {
        match self.hand {
            BodyHand::Core => note_a_body_began(),
            BodyHand::HostSeat => {}
        }
    }
}

impl Drop for TakenHostSeat<'_> {
    fn drop(&mut self) {
        self.task.return_host_seat();
    }
}

/// What the stage before a body gave.
pub enum HostSeatStage<'a> {
    /// The run holds its seat, or its body needs none.
    Taken(TakenHostSeat<'a>),
    /// A cancel of the run came first. The run holds no seat.
    CancelCameFirst,
    /// The seat did not start: the attempt ends with this error, and no body ran.
    NotStarted(TaskError),
}

/// Takes the seat of the host for one run of `task`, and waits for its start
/// when no seat is ready, for at most `bound`. `tell` gets the word that a seat
/// starts, and the word that it is ready; a run on a ready seat gives none. Blocks the calling thread, a
/// thread seat; `runtime` is the runtime of the child. A drain of the worker
/// does not end the wait.
pub fn take_host_seat<'a>(
    runtime: &tokio::runtime::Handle,
    task: &'a dyn BlockingTaskFn,
    signal: &RunCancelSignal,
    bound: Duration,
    tell: impl Fn(HostSeatReport),
) -> HostSeatStage<'a> {
    let taken = |hand| HostSeatStage::Taken(TakenHostSeat { task, hand });
    let start = match task.take_host_seat() {
        HostSeat::NotNeeded => return taken(BodyHand::Core),
        HostSeat::Ready => return taken(BodyHand::HostSeat),
        HostSeat::Starting(start) => start,
    };
    tell(HostSeatReport::Starting);
    match runtime.block_on(started_within(start, signal, bound)) {
        StartEnd::Started => {
            tell(HostSeatReport::Ready);
            HostSeatStage::Taken(TakenHostSeat {
                task,
                hand: BodyHand::HostSeat,
            })
        }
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

/// Runs `body`, the body of one run of `task`, on the seat of the host that it
/// needs, and gives what it returned. Blocks the calling thread. The seat goes
/// back when the body ended, also by a panic. Without a seat no body runs: the
/// value is the error of the start, or `StopRequested` when a cancel came first.
pub fn run_on_host_seat(
    runtime: &tokio::runtime::Handle,
    task: &dyn BlockingTaskFn,
    signal: &RunCancelSignal,
    tell: impl Fn(HostSeatReport),
    body: impl FnOnce() -> RawTaskResult,
) -> RawTaskResult {
    match take_host_seat(runtime, task, signal, HOST_SEAT_START_BOUND, tell) {
        HostSeatStage::Taken(held) => {
            // No check stands between the seat and the body here.
            held.note_the_body_begins();
            let returned = body();
            drop(held);
            returned
        }
        HostSeatStage::NotStarted(error) => RawTaskResult::Err(error),
        HostSeatStage::CancelCameFirst => RawTaskResult::StopRequested,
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
    use std::cell::RefCell;
    use std::future::Future;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Mutex;

    use super::*;
    use crate::host::running_body::run_work::CancelCause;
    use perennial_core_model::core::task::fn_trait::HostSeatRefused;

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
        fn execute(&self, _args: Vec<u8>) -> RawTaskResult {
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

    const BODY_NOTE_PROBE_ENV: &str = "PERENNIAL_TEST_HOST_SEAT_BODY_NOTE_PROBE";
    const BODY_NOTE_PROBE_TEST: &str = "host::running_body::host_seat::tests::body_note_probe";
    /// The exit of the probe when its process noted a body.
    const PROBE_BODY_NOTED: i32 = 10;
    /// The exit of the probe when its process noted no body.
    const PROBE_NO_BODY_NOTED: i32 = 11;

    /// The body of the body note probe: in a process of its own, in which no
    /// body began, one take of a seat for the case of the variable, then an
    /// exit whose code says whether the process noted a body. Without the
    /// variable this test returns at once.
    #[test]
    fn body_note_probe() {
        use perennial_core_model::core::body_in_process::{body_in_process, BodyInProcess};
        let Some(case) = std::env::var_os(BODY_NOTE_PROBE_ENV) else {
            return;
        };
        let (seat, begins) = match case.to_str() {
            Some("take") => (HostSeat::NotNeeded, false),
            Some("take-and-begin") => (HostSeat::NotNeeded, true),
            Some("host-seat-take-and-begin") => (HostSeat::Ready, true),
            other => panic!("unknown probe case {other:?}"),
        };
        let runtime = runtime();
        let task = SeatedBody::with(seat);
        let stage = take_host_seat(
            runtime.handle(),
            &task,
            &RunCancelSignal::default(),
            NO_BOUND_REACHED,
            |_report| {},
        );
        let HostSeatStage::Taken(held) = stage else {
            panic!("a seat that is ready or not needed is taken");
        };
        if begins {
            held.note_the_body_begins();
        }
        drop(held);
        std::process::exit(match body_in_process() {
            BodyInProcess::OneBegan => PROBE_BODY_NOTED,
            BodyInProcess::NoneBegan => PROBE_NO_BODY_NOTED,
        });
    }

    /// The exit code of the body note probe for `case`.
    fn body_note_probe_exit(case: &str) -> Option<i32> {
        std::process::Command::new(std::env::current_exe().expect("the test binary"))
            .args([
                "--exact",
                BODY_NOTE_PROBE_TEST,
                "--nocapture",
                "--test-threads=1",
            ])
            .env(BODY_NOTE_PROBE_ENV, case)
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .expect("the probe process runs")
            .code()
    }

    /// The take of a seat notes no body: a cancel can still keep the body
    /// from running after it. The core notes its body when the caller says
    /// that the body begins; a seat of the host notes its body itself. Before,
    /// the take of a seat that the body does not need noted a body.
    #[test]
    fn a_body_is_noted_when_it_begins_and_not_when_its_seat_is_taken() {
        assert_eq!(body_note_probe_exit("take"), Some(PROBE_NO_BODY_NOTED));
        assert_eq!(
            body_note_probe_exit("take-and-begin"),
            Some(PROBE_BODY_NOTED)
        );
        assert_eq!(
            body_note_probe_exit("host-seat-take-and-begin"),
            Some(PROBE_NO_BODY_NOTED)
        );
    }

    #[test]
    fn a_ready_seat_and_a_started_seat_belong_to_the_run_until_it_gives_them_back() {
        let runtime = runtime();
        let told = RefCell::new(Vec::new());
        let started = vec![HostSeatReport::Starting, HostSeatReport::Ready];
        for (body, words) in [
            (SeatedBody::with(HostSeat::Ready), Vec::new()),
            (SeatedBody::starting(async { Ok(()) }), started),
        ] {
            let signal = RunCancelSignal::new();
            let stage = take_host_seat(
                runtime.handle(),
                &body,
                &signal,
                NO_BOUND_REACHED,
                |report| told.borrow_mut().push(report),
            );
            let HostSeatStage::Taken(seat) = stage else {
                panic!("the run takes the seat")
            };
            assert_eq!(told.take(), words);
            assert_eq!(body.returned(), 0);
            drop(seat);
            assert_eq!(body.returned(), 1);
        }
    }

    #[test]
    fn a_start_past_its_bound_ends_the_attempt_with_the_code_of_the_bound() {
        let runtime = runtime();
        let told = RefCell::new(Vec::new());
        let body = SeatedBody::starting(std::future::pending());
        let signal = RunCancelSignal::new();
        let bound = Duration::from_millis(20);
        let error = not_started(take_host_seat(
            runtime.handle(),
            &body,
            &signal,
            bound,
            |report| told.borrow_mut().push(report),
        ));
        assert_eq!(
            error.error_code.as_built_in_code(),
            Some(BuiltInCode::AttemptLostSeatStartTimedOut)
        );
        assert_eq!(body.returned(), 0, "the run never held a seat");
        assert_eq!(told.into_inner(), [HostSeatReport::Starting]);
    }

    #[test]
    fn a_seat_that_cannot_start_ends_the_attempt_with_its_own_code_and_its_cause() {
        let runtime = runtime();
        let told = RefCell::new(Vec::new());
        let body = SeatedBody::starting(async {
            Err(HostSeatRefused {
                cause: "the program does not load".to_owned(),
            })
        });
        let signal = RunCancelSignal::new();
        let stage = take_host_seat(
            runtime.handle(),
            &body,
            &signal,
            NO_BOUND_REACHED,
            |report| told.borrow_mut().push(report),
        );
        let error = not_started(stage);
        assert_eq!(
            error.error_code.as_built_in_code(),
            Some(BuiltInCode::AttemptLostSeatStartFailed)
        );
        let message = error.message.expect("the error names its cause");
        assert!(message.contains("the program does not load"), "{message}");
        assert_eq!(body.returned(), 0, "the run never held a seat");
        assert_eq!(told.into_inner(), [HostSeatReport::Starting]);
    }

    #[test]
    fn a_cancel_ends_the_wait_and_a_drain_of_the_worker_does_not() {
        let runtime = runtime();
        let told = RefCell::new(Vec::new());
        let cancelled = SeatedBody::starting(std::future::pending());
        let signal = RunCancelSignal::new();
        let _fired = signal.fire(CancelCause::Operator);
        let stage = take_host_seat(
            runtime.handle(),
            &cancelled,
            &signal,
            NO_BOUND_REACHED,
            |report| told.borrow_mut().push(report),
        );
        assert!(matches!(stage, HostSeatStage::CancelCameFirst));
        assert_eq!(cancelled.returned(), 0, "the run never held a seat");

        let draining = SeatedBody::starting(async {
            tokio::time::sleep(Duration::from_millis(20)).await;
            Ok(())
        });
        let signal = RunCancelSignal::new();
        let _fired = signal.fire(CancelCause::WorkerDraining);
        let stage = take_host_seat(
            runtime.handle(),
            &draining,
            &signal,
            NO_BOUND_REACHED,
            |report| told.borrow_mut().push(report),
        );
        assert!(matches!(stage, HostSeatStage::Taken(_)));
    }
}
