//! One begun task run in a Rust child: input validation, body execution, and
//! result envelope encoding.
//!
//! Under Protocol v11, the worker parent commits claim and batch `begin`
//! before dispatching the run frame, so plain task children hold zero
//! database connections.

use std::collections::HashSet;
use std::future::Future;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use tracing::instrument::Instrumented;
use tracing::Instrument;
use uuid::Uuid;

use super::body_scope::BodyScope;
use super::host::ChildHostFacts;
use super::panic::{catch_body_panic, panic_error, CatchPanic};
use super::result_blocks::StoredValueBlocks;
use super::run_lease::HeldRuns;
use super::run_work::{in_blocking_run, EndPathWork, RunCancelSignal, SignalState};
use crate::worker::executor::child_host::frame_writer::FrameWriter;
use crate::worker::executor::protocol::{
    ReportedError, ReportedResult, ReportedValue, RunEnd, RunWorkflow, StoredOptionsRefusal,
    TaskInputText,
};
use perennial_core_durable::host::returned_output::{code_of_fault, output_refused_message};
use perennial_core_durable::host::running_body::body_time::HostWait;
use perennial_core_durable::host::running_body::end_path::BlockingLatch;
use perennial_core_durable::host::{with_async_attempt, with_blocking_attempt, AppCode};
use perennial_core_model::catalog::BuiltInCode;
use perennial_core_model::core::bounded_values::MAX_BODY_BYTES;
use perennial_core_model::core::codec::user_value::{
    check_input_text, every_value_fits, MAX_STORED_INPUT_VALUE_DEPTH,
};
use perennial_core_model::core::codec::{text_shape, JsonText};
use perennial_core_model::core::logged_step::LoggedStep;
use perennial_core_model::core::task::error::{OperationalCode, TaskError};
use perennial_core_model::core::task::execution::{
    MAX_CANCEL_GRACE_MICROS, MIN_CANCEL_GRACE_MICROS,
};
use perennial_core_model::core::task::fencing::{
    AttemptPlace, ClaimedPlace, TaskAttempt, TestRunPlace,
};
use perennial_core_model::core::task::fn_trait::{
    AsyncBodyStart, RawTaskResult, RegisteredTask, TaskModule,
};
use perennial_core_model::core::task::result::TaskResult;
use perennial_core_model::core::task::result_blocks::{
    result_over_bound_error, RefusedOutcome, ResultBlocks,
};
use perennial_core_model::core::task::retry::{MAX_TASK_TIMEOUT_MICROS, MIN_TASK_TIMEOUT_MICROS};
use perennial_core_model::core::task::AttemptLineage;
use perennial_core_model::events::{AttemptNumber, MaxRetries, QueueName};
use perennial_core_operations::client_calls::attempt::AttemptHandle;
use perennial_core_operations::client_calls::process_role::as_blocking_body;

/// Who holds the claims of the runs of a child.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ClaimHolder {
    /// A worker process, which started the child.
    Worker,
    /// A test runtime, in this process. A body reads that no worker runs its
    /// attempt.
    TestRuntime,
}

/// What every run of one child shares. Plain task children carry no database
/// pool or broker connection.
#[derive(Clone)]
pub struct HostContext {
    /// The code of the app.
    pub code: Arc<AppCode>,
    /// The facts of the host program.
    pub host: Arc<ChildHostFacts>,
    /// What the child does around each task body, as its boot resolved it from
    /// [`ChildHostFacts::body_scope`].
    pub body_scope: BodyScope,
    pub writer: FrameWriter,
    /// The relay of the attempt calls of the bodies.
    pub relay: super::relay::ChildRelay,
    /// The runs that the child holds now, which the run lease watch reads.
    pub(super) held_runs: HeldRuns,
    /// The database of the child's wake-ups, or none for a child that runs
    /// task attempts only.
    pub wake_ups: super::wake_up_seat::WakeUpDatabase,
    /// How the child runs the bodies of its wake-ups: decided at boot by its kind.
    pub(super) body_hosting: perennial_core_durable::host::running_body::wake_up_host::BodyHosting,
    /// Who holds the claims of the runs.
    pub(super) claimed_by: ClaimHolder,
}

impl HostContext {
    /// `attempt`, the attempt of a run frame whose task run is in the
    /// retention class `retention_class_id`, as the body of the run reads it.
    /// Pure.
    pub(super) fn read_by_body(
        &self,
        attempt: TaskAttempt,
        retention_class_id: i16,
    ) -> TaskAttempt {
        match self.claimed_by {
            ClaimHolder::Worker => attempt,
            ClaimHolder::TestRuntime => {
                attempt.placed(AttemptPlace::TestRun(TestRunPlace::OfRuntimeRun {
                    retention_class_id,
                }))
            }
        }
    }
}

/// The facts of one already-begun run, from its Protocol v11 run frame.
#[derive(Debug, Clone)]
pub struct RunFacts {
    pub task_id: Uuid,
    /// The first task run of the operation chain of the run.
    pub operation_chain_root: Uuid,
    pub task_name: String,
    pub queue_name: QueueName,
    pub attempt: AttemptNumber,
    /// The retry budget of the task row.
    pub max_retries: MaxRetries,
    pub worker_id: i32,
    /// The partition retention class of the task run.
    pub retention_class_id: i16,
    /// The stored origin code of the task run.
    pub(super) origin_code: i16,
    /// The rerun epoch, the origin and the root origin of the task run.
    pub lineage: AttemptLineage,
    pub begun_at: DateTime<Utc>,
}

/// The log fields of the attempt that a run of this child is: its task run,
/// its attempt number and the step that it runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RunLog {
    pub task_id: Uuid,
    pub attempt: AttemptNumber,
    pub step: LoggedStep,
}

impl RunFacts {
    /// The log fields of the run, which is the workflow node `workflow`.
    pub fn log(&self, workflow: RunWorkflow) -> RunLog {
        RunLog {
            task_id: self.task_id,
            attempt: self.attempt,
            step: LoggedStep::from(workflow),
        }
    }

    /// The attempt facts of the run: the task id, the attempt number and the
    /// retry budget. Its fencing token is the task id and the attempt number.
    pub(super) fn task_attempt(&self) -> TaskAttempt {
        TaskAttempt::new(
            self.task_id,
            self.operation_chain_root,
            self.attempt,
            self.max_retries,
        )
        .placed(AttemptPlace::Claimed(ClaimedPlace {
            worker_id: self.worker_id,
            retention_class_id: self.retention_class_id,
            origin_code: self.origin_code,
        }))
        .with_lineage(self.lineage.clone())
    }
}

/// The text of the envelope of a task error.
fn error_envelope_text(failed: &TaskResult<serde_json::Value>) -> String {
    perennial_core_model::core::codec::task_result_to_json_string(failed)
        .expect("a task error holds only JSON values, so its envelope encodes")
}

/// The envelope of a task error.
pub(super) fn error_envelope(error: TaskError) -> RunEnd {
    let failed = TaskResult::Err(error);
    let envelope = error_envelope_text(&failed);
    RunEnd::Result(ReportedResult::Error(ReportedError::written(envelope)))
}

/// The end of a run of task `task_name` whose stored options the worker
/// cannot use: no task code runs, and the task fails with
/// `TASK_RUN_RECORD_UNREADABLE`.
pub fn refusal_end(task_name: &str, refusal: &StoredOptionsRefusal) -> RunEnd {
    let (reason, data) = match refusal {
        StoredOptionsRefusal::OptionsUnreadable(reason) => (
            reason,
            serde_json::json!({ "task_name": task_name, "field": "task_options" }),
        ),
        StoredOptionsRefusal::TimeoutValueInvalid(reason) => (
            reason,
            serde_json::json!({
                "task_name": task_name,
                "field": "timeout_micros",
                "min_micros": MIN_TASK_TIMEOUT_MICROS,
                "max_micros": MAX_TASK_TIMEOUT_MICROS,
            }),
        ),
        StoredOptionsRefusal::CancelGraceInvalid(reason) => (
            reason,
            serde_json::json!({
                "task_name": task_name,
                "field": "cancel_grace_micros",
                "min_micros": MIN_CANCEL_GRACE_MICROS,
                "max_micros": MAX_CANCEL_GRACE_MICROS,
            }),
        ),
    };
    let mut error =
        TaskError::from_built_in_code(BuiltInCode::TaskRunRecordUnreadable, reason.as_str());
    error.data = Some(JsonText::of_engine_value(&data));
    error_envelope(error)
}

/// A run ready for its body, or the end of a run that cannot start one.
pub(super) enum Prepared {
    Body {
        task: Box<RegisteredTask>,
        input: Vec<u8>,
    },
    Ended(RunEnd),
}

/// Validate strict JSON and the rules of a stored input on the task input text
/// before handing its UTF-8 bytes to the task body. A value of the input may be
/// an object that the engine put around a user value (the outcome of a graph
/// node), so it has [`MAX_STORED_INPUT_VALUE_DEPTH`] levels. The bound of a
/// user value is checked where the value enters.
///
/// Errors: `STORED_INPUT_UNREADABLE` for a text that one of the rules refuses. A
/// later attempt reads the same text, so no retry policy names the code.
///
/// The bytes of `input` go on: no copy. A text whose values all fit the rules is
/// read once.
pub fn build_task_input(input: String) -> Result<Vec<u8>, TaskError> {
    let shape = text_shape(&input).map_err(|error| unreadable_input(&error))?;
    if !every_value_fits(&shape, MAX_STORED_INPUT_VALUE_DEPTH) {
        let no_engine_members = HashSet::new();
        check_input_text(&input, MAX_STORED_INPUT_VALUE_DEPTH, &no_engine_members)
            .map_err(|refusal| unreadable_input(&refusal))?;
    }
    Ok(input.into_bytes())
}

/// The error of a stored input that a rule refuses with `cause`. Pure.
fn unreadable_input(cause: &dyn std::fmt::Display) -> TaskError {
    TaskError::from_built_in_code(
        BuiltInCode::StoredInputUnreadable,
        format!("stored input refused: {cause}"),
    )
}

/// Resolve the task and validate its input. An unknown task is
/// `WORKER_RESOLUTION_ERROR`; an input the core's read rule refuses is
/// `STORED_INPUT_UNREADABLE`.
pub(super) fn prepare(app: &AppCode, task_name: &str, input: TaskInputText) -> Prepared {
    let task = match app.tasks().get(task_name) {
        Some(task) => task.clone(),
        None => {
            return Prepared::Ended(error_envelope(TaskError::built_in(
                OperationalCode::WorkerResolutionError,
                format!("task '{task_name}' is not registered in this binary"),
            )))
        }
    };
    match build_task_input(input.into_string()) {
        Ok(input) => Prepared::Body {
            task: Box::new(task),
            input,
        },
        Err(error) => Prepared::Ended(error_envelope(error)),
    }
}

/// Whether `bytes` of text are above `bound_bytes`.
fn exceeds_bound(bytes: usize, bound_bytes: u64) -> bool {
    u64::try_from(bytes).unwrap_or(u64::MAX) > bound_bytes
}

/// The end of a run whose result is above the bound of a result:
/// `RESULT_TOO_LARGE`.
fn result_over_bound_end(task_name: &str, refused: &RefusedOutcome) -> RunEnd {
    error_envelope(result_over_bound_error(task_name, refused))
}

/// The end of a body's ok value: its stored form in blocks.
fn ok_value_end(task_name: &str, output: ResultBlocks) -> RunEnd {
    if output.is_above_the_result_bound() {
        return result_over_bound_end(task_name, &RefusedOutcome::Value);
    }
    match output.check_output() {
        Ok(()) => RunEnd::Result(ReportedResult::Value(ReportedValue::Held(Arc::new(
            StoredValueBlocks::of(output),
        )))),
        Err(error) => error_end(
            task_name,
            TaskError::from_built_in_code(
                code_of_fault(error.fault()),
                output_refused_message(error.fault(), &error),
            ),
        ),
    }
}

/// The end of a body's task error: its envelope, under the bound of a frame
/// body ([`error_end_under`]).
fn error_end(task_name: &str, error: TaskError) -> RunEnd {
    error_end_under(task_name, error, MAX_BODY_BYTES)
}

/// The end of a body's task error: its envelope. An envelope above
/// `bound_bytes` is the over-bound error for an error, which keeps the code of
/// `error` in its data (`refused_error_code`).
pub fn error_end_under(task_name: &str, error: TaskError, bound_bytes: u64) -> RunEnd {
    let code = error.error_code.to_string();
    let end = error_envelope(error);
    match &end {
        RunEnd::Result(result) if exceeds_bound(result.byte_len(), bound_bytes) => {
            result_over_bound_end(task_name, &RefusedOutcome::Error { code })
        }
        RunEnd::Result(_) | RunEnd::WorkerFailure(_) | RunEnd::StoppedAtDrain => end,
    }
}

/// The end of a body's result of task `task_name`: the envelope, or for a
/// body that returned at a worker drain ([`checked_stop_return`] has checked
/// that the drain signal fired), the end that releases its attempt.
pub fn result_end(task_name: &str, result: RawTaskResult) -> RunEnd {
    match result {
        RawTaskResult::Ok(blocks) => ok_value_end(task_name, blocks),
        RawTaskResult::OverBound(_over) => result_over_bound_end(task_name, &RefusedOutcome::Value),
        RawTaskResult::Err(error) => error_end(task_name, error),
        RawTaskResult::StopRequested => RunEnd::StoppedAtDrain,
    }
}

/// How long [`result_end`] holds its thread for `result`: it reads the text of an
/// ok value that nobody has read, and writes the envelope of an error. Only the
/// parts of an error that a body or a program gives have no small bound of their
/// own. Pure.
pub(super) fn end_work_of(result: &RawTaskResult) -> EndPathWork {
    match result {
        RawTaskResult::Ok(blocks) => EndPathWork::on_bytes(blocks.unread_len()),
        RawTaskResult::OverBound(_) | RawTaskResult::StopRequested => EndPathWork::Short,
        RawTaskResult::Err(error) => EndPathWork::on_bytes(error.text_len()),
    }
}

/// `result` of the body of task `task_name`, read against the state of the
/// cancel signal of its run when the body returned. A body that returns
/// [`RawTaskResult::StopRequested`] saw a stop request, so the signal has
/// fired. Pure.
///
/// - The signal fired with the cause of a worker drain: the return stands.
///   The run releases its attempt.
/// - The signal fired with another cause: the return stands. The run ends by
///   that cause and drops what the body returned.
/// - The signal has not fired: no stop request reached the body, so the
///   return is a defect of the body. It becomes the task error
///   `UNHANDLED_EXCEPTION` that names the task.
///
/// A result that is not a stop request is returned as it came.
pub(super) fn checked_stop_return(
    task_name: &str,
    result: RawTaskResult,
    signal: SignalState,
) -> RawTaskResult {
    match (result, signal) {
        (RawTaskResult::StopRequested, SignalState::NotFired | SignalState::EndPath) => {
            RawTaskResult::Err(TaskError::built_in(
                OperationalCode::UnhandledException,
                format!(
                    "the body of task '{task_name}' returned StopRequested, and no stop request \
                     reached its run"
                ),
            ))
        }
        (result, SignalState::Fired { .. } | SignalState::NotFired | SignalState::EndPath) => {
            result
        }
    }
}

/// The body of blocking task `task_name` (defined in `module`) on the
/// calling thread, inside `span`, with `attempt`, `cancel`, and `latch`.
/// The body reads the calls of its attempt as `calls`
/// ([`perennial_core_durable::host::current_attempt`]), and they run on `runtime`, the runtime
/// of the child.
pub(super) fn run_blocking_body(
    task: &Arc<dyn perennial_core_model::core::task::fn_trait::BlockingTaskFn>,
    input: Vec<u8>,
    task_name: &str,
    module: TaskModule,
    span: &tracing::Span,
    attempt: TaskAttempt,
    cancel: RunCancelSignal,
    latch: BlockingLatch,
    calls: AttemptHandle,
    runtime: tokio::runtime::Handle,
) -> RawTaskResult {
    let body = || {
        in_blocking_run(attempt, cancel, latch, || {
            with_blocking_attempt(calls, runtime, || as_blocking_body(|| task.execute(input)))
        })
    };
    match span.in_scope(|| catch_body_panic(body)) {
        Ok(result) => result,
        Err(record) => RawTaskResult::Err(panic_error(task_name, module, record)),
    }
}

/// The async body of `task` on `input`, polled inside `span`. The body reads
/// the calls of its attempt as `calls` ([`perennial_core_durable::host::current_attempt`]).
///
/// `not_begun` is the wait of the run for the begin of its body, open from before
/// the spawn: no thread of the runtime may be free to poll this future. It ends when
/// the body future is there. A body that begins later, on an event loop, opens a wait
/// of its own at its first poll.
///
/// The body owns `input`: it moves into `task.execute`, with no copy, and the
/// runner keeps no second buffer of it across `.await` points.
pub(super) fn async_body_in(
    task: Arc<dyn perennial_core_model::core::task::fn_trait::AsyncTaskFn>,
    input: Vec<u8>,
    span: tracing::Span,
    calls: AttemptHandle,
    not_begun: HostWait,
) -> CatchPanic<Instrumented<impl Future<Output = RawTaskResult> + Send>> {
    CatchPanic::new(
        with_async_attempt(calls, async move {
            match task.body_start() {
                AsyncBodyStart::InTheFuture => {
                    perennial_core_model::core::body_in_process::note_a_body_began();
                }
                // The host notes the body where its loop begins it.
                AsyncBodyStart::OnTheHostLoop => {}
            }
            let fut = task.execute(input);
            drop(not_begun);
            fut.await
        })
        .instrument(span),
    )
}

/// The end of a task whose kind does not fit the seat it reached:
/// `WORKER_RESOLUTION_ERROR`, as for a task that this binary does not register
/// ([`prepare`]). It is a fact of the one attempt: the child and its other runs
/// are sound. The worker compares the kind that it registers with the seat before
/// it sends a run, so this run met a child that loaded other code than its worker.
pub(super) fn kind_mismatch_end(task_name: &str, seat: &str) -> RunEnd {
    error_envelope(TaskError::built_in(
        OperationalCode::WorkerResolutionError,
        format!("the body of task '{task_name}' in this binary does not fit a {seat} seat"),
    ))
}

#[cfg(test)]
mod async_body_in_tests {
    use std::pin::Pin;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::{Context, Poll, Waker};
    use std::time::Duration;

    use super::*;
    use perennial_core_durable::host::running_body::body_time::{BodyTimeLimit, LimitStep};
    use perennial_core_model::core::task::fn_trait::AsyncTaskFn;
    use perennial_core_model::model_test_support::allocator::held_bytes_of_this_thread;
    use perennial_core_operations::client_calls::attempt::{
        RelayCalls, RelayFuture, RelayLink, RelayOutcome,
    };
    use perennial_core_operations::operations::wire::WireCall;

    struct NoCalls;
    impl RelayCalls for NoCalls {
        fn call(&self, _call: WireCall) -> RelayFuture<'_> {
            Box::pin(std::future::ready(RelayOutcome::LinkEnded))
        }
    }

    struct PendingTask {
        seen_len: Arc<AtomicUsize>,
    }

    impl AsyncTaskFn for PendingTask {
        fn execute(
            &self,
            args: Vec<u8>,
        ) -> Pin<Box<dyn Future<Output = RawTaskResult> + Send + '_>> {
            self.seen_len.store(args.len(), Ordering::SeqCst);
            Box::pin(std::future::pending())
        }
    }

    /// A body that ends at once, and that begins where `start` says.
    struct BeginsAt {
        start: AsyncBodyStart,
    }
    impl AsyncTaskFn for BeginsAt {
        fn execute(
            &self,
            _args: Vec<u8>,
        ) -> Pin<Box<dyn Future<Output = RawTaskResult> + Send + '_>> {
            Box::pin(std::future::ready(RawTaskResult::StopRequested))
        }

        fn body_start(&self) -> AsyncBodyStart {
            self.start
        }
    }

    const ASYNC_BODY_NOTE_PROBE_ENV: &str = "PERENNIAL_TEST_ASYNC_BODY_NOTE_PROBE";
    const ASYNC_BODY_NOTE_PROBE_TEST: &str =
        "worker::executor::child_host::run::async_body_in_tests::async_body_note_probe";

    /// The body of the async body note probe: in a process of its own, in which no
    /// body began, one async body of the case of the variable to its end, then the
    /// exit of a stopped core, whose code says whether the core noted a body (`80`)
    /// or not (`86`). Without the variable this test returns at once.
    #[test]
    fn async_body_note_probe() {
        use crate::worker::executor::protocol::DefectExit;
        let Some(case) = std::env::var_os(ASYNC_BODY_NOTE_PROBE_ENV) else {
            return;
        };
        let start = match case.to_str() {
            Some("in-the-future") => AsyncBodyStart::InTheFuture,
            Some("on-the-host-loop") => AsyncBodyStart::OnTheHostLoop,
            other => panic!("unknown probe case {other:?}"),
        };
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("the runtime of the probe");
        let task: Arc<dyn AsyncTaskFn> = Arc::new(BeginsAt { start });
        let attempt = AttemptHandle::relayed(RelayLink::new(Arc::new(NoCalls)));
        let not_begun = perennial_core_durable::host::RunCancelSignal::new().waits_for_its_host();
        let _ended = runtime.block_on(async_body_in(
            task,
            Vec::new(),
            tracing::Span::none(),
            attempt,
            not_begun,
        ));
        std::process::exit(DefectExit::CoreStopped.exit_code_here());
    }

    /// The exit code of the async body note probe for `case`.
    fn async_body_note_probe_exit(case: &str) -> Option<i32> {
        std::process::Command::new(std::env::current_exe().expect("the test binary"))
            .args([
                "--exact",
                ASYNC_BODY_NOTE_PROBE_TEST,
                "--nocapture",
                "--test-threads=1",
            ])
            .env(ASYNC_BODY_NOTE_PROBE_ENV, case)
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .expect("the probe process runs")
            .code()
    }

    /// The core notes an async body that begins in its own future, and not one
    /// that it gives to the loop of the host, which notes it where it begins it.
    /// Before, the core noted both before the call of `execute`.
    #[test]
    fn the_core_notes_an_async_body_only_where_it_begins_it() {
        use crate::worker::executor::protocol::{
            CORE_STOPPED_EXIT_CODE, DEFECT_BEFORE_ANY_BODY_EXIT_CODE,
        };
        assert_eq!(
            async_body_note_probe_exit("in-the-future"),
            Some(CORE_STOPPED_EXIT_CODE)
        );
        assert_eq!(
            async_body_note_probe_exit("on-the-host-loop"),
            Some(DEFECT_BEFORE_ANY_BODY_EXIT_CODE)
        );
    }

    /// A body that its host cannot begin for `held`, for example because another body
    /// holds the interpreter of the host.
    struct HeldTask {
        held: Duration,
    }

    impl AsyncTaskFn for HeldTask {
        fn execute(
            &self,
            _args: Vec<u8>,
        ) -> Pin<Box<dyn Future<Output = RawTaskResult> + Send + '_>> {
            std::thread::sleep(self.held);
            Box::pin(std::future::pending())
        }
    }

    /// The wait begins before the spawn, so the time in which no thread could begin
    /// the body does not count: the limit moves, and the body has its whole timeout.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_body_that_no_thread_could_begin_in_time_has_its_whole_timeout() {
        const TIMEOUT: Duration = Duration::from_millis(100);
        let signal = perennial_core_durable::host::RunCancelSignal::new();
        let mut limit = BodyTimeLimit::new(signal.clone(), TIMEOUT, tokio::time::Instant::now());
        let not_begun = signal.waits_for_its_host();
        let task: Arc<dyn AsyncTaskFn> = Arc::new(HeldTask { held: TIMEOUT * 5 });
        let attempt = AttemptHandle::relayed(RelayLink::new(Arc::new(NoCalls)));
        let body = tokio::spawn(async_body_in(
            task,
            Vec::new(),
            tracing::Span::none(),
            attempt,
            not_begun,
        ));
        let handed_over = std::time::Instant::now();
        let mut moves = 0_u32;
        while let LimitStep::Moves { left } = limit.next().await {
            assert!(left <= TIMEOUT, "{left:?}");
            moves += 1;
        }
        assert!(moves > 0, "the timeout was due while the body was held");
        assert!(
            handed_over.elapsed() >= TIMEOUT * 6,
            "{:?}",
            handed_over.elapsed()
        );
        body.abort();
    }

    /// Exact-count test: `async_body_in` frees the multi-KiB `input`
    /// buffer before yielding at its first `.await`.
    #[test]
    fn async_body_in_drops_input_before_first_await() {
        let seen_len = Arc::new(AtomicUsize::new(0));
        let task: Arc<dyn AsyncTaskFn> = Arc::new(PendingTask {
            seen_len: Arc::clone(&seen_len),
        });
        let input = vec![b'x'; 262_144];
        let attempt = AttemptHandle::relayed(RelayLink::new(Arc::new(NoCalls)));
        let mut fut = Box::pin(async_body_in(
            task,
            input,
            tracing::Span::none(),
            attempt,
            perennial_core_durable::host::RunCancelSignal::new().waits_for_its_host(),
        ));

        let held_before = held_bytes_of_this_thread();
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);
        assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));
        let held_after = held_bytes_of_this_thread();

        assert_eq!(seen_len.load(Ordering::SeqCst), 262_144);
        assert!(
            held_after <= held_before - 200_000,
            "expected 256 KiB input buffer to be freed before first await \
             (held_before={held_before}, held_after={held_after})"
        );
    }
}
