//! The body of an attempt runs on the seat of a child: its timeout, its stop
//! request, the grace of the work that it leaves, and its end at a kill are
//! those of a worker's child. The times are real: a task timeout is one second
//! at the least.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Receiver, Sender};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use serde_json::json;
use tokio::sync::Notify;
use uuid::Uuid;

use super::tests::{
    app_call, definitions_with_echo, idle, registered_async, runtime_with, send_echo, BodyLimits,
    ECHO,
};
use super::*;
use crate::client::operation_tests::wire_support::answered;
use perennial_core_durable::host::current_attempt;
use perennial_core_durable::host::running_body::run_work::{
    run_cancel_signal, run_cancel_state, run_task_attempt, spawn_in_run, CancelCause,
    RunCancelState,
};
use perennial_core_model::catalog::{RunEndKind, SeatEndCode, TASK_CANCELLED_CODE};
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::core::task::fn_trait::{AsyncTaskFn, BlockingTaskFn, TaskMetadata};
use perennial_core_model::core::task::{RawTaskResult, RegisteredTask, ResultBlocks};
use perennial_core_operations::operations::wire::WireCall;
use perennial_core_store::test_support::TestDatabase;

/// A timeout of one second and a grace of half a second.
const ONE_SECOND: BodyLimits = BodyLimits {
    timeout: Duration::from_secs(1),
    cancel_grace: Duration::from_millis(500),
};
/// A timeout of one second and a grace that no body of these tests uses up.
const ONE_SECOND_LONG_GRACE: BodyLimits = BodyLimits {
    timeout: Duration::from_secs(1),
    cancel_grace: Duration::from_secs(10),
};
/// A timeout that no body of these tests reaches, and a grace of one second.
pub(super) const LONG_TIMEOUT: BodyLimits = BodyLimits {
    timeout: Duration::from_secs(60),
    cancel_grace: Duration::from_secs(1),
};
/// The longest wait of a test for what it expects.
const WAIT: Duration = Duration::from_secs(20);
/// The input of each run, and the output of a body that returns.
const INPUT: &[u8] = b"1";

/// An async body made of a function.
pub(super) struct AsyncBody<F>(pub(super) F);

impl<F, Fut> AsyncTaskFn for AsyncBody<F>
where
    F: Fn() -> Fut + Send + Sync + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    fn execute(&self, args: &[u8]) -> Pin<Box<dyn Future<Output = RawTaskResult> + Send + '_>> {
        let (body, input) = ((self.0)(), args.to_vec());
        Box::pin(async move {
            body.await;
            RawTaskResult::Ok(ResultBlocks::from_vec(input))
        })
    }
}

/// A blocking body made of a function.
struct BlockingBody<F>(F);

impl<F: Fn() + Send + Sync + 'static> BlockingTaskFn for BlockingBody<F> {
    fn execute(&self, args: &[u8]) -> RawTaskResult {
        (self.0)();
        RawTaskResult::Ok(ResultBlocks::from_vec(args.to_vec()))
    }
}

fn registered_blocking(body: impl Fn() + Send + Sync + 'static) -> RegisteredTask {
    RegisteredTask::Blocking {
        task: Arc::new(BlockingBody(body)),
        metadata: TaskMetadata::default(),
    }
}

/// A gate that holds a thread until the test drops its sender, or for
/// [`WAIT`].
#[derive(Clone)]
struct ThreadGate(Arc<Mutex<Receiver<()>>>);

impl ThreadGate {
    fn closed() -> (Sender<()>, Self) {
        let (open, gate) = std::sync::mpsc::channel();
        (open, Self(Arc::new(Mutex::new(gate))))
    }

    fn hold_this_thread(&self) {
        let gate = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let _opened_or_waited_out = gate.recv_timeout(WAIT);
    }
}

/// How a task run ended.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct End {
    outcome: i16,
    ended_how: Option<i16>,
    code: Option<String>,
}

impl End {
    pub(super) fn failed(ended_how: SeatEndCode, code: &str) -> Self {
        Self {
            outcome: RunEndKind::Failed.to_db_code(),
            ended_how: Some(ended_how.to_db_code()),
            code: Some(code.to_owned()),
        }
    }

    pub(super) fn completed() -> Self {
        Self {
            outcome: RunEndKind::Completed.to_db_code(),
            ended_how: Some(SeatEndCode::BodyEnded.to_db_code()),
            code: None,
        }
    }
}

/// The stored end of the task run `run`.
pub(super) async fn end_of(database: &TestDatabase, run: Uuid) -> End {
    let row = database
        .client()
        .query_opt(
            "SELECT ends.outcome, ends.ended_how, codes.code \
             FROM perennial.perennial_task_run_ends ends \
             LEFT JOIN perennial.perennial_error_codes codes USING (error_code_id) \
             WHERE ends.task_run_id = $1",
            &[&run],
        )
        .await
        .expect("read the end")
        .unwrap_or_else(|| panic!("task run {run} did not end"));
    End {
        outcome: row.get(0),
        ended_how: row.get(1),
        code: row.get(2),
    }
}

/// The runtime of one test, with the body `body` for the echo task on a child of
/// `mode`.
struct OneTask {
    database: TestDatabase,
    runtime: TestRuntime,
}

impl OneTask {
    async fn with(mode: ExecutionMode, limits: BodyLimits, body: RegisteredTask) -> Self {
        let database = TestDatabase::create_empty().await;
        let inputs = definitions_with_echo(mode, limits, body);
        let runtime = runtime_with(inputs, &database).await;
        Self { database, runtime }
    }

    /// Sends the task, runs the runtime until it is idle, and gives the end of
    /// the run.
    async fn run_once(&self) -> End {
        let run = send_echo(&self.runtime, INPUT).await;
        let _steps = tokio::time::timeout(WAIT, idle(&self.runtime))
            .await
            .expect("the runtime waits for no body longer than its worker does");
        end_of(&self.database, run).await
    }

    async fn close(self) {
        self.runtime.close().await.expect("close");
    }
}

/// Waits until `flag` is set.
async fn until_set(flag: &AtomicBool) {
    tokio::time::timeout(WAIT, async {
        while !flag.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the flag is set in time");
}

/// Sets its flag when it is dropped.
struct SetAtDrop(Arc<AtomicBool>);

impl Drop for SetAtDrop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

/// The stop of a timeout reaches the body on a shared and on an isolated seat. A
/// body that stops at it ends its attempt as a timeout.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_async_body_over_its_timeout_that_stops_ends_as_a_timeout() {
    for mode in [ExecutionMode::SharedAsync, ExecutionMode::Isolated] {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let sees = Arc::clone(&seen);
        let body = registered_async(AsyncBody(move || {
            let sees = Arc::clone(&sees);
            async move {
                let signal = run_cancel_signal().expect("the body runs in a run");
                signal.cancelled().await;
                let mut states = sees.lock().unwrap_or_else(PoisonError::into_inner);
                states.push(run_cancel_state());
            }
        }));
        let task = OneTask::with(mode, ONE_SECOND_LONG_GRACE, body).await;
        assert_eq!(
            task.run_once().await,
            End::failed(SeatEndCode::TimeLimitAloneInOwnCode, "TASK_TIMEOUT"),
            "{mode:?}"
        );
        assert_eq!(
            *seen.lock().unwrap_or_else(PoisonError::into_inner),
            vec![RunCancelState::Requested {
                cause: CancelCause::Deadline
            }],
            "{mode:?}: what the body saw"
        );
        task.close().await;
    }
}

/// The body holds its thread past its grace: a worker kills its child, and the
/// runtime ends its child and waits for the body no longer.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shared_async_body_over_its_timeout_that_does_not_stop_ends_as_stuck() {
    let (open, gate) = ThreadGate::closed();
    let body = registered_async(AsyncBody(move || {
        let gate = gate.clone();
        async move { gate.hold_this_thread() }
    }));
    let task = OneTask::with(ExecutionMode::SharedAsync, ONE_SECOND, body).await;
    assert_eq!(
        task.run_once().await,
        End::failed(SeatEndCode::StuckChildKilled, "TASK_STUCK")
    );
    drop(open);
    task.close().await;
}

/// The seat has a runtime of its own, so its deadline does not wait for the one
/// thread of the test.
#[tokio::test]
async fn a_body_that_holds_its_thread_meets_its_timeout_in_a_test_with_one_thread() {
    let body = registered_async(AsyncBody(|| async {
        std::thread::sleep(Duration::from_millis(1_500));
    }));
    let task = OneTask::with(ExecutionMode::SharedAsync, ONE_SECOND_LONG_GRACE, body).await;
    assert_eq!(
        task.run_once().await,
        End::failed(SeatEndCode::TimeLimitAloneInOwnCode, "TASK_TIMEOUT")
    );
    task.close().await;
}

/// A body that holds the thread of its loop is reported at the block limit, long
/// before its timeout.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shared_async_body_that_holds_its_thread_ends_at_the_block_limit() {
    let (open, gate) = ThreadGate::closed();
    let body = registered_async(AsyncBody(move || {
        let gate = gate.clone();
        async move { gate.hold_this_thread() }
    }));
    let task = OneTask::with(ExecutionMode::SharedAsync, LONG_TIMEOUT, body).await;
    let end = task.run_once().await;
    assert_eq!(
        end.ended_how,
        Some(SeatEndCode::BlockedSharedEventLoop.to_db_code()),
        "{end:?}"
    );
    drop(open);
    task.close().await;
}

/// A thread cannot be stopped: the child ends at the timeout, and the next run
/// gets a child of its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shared_thread_body_over_its_timeout_ends_as_stuck_and_the_next_run_runs() {
    let (open, gate) = ThreadGate::closed();
    let body = registered_blocking(move || gate.hold_this_thread());
    let task = OneTask::with(ExecutionMode::SharedThread, ONE_SECOND, body).await;
    assert_eq!(
        task.run_once().await,
        End::failed(SeatEndCode::StuckChildKilled, "TASK_STUCK")
    );
    task.runtime
        .with_blocking_body(
            ECHO,
            Arc::new(|_attempt, view| StandInResult::Completed(view.input)),
        )
        .expect("the echo task is declared");
    assert_eq!(task.run_once().await, End::completed());
    drop(open);
    task.close().await;
}

/// An isolated body that goes on after the stop of its timeout: at the end of the
/// grace its child ends, and the body with it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_isolated_body_over_its_timeout_that_goes_on_ends_with_its_child() {
    let dropped = Arc::new(AtomicBool::new(false));
    let seen = Arc::clone(&dropped);
    let body = registered_async(AsyncBody(move || {
        let at_drop = SetAtDrop(Arc::clone(&seen));
        async move {
            let _at_drop = at_drop;
            std::future::pending::<()>().await;
        }
    }));
    let task = OneTask::with(ExecutionMode::Isolated, ONE_SECOND, body).await;
    assert_eq!(
        task.run_once().await,
        End::failed(SeatEndCode::TimeLimitAloneInOwnCode, "TASK_TIMEOUT")
    );
    until_set(&dropped).await;
    task.close().await;
}

/// Cancels the run of `task` with the stop of a running body once `began` is
/// told, while the runtime runs it; gives the end of the run.
async fn end_after_a_stop(task: &OneTask, began: &Notify) -> End {
    let run = send_echo(&task.runtime, INPUT).await;
    let cancel = async {
        began.notified().await;
        let args = json!({
            "run": run.to_string(), "scope": "STOP_IF_RUNNING", "reason": "the test stops it",
        });
        let _cancelled = answered(app_call(&task.runtime, "cancel_task_run", args, &[]).await);
    };
    let both = async { tokio::join!(idle(&task.runtime), cancel) };
    let _both = tokio::time::timeout(WAIT, both)
        .await
        .expect("the stop ends the body");
    end_of(&task.database, run).await
}

/// The end of a run whose body stopped at a cancel.
fn stopped_by_a_cancel() -> End {
    End {
        outcome: RunEndKind::Cancelled.to_db_code(),
        ended_how: Some(SeatEndCode::StoppedAtStopRequest.to_db_code()),
        code: Some(TASK_CANCELLED_CODE.to_owned()),
    }
}

/// An async body that tells `began`, then waits for its stop.
fn waits_for_its_stop(began: &Arc<Notify>) -> RegisteredTask {
    let began = Arc::clone(began);
    registered_async(AsyncBody(move || {
        let began = Arc::clone(&began);
        async move {
            began.notify_one();
            let signal = run_cancel_signal().expect("the body runs in a run");
            signal.cancelled().await;
        }
    }))
}

/// Waits on this thread until the stop of the run came.
fn wait_for_the_stop_on_this_thread(began: &Notify) {
    began.notify_one();
    let give_up = std::time::Instant::now() + WAIT;
    while run_cancel_state() == RunCancelState::NotRequested && std::time::Instant::now() < give_up
    {
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_request_reaches_an_async_body_on_a_shared_and_on_an_isolated_seat() {
    for mode in [ExecutionMode::SharedAsync, ExecutionMode::Isolated] {
        let began = Arc::new(Notify::new());
        let task = OneTask::with(mode, LONG_TIMEOUT, waits_for_its_stop(&began)).await;
        assert_eq!(
            end_after_a_stop(&task, &began).await,
            stopped_by_a_cancel(),
            "{mode:?}"
        );
        task.close().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_request_reaches_a_blocking_body_on_the_thread_of_its_seat() {
    let began = Arc::new(Notify::new());
    let told = Arc::clone(&began);
    let body = registered_blocking(move || wait_for_the_stop_on_this_thread(&told));
    let task = OneTask::with(ExecutionMode::SharedThread, LONG_TIMEOUT, body).await;
    assert_eq!(end_after_a_stop(&task, &began).await, stopped_by_a_cancel());
    task.close().await;
}

/// The work that a body starts with `spawn_in_run` has the grace of the task to
/// end after the body returned, and the attempt ends after it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_work_that_a_body_left_ends_in_its_grace_before_the_attempt_ends() {
    for mode in [ExecutionMode::SharedAsync, ExecutionMode::Isolated] {
        let done = Arc::new(AtomicBool::new(false));
        let left = Arc::clone(&done);
        let body = registered_async(AsyncBody(move || {
            let left = Arc::clone(&left);
            async move {
                let _left_running = spawn_in_run("left", async move {
                    tokio::time::sleep(Duration::from_millis(300)).await;
                    left.store(true, Ordering::SeqCst);
                })
                .expect("the run takes work");
            }
        }));
        let task = OneTask::with(mode, LONG_TIMEOUT, body).await;
        assert_eq!(task.run_once().await, End::completed(), "{mode:?}");
        assert!(
            done.load(Ordering::SeqCst),
            "{mode:?}: the left work ended before the attempt"
        );
        task.close().await;
    }
}

/// A stand-in has the timeout and the stop request of the task that it stands
/// for, also a blocking stand-in of an async task.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stand_in_has_the_timeout_and_the_stop_request_of_its_task() {
    let own_body = registered_async(AsyncBody(|| async {}));
    let task = OneTask::with(ExecutionMode::SharedAsync, ONE_SECOND, own_body).await;
    task.runtime
        .with_body(
            ECHO,
            Arc::new(|_attempt, _view| Box::pin(std::future::pending::<StandInResult>())),
        )
        .expect("the echo task is declared");
    assert_eq!(
        task.run_once().await,
        End::failed(SeatEndCode::TimeLimitAloneInOwnCode, "TASK_TIMEOUT")
    );
    task.close().await;

    let own_body = registered_async(AsyncBody(|| async {}));
    let task = OneTask::with(ExecutionMode::SharedAsync, LONG_TIMEOUT, own_body).await;
    let began = Arc::new(Notify::new());
    let told = Arc::clone(&began);
    task.runtime
        .with_blocking_body(
            ECHO,
            Arc::new(move |_attempt, view| {
                wait_for_the_stop_on_this_thread(&told);
                StandInResult::Completed(view.input)
            }),
        )
        .expect("the echo task is declared");
    assert_eq!(end_after_a_stop(&task, &began).await, stopped_by_a_cancel());
    task.close().await;
}

/// A stand-in of the other form than the body that it stands for runs on the
/// seat of the task.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_async_stand_in_of_a_blocking_task_runs_on_the_thread_of_its_seat() {
    let own_body = registered_blocking(|| {});
    let task = OneTask::with(ExecutionMode::SharedThread, LONG_TIMEOUT, own_body).await;
    task.runtime
        .with_body(
            ECHO,
            Arc::new(|_attempt, view| {
                Box::pin(async move {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                    StandInResult::Completed(view.input)
                })
            }),
        )
        .expect("the echo task is declared");
    assert_eq!(task.run_once().await, End::completed());
    task.close().await;
}

/// The body of a killed child process makes no call. A body that runs on after
/// its child ended gets no reply either, and nothing of its call is stored.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_body_that_runs_on_after_its_child_ended_makes_no_call() {
    let (open, gate) = ThreadGate::closed();
    let (told, call_ended) = std::sync::mpsc::channel();
    let told = Mutex::new(told);
    let body = registered_blocking(move || {
        gate.hold_this_thread();
        let attempt = current_attempt().expect("the body has its attempt");
        let run = run_task_attempt()
            .expect("the body has its facts")
            .task_id();
        let args = json!({"run": run.to_string(), "expected": null});
        let read = WireCall {
            meta: serde_json::to_vec(&json!({"op": "read_task_state", "args": args}))
                .expect("the call writes"),
            values: Vec::new(),
        };
        let reply = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            futures::executor::block_on(attempt.run_wire(read, ClientFamily::Rust))
        }));
        let _test_ended = told
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .send(reply.is_ok());
    });
    let task = OneTask::with(ExecutionMode::SharedThread, ONE_SECOND, body).await;
    assert_eq!(
        task.run_once().await,
        End::failed(SeatEndCode::StuckChildKilled, "TASK_STUCK")
    );
    drop(open);
    let answered = tokio::task::spawn_blocking(move || call_ended.recv_timeout(WAIT))
        .await
        .expect("the wait ends")
        .expect("the body tells how its call ended");
    assert!(!answered, "the call of the body got a reply");
    task.close().await;
}

/// Gives the sent run `run` the stored options `{}`, which name no timeout.
async fn store_no_timeout(database: &TestDatabase, run: Uuid) {
    let changed = database
        .client()
        .execute(
            "UPDATE perennial.perennial_task_options o SET options = convert_to('{}', 'UTF8') \
             FROM perennial.perennial_task_runs t \
             WHERE t.id = $1 AND o.options_id = t.options_id",
            &[&run],
        )
        .await
        .expect("change the stored options");
    assert_eq!(changed, 1, "the run has its stored options");
}

/// The stored options of a shared async task hold no timeout: a worker runs no
/// body of it, and neither does the runtime.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_task_whose_stored_options_no_seat_can_use_ends_without_its_body() {
    let ran = Arc::new(AtomicBool::new(false));
    let seen = Arc::clone(&ran);
    let body = registered_async(AsyncBody(move || {
        seen.store(true, Ordering::SeqCst);
        async {}
    }));
    let task = OneTask::with(ExecutionMode::SharedAsync, LONG_TIMEOUT, body).await;
    let run = send_echo(&task.runtime, INPUT).await;
    store_no_timeout(&task.database, run).await;
    idle(&task.runtime).await;
    assert_eq!(
        end_of(&task.database, run).await,
        End::failed(SeatEndCode::BodyEnded, "TASK_RUN_RECORD_UNREADABLE")
    );
    assert!(!ran.load(Ordering::SeqCst), "no body ran");
    task.close().await;
}
