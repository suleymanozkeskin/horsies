//! Tests of the work of an inline step attempt: its body, the work that the
//! body started, and the code of a host program, which the drop of the body
//! does not end. A timed-out body has the cancel grace of its task. The end of a
//! body that ended by itself is written beside the code that it left. No attempt
//! starts beside the work of the attempt before it, and a wake-up is not over
//! while code of its steps runs. Each test runs the engine's production path
//! (`run_durable_wake_up`) on PostgreSQL.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use uuid::Uuid;

use super::tests::DurableFixture;
use super::*;
use crate::durable_test_support::step_attempts::{
    assert_timeout_recorded, long_wake_up, store_inline_task_options, turn,
};
use crate::host::running_body::run_work::{
    current_run, run_cancel_signal, run_cancel_state, spawn_in_run, CancelCause, HostWork,
    RunCancelState,
};
use perennial_core_model::catalog::WorkflowRunState;
use perennial_core_store::test_support::pass_time;

/// The timeout of an attempt whose body does not end.
const ATTEMPT_TIMEOUT: Duration = Duration::from_millis(50);

/// The bound of a wake-up that must end: a defect shows as a failed test, not
/// as a test that never ends.
const WAKE_UP_ENDS_WITHIN: Duration = Duration::from_secs(60);

/// The cancel grace of the task whose timed-out body sees its stop request:
/// more than a loaded test runner needs for the end of that body.
const CANCEL_GRACE: Duration = Duration::from_secs(30);

/// How long a wake-up that must not end is watched after its stop.
const WATCHED_AFTER_THE_STOP: Duration = Duration::from_secs(1);

/// How long host code goes on that a body left, also after a cancel: longer than
/// the retry delay of [`RETRIED_ONCE`].
const HOST_CODE_GOES_ON: Duration = Duration::from_secs(2);

/// Stored options that retry a timeout and the code `FLAKY` once, one second
/// later.
const RETRIED_ONCE: &[u8] = br#"{"retry_policy":{"max_retries":1,"intervals_micros":[1000000],"backoff_strategy":"fixed","jitter_percent":0,"max_delay_micros":null,"retry_for":["TASK_TIMEOUT","FLAKY"]}}"#;

/// Shows that a piece of code runs: the flag is set while this value lives.
struct Running(Arc<AtomicBool>);

impl Running {
    fn start(runs: &Arc<AtomicBool>) -> Self {
        runs.store(true, Ordering::SeqCst);
        Self(Arc::clone(runs))
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        self.0.store(false, Ordering::SeqCst);
    }
}

/// A piece of code of a host program that belongs to the current attempt.
fn host_code() -> HostWork {
    current_run()
        .expect("the body runs in its attempt")
        .register_host_work("host code")
        .expect("the attempt takes work")
}

/// Starts host code of the current attempt that catches its first cancel and
/// goes on, and ends at the second one.
fn start_host_code_that_catches_one_cancel(runs: &Arc<AtomicBool>) {
    let piece = host_code();
    let running = Running::start(runs);
    let _code = tokio::spawn(async move {
        let _rounds = piece.stop_round_after(1).await;
        drop(running);
        piece.end();
    });
}

/// How an attempt ends that another attempt follows.
#[derive(Debug, Clone, Copy)]
enum RetriedEnd {
    PassesItsTimeout,
    Fails,
}

impl RetriedEnd {
    async fn of_body(self) -> Result<Vec<u8>, InlineStepBodyError> {
        match self {
            Self::PassesItsTimeout => std::future::pending().await,
            Self::Fails => Err(failure_with("FLAKY")),
        }
    }
}

fn failure_with(error_code: &str) -> InlineStepBodyError {
    InlineStepBodyError::Declared {
        error_code: error_code.to_owned(),
        error_message: None,
        error_data: None,
        retryable: true,
    }
}

/// Runs a wake-up whose inline step starts host code and ends its first
/// attempt by `end`. Gives whether the host code still ran when the wake-up
/// ended with the next attempt scheduled.
async fn host_code_runs_beside_the_next_attempt(end: RetriedEnd) -> bool {
    let fx = DurableFixture::new().await;
    let _run = fx.start_parent(b"{}").await;
    let runs = Arc::new(AtomicBool::new(false));
    let host_runs = Arc::clone(&runs);
    let outcome = turn(&fx, &long_wake_up(&fx), move |ctx| {
        Box::pin(async move {
            let config = InlineStepConfig {
                retry: StepRetry::from_stored_options(RETRIED_ONCE),
                attempt_timeout: Some(ATTEMPT_TIMEOUT),
                ..InlineStepConfig::default()
            };
            let input = b"{}".to_vec();
            let _ended = ctx
                .inline_step("work.inline", input, config, &[], move |_input| {
                    let runs = Arc::clone(&host_runs);
                    async move {
                        start_host_code_that_catches_one_cancel(&runs);
                        end.of_body().await
                    }
                })
                .await?;
            Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
        })
    })
    .await;
    assert!(
        matches!(
            outcome,
            Ok(DurableTurnOutcome::Suspend {
                next_due_at: Some(_),
                ..
            })
        ),
        "{end:?}: the function waits for the next attempt: {outcome:?}"
    );
    runs.load(Ordering::SeqCst)
}

/// An attempt passes its timeout, and its host code goes on after the first
/// cancel: the next attempt is scheduled when that code ended.
#[tokio::test]
async fn the_attempt_after_a_timeout_does_not_start_beside_the_host_code_of_the_timed_out_one() {
    assert!(
        !host_code_runs_beside_the_next_attempt(RetriedEnd::PassesItsTimeout).await,
        "the next attempt can start while the host code of the timed-out one runs"
    );
}

/// The body of an attempt fails and leaves host code, which goes on after the
/// first cancel: the next attempt is scheduled when that code ended.
#[tokio::test]
async fn the_attempt_after_a_failure_does_not_start_beside_the_host_code_of_the_failed_one() {
    assert!(
        !host_code_runs_beside_the_next_attempt(RetriedEnd::Fails).await,
        "the next attempt can start while the host code of the failed one runs"
    );
}

/// Runs a wake-up whose inline step runs `body` with [`ATTEMPT_TIMEOUT`] and
/// [`CANCEL_GRACE`], and asserts that the step ended with its timeout.
async fn assert_timeout_of<B, Fut>(body: B)
where
    B: Fn() -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = Result<Vec<u8>, InlineStepBodyError>> + Send + 'static,
{
    let fx = DurableFixture::new().await;
    let grace_micros = CANCEL_GRACE.as_micros();
    let options = format!(r#"{{"execution":"SHARED_ASYNC","cancel_grace_micros":{grace_micros}}}"#);
    store_inline_task_options(&fx, options.as_bytes()).await;
    let run = fx.start_parent(b"{}").await;
    let wake_up = long_wake_up(&fx);
    let step = turn(&fx, &wake_up, move |ctx| {
        Box::pin(async move {
            let config = InlineStepConfig {
                attempt_timeout: Some(ATTEMPT_TIMEOUT),
                ..InlineStepConfig::default()
            };
            let input = b"{}".to_vec();
            let _timed_out = ctx
                .inline_step("work.inline", input, config, &[], |_input| body())
                .await?;
            Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
        })
    });
    let outcome = tokio::time::timeout(WAKE_UP_ENDS_WITHIN, step)
        .await
        .expect("the wake-up ends");
    assert_timeout_recorded(&fx, run, &outcome).await;
}

/// An inline body reads the stop request of its timeout and returns within its
/// cancel grace, as the body of a task run can: it ends by its own return, and
/// the step ends with the timeout.
#[tokio::test]
async fn a_timed_out_inline_body_that_reads_its_stop_request_ends_by_its_own_return() {
    let read_at_its_return: Arc<Mutex<Option<RunCancelState>>> = Arc::new(Mutex::new(None));
    let note = Arc::clone(&read_at_its_return);
    assert_timeout_of(move || {
        let note = Arc::clone(&note);
        async move {
            let stop_request = run_cancel_signal().expect("the body runs in its attempt");
            stop_request.cancelled().await;
            tokio::time::sleep(ATTEMPT_TIMEOUT).await;
            *note.lock().expect("the note") = Some(run_cancel_state());
            Ok(b"\"late\"".to_vec())
        }
    })
    .await;
    assert_eq!(
        *read_at_its_return.lock().expect("the note"),
        Some(RunCancelState::Requested {
            cause: CancelCause::Deadline
        }),
        "the body was dropped before it returned"
    );
}

/// An inline body goes on after its timeout and never ends: it runs for its
/// cancel grace, and is then dropped. The step ends with the timeout.
#[tokio::test]
async fn a_timed_out_inline_body_that_goes_on_is_dropped_after_its_cancel_grace() {
    const LAST_SECOND: Duration = Duration::from_secs(1);
    let runs = Arc::new(AtomicBool::new(false));
    let ran_up_to_the_last_second = Arc::new(AtomicBool::new(false));
    let (body_runs, note) = (Arc::clone(&runs), Arc::clone(&ran_up_to_the_last_second));
    assert_timeout_of(move || {
        let (running, note) = (Running::start(&body_runs), Arc::clone(&note));
        async move {
            let _running = running;
            let stop_request = run_cancel_signal().expect("the body runs in its attempt");
            stop_request.cancelled().await;
            pass_time(CANCEL_GRACE - LAST_SECOND).await;
            note.store(true, Ordering::SeqCst);
            pass_time(LAST_SECOND * 2).await;
            std::future::pending::<Result<Vec<u8>, InlineStepBodyError>>().await
        }
    })
    .await;
    assert!(
        ran_up_to_the_last_second.load(Ordering::SeqCst),
        "the body was dropped before its cancel grace passed"
    );
    assert!(!runs.load(Ordering::SeqCst), "the body is dropped");
}

/// The work that a body started with `spawn_in_run` goes with the body at a
/// stop.
#[tokio::test]
async fn a_timed_out_inline_body_takes_its_work_with_it() {
    let fx = DurableFixture::new().await;
    let _run = fx.start_parent(b"{}").await;
    let runs = Arc::new(AtomicBool::new(false));
    let work_runs = Arc::clone(&runs);
    let outcome = turn(&fx, &long_wake_up(&fx), move |ctx| {
        Box::pin(async move {
            let config = InlineStepConfig {
                attempt_timeout: Some(ATTEMPT_TIMEOUT),
                ..InlineStepConfig::default()
            };
            let input = b"{}".to_vec();
            let _timed_out = ctx
                .inline_step("work.inline", input, config, &[], move |_input| {
                    let running = Running::start(&work_runs);
                    async move {
                        let _work = spawn_in_run("part of the body", async move {
                            let _running = running;
                            std::future::pending::<()>().await;
                        })
                        .expect("the attempt takes work");
                        std::future::pending::<Result<Vec<u8>, InlineStepBodyError>>().await
                    }
                })
                .await?;
            Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
        })
    })
    .await;
    assert!(
        matches!(outcome, Ok(DurableTurnOutcome::Completed { .. })),
        "the function receives the timeout of its step and goes on: {outcome:?}"
    );
    assert!(
        !runs.load(Ordering::SeqCst),
        "the work of the timed-out attempt runs on after its step ended"
    );
}

/// Waits until the run `run` is completed in the database.
async fn run_is_completed(fx: &DurableFixture, run: Uuid) {
    let completed = WorkflowRunState::Completed.to_db_code();
    while fx.read_run_state_and_quarantine(run).await.0 != completed {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// A body ended by itself, and no attempt follows: the end of the step and the
/// end of the run are written beside host code that never stops, so that code
/// does not cost the result. The wake-up is over when the code ended.
#[tokio::test]
async fn an_inline_step_and_its_run_end_beside_host_code_that_does_not_stop() {
    for result in [Ok(b"\"done\"".to_vec()), Err(failure_with("NOT_RETRIED"))] {
        let fx = DurableFixture::new().await;
        let run = fx.start_parent(b"{}").await;
        let options = long_wake_up(&fx);
        let endless: Arc<Mutex<Vec<HostWork>>> = Arc::new(Mutex::new(Vec::new()));
        let (kept, ended) = (Arc::clone(&endless), result.clone());
        let step = turn(&fx, &options, move |ctx| {
            Box::pin(async move {
                let config = InlineStepConfig::default();
                let input = b"{}".to_vec();
                let _ended = ctx
                    .inline_step("work.inline", input, config, &[], move |_input| {
                        let (kept, ended) = (Arc::clone(&kept), ended.clone());
                        async move {
                            kept.lock().expect("the host code").push(host_code());
                            ended
                        }
                    })
                    .await?;
                Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
            })
        });
        tokio::pin!(step);
        let completes = tokio::time::timeout(WAKE_UP_ENDS_WITHIN, run_is_completed(&fx, run));
        tokio::select! {
            early = &mut step => {
                panic!("{result:?}: the wake-up is over while its host code runs: {early:?}")
            }
            completed = completes => completed.expect("the run completes beside the host code"),
        }
        endless.lock().expect("the host code").clear();
        let outcome = tokio::time::timeout(WAKE_UP_ENDS_WITHIN, step).await;
        assert!(
            matches!(outcome, Ok(Ok(DurableTurnOutcome::Completed { .. }))),
            "{result:?}: {outcome:?}"
        );
    }
}

/// What the database says of the only inline step of a run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct StepNow {
    step_is_ended: bool,
    /// The attempts that ended and that another attempt follows.
    superseded_attempts: i64,
    /// Whether the wake-up holds its claim.
    is_claimed: bool,
}

impl StepNow {
    async fn read(url: &str, run: Uuid) -> Self {
        let client = perennial_core_store::test_support::connect(url).await;
        let row = client
            .query_one(
                "SELECT EXISTS (SELECT 1 FROM perennial.perennial_workflow_run_steps s \
                                WHERE s.workflow_run_id = $1 AND s.step_seq = 1 \
                                  AND s.ended_at IS NOT NULL), \
                     (SELECT count(*) FROM perennial.perennial_task_run_superseded_attempts a \
                      JOIN perennial.perennial_task_runs t ON t.id = a.task_run_id \
                      WHERE t.workflow_run_id = $1), \
                     EXISTS (SELECT 1 FROM perennial.perennial_wake_up_queue q \
                             WHERE q.workflow_run_id = $1 AND q.state = 2)",
                &[&run],
            )
            .await
            .expect("read the step");
        Self {
            step_is_ended: row.get(0),
            superseded_attempts: row.get(1),
            is_claimed: row.get(2),
        }
    }
}

/// Runs a wake-up whose inline step ends its first attempt by itself with
/// `result` and leaves host code, and whose function then runs a queued step.
/// The code goes on for [`HOST_CODE_GOES_ON`]. Gives what the database said when
/// the code ended, and the end of the wake-up.
async fn suspend_after_a_step_that_leaves_code(
    fx: &DurableFixture,
    run: Uuid,
    result: Result<Vec<u8>, InlineStepBodyError>,
) -> (Option<StepNow>, Result<DurableTurnOutcome, BrokerError>) {
    let at_its_end = Arc::new(Mutex::new(None));
    let (note, url) = (Arc::clone(&at_its_end), fx.db.url().to_owned());
    let outcome = turn(fx, &long_wake_up(fx), move |ctx| {
        Box::pin(async move {
            let config = InlineStepConfig {
                retry: StepRetry::from_stored_options(RETRIED_ONCE),
                ..InlineStepConfig::default()
            };
            let input = b"{}".to_vec();
            let _ended = ctx
                .inline_step("work.inline", input, config, &[], move |_input| {
                    let (note, url, result) = (Arc::clone(&note), url.clone(), result.clone());
                    async move {
                        let piece = host_code();
                        let _code = tokio::spawn(async move {
                            tokio::time::sleep(HOST_CODE_GOES_ON).await;
                            let now = StepNow::read(&url, run).await;
                            *note.lock().expect("the note") = Some(now);
                            piece.end();
                        });
                        result
                    }
                })
                .await?;
            let echo = DurableTaskRequest::new("work.echo", b"1".to_vec());
            let _outcome = ctx.run_task(echo).await?;
            Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
        })
    })
    .await;
    let noted = *at_its_end.lock().expect("the note");
    (noted, outcome)
}

/// An inline step succeeds and leaves host code, and the function suspends: the
/// step has its end beside that code, and the wake-up holds its claim until the
/// code ended.
#[tokio::test]
async fn a_suspend_is_written_after_the_host_code_that_an_inline_step_left() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let done = Ok(b"\"done\"".to_vec());
    let (at_the_end_of_the_code, outcome) =
        suspend_after_a_step_that_leaves_code(&fx, run, done).await;
    assert!(
        matches!(outcome, Ok(DurableTurnOutcome::Suspend { .. })),
        "{outcome:?}"
    );
    assert_eq!(
        at_the_end_of_the_code,
        Some(StepNow {
            step_is_ended: true,
            superseded_attempts: 0,
            is_claimed: true,
        })
    );
}

/// An attempt fails and leaves host code, and another attempt follows. The end of
/// the attempt is written beside that code, so the retry delay counts from it.
/// The wake-up holds its claim until the code ended: the next attempt starts at
/// the later of the two.
#[tokio::test]
async fn the_retry_delay_of_an_inline_attempt_counts_beside_the_host_code_that_it_left() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let failed = Err(failure_with("FLAKY"));
    let (at_the_end_of_the_code, outcome) =
        suspend_after_a_step_that_leaves_code(&fx, run, failed).await;
    let Ok(DurableTurnOutcome::Suspend {
        next_due_at: Some(next_due_at),
        ..
    }) = outcome
    else {
        panic!("the function waits for the next attempt: {outcome:?}")
    };
    assert_eq!(
        at_the_end_of_the_code,
        Some(StepNow {
            step_is_ended: false,
            superseded_attempts: 1,
            is_claimed: true,
        })
    );
    let row = fx
        .db
        .client()
        .query_one(
            "SELECT a.ended_at, a.retry_due_at \
             FROM perennial.perennial_task_run_superseded_attempts a \
             JOIN perennial.perennial_task_runs t ON t.id = a.task_run_id \
             WHERE t.workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("read the failed attempt");
    let (ended_at, retry_due_at): (DateTime<Utc>, DateTime<Utc>) = (row.get(0), row.get(1));
    assert_eq!(retry_due_at - ended_at, chrono::TimeDelta::seconds(1));
    assert_eq!(next_due_at, retry_due_at);
}

/// An inline body stops for the stop of its worker, and its host code does not: the
/// wake-up gives no end while that code runs, so its host finds it stuck and
/// no other wake-up of the run starts. When the code ends, the wake-up ends.
#[tokio::test]
async fn a_stopped_wake_up_does_not_end_while_the_host_code_of_its_inline_step_runs() {
    let fx = DurableFixture::new().await;
    let _run = fx.start_parent(b"{}").await;
    let options = long_wake_up(&fx);
    let stop = options.cancel.clone();
    let endless: Arc<Mutex<Vec<HostWork>>> = Arc::new(Mutex::new(Vec::new()));
    let kept = Arc::clone(&endless);
    let stopped = turn(&fx, &options, move |ctx| {
        Box::pin(async move {
            let config = InlineStepConfig::default();
            let input = b"{}".to_vec();
            let _stopped = ctx
                .inline_step("work.inline", input, config, &[], move |_input| {
                    let (kept, stop) = (Arc::clone(&kept), stop.clone());
                    async move {
                        kept.lock().expect("the host code").push(host_code());
                        stop.cancel();
                        let signal = run_cancel_signal().expect("the body runs in its attempt");
                        signal.cancelled().await;
                        Err::<Vec<u8>, _>(InlineStepBodyError::StopRequested)
                    }
                })
                .await?;
            Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
        })
    });
    tokio::pin!(stopped);

    let early = tokio::time::timeout(WATCHED_AFTER_THE_STOP, &mut stopped).await;
    let stopped_in_the_step = !endless.lock().expect("the host code").is_empty();
    assert!(
        early.is_err(),
        "the wake-up ended while the host code of its step ran: {early:?}"
    );
    assert!(stopped_in_the_step, "the wake-up reached its inline step");
    endless.lock().expect("the host code").clear();
    let outcome = tokio::time::timeout(WAKE_UP_ENDS_WITHIN, stopped).await;
    assert!(
        matches!(outcome, Ok(Ok(DurableTurnOutcome::WakeUpTimeLimit { .. }))),
        "{outcome:?}"
    );
}
