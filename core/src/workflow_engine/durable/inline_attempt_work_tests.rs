//! Tests of the work of an inline step attempt: its body, the work that the
//! body started, and the code of a host program, which the drop of the body
//! does not end. A timed-out body has the cancel grace of its task, no attempt
//! starts beside the work of the attempt before it, and a wake-up does not end
//! while a stopped step of it runs. Each test runs the engine's production path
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

use super::step_attempt_tests::{
    assert_timeout_recorded, long_wake_up, store_inline_task_options, turn,
};
use super::tests::DurableFixture;
use super::*;
use crate::test_support::pass_time;
use crate::worker::executor::child_host::{
    current_run, run_cancel_signal, run_cancel_state, spawn_in_run, CancelCause, HostWork,
    RunCancelState,
};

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

/// A body ended and no attempt follows: its end does not wait for host code
/// that never stops, so that code does not cost the result of the attempt.
#[tokio::test]
async fn the_last_attempt_of_an_inline_step_keeps_its_end_beside_host_code_that_does_not_stop() {
    for result in [Ok(b"\"done\"".to_vec()), Err(failure_with("NOT_RETRIED"))] {
        let fx = DurableFixture::new().await;
        let _run = fx.start_parent(b"{}").await;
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
        let outcome = tokio::time::timeout(WAKE_UP_ENDS_WITHIN, step).await;
        assert!(
            matches!(outcome, Ok(Ok(DurableTurnOutcome::Completed { .. }))),
            "{result:?}: {outcome:?}"
        );
        drop(endless);
    }
}

/// A wake-up is stopped in its inline step, whose host code does not stop: the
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
                        std::future::pending::<Result<Vec<u8>, InlineStepBodyError>>().await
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
