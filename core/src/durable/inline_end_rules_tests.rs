//! Tests of the rules by which an inline step ends: which stop starts another
//! attempt, what an output that the codec refuses does, and what the stop of
//! the worker does. Each test runs the engine on PostgreSQL.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;
use std::time::Duration;

use uuid::Uuid;

use super::step_run_read_tests::wait_once;
use super::tests::{flaky_retry_options, DurableFixture};
use super::*;
use crate::durable_test_support::step_attempts::{
    give_back, long_wake_up, turn, turn_of, WAKE_UP_LIMIT,
};
use crate::host::running_body::run_work::run_cancel_signal;
use perennial_core_model::catalog::{BuiltInCode, TaskRunStateCode};
use perennial_core_model::core::value_codec::{CodecContext, ValueCodec};
use perennial_core_store::broker::task_waits::TaskWaitOutcome;
use perennial_core_store::test_support::pass_time;

/// How long an inline body runs after a worker stop before returning its result.
const AFTER_STOP_WORK: Duration = Duration::from_millis(200);

/// Runs the next wake-up of the parent run, whose function runs one inline step
/// of `config` with the body `body` and returns its end: `"done"` or the error code.
async fn inline_turn<B, Fut>(
    fx: &DurableFixture,
    options: &DurableRunOptions,
    config: InlineStepConfig,
    body: B,
) -> DurableTurnOutcome
where
    B: Fn() -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = Result<Vec<u8>, InlineStepBodyError>> + Send + 'static,
{
    turn(fx, options, move |ctx| {
        Box::pin(async move {
            let input = b"{}".to_vec();
            let step = ctx
                .inline_step("work.inline", input, config, &[], |_input| body())
                .await?;
            let ended = match step {
                DurableStepOutcome::Succeeded(output) => output,
                DurableStepOutcome::Failed { error_code, .. } => {
                    format!("\"{error_code}\"").into_bytes()
                }
                other @ (DurableStepOutcome::Cancelled { .. }
                | DurableStepOutcome::KeptRunning { .. }) => panic!("the step ended {other:?}"),
            };
            Ok(DurableBodyResult::Completed(ended))
        })
    })
    .await
    .expect("the wake-up runs")
}

/// The attempts of the task run of the only step of `run`: the code and the
/// number of its end (`None` while it has no end), and the attempts that a
/// retry superseded.
#[derive(Debug, PartialEq, Eq)]
struct Attempts {
    end: Option<(Option<String>, Option<i16>)>,
    superseded: i64,
}

async fn attempts_of(fx: &DurableFixture, run: Uuid) -> Attempts {
    let rows = fx
        .db
        .client()
        .query(
            "SELECT e.task_run_id IS NOT NULL, c.code, e.final_attempt, \
                    (SELECT count(*) FROM perennial.perennial_task_run_superseded_attempts a \
                     WHERE a.task_run_id = r.id), \
                    r.id \
             FROM perennial.perennial_task_runs r \
             LEFT JOIN perennial.perennial_task_run_ends e ON e.task_run_id = r.id \
             LEFT JOIN perennial.perennial_error_codes c ON c.error_code_id = e.error_code_id \
             WHERE r.workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("read the attempts of the step");
    let [row] = rows.as_slice() else {
        let ids: Vec<Uuid> = rows.iter().map(|row| row.get(4)).collect();
        panic!(
            "the step of workflow run {run} has {} task runs in place of one: {ids:?}",
            rows.len()
        );
    };
    let has_end: bool = row.get(0);
    Attempts {
        end: has_end.then(|| (row.get(1), row.get(2))),
        superseded: row.get(3),
    }
}

/// A policy that retries `code` once, a minute later.
fn retries(code: &str) -> InlineStepConfig {
    let options = String::from_utf8(flaky_retry_options(1, 60))
        .expect("the options are text")
        .replace("FLAKY", code);
    InlineStepConfig {
        retry: StepRetry::from_stored_options(options.as_bytes()),
        ..InlineStepConfig::default()
    }
}

/// The time limit of the wake-up stops an inline step. Another attempt follows
/// only when the policy names the code of the stop.
#[tokio::test]
async fn a_stopped_inline_step_retries_only_the_codes_of_its_policy() {
    let stop_code = BuiltInCode::InlineStepStoppedByWakeUpTimeLimit.as_str();
    let ends = Attempts {
        end: Some((Some(stop_code.to_owned()), Some(1))),
        superseded: 0,
    };
    let retried = Attempts {
        end: None,
        superseded: 1,
    };
    for (named, expected) in [("FLAKY", ends), (stop_code, retried)] {
        let fx = DurableFixture::new().await;
        let options = long_wake_up(&fx);
        let run = fx.start_parent(b"{}").await;
        let body = || async {
            pass_time(WAKE_UP_LIMIT).await;
            std::future::pending::<Result<Vec<u8>, InlineStepBodyError>>().await
        };
        let stopped = inline_turn(&fx, &options, retries(named), body).await;
        assert!(
            matches!(stopped, DurableTurnOutcome::WakeUpTimeLimit { .. }),
            "{named}: {stopped:?}"
        );
        assert_eq!(attempts_of(&fx, run).await, expected, "the policy: {named}");
    }
}

/// The output that [`RefusingOneValue`] does not encode.
const REFUSED_OUTPUT: &[u8] = b"\"refused\"";

/// A codec that stores each value as it is, and raises for [`REFUSED_OUTPUT`].
struct RefusingOneValue;

impl ValueCodec for RefusingOneValue {
    fn encode(&self, data: &[u8], _context: &CodecContext) -> Vec<u8> {
        assert_ne!(data, REFUSED_OUTPUT, "the codec refuses the value");
        data.to_vec()
    }

    fn decode(&self, data: &[u8], _context: &CodecContext) -> Option<Vec<u8>> {
        Some(data.to_vec())
    }
}

/// The body of the step returned, and the codec refuses its output. The attempt
/// ends failed. Another attempt follows only when the policy names the code; else
/// the function gets the failure and goes on.
#[tokio::test]
async fn an_inline_output_that_the_codec_refuses_fails_its_step() {
    let code = BuiltInCode::ResultRefusedByValueCodec.as_str();
    let ends = Attempts {
        end: Some((Some(code.to_owned()), Some(1))),
        superseded: 0,
    };
    let retried = Attempts {
        end: None,
        superseded: 1,
    };
    for (named, expected, function_ends) in [("FLAKY", ends, true), (code, retried, false)] {
        let fx = DurableFixture::new().await;
        let options = DurableRunOptions {
            codec: Arc::new(RefusingOneValue),
            ..DurableRunOptions::for_test_url(fx.db.url())
        };
        let run = fx.start_parent(b"{}").await;

        let body = || async { Ok(REFUSED_OUTPUT.to_vec()) };
        let ended = inline_turn(&fx, &options, retries(named), body).await;

        assert_eq!(
            matches!(ended, DurableTurnOutcome::Completed { .. }),
            function_ends,
            "the policy: {named}: {ended:?}"
        );
        assert_eq!(attempts_of(&fx, run).await, expected, "the policy: {named}");
    }
}

/// The worker stops while the body of an inline step runs. The body reads the
/// stop request, goes on, and its result is the end of the step.
#[tokio::test]
async fn an_inline_body_that_goes_on_after_a_worker_stop_ends_its_step() {
    let fx = DurableFixture::new().await;
    let options = long_wake_up(&fx);
    let stop = options.cancel.clone();
    let run = fx.start_parent(b"{}").await;

    let body = move || {
        stop.cancel();
        async {
            let signal = run_cancel_signal().expect("the body runs in its attempt");
            signal.cancelled().await;
            tokio::time::sleep(AFTER_STOP_WORK).await;
            Ok(b"\"done\"".to_vec())
        }
    };
    let ended = inline_turn(&fx, &options, InlineStepConfig::default(), body).await;

    assert!(
        matches!(ended, DurableTurnOutcome::Completed { .. }),
        "{ended:?}"
    );
    assert_eq!(
        attempts_of(&fx, run).await,
        Attempts {
            end: Some((None, Some(1))),
            superseded: 0,
        }
    );
}

/// The body answers the stop of its worker with its own stop. The attempt is
/// given back: it has no end and counts as no attempt, a read shows the run
/// waiting, and the next wake-up runs the same attempt.
#[tokio::test]
async fn an_inline_body_that_stops_at_a_worker_stop_runs_again_in_the_next_wake_up() {
    let fx = DurableFixture::new().await;
    let options = long_wake_up(&fx);
    let stop = options.cancel.clone();
    let run = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let stopped = turn_of(&fx, &begun, &options, move |ctx| {
        Box::pin(async move {
            let input = b"{}".to_vec();
            let config = InlineStepConfig::default();
            let _step = ctx
                .inline_step("work.inline", input, config, &[], move |_input| {
                    stop.cancel();
                    async {
                        let signal = run_cancel_signal().expect("the body runs in its attempt");
                        signal.cancelled().await;
                        Err(InlineStepBodyError::StopRequested)
                    }
                })
                .await?;
            Ok(DurableBodyResult::Completed(b"\"done\"".to_vec()))
        })
    })
    .await;
    assert!(
        matches!(stopped, Ok(DurableTurnOutcome::WakeUpTimeLimit { .. })),
        "{stopped:?}"
    );
    let given_back = Attempts {
        end: None,
        superseded: 0,
    };
    assert_eq!(attempts_of(&fx, run).await, given_back);
    let task_run: Uuid = fx
        .db
        .client()
        .query_one(
            "SELECT id FROM perennial.perennial_task_runs WHERE workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("the task run of the step")
        .get(0);
    let read = wait_once(&fx.pool, task_run, Some("work.inline")).await;
    assert_eq!(
        read,
        TaskWaitOutcome::TimedOut {
            task_run_id: task_run,
            last_state: TaskRunStateCode::Waiting,
        }
    );

    give_back(&fx, &begun).await;
    let body = || async { Ok(b"\"done\"".to_vec()) };
    let next = inline_turn(&fx, &long_wake_up(&fx), InlineStepConfig::default(), body).await;
    assert!(
        matches!(next, DurableTurnOutcome::Completed { .. }),
        "{next:?}"
    );
    assert_eq!(
        attempts_of(&fx, run).await,
        Attempts {
            end: Some((None, Some(1))),
            superseded: 0,
        }
    );
}
