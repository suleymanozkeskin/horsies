//! Tests of the stop request that a workflow run gives to the inline step that
//! runs in its wake-up. Each test runs the engine on PostgreSQL.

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

use super::started_step_tests::{cancel, cancel_with};
use super::step_attempt_tests::{
    long_wake_up, runs_no_code, states_after_the_ending, step_end_hook, step_run_end, turn,
    StepRunEnd,
};
use super::tests::DurableFixture;
use super::*;
use crate::catalog::{AttemptEndedBy, EndingTaskPolicy, RunEndKind, SeatEndCode, WorkflowRunState};
use crate::worker::executor::child_host::{run_cancel_signal, CancelCause, RunStopRequest};
use crate::worker::executor::wake_up_host::WakeUpWorkBell;

/// What asks the run to stop while the body of its inline step runs.
#[derive(Debug, Clone, Copy)]
enum RunStop {
    /// An operator cancels the run, running tasks included, and the worker
    /// tells the wake-up that work came.
    Cancel,
    /// The deadline of the run passes. Nothing tells the wake-up.
    Deadline,
}

impl RunStop {
    async fn happens(self, fx: &DurableFixture, run: Uuid, work_came: &WakeUpWorkBell) {
        match self {
            Self::Cancel => {
                cancel(fx, run).await;
                work_came.ring();
            }
            Self::Deadline => {
                fx.db
                    .client()
                    .execute(
                        "UPDATE horsies.horsies_workflow_runs \
                         SET deadline = horsies.horsies_now() + interval '50 milliseconds' \
                         WHERE id = $1",
                        &[&run],
                    )
                    .await
                    .expect("the run gets a deadline");
            }
        }
    }

    const fn run_state(self) -> WorkflowRunState {
        match self {
            Self::Cancel => WorkflowRunState::Cancelled,
            Self::Deadline => WorkflowRunState::Expired,
        }
    }
}

/// The body of an inline step reads the stop of its run as a stop request. The
/// attempt and its step end cancelled by the ending when the body stopped, with
/// the end hook of the step. The function suspends, and the next wake-up ends the
/// run.
#[tokio::test]
async fn a_running_inline_step_gets_the_stop_request_of_its_run() {
    for stop in [RunStop::Cancel, RunStop::Deadline] {
        let fx = Arc::new(DurableFixture::new().await);
        let options = long_wake_up(&fx);
        let work_came = options.work_came.clone();
        let run = fx.start_parent(b"{}").await;
        let during = Arc::clone(&fx);
        let suspended = turn(&fx, &options, move |ctx| {
            Box::pin(async move {
                let input = b"{}".to_vec();
                let config = InlineStepConfig::default();
                let hooks = step_end_hook();
                let _step = ctx
                    .inline_step("work.inline", input, config, &hooks, move |_input| {
                        let (during, work_came) = (Arc::clone(&during), work_came.clone());
                        async move {
                            stop.happens(&during, run, &work_came).await;
                            let signal = run_cancel_signal().expect("the body runs in its attempt");
                            signal.cancelled().await;
                            let RunStopRequest::Requested { cause, .. } = signal.stop_request()
                            else {
                                panic!("the body sees no stop request");
                            };
                            assert_eq!(cause, CancelCause::WorkflowEnding);
                            Err(InlineStepBodyError::StopRequested)
                        }
                    })
                    .await?;
                panic!("the code after the step does not run in this wake-up")
            })
        })
        .await;
        assert!(
            matches!(suspended, Ok(DurableTurnOutcome::Suspend { .. })),
            "{stop:?}: {suspended:?}"
        );
        let of_the_step = step_run_end(&fx, run).await;
        let ended = turn(&fx, &options, runs_no_code).await;
        assert!(ended.is_ok(), "{stop:?}: {ended:?}");
        assert_eq!(
            of_the_step,
            Some(StepRunEnd {
                outcome: RunEndKind::Cancelled.to_db_code(),
                ended_by: AttemptEndedBy::WorkflowRunEnding.to_db_code(),
                final_attempt: Some(1),
                seat_end: Some(SeatEndCode::StoppedAtStopRequest.to_db_code()),
                error_code: Some(ERROR_CODE_CANCELLED_BY_WORKFLOW_ENDING.to_owned()),
            }),
            "{stop:?}"
        );
        assert_eq!(
            states_after_the_ending(&fx, run).await,
            (
                stop.run_state().to_db_code(),
                vec![DurableStepState::Cancelled.to_db_code()],
                1
            ),
            "{stop:?}: the run, its step and the end hook"
        );
    }
}

/// A cancel that lets the running tasks finish gives no stop request to the
/// inline step that runs: its result is recorded, and then the run ends.
#[tokio::test]
async fn a_cancel_that_lets_running_tasks_finish_leaves_the_inline_step_alone() {
    let fx = Arc::new(DurableFixture::new().await);
    let options = long_wake_up(&fx);
    let work_came = options.work_came.clone();
    let run = fx.start_parent(b"{}").await;
    let during = Arc::clone(&fx);
    let _first = turn(&fx, &options, move |ctx| {
        Box::pin(async move {
            let input = b"{}".to_vec();
            let config = InlineStepConfig::default();
            let _step = ctx
                .inline_step("work.inline", input, config, &[], move |_input| {
                    let (during, work_came) = (Arc::clone(&during), work_came.clone());
                    async move {
                        cancel_with(&during, run, EndingTaskPolicy::WaitingOrClaimedOnly).await;
                        work_came.ring();
                        // Longer than the first look that nothing asks for.
                        tokio::time::sleep(Duration::from_millis(1_500)).await;
                        let signal = run_cancel_signal().expect("the body runs in its attempt");
                        assert!(!matches!(
                            signal.stop_request(),
                            RunStopRequest::Requested { .. }
                        ));
                        Ok(b"\"done\"".to_vec())
                    }
                })
                .await?;
            Ok(DurableBodyResult::Completed(b"\"done\"".to_vec()))
        })
    })
    .await
    .expect("the turn runs");
    let end = step_run_end(&fx, run).await.expect("the step ended");
    assert_eq!(
        (end.outcome, end.final_attempt),
        (RunEndKind::Succeeded.to_db_code(), Some(1))
    );
}
