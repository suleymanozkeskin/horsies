//! The end of an inline attempt that its wake-up left in flight, by the cause
//! in the record of that wake-up: a failed database call and a time limit
//! inside a database call end the attempt with a code each, and a retry policy
//! names each code on its own. Each test runs the engine's production path
//! (`run_durable_wake_up`) on PostgreSQL.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;

use tokio::sync::oneshot;
use uuid::Uuid;

use super::tests::{flaky_retry_options, DurableFixture};
use super::*;
use crate::durable::wake_up::{
    record_wake_up_crash_or_quarantine, EngineStopCause, WakeUpCrashRecordRequest,
    WakeUpFailureKind,
};
use crate::durable_test_support::step_attempts::turn_of;
use perennial_core_model::catalog::{AttemptEndedBy, BuiltInCode, SeatEndCode};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::test_support::broken_rows::{breach_text, change_one_row, lift_checks};
use perennial_core_store::workflow_engine::unbegun_wake_up::{StepsRecorded, WakeUpReleaseOutcome};

/// Why the wake-up of the attempt ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Cause {
    FailedDatabaseCall,
    TimeLimitInDatabaseCall,
}

impl Cause {
    const ALL: [Self; 2] = [Self::FailedDatabaseCall, Self::TimeLimitInDatabaseCall];

    /// The end of the wake-up by this cause.
    fn of_the_wake_up(self) -> WakeUpFailureKind {
        let steps_recorded = StepsRecorded::CountFromJournal;
        match self {
            Self::FailedDatabaseCall => WakeUpFailureKind::EngineStopped {
                cause: EngineStopCause::DatabaseCallFailed,
                steps_recorded,
            },
            Self::TimeLimitInDatabaseCall => WakeUpFailureKind::UnblamedSeatEnd {
                ended_how: SeatEndCode::TimeLimitInDatabaseCall,
                exit: None,
                steps_recorded,
                next_due_at: None,
                next_route_id: None,
            },
        }
    }

    /// The error code of the attempt that the wake-up left.
    const fn code_of_the_attempt(self) -> BuiltInCode {
        match self {
            Self::FailedDatabaseCall => BuiltInCode::InlineStepStoppedByDatabaseFailure,
            Self::TimeLimitInDatabaseCall => BuiltInCode::InlineStepStoppedByWakeUpTimeLimit,
        }
    }

    /// The seat end of the attempt that the wake-up left.
    const fn seat_end_of_the_attempt(self) -> SeatEndCode {
        match self {
            Self::FailedDatabaseCall => SeatEndCode::InlineStepStoppedByDatabaseFailure,
            Self::TimeLimitInDatabaseCall => SeatEndCode::InlineStepStoppedByWakeUpTimeLimit,
        }
    }
}

/// What follows the first attempt of a step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Follows {
    AnotherAttempt,
    TheEndOfTheStep,
}

/// The first attempt of the only step of a run, as its row records it.
#[derive(Debug, PartialEq, Eq)]
struct FirstAttempt {
    follows: Follows,
    seat_end: i16,
    error_code: String,
    ended_by: i16,
}

impl FirstAttempt {
    /// The attempt that a wake-up ended by `cause` left, and that the next
    /// wake-up recorded.
    fn left_by(cause: Cause, follows: Follows) -> Self {
        Self {
            follows,
            seat_end: cause.seat_end_of_the_attempt().to_db_code(),
            error_code: cause.code_of_the_attempt().as_str().to_owned(),
            ended_by: AttemptEndedBy::Recovery.to_db_code(),
        }
    }

    async fn read(fx: &DurableFixture, run: Uuid) -> Self {
        let row = fx
            .db
            .client()
            .query_one(
                "SELECT a.superseded, a.ended_how, c.code, a.ended_by FROM ( \
                     SELECT s.task_run_id, true AS superseded, s.ended_how, s.ended_by, \
                            s.error_code_id \
                     FROM perennial.perennial_task_run_superseded_attempts s WHERE s.attempt = 1 \
                     UNION ALL \
                     SELECT e.task_run_id, false, e.ended_how, e.ended_by, e.error_code_id \
                     FROM perennial.perennial_task_run_ends e WHERE e.final_attempt = 1) a \
                 JOIN perennial.perennial_task_runs r ON r.id = a.task_run_id \
                 JOIN perennial.perennial_error_codes c ON c.error_code_id = a.error_code_id \
                 WHERE r.workflow_run_id = $1",
                &[&run],
            )
            .await
            .expect("the first attempt of the step has its end");
        Self {
            follows: match row.get::<_, bool>(0) {
                true => Follows::AnotherAttempt,
                false => Follows::TheEndOfTheStep,
            },
            seat_end: row.get(1),
            error_code: row.get(2),
            ended_by: row.get(3),
        }
    }
}

/// Stores the retry policy of `work.inline`: one retry, a minute later, of
/// `code` only. Gives the policy.
async fn store_a_retry_of(fx: &DurableFixture, code: BuiltInCode) -> StepRetry {
    let options = String::from_utf8(flaky_retry_options(1, 60))
        .expect("the options are text")
        .replace("FLAKY", code.as_str())
        .into_bytes();
    let stored = fx
        .db
        .client()
        .execute(
            "UPDATE perennial.perennial_task_options o SET options = $1 \
             FROM perennial.perennial_task_names n \
             WHERE n.name = 'work.inline' AND o.options_id = n.options_id",
            &[&options],
        )
        .await
        .expect("store the policy");
    assert_eq!(stored, 1);
    StepRetry::from_stored_options(&options)
}

/// Runs the due wake-up into the body of its inline step and ends the wake-up
/// there by `cause`: the attempt has no end, and the run is due again.
pub(super) async fn leave_the_attempt(fx: &DurableFixture, retry: StepRetry, cause: Cause) {
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let options = DurableRunOptions::for_test_url(fx.db.url());
    let (reached, in_the_body) = oneshot::channel();
    let mut reached = Some(reached);
    let wake_up = Box::pin(run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &begun,
        &options,
        move |ctx| {
            Box::pin(async move {
                let config = InlineStepConfig {
                    retry,
                    ..InlineStepConfig::default()
                };
                let _outcome = ctx
                    .inline_step("work.inline", b"{}".to_vec(), config, &[], move |_input| {
                        if let Some(reached) = reached.take() {
                            reached.send(()).expect("the test waits for the body");
                        }
                        std::future::pending()
                    })
                    .await?;
                Ok(DurableBodyResult::Completed(b"null".to_vec()))
            })
        },
    ));
    tokio::select! {
        ended = wake_up => panic!("the wake-up ended in its inline step: {ended:?}"),
        reached = in_the_body => reached.expect("the body of the inline step runs"),
    }
    let end = WakeUpCrashRecordRequest {
        workflow_run_id: begun.workflow_run_id,
        retention_class_id: begun.retention_class_id,
        worker_id: begun.worker_id,
        claim_generation: begun.claim_generation,
        crash_limit: 1,
        failure: cause.of_the_wake_up(),
    };
    let released = record_wake_up_crash_or_quarantine(&fx.pool, StatementLog::Off, &end)
        .await
        .expect("the end of the wake-up is written");
    assert_eq!(released, WakeUpReleaseOutcome::Released);
}

/// Runs the next wake-up. An attempt that starts in it succeeds. Gives what
/// the function read of its step; `None` when the step has no end yet.
async fn read_in_the_next_wake_up(
    fx: &DurableFixture,
    retry: StepRetry,
) -> Option<DurableStepOutcome> {
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let options = DurableRunOptions::for_test_url(fx.db.url());
    let (read, was_read) = oneshot::channel();
    let _report = Box::pin(run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &begun,
        &options,
        move |ctx| {
            Box::pin(async move {
                let config = InlineStepConfig {
                    retry,
                    ..InlineStepConfig::default()
                };
                let outcome = ctx
                    .inline_step("work.inline", b"{}".to_vec(), config, &[], |_input| {
                        std::future::ready(Ok(b"\"again\"".to_vec()))
                    })
                    .await?;
                read.send(outcome)
                    .expect("the test waits for what the function read");
                Ok(DurableBodyResult::Completed(b"null".to_vec()))
            })
        },
    ))
    .await
    .expect("the next wake-up ends");
    was_read.await.ok()
}

/// The next wake-up ends the attempt, and the function reads the code of the
/// cause.
#[tokio::test]
async fn an_inline_attempt_that_its_wake_up_left_ends_with_the_cause_of_that_wake_up() {
    let fx = DurableFixture::new().await;
    for cause in Cause::ALL {
        let run = fx.start_parent(b"{}").await;
        leave_the_attempt(&fx, StepRetry::NoRetry, cause).await;

        let read = read_in_the_next_wake_up(&fx, StepRetry::NoRetry).await;

        assert_eq!(
            FirstAttempt::read(&fx, run).await,
            FirstAttempt::left_by(cause, Follows::TheEndOfTheStep)
        );
        let code = cause.code_of_the_attempt().as_str();
        assert!(
            matches!(&read, Some(DurableStepOutcome::Failed { error_code, .. }) if error_code == code),
            "{cause:?}: {read:?}"
        );
    }
    let _events =
        perennial_core_store::feed::support::assert_pending_events_known(fx.db.url()).await;
}

/// The two codes are retried by one rule: another attempt follows only when
/// the policy of the step names the code of the attempt.
#[tokio::test]
async fn a_retry_policy_names_a_failed_database_call_and_a_time_limit_each_by_its_own_code() {
    let fx = DurableFixture::new().await;
    for cause in Cause::ALL {
        for named in Cause::ALL {
            let retry = store_a_retry_of(&fx, named.code_of_the_attempt()).await;
            let run = fx.start_parent(b"{}").await;
            leave_the_attempt(&fx, retry.clone(), cause).await;

            let _read = read_in_the_next_wake_up(&fx, retry).await;

            let follows = match cause == named {
                true => Follows::AnotherAttempt,
                false => Follows::TheEndOfTheStep,
            };
            assert_eq!(
                FirstAttempt::read(&fx, run).await,
                FirstAttempt::left_by(cause, follows),
                "the wake-up ended by {cause:?}, and the policy names {named:?}"
            );
        }
    }
    let _events =
        perennial_core_store::feed::support::assert_pending_events_known(fx.db.url()).await;
}

/// The record of the wake-up that left the attempt has a seat end that no build
/// writes, so the attempt has no cause: the next wake-up stops with the record.
#[tokio::test]
async fn an_attempt_left_by_a_wake_up_with_a_broken_record_stops_the_next_wake_up_with_the_record()
{
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    leave_the_attempt(&fx, StepRetry::NoRetry, Cause::FailedDatabaseCall).await;
    let client = fx.db.client();
    let left_by: i64 = client
        .query_one(
            "SELECT wake_up_generation FROM perennial.perennial_workflow_run_wake_ups \
             WHERE workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("the wake-up that left the attempt has its record")
        .get(0);
    lift_checks(
        client,
        "perennial_workflow_run_wake_ups",
        &["perennial_workflow_run_wake_ups_how_known"],
    )
    .await;
    change_one_row(
        client,
        "UPDATE perennial.perennial_workflow_run_wake_ups SET ended_how = 99 \
         WHERE workflow_run_id = $1",
        &[&run],
    )
    .await;

    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let options = DurableRunOptions::for_test_url(fx.db.url());
    let next = turn_of(&fx, &begun, &options, |ctx| {
        Box::pin(async move {
            let config = InlineStepConfig::default();
            let _outcome = ctx
                .inline_step("work.inline", b"{}".to_vec(), config, &[], |_input| {
                    std::future::ready(Ok(b"\"again\"".to_vec()))
                })
                .await?;
            Ok(DurableBodyResult::Completed(b"null".to_vec()))
        })
    })
    .await;

    let refused = next.expect_err("the record of the wake-up is broken");
    assert_eq!(
        breach_text(&refused),
        format!(
            "the record of wake-up {left_by} of workflow run {run} has the seat end 99, outside \
             its CHECK"
        )
    );
}
