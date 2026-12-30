//! Tests of the durable context: operation keys, per-call step options,
//! value limits, versions and patches, segments, signals to a parent and to
//! its child, origins, outside waits, sleeps, and database step timeouts.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{DateTime, Utc};
use uuid::Uuid;

use super::tests::{database_step_attempts, flaky_attempts, flaky_retry_options, DurableFixture};
use super::*;
use crate::durable::wake_up::{
    record_wake_up_crash_or_quarantine, WakeUpCrashRecordRequest, WakeUpFailureKind,
};
use perennial_core_model::catalog::{
    ChildProcessExitKind, EndingTaskPolicy, QuarantineReason, SeatEndCode, WorkflowRunState,
};
use perennial_core_model::core::config::app_databases::AppDatabaseName;
use perennial_core_model::core::declarations::{SegmentStepLimit, SegmentStepLimitOutOfRange};
use perennial_core_model::core::defaults::{
    DEFAULT_MAX_STEPS_PER_SEGMENT, ERROR_MESSAGE_MAXIMUM, MAX_STEPS_PER_SEGMENT_MAXIMUM,
};
use perennial_core_model::core::id_texts::QuarantineId;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::history::identity::uuid7::mint_workflow_id;
use perennial_core_store::workflow_engine::lifecycle::{
    run_workflow_run_command, CommandIssuer, WorkflowRunCommand, WorkflowRunCommandAction,
};
use perennial_core_store::workflow_engine::unbegun_wake_up::{
    StepsRecorded, WakeUpExitFacts, WakeUpReleaseOutcome,
};

/// Runs one wake-up of the next due run of the parent route with `body`.
macro_rules! wake_up {
    ($fx:expr, $options:expr, $body:expr) => {{
        let begun = $fx
            .claim_and_begin($fx.parent_route_id, $fx.parent_vid)
            .await;
        run_durable_wake_up(
            Arc::clone(&$fx.pool),
            StatementLog::Off,
            &begun,
            $options,
            $body,
        )
        .await
        .expect("the wake-up runs")
    }};
}

/// The `step_seq`, the kind and the task run of each step of `run`, in step
/// order.
async fn step_rows(fx: &DurableFixture, run: Uuid) -> Vec<(i32, i16, Option<Uuid>)> {
    fx.db
        .client()
        .query(
            "SELECT step_seq, kind, task_run_id FROM perennial.perennial_workflow_run_steps \
             WHERE workflow_run_id = $1 ORDER BY step_seq",
            &[&run],
        )
        .await
        .expect("read the steps")
        .into_iter()
        .map(|row| (row.get(0), row.get(1), row.get(2)))
        .collect()
}

/// The database time of the fixture, with its test clock.
async fn database_now(fx: &DurableFixture) -> DateTime<Utc> {
    fx.db
        .client()
        .query_one("SELECT perennial.perennial_now()", &[])
        .await
        .expect("read the clock")
        .get(0)
}

/// Moves the test clock of the fixture forward by `seconds`.
async fn advance_clock(fx: &DurableFixture, seconds: i64) {
    fx.db
        .client()
        .query_one(
            "SELECT perennial.perennial_test_clock_advance(make_interval(secs => $1))",
            &[&(seconds as f64)],
        )
        .await
        .expect("advance the clock");
}

/// The task run of the first step of `kind` in `run`.
async fn task_run_of_kind(fx: &DurableFixture, run: Uuid, kind: i16) -> Uuid {
    step_rows(fx, run)
        .await
        .into_iter()
        .find_map(|(_, step_kind, task_run)| (step_kind == kind).then_some(task_run).flatten())
        .expect("a step of that kind with its task run")
}

/// A run that records a value, runs the echo task as a step, and suspends;
/// the task ends; its next wake-up gives `second` the chance to replay the
/// history with another body.
async fn run_with_history(fx: &DurableFixture) -> Uuid {
    let run = fx.start_parent(b"{}").await;
    let first = wake_up!(fx, &DurableRunOptions::for_test_url(fx.db.url()), |ctx| {
        Box::pin(async move {
            let _ = ctx.record(|| b"1".to_vec()).await?;
            let _ = ctx
                .run_task(DurableTaskRequest::new("work.echo", b"1".to_vec()))
                .await?;
            Ok(DurableBodyResult::Completed(b"1".to_vec()))
        })
    });
    assert!(matches!(first.outcome, DurableTurnOutcome::Suspend { .. }));
    let _ = fx.complete_one_queued_task(b"\"done\"").await;
    run
}

/// A task step starts with the attempts of the registered task's stored
/// options: the step call carries no attempt count.
#[tokio::test]
async fn a_task_step_gets_its_attempts_from_the_registered_task_options() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let first = wake_up!(&fx, &DurableRunOptions::for_test_url(fx.db.url()), |ctx| {
        Box::pin(async move {
            let _ = ctx
                .run_task(DurableTaskRequest::new("work.retry", b"{}".to_vec()))
                .await?;
            Ok(DurableBodyResult::Completed(b"1".to_vec()))
        })
    });
    assert!(matches!(first.outcome, DurableTurnOutcome::Suspend { .. }));
    let task_run = task_run_of_kind(&fx, run, 1).await;
    let max_attempts: i16 = fx
        .db
        .client()
        .query_one(
            "SELECT max_attempts FROM perennial.perennial_task_runs WHERE id = $1",
            &[&task_run],
        )
        .await
        .expect("read the task run")
        .get(0);
    assert_eq!(max_attempts, 3);
}

/// A patch added after a run recorded its history does not apply to that
/// run: its replay answers false, consumes no recorded step, writes
/// nothing, and the replay goes on to the recorded steps with no
/// quarantine.
#[tokio::test]
async fn a_patch_added_after_a_runs_history_answers_false_on_its_replay() {
    let fx = DurableFixture::new().await;
    let run = run_with_history(&fx).await;
    let answers = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&answers);
    let second = wake_up!(
        &fx,
        &DurableRunOptions::for_test_url(fx.db.url()),
        move |ctx| {
            Box::pin(async move {
                let _ = ctx.record(|| b"never runs".to_vec()).await?;
                let applies = ctx.patch("faster_algorithm").await?;
                seen.lock().expect("answers").push(applies);
                let _ = ctx
                    .run_task(DurableTaskRequest::new("work.echo", b"1".to_vec()))
                    .await?;
                Ok(DurableBodyResult::Completed(b"1".to_vec()))
            })
        }
    );
    assert!(matches!(
        second.outcome,
        DurableTurnOutcome::Completed { .. }
    ));
    assert_eq!(*answers.lock().expect("answers"), vec![false]);
    let kinds: Vec<i16> = step_rows(&fx, run)
        .await
        .into_iter()
        .map(|(_, kind, _)| kind)
        .collect();
    assert_eq!(kinds, vec![9, 1], "the patch wrote no step");
    let (state, quarantine) = fx.read_run_state_and_quarantine(run).await;
    assert_eq!(
        (state, quarantine),
        (WorkflowRunState::Completed.to_db_code(), None)
    );
}

/// A patch that the body reaches at the end of the recorded history records
/// its marker and answers true; every replay answers true from the marker.
#[tokio::test]
async fn a_patch_at_the_end_of_the_history_records_its_marker_and_answers_true_on_every_replay() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let answers = Arc::new(Mutex::new(Vec::new()));
    for wake_up in 0..2 {
        let seen = Arc::clone(&answers);
        let report = wake_up!(
            &fx,
            &DurableRunOptions::for_test_url(fx.db.url()),
            move |ctx| {
                Box::pin(async move {
                    let applies = ctx.patch("faster_algorithm").await?;
                    seen.lock().expect("answers").push(applies);
                    let _ = ctx
                        .run_task(DurableTaskRequest::new("work.echo", b"1".to_vec()))
                        .await?;
                    Ok(DurableBodyResult::Completed(b"1".to_vec()))
                })
            }
        );
        match wake_up {
            0 => {
                assert!(matches!(report.outcome, DurableTurnOutcome::Suspend { .. }));
                let _ = fx.complete_one_queued_task(b"\"done\"").await;
            }
            _ => assert!(matches!(
                report.outcome,
                DurableTurnOutcome::Completed { .. }
            )),
        }
    }
    assert_eq!(*answers.lock().expect("answers"), vec![true, true]);
    let kinds: Vec<i16> = step_rows(&fx, run)
        .await
        .into_iter()
        .map(|(_, kind, _)| kind)
        .collect();
    assert_eq!(kinds, vec![9, 1], "one marker step, then the task step");
}

/// A record of another kind or another patch at the cursor makes the patch
/// answer false and leaves the cursor where it was: the next call replays
/// that record.
#[tokio::test]
async fn a_patch_that_finds_another_patch_marker_answers_false_and_the_other_patch_replays() {
    let fx = DurableFixture::new().await;
    let _run = fx.start_parent(b"{}").await;
    let first = wake_up!(&fx, &DurableRunOptions::for_test_url(fx.db.url()), |ctx| {
        Box::pin(async move {
            assert!(ctx.patch("old_patch").await?);
            let _ = ctx
                .run_task(DurableTaskRequest::new("work.echo", b"1".to_vec()))
                .await?;
            Ok(DurableBodyResult::Completed(b"1".to_vec()))
        })
    });
    assert!(matches!(first.outcome, DurableTurnOutcome::Suspend { .. }));
    let _ = fx.complete_one_queued_task(b"\"done\"").await;
    let answers = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&answers);
    let second = wake_up!(
        &fx,
        &DurableRunOptions::for_test_url(fx.db.url()),
        move |ctx| {
            Box::pin(async move {
                let newer = ctx.patch("newer_patch").await?;
                let older = ctx.patch("old_patch").await?;
                seen.lock().expect("answers").extend([newer, older]);
                let _ = ctx
                    .run_task(DurableTaskRequest::new("work.echo", b"1".to_vec()))
                    .await?;
                Ok(DurableBodyResult::Completed(b"1".to_vec()))
            })
        }
    );
    assert!(matches!(
        second.outcome,
        DurableTurnOutcome::Completed { .. }
    ));
    assert_eq!(*answers.lock().expect("answers"), vec![false, true]);
}

/// The first call of a patch decides its answer for the whole run: a run whose
/// history goes past the first call gets false there, and false again at a
/// later call that is new to the run. The later call writes no marker, and the
/// next replay gives the same answers.
#[tokio::test]
async fn a_patch_that_answered_false_answers_false_at_every_later_call() {
    let fx = DurableFixture::new().await;
    let run = run_with_history(&fx).await;
    let answers = Arc::new(Mutex::new(Vec::new()));
    for wake_up in 0..2 {
        let seen = Arc::clone(&answers);
        let report = wake_up!(
            &fx,
            &DurableRunOptions::for_test_url(fx.db.url()),
            move |ctx| {
                Box::pin(async move {
                    let first = ctx.patch("faster_algorithm").await?;
                    let _ = ctx.record(|| b"never runs".to_vec()).await?;
                    let _ = ctx
                        .run_task(DurableTaskRequest::new("work.echo", b"1".to_vec()))
                        .await?;
                    let later = ctx.patch("faster_algorithm").await?;
                    seen.lock().expect("answers").extend([first, later]);
                    let _ = ctx
                        .run_task(DurableTaskRequest::new("work.echo", b"2".to_vec()))
                        .await?;
                    Ok(DurableBodyResult::Completed(b"1".to_vec()))
                })
            }
        );
        match wake_up {
            0 => {
                assert!(matches!(report.outcome, DurableTurnOutcome::Suspend { .. }));
                let _ = fx.complete_one_queued_task(b"\"done\"").await;
            }
            _ => assert!(matches!(
                report.outcome,
                DurableTurnOutcome::Completed { .. }
            )),
        }
    }
    assert_eq!(*answers.lock().expect("answers"), vec![false; 4]);
    let kinds: Vec<i16> = step_rows(&fx, run)
        .await
        .into_iter()
        .map(|(_, kind, _)| kind)
        .collect();
    assert_eq!(kinds, vec![9, 1, 1], "no call of the patch wrote a step");
}

/// A patch that applies records one marker: each later call answers true from
/// the first answer, and writes no second marker.
#[tokio::test]
async fn a_patch_that_applies_records_one_marker_for_all_its_calls() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let answers = Arc::new(Mutex::new(Vec::new()));
    for wake_up in 0..2 {
        let seen = Arc::clone(&answers);
        let report = wake_up!(
            &fx,
            &DurableRunOptions::for_test_url(fx.db.url()),
            move |ctx| {
                Box::pin(async move {
                    let first = ctx.patch("faster_algorithm").await?;
                    let second = ctx.patch("faster_algorithm").await?;
                    let _ = ctx
                        .run_task(DurableTaskRequest::new("work.echo", b"1".to_vec()))
                        .await?;
                    let third = ctx.patch("faster_algorithm").await?;
                    seen.lock().expect("answers").extend([first, second, third]);
                    Ok(DurableBodyResult::Completed(b"1".to_vec()))
                })
            }
        );
        match wake_up {
            0 => {
                assert!(matches!(report.outcome, DurableTurnOutcome::Suspend { .. }));
                let _ = fx.complete_one_queued_task(b"\"done\"").await;
            }
            _ => assert!(matches!(
                report.outcome,
                DurableTurnOutcome::Completed { .. }
            )),
        }
    }
    assert_eq!(*answers.lock().expect("answers"), vec![true; 3]);
    let kinds: Vec<i16> = step_rows(&fx, run)
        .await
        .into_iter()
        .map(|(_, kind, _)| kind)
        .collect();
    assert_eq!(kinds, vec![9, 1], "one marker step, then the task step");
}

/// A step has one operation key (the id of its task run): it is the same in
/// every wake-up that replays the step and in every attempt of its retries.
#[tokio::test]
async fn a_steps_operation_key_is_the_same_on_every_replay_and_retry() {
    let fx = DurableFixture::new().await;
    fx.db
        .client()
        .batch_execute("CREATE TABLE app_ledger (id integer PRIMARY KEY, label text NOT NULL)")
        .await
        .unwrap();
    let target = DatabaseStepTarget {
        pool: Arc::clone(&fx.pool),
        app_database: AppDatabaseName::parse("main_db").unwrap(),
        ids: perennial_core_model::core::fault_seam::IdClock::Wall,
    };
    let run = fx.start_parent(b"{}").await;
    let tries = Arc::new(AtomicUsize::new(0));
    let mut keys = Vec::new();
    for _wake_up in 0..3 {
        let (target, counted) = (target.clone(), Arc::clone(&tries));
        let config = DatabaseStepConfig {
            retry: StepRetry::from_stored_options(&flaky_retry_options(1, 1)),
            ..DatabaseStepConfig::default()
        };
        let _report = wake_up!(
            &fx,
            &DurableRunOptions::for_test_url(fx.db.url()),
            move |ctx| {
                Box::pin(async move {
                    let _ = flaky_attempts(ctx, &target, config, 100, 2, counted).await?;
                    let _ = ctx
                        .run_task(DurableTaskRequest::new("work.echo", b"1".to_vec()))
                        .await?;
                    Ok(DurableBodyResult::Completed(b"1".to_vec()))
                })
            }
        );
        keys.push(task_run_of_kind(&fx, run, 3).await);
        advance_clock(&fx, 31).await;
        if keys.len() == 2 {
            let _ = fx.complete_one_queued_task(b"\"done\"").await;
        }
    }
    assert_eq!(keys[0], keys[1], "the retry keeps the key");
    assert_eq!(keys[1], keys[2], "the replay keeps the key");
    let final_attempt: i16 = fx
        .db
        .client()
        .query_one(
            "SELECT final_attempt FROM perennial.perennial_task_run_ends WHERE task_run_id = $1",
            &[&keys[0]],
        )
        .await
        .expect("read the end of the step's task run")
        .get(0);
    assert_eq!(final_attempt, 2, "two attempts used the one key");
}

/// The first segment of a run: a task step, then `new_segment`; the second
/// segment: a task step. Returns the run, with its second step waiting.
async fn run_to_second_segment(fx: &DurableFixture) -> Uuid {
    let run = fx.start_parent(b"{\"round\":1}").await;
    let first = wake_up!(fx, &DurableRunOptions::for_test_url(fx.db.url()), |ctx| {
        Box::pin(async move {
            let _ = ctx
                .run_task(DurableTaskRequest::new("work.echo", b"1".to_vec()))
                .await?;
            ctx.new_segment(b"{\"round\":2}".to_vec(), None)
        })
    });
    assert!(matches!(first.outcome, DurableTurnOutcome::Suspend { .. }));
    let _ = fx.complete_one_queued_task(b"\"one\"").await;
    let seam = wake_up!(fx, &DurableRunOptions::for_test_url(fx.db.url()), |ctx| {
        Box::pin(async move {
            let _ = ctx
                .run_task(DurableTaskRequest::new("work.echo", b"1".to_vec()))
                .await?;
            ctx.new_segment(b"{\"round\":2}".to_vec(), None)
        })
    });
    assert!(matches!(
        seam.outcome,
        DurableTurnOutcome::NewSegment { .. }
    ));
    let second = wake_up!(fx, &DurableRunOptions::for_test_url(fx.db.url()), |ctx| {
        Box::pin(async move {
            let _ = ctx
                .run_task(DurableTaskRequest::new("work.echo", b"2".to_vec()))
                .await?;
            Ok(DurableBodyResult::Completed(b"2".to_vec()))
        })
    });
    assert!(matches!(second.outcome, DurableTurnOutcome::Suspend { .. }));
    run
}

/// The operation keys of the step before a segment seam and of the step
/// after it differ, and the step numbers run on across the seam.
#[tokio::test]
async fn the_operation_keys_of_two_steps_on_either_side_of_a_segment_seam_differ() {
    let fx = DurableFixture::new().await;
    let run = run_to_second_segment(&fx).await;
    let rows = step_rows(&fx, run).await;
    let keys: Vec<(i32, Uuid)> = rows
        .iter()
        .filter_map(|(seq, _, task_run)| task_run.map(|key| (*seq, key)))
        .collect();
    assert_eq!(keys.len(), 2, "one task step in each segment: {rows:?}");
    assert!(keys[0].0 < keys[1].0, "the step numbers run on: {keys:?}");
    assert_ne!(keys[0].1, keys[1].1);
}

/// The step rows of a sealed segment stay as they were after the seam, while
/// the next segment runs, and a read finds them.
#[tokio::test]
async fn the_steps_of_a_sealed_segment_stay_unchanged_and_readable_after_the_seam() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{\"round\":1}").await;
    let first = wake_up!(&fx, &DurableRunOptions::for_test_url(fx.db.url()), |ctx| {
        Box::pin(async move {
            let _ = ctx
                .run_task(DurableTaskRequest::new("work.echo", b"1".to_vec()))
                .await?;
            ctx.new_segment(b"{\"round\":2}".to_vec(), None)
        })
    });
    assert!(matches!(first.outcome, DurableTurnOutcome::Suspend { .. }));
    let _ = fx.complete_one_queued_task(b"\"one\"").await;
    let seam = wake_up!(&fx, &DurableRunOptions::for_test_url(fx.db.url()), |ctx| {
        Box::pin(async move {
            let _ = ctx
                .run_task(DurableTaskRequest::new("work.echo", b"1".to_vec()))
                .await?;
            ctx.new_segment(b"{\"round\":2}".to_vec(), None)
        })
    });
    assert!(matches!(
        seam.outcome,
        DurableTurnOutcome::NewSegment { .. }
    ));
    let sealed = sealed_segment_facts(&fx, run).await;
    assert_eq!(sealed.len(), 1);
    let next = wake_up!(&fx, &DurableRunOptions::for_test_url(fx.db.url()), |ctx| {
        Box::pin(async move {
            let _ = ctx.record(|| b"2".to_vec()).await?;
            Ok(DurableBodyResult::Completed(b"2".to_vec()))
        })
    });
    assert!(matches!(next.outcome, DurableTurnOutcome::Completed { .. }));
    assert_eq!(sealed_segment_facts(&fx, run).await, sealed);
}

/// The kind, state, task run, input digest, end time and end rank of the
/// steps of segment 1 of `run`.
async fn sealed_segment_facts(
    fx: &DurableFixture,
    run: Uuid,
) -> Vec<(
    i32,
    i16,
    i16,
    Option<Uuid>,
    Option<Uuid>,
    Option<DateTime<Utc>>,
    Option<i32>,
)> {
    fx.db
        .client()
        .query(
            "SELECT step_seq, kind, state, task_run_id, input_digest, ended_at, ended_rank \
             FROM perennial.perennial_workflow_run_steps \
             WHERE workflow_run_id = $1 AND segment = 1 ORDER BY step_seq",
            &[&run],
        )
        .await
        .expect("read the sealed steps")
        .into_iter()
        .map(|row| {
            (
                row.get(0),
                row.get(1),
                row.get(2),
                row.get(3),
                row.get(4),
                row.get(5),
                row.get(6),
            )
        })
        .collect()
}

/// A per-call priority override is the priority of the step's task run and of
/// its queue entry.
#[tokio::test]
async fn a_step_priority_override_is_the_priority_of_its_task_run_and_its_entry() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let first = wake_up!(&fx, &DurableRunOptions::for_test_url(fx.db.url()), |ctx| {
        Box::pin(async move {
            let mut request = DurableTaskRequest::new("work.echo", b"1".to_vec());
            request.priority_override = Some(7);
            let _ = ctx.run_task(request).await?;
            Ok(DurableBodyResult::Completed(b"1".to_vec()))
        })
    });
    assert!(matches!(first.outcome, DurableTurnOutcome::Suspend { .. }));
    let task_run = task_run_of_kind(&fx, run, 1).await;
    let priorities: (i16, i16) = {
        let row = fx
            .db
            .client()
            .query_one(
                "SELECT (SELECT priority FROM perennial.perennial_task_runs WHERE id = $1), \
                        (SELECT priority FROM perennial.perennial_attempt_queue WHERE task_run_id = $1)",
                &[&task_run],
            )
            .await
            .expect("read the priorities");
        (row.get(0), row.get(1))
    };
    assert_eq!(priorities, (7, 7));
}

/// A record over the recorded value maximum ends its step failed
/// `VALUE_TOO_LARGE_TO_RECORD`, and the body reads the failure.
#[tokio::test]
async fn a_record_over_the_recorded_value_maximum_ends_its_step_value_too_large_to_record() {
    let fx = DurableFixture::new().await;
    let _run = fx.start_parent(b"{}").await;
    let outcome = Arc::new(Mutex::new(None));
    let seen = Arc::clone(&outcome);
    let report = wake_up!(
        &fx,
        &DurableRunOptions::for_test_url(fx.db.url()),
        move |ctx| {
            Box::pin(async move {
                let too_large =
                    usize::try_from(perennial_core_model::core::defaults::RECORDED_VALUE_MAXIMUM)
                        .expect("a size")
                        + 1;
                let result = ctx.record(|| vec![b'x'; too_large]).await?;
                *seen.lock().expect("outcome") = Some(result);
                Ok(DurableBodyResult::Completed(b"1".to_vec()))
            })
        }
    );
    assert!(matches!(
        report.outcome,
        DurableTurnOutcome::Completed { .. }
    ));
    let recorded = outcome.lock().expect("outcome").take();
    match recorded {
        Some(DurableStepOutcome::Failed { error_code, .. }) => {
            assert_eq!(error_code, ERROR_CODE_VALUE_TOO_LARGE_TO_RECORD);
        }
        other => panic!("expected a failed step, got {other:?}"),
    }
}

/// A value that the host did not encode, because it is above the stored
/// maximum, ends its step in the same way. The slot is closed: the next call
/// of the body gets the next step.
#[tokio::test]
async fn a_record_above_the_stored_maximum_ends_its_step_and_the_next_call_works() {
    let fx = DurableFixture::new().await;
    let _run = fx.start_parent(b"{}").await;
    let outcomes = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&outcomes);
    let report = wake_up!(
        &fx,
        &DurableRunOptions::for_test_url(fx.db.url()),
        move |ctx| {
            Box::pin(async move {
                let RecordBegun::ComputeNow(slot) = ctx.record_begin().await? else {
                    panic!("the first wake-up computes the value");
                };
                let refused = ctx
                    .record_finish(slot, RecordComputed::AboveStoredMaximum)
                    .await?;
                let next = ctx.record(|| b"2".to_vec()).await?;
                seen.lock().expect("outcomes").extend([refused, next]);
                Ok(DurableBodyResult::Completed(b"1".to_vec()))
            })
        }
    );
    assert!(matches!(
        report.outcome,
        DurableTurnOutcome::Completed { .. }
    ));
    let recorded = outcomes.lock().expect("outcomes").clone();
    match recorded.as_slice() {
        [DurableStepOutcome::Failed {
            error_code,
            error_message: Some(message),
            ..
        }, DurableStepOutcome::Succeeded(value)] => {
            assert_eq!(error_code, ERROR_CODE_VALUE_TOO_LARGE_TO_RECORD);
            assert!(message.contains("is above 268435456 bytes"), "{message}");
            assert_eq!(value, b"2");
        }
        other => panic!("expected a failed step and a stored value, got {other:?}"),
    }
}

/// A start that names a version that no worker registered is refused and
/// writes no run.
#[tokio::test]
async fn a_start_of_an_unregistered_version_is_refused_and_writes_no_run() {
    let fx = DurableFixture::new().await;
    let item = perennial_core_store::workflow_engine::start::WorkflowStartItem::new(
        "dur.parent",
        Some(9),
        fx.wf_rc_id,
        b"{}".to_vec(),
    );
    let prepared = perennial_core_store::workflow_engine::start::prepare_workflow_start(
        &item,
        &perennial_core_store::workflow_engine::start::PrepareWorkflowStartConfig::default(),
    )
    .expect("the item prepares");
    let refused = perennial_core_store::workflow_engine::start_statement::start_workflow(
        &fx.pool,
        StatementLog::Off,
        perennial_core_store::broker::enqueue_task::NoticeDrain::LeaveInOutbox,
        &prepared,
        perennial_core_store::workflow_engine::start_statement::StartMode::Fresh,
    )
    .await;
    assert!(
        matches!(
            refused,
            Err(
                perennial_core_store::workflow_engine::start_statement::StartWorkflowError::WorkflowVersionNotRegistered { .. }
            )
        ),
        "{refused:?}"
    );
    let runs: i64 = fx
        .db
        .client()
        .query_one(
            "SELECT count(*) FROM perennial.perennial_workflow_runs",
            &[],
        )
        .await
        .expect("count the runs")
        .get(0);
    assert_eq!(runs, 0);
}

/// The segment limit has one source, the declaration of the version: the
/// API default is 1,000 steps, a declaration outside 1 to 10,000 is refused,
/// and a limit above the engine maximum is cut to it where the engine reads
/// it.
#[test]
fn the_segment_limit_defaults_to_one_thousand_and_a_declaration_outside_one_to_ten_thousand_is_refused(
) {
    assert_eq!(DEFAULT_MAX_STEPS_PER_SEGMENT, 1_000);
    assert_eq!(MAX_STEPS_PER_SEGMENT_MAXIMUM, 10_000);
    assert_eq!(
        SegmentStepLimit::new(DEFAULT_MAX_STEPS_PER_SEGMENT).map(SegmentStepLimit::get),
        Ok(1_000)
    );
    for refused in [0, MAX_STEPS_PER_SEGMENT_MAXIMUM + 1] {
        assert_eq!(
            SegmentStepLimit::new(refused),
            Err(SegmentStepLimitOutOfRange { limit: refused })
        );
    }
    assert_eq!(SegmentStepLimit::new(1).map(SegmentStepLimit::get), Ok(1));
    assert_eq!(
        SegmentStepLimit::new(MAX_STEPS_PER_SEGMENT_MAXIMUM).map(SegmentStepLimit::get),
        Ok(10_000)
    );
    let cursor = ReplayCursor::new(1, 0, Some(1_000_000), Vec::new(), Vec::new());
    assert_eq!(cursor.max_steps_per_segment(), 10_000);
}

/// An operator command on the run `run` with a fresh command id.
async fn operator_command(
    fx: &DurableFixture,
    run: Uuid,
    action: WorkflowRunCommandAction,
) -> Result<
    perennial_core_store::workflow_engine::lifecycle::CommandAnswer,
    perennial_core_store::workflow_engine::lifecycle::CommandError,
> {
    let command = WorkflowRunCommand {
        target: WorkflowRunLocation {
            workflow_run_id: run,
            retention_class_id: fx.wf_rc_id,
        },
        command_id: mint_workflow_id().expect("a command id"),
        operator_reason: "segment full".to_owned(),
        issuer: CommandIssuer::Operator,
        action,
    };
    run_workflow_run_command(&fx.pool, StatementLog::Off, None, &command).await
}

/// Starts a run that records `records` values under a segment limit of one
/// step: the run is quarantined `SEGMENT_FULL`. Returns the run.
async fn segment_full_run(fx: &DurableFixture, records: usize) -> Uuid {
    let run = fx.start_parent(b"{}").await;
    let options = DurableRunOptions {
        max_steps_per_segment: 1,
        ..DurableRunOptions::for_test_url(fx.db.url())
    };
    let report = wake_up!(fx, &options, move |ctx| {
        Box::pin(async move {
            for _record in 0..records {
                let _ = ctx.record(|| b"1".to_vec()).await?;
            }
            Ok(DurableBodyResult::Completed(b"1".to_vec()))
        })
    });
    assert!(matches!(
        report.outcome,
        DurableTurnOutcome::Quarantined {
            reason: QuarantineReason::SegmentFull,
            ..
        }
    ));
    run
}

/// The quarantine of `run`, as the operator names it in an unblock.
async fn quarantine_of(fx: &DurableFixture, run: Uuid) -> QuarantineId {
    let seq: i64 = fx
        .db
        .client()
        .query_one(
            "SELECT quarantine_event_seq FROM perennial.perennial_workflow_runs WHERE id = $1",
            &[&run],
        )
        .await
        .expect("read the quarantine")
        .get(0);
    QuarantineId::from_event_seq(seq)
}

/// Unblocks the quarantined run `run`, as an operator does.
pub(super) async fn unblock(fx: &DurableFixture, run: Uuid) {
    let quarantine = quarantine_of(fx, run).await;
    let _answer = operator_command(fx, run, WorkflowRunCommandAction::Unblock { quarantine })
        .await
        .expect("the unblock applies");
}

/// The state, the intended end and the quarantine reason of `run`.
async fn standing_of(fx: &DurableFixture, run: Uuid) -> (i16, Option<i16>, Option<i16>) {
    let row = fx
        .db
        .client()
        .query_one(
            "SELECT state, intended_end, quarantine_reason \
             FROM perennial.perennial_workflow_runs WHERE id = $1",
            &[&run],
        )
        .await
        .expect("read the run");
    (row.get(0), row.get(1), row.get(2))
}

/// A run quarantined `SEGMENT_FULL` is failed by an operator, cancelled by
/// an operator, or unblocked after the version is deployed with a raised
/// limit: the next wake-up then replays the recorded step and goes on.
#[tokio::test]
async fn a_segment_full_run_is_failed_cancelled_or_unblocked_by_its_command() {
    let fx = DurableFixture::new().await;
    let failed = segment_full_run(&fx, 3).await;
    let cancelled = segment_full_run(&fx, 3).await;
    let unblocked = segment_full_run(&fx, 3).await;
    let policy = EndingTaskPolicy::WaitingOrClaimedOnly;
    operator_command(
        &fx,
        failed,
        WorkflowRunCommandAction::Fail {
            running_steps: policy,
        },
    )
    .await
    .expect("the fail applies");
    operator_command(
        &fx,
        cancelled,
        WorkflowRunCommandAction::Cancel {
            running_steps: policy,
        },
    )
    .await
    .expect("the cancel applies");
    assert_eq!(
        standing_of(&fx, failed).await,
        (
            WorkflowRunState::Ending.to_db_code(),
            Some(WorkflowRunState::Failed.to_db_code()),
            None
        )
    );
    assert_eq!(
        standing_of(&fx, cancelled).await,
        (
            WorkflowRunState::Ending.to_db_code(),
            Some(WorkflowRunState::Cancelled.to_db_code()),
            None
        )
    );
    unblock(&fx, unblocked).await;
    assert_eq!(
        standing_of(&fx, unblocked).await,
        (WorkflowRunState::Active.to_db_code(), None, None)
    );
}

/// Runs the database step `work.db` whose body writes a ledger row, counts
/// itself, and fails with the declared error `APP_DECLARED_ERR`.
async fn declined_database_step(
    ctx: &mut DurableContext,
    target: &DatabaseStepTarget,
    counted: Arc<AtomicUsize>,
) -> Result<DurableStepOutcome, DurableBodyError> {
    ctx.database_step(
        target,
        "work.db",
        b"{}".to_vec(),
        DatabaseStepConfig::default(),
        &[],
        move |mut db_tx| {
            let counted = Arc::clone(&counted);
            Box::pin(async move {
                counted.fetch_add(1, Ordering::SeqCst);
                db_tx
                    .execute_sql(
                        "ledger",
                        "INSERT INTO app_ledger (id, label) VALUES (1, 'x')",
                        &[],
                        &[],
                    )
                    .await?;
                Err(DatabaseStepBodyError::Declared {
                    error_code: "APP_DECLARED_ERR".to_owned(),
                    error_message: Some("declined".to_owned()),
                    error_data: None,
                })
            })
        },
    )
    .await
}

/// A database step whose body fails with a declared error rolls its SQL
/// back and ends failed; a later wake-up replays the step and reads the same
/// failure, with no second run of the body.
#[tokio::test]
async fn a_database_step_that_failed_with_a_declared_error_replays_the_same_failure_in_a_later_wake_up(
) {
    let fx = DurableFixture::new().await;
    fx.db
        .client()
        .batch_execute("CREATE TABLE app_ledger (id integer PRIMARY KEY, label text NOT NULL)")
        .await
        .unwrap();
    let target = DatabaseStepTarget {
        pool: Arc::clone(&fx.pool),
        app_database: AppDatabaseName::parse("main_db").unwrap(),
        ids: perennial_core_model::core::fault_seam::IdClock::Wall,
    };
    let run = fx.start_parent(b"{}").await;
    let tries = Arc::new(AtomicUsize::new(0));
    let outcomes = Arc::new(Mutex::new(Vec::new()));
    let options = DurableRunOptions::for_test_url(fx.db.url());
    for wake_up in 0..2 {
        let (target, counted, seen) = (target.clone(), Arc::clone(&tries), Arc::clone(&outcomes));
        let report = wake_up!(&fx, &options, move |ctx| {
            Box::pin(async move {
                let outcome = declined_database_step(ctx, &target, counted).await?;
                seen.lock().expect("outcomes").push(outcome);
                let _ = ctx
                    .run_task(DurableTaskRequest::new("work.echo", b"1".to_vec()))
                    .await?;
                Ok(DurableBodyResult::Completed(b"1".to_vec()))
            })
        });
        match wake_up {
            0 => {
                assert!(matches!(report.outcome, DurableTurnOutcome::Suspend { .. }));
                let _ = fx.complete_one_queued_task(b"\"done\"").await;
            }
            _ => assert!(matches!(
                report.outcome,
                DurableTurnOutcome::Completed { .. }
            )),
        }
    }
    assert_eq!(tries.load(Ordering::SeqCst), 1, "the replay runs no body");
    let outcomes = outcomes.lock().expect("outcomes").clone();
    assert_eq!(outcomes.len(), 2);
    assert_eq!(
        outcomes[0], outcomes[1],
        "the replay reads the same failure"
    );
    assert!(matches!(
        &outcomes[0],
        DurableStepOutcome::Failed { error_code, .. } if error_code == "APP_DECLARED_ERR"
    ));
    let rows: i64 = fx
        .db
        .client()
        .query_one("SELECT count(*) FROM app_ledger", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(rows, 0, "the failed attempt's write rolled back");
    let failed: i64 = fx
        .db
        .client()
        .query_one(
            "SELECT count(*) FROM perennial.perennial_workflow_run_steps \
             WHERE workflow_run_id = $1 AND kind = 3 AND state = 5",
            &[&run],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(failed, 1, "the stored step row is failed");
}

/// The task run of a durable step carries no caller key: its key digest and
/// key text are null.
#[tokio::test]
async fn a_step_task_run_of_a_durable_function_carries_no_caller_key() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let first = wake_up!(&fx, &DurableRunOptions::for_test_url(fx.db.url()), |ctx| {
        Box::pin(async move {
            let _ = ctx
                .run_task(DurableTaskRequest::new("work.echo", b"1".to_vec()))
                .await?;
            Ok(DurableBodyResult::Completed(b"1".to_vec()))
        })
    });
    assert!(matches!(first.outcome, DurableTurnOutcome::Suspend { .. }));
    let task_run = task_run_of_kind(&fx, run, 1).await;
    let key_is_null: (bool, bool) = {
        let row = fx
            .db
            .client()
            .query_one(
                "SELECT key_digest IS NULL, key_text IS NULL \
                 FROM perennial.perennial_task_runs WHERE id = $1",
                &[&task_run],
            )
            .await
            .expect("read the task run");
        (row.get(0), row.get(1))
    };
    assert_eq!(key_is_null, (true, true));
}

/// A published value over the stored value limit is refused with the size
/// facts and records no step, and a result over the limit ends the run failed `RESULT_TOO_LARGE`
/// with nothing stored.
#[tokio::test]
async fn a_result_and_a_published_value_over_the_limit_are_refused() {
    let fx = DurableFixture::new().await;
    let too_large = 9_000_000;
    let published = Arc::new(Mutex::new(None));
    let seen = Arc::clone(&published);
    let run = fx.start_parent(b"{}").await;
    let report = wake_up!(
        &fx,
        &DurableRunOptions::for_test_url(fx.db.url()),
        move |ctx| {
            Box::pin(async move {
                let outcome = ctx.publish("status", &vec![b'x'; too_large]).await;
                *seen.lock().expect("published") = Some(outcome);
                Ok(DurableBodyResult::Completed(vec![b'y'; too_large]))
            })
        }
    );
    assert!(matches!(
        *published.lock().expect("published"),
        Some(Err(DurableBodyError::InvalidCall(
            InvalidDurableCall::PublishedValueTooLarge { .. }
        )))
    ));
    assert!(
        matches!(report.outcome, DurableTurnOutcome::Failed { .. }),
        "{:?}",
        report.outcome
    );
    let (state, quarantine) = fx.read_run_state_and_quarantine(run).await;
    assert_eq!(
        (state, quarantine),
        (WorkflowRunState::Failed.to_db_code(), None)
    );
}

/// Error data over the default stored value limit.
const DATA_OVER_THE_LIMIT_BYTES: usize = 9_000_000;

/// Checks the two outcomes of a failed step that the body saw, in its first run
/// and in a replay: they are one, `RESULT_TOO_LARGE` with a message that names
/// the error of the body, whose data the record cannot hold.
fn assert_first_run_equals_replay(seen: &Mutex<Vec<DurableStepOutcome>>) {
    let seen = seen.lock().expect("seen");
    assert_eq!(seen.len(), 2, "one outcome for each wake-up");
    for outcome in seen.iter() {
        let DurableStepOutcome::Failed {
            error_code,
            error_message,
            error_data,
            ..
        } = outcome
        else {
            panic!("expected a failure, got {outcome:?}");
        };
        assert_eq!(error_code, "RESULT_TOO_LARGE");
        assert_eq!(*error_data, None);
        let message = error_message.as_deref().expect("a message");
        assert!(
            message.starts_with("the data of the error CARD_DECLINED (9000001 bytes)"),
            "{message}"
        );
    }
    assert!(seen[0] == seen[1], "the replay gives another failure");
}

/// The body of an inline step fails with a long message and with too much
/// error data: the first run of the durable body gets what a replay gets.
#[tokio::test]
async fn the_first_run_after_a_failed_inline_step_gets_the_failure_that_a_replay_gets() {
    let fx = DurableFixture::new().await;
    let _run = fx.start_parent(b"{}").await;
    let seen: Arc<Mutex<Vec<DurableStepOutcome>>> = Arc::default();
    for _wake_up in 0..2 {
        let seen = Arc::clone(&seen);
        let _report = wake_up!(
            &fx,
            &DurableRunOptions::for_test_url(fx.db.url()),
            move |ctx| {
                Box::pin(async move {
                    let fails = |_input: Vec<u8>| async {
                        Err(InlineStepBodyError::Declared {
                            error_code: "CARD_DECLINED".to_owned(),
                            error_message: Some("m".repeat(ERROR_MESSAGE_MAXIMUM + 1)),
                            error_data: Some(vec![b'1'; DATA_OVER_THE_LIMIT_BYTES]),
                            retryable: false,
                        })
                    };
                    let config = InlineStepConfig::default();
                    let failed = ctx
                        .inline_step("work.inline", b"{}".to_vec(), config, &[], fails)
                        .await?;
                    seen.lock().expect("seen").push(failed);
                    ctx.sleep(DurableSleepRequest::after(Duration::from_secs(60)))
                        .await?;
                    Ok(DurableBodyResult::Completed(b"1".to_vec()))
                })
            }
        );
        advance_clock(&fx, 61).await;
    }
    assert_first_run_equals_replay(&seen);
}

/// The same rule for a database step.
#[tokio::test]
async fn the_first_run_after_a_failed_database_step_gets_the_failure_that_a_replay_gets() {
    let fx = DurableFixture::new().await;
    let target = DatabaseStepTarget {
        pool: Arc::clone(&fx.pool),
        app_database: AppDatabaseName::parse("main_db").unwrap(),
        ids: perennial_core_model::core::fault_seam::IdClock::Wall,
    };
    let _run = fx.start_parent(b"{}").await;
    let seen: Arc<Mutex<Vec<DurableStepOutcome>>> = Arc::default();
    for _wake_up in 0..2 {
        let (seen, target) = (Arc::clone(&seen), target.clone());
        let _report = wake_up!(
            &fx,
            &DurableRunOptions::for_test_url(fx.db.url()),
            move |ctx| {
                Box::pin(async move {
                    let config = DatabaseStepConfig::default();
                    let failed = ctx
                        .database_step(&target, "work.db", b"{}".to_vec(), config, &[], |_db_tx| {
                            Box::pin(async {
                                Err(DatabaseStepBodyError::Declared {
                                    error_code: "CARD_DECLINED".to_owned(),
                                    error_message: Some("m".repeat(ERROR_MESSAGE_MAXIMUM + 1)),
                                    error_data: Some(vec![b'1'; DATA_OVER_THE_LIMIT_BYTES]),
                                })
                            })
                        })
                        .await?;
                    seen.lock().expect("seen").push(failed);
                    ctx.sleep(DurableSleepRequest::after(Duration::from_secs(60)))
                        .await?;
                    Ok(DurableBodyResult::Completed(b"1".to_vec()))
                })
            }
        );
        advance_clock(&fx, 61).await;
    }
    assert_first_run_equals_replay(&seen);
}

/// A database step past its declared timeout ends its attempt `TASK_TIMEOUT`
/// and retries by the retry policy of its task, due the policy's delay later:
/// the next wake-up runs the second attempt, which succeeds.
#[tokio::test]
async fn a_database_step_past_its_declared_timeout_ends_task_timeout_and_retries_by_its_policy() {
    let fx = DurableFixture::new().await;
    let target = DatabaseStepTarget {
        pool: Arc::clone(&fx.pool),
        app_database: AppDatabaseName::parse("main_db").unwrap(),
        ids: perennial_core_model::core::fault_seam::IdClock::Wall,
    };
    let run = fx.start_parent(b"{}").await;
    let tries = Arc::new(AtomicUsize::new(0));
    let retry_on_timeout = br#"{"retry_policy":{"max_retries":1,"intervals_micros":[1000000],"backoff_strategy":"fixed","jitter_percent":0,"max_delay_micros":null,"retry_for":["TASK_TIMEOUT"]}}"#;
    for wake_up in 0..2 {
        let (target, counted) = (target.clone(), Arc::clone(&tries));
        let config = DatabaseStepConfig {
            retry: StepRetry::from_stored_options(retry_on_timeout),
            step_timeout: Some(Duration::from_millis(300)),
            ..DatabaseStepConfig::default()
        };
        let report = wake_up!(
            &fx,
            &DurableRunOptions::for_test_url(fx.db.url()),
            move |ctx| {
                Box::pin(async move {
                    let _ = ctx
                        .database_step(
                            &target,
                            "work.db",
                            b"{}".to_vec(),
                            config,
                            &[],
                            move |mut db_tx| {
                                let n = counted.fetch_add(1, Ordering::SeqCst);
                                Box::pin(async move {
                                    if n == 0 {
                                        db_tx
                                            .execute_sql("slow", "SELECT pg_sleep(30)", &[], &[])
                                            .await?;
                                    }
                                    Ok(b"\"done\"".to_vec())
                                })
                            },
                        )
                        .await?;
                    Ok(DurableBodyResult::Completed(b"1".to_vec()))
                })
            }
        );
        match wake_up {
            0 => {
                assert!(
                    matches!(report.outcome, DurableTurnOutcome::Suspend { .. }),
                    "{:?}",
                    report.outcome
                );
                advance_clock(&fx, 31).await;
            }
            _ => assert!(matches!(
                report.outcome,
                DurableTurnOutcome::Completed { .. }
            )),
        }
    }
    assert_eq!(tries.load(Ordering::SeqCst), 2);
    let (superseded, end) = database_step_attempts(&fx, run).await;
    assert_eq!(superseded, vec![1]);
    assert_eq!(end.0, 2);
}

/// A sleep until a datetime suspends the function to that time; a sleep
/// until a past time completes at once.
#[tokio::test]
async fn a_sleep_until_a_datetime_suspends_to_it_and_a_past_one_completes_at_once() {
    let fx = DurableFixture::new().await;
    let wake_at = database_now(&fx).await + chrono::Duration::hours(2);
    let _run = fx.start_parent(b"{}").await;
    let report = wake_up!(
        &fx,
        &DurableRunOptions::for_test_url(fx.db.url()),
        move |ctx| {
            Box::pin(async move {
                ctx.sleep(DurableSleepRequest::until(wake_at)).await?;
                Ok(DurableBodyResult::Completed(b"1".to_vec()))
            })
        }
    );
    let DurableTurnOutcome::Suspend {
        next_due_at: Some(due),
        ..
    } = report.outcome
    else {
        panic!("expected a suspend to the time, got {:?}", report.outcome);
    };
    assert_eq!(due.timestamp_micros(), wake_at.timestamp_micros());
    let past = database_now(&fx).await - chrono::Duration::minutes(5);
    let _second = fx.start_parent(b"{}").await;
    let done = wake_up!(
        &fx,
        &DurableRunOptions::for_test_url(fx.db.url()),
        move |ctx| {
            Box::pin(async move {
                ctx.sleep(DurableSleepRequest::until(past)).await?;
                Ok(DurableBodyResult::Completed(b"1".to_vec()))
            })
        }
    );
    assert!(matches!(done.outcome, DurableTurnOutcome::Completed { .. }));
}

/// The retry delay of a step is the one delay form of task retries: it
/// doubles with each attempt and each delay carries up to a quarter of
/// jitter above it.
#[tokio::test]
async fn a_step_retry_with_an_exponential_delay_waits_each_doubled_delay_within_its_jitter() {
    let fx = DurableFixture::new().await;
    fx.db
        .client()
        .batch_execute("CREATE TABLE app_ledger (id integer PRIMARY KEY, label text NOT NULL)")
        .await
        .unwrap();
    let target = DatabaseStepTarget {
        pool: Arc::clone(&fx.pool),
        app_database: AppDatabaseName::parse("main_db").unwrap(),
        ids: perennial_core_model::core::fault_seam::IdClock::Wall,
    };
    let options = br#"{"retry_policy":{"max_retries":3,"intervals_micros":[10000000],"backoff_strategy":"exponential","jitter_percent":25,"max_delay_micros":null,"retry_for":["FLAKY"]}}"#;
    let _run = fx.start_parent(b"{}").await;
    let tries = Arc::new(AtomicUsize::new(0));
    for (attempt, base_seconds) in [(1_i64, 10_i64), (2, 20)] {
        let before = database_now(&fx).await;
        let (target, counted) = (target.clone(), Arc::clone(&tries));
        let config = DatabaseStepConfig {
            retry: StepRetry::from_stored_options(options),
            ..DatabaseStepConfig::default()
        };
        let report = wake_up!(
            &fx,
            &DurableRunOptions::for_test_url(fx.db.url()),
            move |ctx| {
                Box::pin(async move {
                    let _ = flaky_attempts(ctx, &target, config, 100, 99, counted).await?;
                    Ok(DurableBodyResult::Completed(b"1".to_vec()))
                })
            }
        );
        let after = database_now(&fx).await;
        let DurableTurnOutcome::Suspend {
            next_due_at: Some(due),
            ..
        } = report.outcome
        else {
            panic!(
                "attempt {attempt}: expected a suspend to the retry, got {:?}",
                report.outcome
            );
        };
        let least = before + chrono::Duration::milliseconds(base_seconds * 750);
        let most = after + chrono::Duration::milliseconds(base_seconds * 1_250);
        assert!(due >= least, "attempt {attempt}: due {due} before {least}");
        assert!(due <= most, "attempt {attempt}: due {due} after {most}");
        advance_clock(&fx, base_seconds * 2).await;
    }
    assert_eq!(tries.load(Ordering::SeqCst), 2);
}

/// A child that a run starts runs the version that the call names, or the
/// newest registered version when it names none; the parent keeps its own
/// version, and each run records its exact version.
#[tokio::test]
async fn a_child_of_a_parent_on_an_older_version_runs_the_called_or_the_newest_version() {
    let fx = DurableFixture::new().await;
    let parent = fx.start_parent(b"{}").await;
    let _report = wake_up!(&fx, &DurableRunOptions::for_test_url(fx.db.url()), |ctx| {
        Box::pin(async move {
            let newest = ctx
                .start_child(DurableChildRequest::new("dur.parent", b"{}".to_vec()))
                .await?;
            let mut named = DurableChildRequest::new("dur.parent", b"{\"n\":1}".to_vec());
            named.version = Some(1);
            let called = ctx.start_child(named).await?;
            ctx.wait_all(
                &[
                    crate::durable::waits::WaitMember::Step(newest),
                    crate::durable::waits::WaitMember::Step(called),
                ],
                &[],
                crate::durable::waits::WaitUntil::NoTimeBound,
            )
            .await?;
            Ok(DurableBodyResult::Completed(b"1".to_vec()))
        })
    });
    let versions: Vec<i16> = fx
        .db
        .client()
        .query(
            "SELECT v.version FROM perennial.perennial_workflow_run_steps s \
             JOIN perennial.perennial_workflow_runs r ON r.id = s.child_workflow_run_id \
             JOIN perennial.perennial_workflow_versions v \
               ON v.workflow_version_id = r.workflow_version_id \
             WHERE s.workflow_run_id = $1 AND s.kind = 4 ORDER BY s.step_seq",
            &[&parent],
        )
        .await
        .expect("read the children")
        .into_iter()
        .map(|row| row.get(0))
        .collect();
    assert_eq!(
        versions,
        vec![2, 1],
        "newest when none is named, else the named"
    );
    let parent_version: i16 = fx
        .db
        .client()
        .query_one(
            "SELECT v.version FROM perennial.perennial_workflow_runs r \
             JOIN perennial.perennial_workflow_versions v \
               ON v.workflow_version_id = r.workflow_version_id WHERE r.id = $1",
            &[&parent],
        )
        .await
        .expect("read the parent")
        .get(0);
    assert_eq!(parent_version, 1, "the parent keeps its own version");
}

/// A wait on `member` with an `until` arms the wake-up entry of the run at
/// that time; the wake-up at that time answers that the time was reached.
async fn assert_wait_returns_at_its_until(member: crate::durable::waits::WaitMember) {
    use crate::durable::waits::{WaitFirstAnswer, WaitUntil};
    use perennial_core_store::workflow_engine::graph_runtime::GraphTimerTarget;
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let until = database_now(&fx).await + chrono::Duration::hours(1);
    let first_member = member.clone();
    let first = wake_up!(
        &fx,
        &DurableRunOptions::for_test_url(fx.db.url()),
        move |ctx| {
            Box::pin(async move {
                let _ = ctx
                    .wait_first(
                        &[first_member],
                        WaitUntil::Bound(GraphTimerTarget::until(until)),
                    )
                    .await?;
                Ok(DurableBodyResult::Completed(b"1".to_vec()))
            })
        }
    );
    let DurableTurnOutcome::Suspend {
        next_due_at: Some(due),
        ..
    } = first.outcome
    else {
        panic!("expected a suspend to the until, got {:?}", first.outcome);
    };
    assert_eq!(due.timestamp_micros(), until.timestamp_micros());
    let entry_due: DateTime<Utc> = fx
        .db
        .client()
        .query_one(
            "SELECT due_at FROM perennial.perennial_wake_up_queue WHERE workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("read the wake-up entry")
        .get(0);
    assert_eq!(entry_due.timestamp_micros(), until.timestamp_micros());
    advance_clock(&fx, 3_601).await;
    let answer = Arc::new(Mutex::new(None));
    let seen = Arc::clone(&answer);
    let second = wake_up!(
        &fx,
        &DurableRunOptions::for_test_url(fx.db.url()),
        move |ctx| {
            Box::pin(async move {
                let got = ctx
                    .wait_first(&[member], WaitUntil::Bound(GraphTimerTarget::until(until)))
                    .await?;
                *seen.lock().expect("answer") = Some(got);
                Ok(DurableBodyResult::Completed(b"1".to_vec()))
            })
        }
    );
    assert!(matches!(
        second.outcome,
        DurableTurnOutcome::Completed { .. }
    ));
    assert!(matches!(
        *answer.lock().expect("answer"),
        Some(WaitFirstAnswer::TimeReached { .. })
    ));
}

/// A signal wait with no signal arriving returns control at its `until`:
/// the engine arms the wake-up at that time.
#[tokio::test]
async fn a_signal_wait_arms_its_wake_up_at_its_until() {
    use crate::durable::waits::{SignalArrival, WaitMember};
    use perennial_core_store::workflow_engine::signals::SignalMatchKey;
    assert_wait_returns_at_its_until(WaitMember::Signal(SignalArrival::Declared {
        name: "approval".to_owned(),
        match_key: SignalMatchKey::NoKey,
    }))
    .await;
}

/// An end request wait with no request arriving returns control at its
/// `until`.
#[tokio::test]
async fn an_end_request_member_returns_at_its_until() {
    use crate::durable::waits::{SignalArrival, WaitMember};
    assert_wait_returns_at_its_until(WaitMember::Signal(SignalArrival::EndRequest)).await;
}

/// A signal for the run `run`: the declared signal `approval` with an empty
/// payload.
fn approval_for(
    fx: &DurableFixture,
    run: Uuid,
    workflow: &str,
) -> perennial_core_store::workflow_engine::signals::SignalSendRequest {
    use perennial_core_store::workflow_engine::signals::{
        SignalDedup, SignalMatchKey, SignalSendRequest,
    };
    SignalSendRequest {
        target: WorkflowRunLocation {
            workflow_run_id: run,
            retention_class_id: fx.wf_rc_id,
        },
        expected: perennial_core_store::workflow_engine::expected_run::ExpectedWorkflowRun::named(
            workflow.to_owned(),
        ),
        signal_name: "approval".to_owned(),
        payload: b"1".to_vec(),
        match_key: SignalMatchKey::NoKey,
        dedup: SignalDedup::ByRequestId,
        request_id: mint_workflow_id().expect("a request id"),
    }
}

/// The signals that the run `run` holds (buffered or delivered).
async fn signals_of(fx: &DurableFixture, run: Uuid) -> i64 {
    fx.db
        .client()
        .query_one(
            "SELECT count(*) FROM perennial.perennial_workflow_run_signals WHERE workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("count the signals")
        .get(0)
}

/// The caller sends the signal `approval` to the run `parent`; it is
/// accepted.
pub(super) async fn send_approval(fx: &DurableFixture, parent: Uuid) {
    let prepared = perennial_core_store::workflow_engine::signals::prepare_signal(
        approval_for(fx, parent, "dur.parent"),
        perennial_core_store::workflow_engine::signals::SignalSender::Caller,
    )
    .expect("a valid signal");
    perennial_core_store::workflow_engine::signals::send_signal(
        &fx.pool,
        StatementLog::Off,
        None,
        None,
        &prepared,
    )
    .await
    .expect("the signal to the parent is accepted");
}

/// The run that the child step of `parent` started.
async fn child_run_of(fx: &DurableFixture, parent: Uuid) -> Uuid {
    fx.db
        .client()
        .query_one(
            "SELECT child_workflow_run_id FROM perennial.perennial_workflow_run_steps \
             WHERE workflow_run_id = $1 AND kind = 4 ORDER BY step_seq LIMIT 1",
            &[&parent],
        )
        .await
        .expect("read the child")
        .get(0)
}

/// The parent that starts a child and waits for the signal `approval` (and
/// forwards it to the child when `forward`), at the first and the second
/// wake-up. Returns the parent and its child.
async fn parent_with_child_and_signal(fx: &DurableFixture, forward: bool) -> (Uuid, Uuid) {
    use crate::durable::waits::{SignalArrival, WaitFirstAnswer, WaitMember, WaitUntil};
    use perennial_core_store::workflow_engine::graph_runtime::GraphTimerTarget;
    use perennial_core_store::workflow_engine::signals::SignalMatchKey;
    let parent = fx.start_parent(b"{}").await;
    let until = database_now(fx).await + chrono::Duration::hours(1);
    let rc = fx.wf_rc_id;
    for wake_up in 0..2 {
        let report = wake_up!(
            fx,
            &DurableRunOptions::for_test_url(fx.db.url()),
            move |ctx| {
                Box::pin(async move {
                    let child = ctx
                        .start_child(DurableChildRequest::new("dur.child", b"{}".to_vec()))
                        .await?;
                    let child_run = child.child_workflow_run_id;
                    let member = WaitMember::Signal(SignalArrival::Declared {
                        name: "approval".to_owned(),
                        match_key: SignalMatchKey::NoKey,
                    });
                    let answer = ctx
                        .wait_first(&[member], WaitUntil::Bound(GraphTimerTarget::until(until)))
                        .await?;
                    if let (true, WaitFirstAnswer::SignalReceived { .. }, Some(child_run)) =
                        (forward, &answer, child_run)
                    {
                        let request = perennial_core_store::workflow_engine::signals::SignalSendRequest {
                            target: WorkflowRunLocation {
                                workflow_run_id: child_run,
                                retention_class_id: rc,
                            },
                            expected:
                                perennial_core_store::workflow_engine::expected_run::ExpectedWorkflowRun::named(
                                    "dur.child".to_owned(),
                                ),
                            signal_name: "approval".to_owned(),
                            payload: b"1".to_vec(),
                            match_key: SignalMatchKey::NoKey,
                            dedup: perennial_core_store::workflow_engine::signals::SignalDedup::ByRequestId,
                            request_id: mint_workflow_id().expect("a request id"),
                        };
                        let _ = ctx.signal(request).await?;
                    }
                    Ok(DurableBodyResult::Completed(b"1".to_vec()))
                })
            }
        );
        if wake_up == 0 {
            assert!(matches!(report.outcome, DurableTurnOutcome::Suspend { .. }));
            send_approval(fx, parent).await;
        }
    }
    let child_run = child_run_of(fx, parent).await;
    (parent, child_run)
}

/// A signal for a parent run reaches the parent only: its child holds no
/// signal and no inbox item of it.
#[tokio::test]
async fn a_signal_to_a_parent_leaves_its_child_untouched() {
    let fx = DurableFixture::new().await;
    let (parent, child) = parent_with_child_and_signal(&fx, false).await;
    assert_eq!(signals_of(&fx, parent).await, 1);
    assert_eq!(signals_of(&fx, child).await, 0);
}

/// A parent that forwards the signal by a recorded send reaches its child:
/// the child holds the signal that the parent sent.
#[tokio::test]
async fn a_recorded_forward_reaches_the_child() {
    let fx = DurableFixture::new().await;
    let (parent, child) = parent_with_child_and_signal(&fx, true).await;
    assert_eq!(signals_of(&fx, parent).await, 1);
    assert_eq!(signals_of(&fx, child).await, 1);
}

/// Creates the hourly data schedule `hourly.durable` of the durable function
/// `dur.sched` on `h` and fires it by hand; gives its fire time.
async fn fire_hourly_durable_schedule(
    h: &crate::durable_test_support::graph_harness::GraphTestHarness,
) -> DateTime<Utc> {
    use perennial_core_model::core::config::{IntervalSchedule, SchedulePattern};
    use perennial_core_store::broker::schedules::{
        create_data_schedule, fire_schedule_now, CreateDataScheduleOutcome,
        CreateDataScheduleRequest, FireScheduleNowOutcome, FireScheduleNowRequest, ScheduleTarget,
    };
    let created = create_data_schedule(
        &h.pool,
        StatementLog::Off,
        &CreateDataScheduleRequest {
            name: "hourly.durable".to_owned(),
            command_id: mint_workflow_id().expect("a command id"),
            operator_reason: "a workflow schedule".to_owned(),
            pattern: SchedulePattern::Interval(IntervalSchedule {
                every: Duration::from_secs(3_600),
            }),
            timezone: "UTC".to_owned(),
            target: ScheduleTarget::Workflow {
                workflow_name: "dur.sched".to_owned(),
                version: 1,
            },
            plain_input: b"{}".to_vec(),
            retention_class_id: h.workflow_class_id,
            catch_up: 1,
        },
        None,
    )
    .await
    .expect("the schedule is created");
    let CreateDataScheduleOutcome::Applied { next_fire_at, .. } = created else {
        panic!("expected a new schedule, got {created:?}");
    };
    let fired = fire_schedule_now(
        &h.pool,
        StatementLog::Off,
        None,
        &FireScheduleNowRequest {
            name: "hourly.durable".to_owned(),
            fire_time: perennial_core_store::broker::schedules::ScheduleFireTime::new(next_fire_at)
                .expect("a fire time in whole microseconds"),
            command_id: mint_workflow_id().expect("a command id"),
            operator_reason: "fire by hand".to_owned(),
        },
    )
    .await
    .expect("the schedule fires");
    assert!(
        matches!(fired, FireScheduleNowOutcome::Fired { .. }),
        "{fired:?}"
    );
    next_fire_at
}

/// A durable function run that a schedule fired reads the schedule name and
/// the fire time from its origin; its root origin is its own.
#[tokio::test]
async fn a_scheduled_durable_run_reads_its_schedule_name_and_fire_time_from_its_origin() {
    use crate::durable_test_support::graph_harness::{
        GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
    };
    use perennial_core_model::core::declarations::WorkflowForm;
    let cfg = HarnessConfig::default().with_workflow(WorkflowSpecConfig {
        form: WorkflowForm::DurableFunction,
        ..WorkflowSpecConfig::graph("dur.sched")
    });
    let h = GraphTestHarness::new(cfg).await;
    let next_fire_at = fire_hourly_durable_schedule(&h).await;
    let seen = Arc::new(Mutex::new(None));
    let slot = Arc::clone(&seen);
    let report = h
        .durable_turn_of("dur.sched", move |ctx| {
            Box::pin(async move {
                *slot.lock().expect("slot") =
                    Some((ctx.origin().clone(), ctx.root_origin().clone()));
                Ok(DurableBodyResult::Completed(b"1".to_vec()))
            })
        })
        .await;
    assert!(matches!(
        report.outcome,
        DurableTurnOutcome::Completed { .. }
    ));
    let origins = seen.lock().expect("slot").take().expect("the body ran");
    let expected = WorkflowRunOrigin::ScheduledFire {
        schedule: "hourly.durable".to_owned(),
        fire_time: next_fire_at,
    };
    assert_eq!(origins, (expected.clone(), expected));
    h.teardown().await;
}

/// Every synchronous read of the context and every recorded read of it give
/// the same answer on a replay at the same position as when they were first
/// made. The body reads them at the start, after its recorded calls and after
/// a replay of its sleep; the same wake-up runs three times.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ContextReads {
    input: Vec<u8>,
    workflow_run_id: Uuid,
    root_workflow_run_id: Uuid,
    origin: WorkflowRunOrigin,
    root_origin: WorkflowRunOrigin,
    segment: i32,
    segment_first_seq: i32,
    segment_steps_left: i32,
    open_steps: i32,
    own_workflow_name: String,
}

fn context_reads(ctx: &DurableContext) -> ContextReads {
    ContextReads {
        input: ctx.input().to_vec(),
        workflow_run_id: ctx.workflow_run_id(),
        root_workflow_run_id: ctx.root_workflow_run_id(),
        origin: ctx.origin().clone(),
        root_origin: ctx.root_origin().clone(),
        segment: ctx.segment(),
        segment_first_seq: ctx.segment_first_seq(),
        segment_steps_left: ctx.segment_steps_left(),
        open_steps: ctx.open_steps(),
        own_workflow_name: ctx.own_workflow_name().to_owned(),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct RecordedReads {
    now: DateTime<Utc>,
    new_id: Uuid,
    patch: bool,
    record: Vec<u8>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReadPoint {
    Start,
    AfterRecorded,
    AfterSleep,
    AfterTask,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ObservedReads {
    wake: usize,
    point: ReadPoint,
    reads: ContextReads,
    recorded: Option<RecordedReads>,
}

fn push_observed(
    seen: &Arc<Mutex<Vec<ObservedReads>>>,
    wake: usize,
    point: ReadPoint,
    reads: ContextReads,
    recorded: Option<RecordedReads>,
) {
    seen.lock().expect("lock").push(ObservedReads {
        wake,
        point,
        reads,
        recorded,
    });
}

/// One wake-up of the context-read determinism body: reads every synchronous
/// fact at the start and after its recorded calls, takes every recorded read,
/// sleeps, reads the synchronous facts again after the sleep, and runs a task
/// step so the next wake-up has history to replay. Points are pushed before
/// an awaited call can suspend, so every wake-up contributes its observations.
async fn read_every_context_fact(
    ctx: &mut DurableContext,
    record_calls: &Arc<AtomicUsize>,
    body_runs: &Arc<AtomicUsize>,
    seen: &Arc<Mutex<Vec<ObservedReads>>>,
) -> Result<DurableBodyResult, DurableBodyError> {
    let wake = body_runs.fetch_add(1, Ordering::SeqCst);
    push_observed(seen, wake, ReadPoint::Start, context_reads(ctx), None);
    let now = ctx.now().await?;
    let new_id = ctx.new_id().await?;
    let patch = ctx.patch("use_new_context_reads").await?;
    let compute_calls = Arc::clone(record_calls);
    let record = ctx
        .record(move || {
            compute_calls.fetch_add(1, Ordering::SeqCst);
            b"\"reads\"".to_vec()
        })
        .await?;
    let DurableStepOutcome::Succeeded(record) = record else {
        panic!("the recorded value did not succeed: {record:?}");
    };
    push_observed(
        seen,
        wake,
        ReadPoint::AfterRecorded,
        context_reads(ctx),
        Some(RecordedReads {
            now,
            new_id,
            patch,
            record,
        }),
    );
    ctx.sleep(DurableSleepRequest::after(Duration::from_secs(60)))
        .await?;
    push_observed(seen, wake, ReadPoint::AfterSleep, context_reads(ctx), None);
    let _task = ctx
        .run_task(DurableTaskRequest::new("work.echo", b"1".to_vec()))
        .await?;
    push_observed(seen, wake, ReadPoint::AfterTask, context_reads(ctx), None);
    Ok(DurableBodyResult::Completed(b"\"done\"".to_vec()))
}

/// Asserts that every context read point has the same answers on every
/// wake-up that reaches it.
fn assert_context_reads_replay(observed: &[ObservedReads]) {
    for point in [
        ReadPoint::Start,
        ReadPoint::AfterRecorded,
        ReadPoint::AfterSleep,
        ReadPoint::AfterTask,
    ] {
        let reads: Vec<&ObservedReads> = observed
            .iter()
            .filter(|entry| entry.point == point)
            .collect();
        let expected_wakes: &[usize] = match point {
            ReadPoint::Start | ReadPoint::AfterRecorded => &[0, 1, 2],
            ReadPoint::AfterSleep => &[1, 2],
            ReadPoint::AfterTask => &[2],
        };
        assert_eq!(
            reads.iter().map(|entry| entry.wake).collect::<Vec<_>>(),
            expected_wakes,
            "wakes at {point:?}"
        );
        for entry in &reads[1..] {
            assert_eq!(
                entry.reads, reads[0].reads,
                "the context reads at {point:?} differ on wake {}",
                entry.wake
            );
        }
    }
}

/// Asserts that the recorded reads `now`, `new_id`, `patch` and `record`
/// have the same answers on every wake-up.
fn assert_recorded_reads_replay(observed: &[ObservedReads]) {
    let recorded: Vec<&RecordedReads> = observed
        .iter()
        .filter_map(|entry| entry.recorded.as_ref())
        .collect();
    assert_eq!(recorded.len(), 3, "one recorded read per wake-up");
    for entry in &recorded[1..] {
        assert_eq!(*entry, recorded[0], "a recorded read changed on replay");
    }
}

async fn wake_up(
    fx: &DurableFixture,
    seen: &Arc<Mutex<Vec<ObservedReads>>>,
    record_calls: &Arc<AtomicUsize>,
    body_runs: &Arc<AtomicUsize>,
) -> DurableWakeUpReport {
    let options = DurableRunOptions::for_test_url(fx.db.url());
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let seen = Arc::clone(seen);
    let record_calls = Arc::clone(record_calls);
    let body_runs = Arc::clone(body_runs);
    run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &begun,
        &options,
        move |ctx| {
            let seen = Arc::clone(&seen);
            let record_calls = Arc::clone(&record_calls);
            let body_runs = Arc::clone(&body_runs);
            Box::pin(
                async move { read_every_context_fact(ctx, &record_calls, &body_runs, &seen).await },
            )
        },
    )
    .await
    .expect("the wake-up runs")
}

#[tokio::test]
async fn every_context_read_gives_the_same_answer_on_every_replay() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{\"job\":\"context-reads\"}").await;
    let record_calls = Arc::new(AtomicUsize::new(0));
    let body_runs = Arc::new(AtomicUsize::new(0));
    let seen = Arc::new(Mutex::new(Vec::<ObservedReads>::new()));
    let first = wake_up(&fx, &seen, &record_calls, &body_runs).await;
    assert!(
        matches!(first.outcome, DurableTurnOutcome::Suspend { .. }),
        "{:?}: {}",
        first.outcome,
        fx.quarantine_text(run).await
    );
    advance_clock(&fx, 61).await;
    let second = wake_up(&fx, &seen, &record_calls, &body_runs).await;
    assert!(
        matches!(second.outcome, DurableTurnOutcome::Suspend { .. }),
        "{:?}: {}",
        second.outcome,
        fx.quarantine_text(run).await
    );
    let _ = fx.complete_one_queued_task(b"\"echoed\"").await;
    let third = wake_up(&fx, &seen, &record_calls, &body_runs).await;
    assert!(
        matches!(third.outcome, DurableTurnOutcome::Completed { .. }),
        "{:?}: {}",
        third.outcome,
        fx.quarantine_text(run).await
    );
    assert_eq!(
        record_calls.load(Ordering::SeqCst),
        1,
        "the recorded read computes once"
    );
    assert_eq!(
        body_runs.load(Ordering::SeqCst),
        3,
        "three wake-ups ran the body"
    );
    {
        let observed = seen.lock().expect("lock");
        assert_context_reads_replay(&observed);
        assert_recorded_reads_replay(&observed);
    }
    let (state, quarantine) = fx.read_run_state_and_quarantine(run).await;
    assert_eq!(
        (state, quarantine),
        (WorkflowRunState::Completed.to_db_code(), None)
    );
}

/// One wake-up of a function whose inline step fails at its first attempt and
/// retries 60 s later. `tries` counts the attempts.
async fn wake_up_with_a_flaky_inline_step(
    fx: &DurableFixture,
    tries: &Arc<AtomicUsize>,
) -> DurableTurnOutcome {
    let counted = Arc::clone(tries);
    let options = DurableRunOptions::for_test_url(fx.db.url());
    let report = wake_up!(fx, &options, move |ctx| {
        Box::pin(async move {
            let config = InlineStepConfig {
                retry: StepRetry::from_stored_options(&flaky_retry_options(1, 60)),
                ..InlineStepConfig::default()
            };
            let outcome = ctx
                .inline_step("work.inline", b"{}".to_vec(), config, &[], move |_input| {
                    let attempt = counted.fetch_add(1, Ordering::SeqCst) + 1;
                    async move {
                        match attempt {
                            1 => Err(InlineStepBodyError::Declared {
                                error_code: "FLAKY".to_owned(),
                                error_message: None,
                                error_data: None,
                                retryable: true,
                            }),
                            _ => Ok(b"\"done\"".to_vec()),
                        }
                    }
                })
                .await?;
            assert_eq!(outcome, DurableStepOutcome::Succeeded(b"\"done\"".to_vec()));
            Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
        })
    });
    report.outcome
}

/// The stored options of a task that retries the crash of its child process,
/// twice, each time after 60 s.
const RETRIES_A_CRASH: &str = r#"{"retry_policy":{"max_retries":2,"intervals_micros":[60000000,60000000],"backoff_strategy":"fixed","jitter_percent":0,"max_delay_micros":null,"retry_for":["ATTEMPT_CRASHED_ITS_CHILD_PROCESS"]}}"#;

/// Runs the next wake-up of `fx` into the body of its inline step and lets the
/// child process die there: a blamed crash, with a crash limit of 2.
async fn crash_inside_the_inline_step(fx: &DurableFixture) -> WakeUpReleaseOutcome {
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let options = DurableRunOptions::for_test_url(fx.db.url());
    let stopped = tokio::time::timeout(
        Duration::from_millis(500),
        run_durable_wake_up(
            Arc::clone(&fx.pool),
            StatementLog::Off,
            &begun,
            &options,
            |ctx| Box::pin(crashing_inline_step(ctx)),
        ),
    )
    .await;
    assert!(
        stopped.is_err(),
        "the wake-up stops inside its inline step: {stopped:?}"
    );
    record_wake_up_crash_or_quarantine(
        &fx.pool,
        StatementLog::Off,
        &WakeUpCrashRecordRequest {
            workflow_run_id: begun.workflow_run_id,
            retention_class_id: begun.retention_class_id,
            worker_id: begun.worker_id,
            claim_generation: begun.claim_generation,
            crash_limit: 2,
            failure: WakeUpFailureKind::BlamedCrash {
                ended_how: SeatEndCode::CrashedAloneInFreshChildProcess,
                exit: Some(
                    WakeUpExitFacts::new(ChildProcessExitKind::OsSignal, Some(11))
                        .expect("an OS signal carries its number"),
                ),
                steps_recorded: StepsRecorded::CountFromJournal,
                next_due_at: None,
                next_route_id: None,
            },
        },
    )
    .await
    .expect("record the crash")
}

/// A body whose inline step never ends by itself.
async fn crashing_inline_step(
    ctx: &mut DurableContext,
) -> Result<DurableBodyResult, DurableBodyError> {
    let config = InlineStepConfig {
        retry: StepRetry::from_stored_options(RETRIES_A_CRASH.as_bytes()),
        ..InlineStepConfig::default()
    };
    let _never = ctx
        .inline_step("work.inline", b"{}".to_vec(), config, &[], |_input| async {
            tokio::time::sleep(Duration::from_secs(30)).await;
            Ok(b"\"never\"".to_vec())
        })
        .await?;
    Ok(DurableBodyResult::Completed(b"null".to_vec()))
}

/// Promise G19: a wake-up crash loop quarantines at the crash limit. An inline
/// step runs in the wake-up, so its crash is a crash of the wake-up. The retry
/// waits for the delay of its policy. The wake-up that finds the retry not due
/// yet is clean, but it says nothing about the crash: the count stays.
#[tokio::test]
async fn an_inline_step_that_crashes_in_each_attempt_reaches_the_crash_limit() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let _all_tasks = fx
        .db
        .client()
        .execute(
            "UPDATE perennial.perennial_task_options SET options = $1",
            &[&RETRIES_A_CRASH.as_bytes()],
        )
        .await
        .expect("give the tasks the retry policy");

    assert_eq!(
        crash_inside_the_inline_step(&fx).await,
        WakeUpReleaseOutcome::Released
    );
    let options = DurableRunOptions::for_test_url(fx.db.url());
    let waiting = wake_up!(&fx, &options, |ctx| Box::pin(crashing_inline_step(ctx)));
    let DurableTurnOutcome::Suspend {
        next_due_at: Some(retry_due_at),
        ..
    } = waiting.outcome
    else {
        panic!("the wake-up after the crash waits for the retry: {waiting:?}")
    };
    assert!(retry_due_at > database_now(&fx).await, "{retry_due_at}");

    advance_clock(&fx, 60).await;
    assert_eq!(
        crash_inside_the_inline_step(&fx).await,
        WakeUpReleaseOutcome::Quarantined
    );
    assert_eq!(
        fx.read_run_state_and_quarantine(run).await,
        (
            WorkflowRunState::Quarantined.to_db_code(),
            Some(QuarantineReason::WakeUpCrashLimitReached.to_db_code())
        )
    );
}

/// An event that wakes the function before the retry of its inline step is due
/// starts no attempt: the delay of the retry policy holds, and the function
/// suspends to the same due time again.
#[tokio::test]
async fn a_signal_does_not_start_the_retry_of_an_inline_step_before_its_delay() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let tries = Arc::new(AtomicUsize::new(0));
    let first = wake_up_with_a_flaky_inline_step(&fx, &tries).await;
    let DurableTurnOutcome::Suspend {
        next_due_at: Some(retry_due_at),
        ..
    } = first
    else {
        panic!("the first wake-up suspends to the retry: {first:?}")
    };

    advance_clock(&fx, 10).await;
    send_approval(&fx, run).await;
    let early = wake_up_with_a_flaky_inline_step(&fx, &tries).await;
    assert_eq!(
        tries.load(Ordering::SeqCst),
        1,
        "an attempt ran 50 s before its retry was due"
    );
    assert!(
        matches!(early, DurableTurnOutcome::Suspend { next_due_at: Some(due), .. } if due == retry_due_at),
        "the early wake-up suspends to the retry due at {retry_due_at}: {early:?}"
    );

    advance_clock(&fx, 60).await;
    let last = wake_up_with_a_flaky_inline_step(&fx, &tries).await;
    assert!(
        matches!(last, DurableTurnOutcome::Completed { .. }),
        "{last:?}"
    );
    assert_eq!(tries.load(Ordering::SeqCst), 2);
}
