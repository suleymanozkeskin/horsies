//! The step change events of a durable run: a step with no task run writes
//! one event for its state in the transaction that changes it, a step that a
//! task run carries writes none, and a step that ends in the transaction that
//! made it writes one event (its final state).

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

use super::tests::{wake_up_waits_for_open_wait, DurableFixture};
use super::{
    run_durable_wake_up, DurableBodyResult, DurablePublishOutcome, DurableRunOptions,
    DurableSleepRequest, DurableStepOutcome, DurableTaskRequest, DurableTurnOutcome,
};
use crate::broker::core_rows::StatementLog;
use crate::broker::workflow_reads::WorkflowStepKind;
use crate::catalog::WorkflowEventKind;
use crate::feed::event::{FeedEvent, FeedField, WorkflowRunEvent};

/// The stored step state of a step that started.
const STEP_STARTED: i16 = 3;
/// The stored step state of a step that succeeded.
const STEP_SUCCEEDED: i16 = 4;

/// The step change events of `run` in order: `(step, state after, generation)`.
async fn step_changes(fx: &DurableFixture, run: Uuid) -> Vec<(i32, i16, Vec<u8>)> {
    let kind = WorkflowEventKind::NonTaskStepChange.to_db_code();
    fx.db
        .client()
        .query(
            "SELECT step_seq, code, data FROM horsies.horsies_workflow_run_events \
             WHERE workflow_run_id = $1 AND kind = $2 ORDER BY seq",
            &[&run, &kind],
        )
        .await
        .expect("read the step change events")
        .iter()
        .map(|row| (row.get("step_seq"), row.get("code"), row.get("data")))
        .collect()
}

/// The first wake-up: record (step 1) and publish (step 2) end in the
/// transaction that makes them; the sleep (step 3) starts and suspends the run.
async fn first_wake_up(fx: &DurableFixture) -> i64 {
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let report = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &begun,
        &DurableRunOptions::for_test_url(fx.db.url()),
        move |ctx| {
            Box::pin(async move {
                let _seed = ctx.record(|| b"\"s\"".to_vec()).await?;
                let published = ctx.publish("status", b"\"sleeping\"").await?;
                assert!(matches!(published, DurablePublishOutcome::Published { .. }));
                ctx.sleep(DurableSleepRequest::after(Duration::from_secs(86_400)))
                    .await?;
                Ok(DurableBodyResult::Completed(b"null".to_vec()))
            })
        },
    )
    .await
    .expect("wake-up 1");
    assert!(matches!(report.outcome, DurableTurnOutcome::Suspend { .. }));
    begun.claim_generation
}

/// The second wake-up: the due sleep ends in phase 1, and the queued task
/// step (step 4) starts.
async fn second_wake_up(fx: &DurableFixture) -> i64 {
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let report = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &begun,
        &DurableRunOptions::for_test_url(fx.db.url()),
        move |ctx| {
            Box::pin(async move {
                let _seed = ctx.record(Vec::new).await?;
                let _published = ctx.publish("status", b"\"sleeping\"").await?;
                ctx.sleep(DurableSleepRequest::after(Duration::from_secs(86_400)))
                    .await?;
                let task = ctx
                    .run_task(DurableTaskRequest::new("work.echo", b"{}".to_vec()))
                    .await?;
                assert!(matches!(task, DurableStepOutcome::Succeeded(_)));
                Ok(DurableBodyResult::Completed(b"null".to_vec()))
            })
        },
    )
    .await
    .expect("wake-up 2");
    assert!(matches!(report.outcome, DurableTurnOutcome::Suspend { .. }));
    begun.claim_generation
}

/// The steps that the step change events of the pending feed groups name,
/// each with its kind.
async fn recorded_steps_of_the_feed(fx: &DurableFixture) -> Vec<(i32, WorkflowStepKind)> {
    let events = crate::feed::support::assert_pending_events_known(fx.db.url()).await;
    let mut steps = Vec::new();
    for event in events {
        if let FeedEvent::WorkflowRun(WorkflowRunEvent::StepRecorded {
            step: FeedField::Known(step),
            kind: FeedField::Known(kind),
            ..
        }) = event
        {
            steps.extend(i32::try_from(step).map(|step| (step, kind)));
        }
    }
    steps
}

/// The data of a step change event: the generation of the wake-up, then the
/// stored kind of the step.
fn data_of(generation: i64, kind: WorkflowStepKind) -> Vec<u8> {
    let mut data = generation.to_be_bytes().to_vec();
    data.extend((kind as i16).to_be_bytes());
    data
}

#[tokio::test]
async fn a_durable_step_with_no_task_run_writes_one_event_for_each_state_and_a_task_step_writes_none(
) {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;

    let generation_one = first_wake_up(&fx).await;
    assert_eq!(
        step_changes(&fx, run).await,
        vec![
            (
                1,
                STEP_SUCCEEDED,
                data_of(generation_one, WorkflowStepKind::RecordedValue)
            ),
            (
                2,
                STEP_SUCCEEDED,
                data_of(generation_one, WorkflowStepKind::PublishedValue)
            ),
            (
                3,
                STEP_STARTED,
                data_of(generation_one, WorkflowStepKind::Sleep)
            ),
        ],
        "one event for each step: its final state in the transaction that wrote it"
    );

    assert!(wake_up_waits_for_open_wait(&fx, run).await);
    fx.db
        .client()
        .query_one(
            "SELECT horsies.horsies_test_clock_advance(interval '2 days')",
            &[],
        )
        .await
        .expect("advance the clock");
    let generation_two = second_wake_up(&fx).await;
    let changes = step_changes(&fx, run).await;
    assert_eq!(
        changes[3..],
        [(
            3,
            STEP_SUCCEEDED,
            data_of(generation_two, WorkflowStepKind::Sleep)
        )],
        "the sleep ends once, and the queued task step writes none: {changes:?}"
    );

    assert_eq!(
        recorded_steps_of_the_feed(&fx).await,
        vec![
            (1, WorkflowStepKind::RecordedValue),
            (2, WorkflowStepKind::PublishedValue),
            (3, WorkflowStepKind::Sleep),
            (3, WorkflowStepKind::Sleep),
        ],
        "each step change reaches the feed with its step and the kind of the step"
    );
}
