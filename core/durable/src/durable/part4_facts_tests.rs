//! Tests of the facts that a durable run always holds in part 4: an inbox
//! item of an earlier segment is a duplicate, an item of the active segment
//! names a row, step metadata decodes, and a cancelled step whose kind names
//! a cause holds it.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;

use uuid::Uuid;

use super::replay::OutcomeNotDecoded;
use super::tests::DurableFixture;
use super::{
    run_durable_wake_up, DurableBodyResult, DurableRunOptions, DurableTaskRequest, RecordedStepRow,
    ReplayCursor,
};
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_model::catalog::{QuarantineReason, WorkflowEventKind};
use perennial_core_model::core::value_codec::{CodecRole, NoValueCodec};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::test_support::broken_rows::breach_text;
use perennial_core_store::workflow_engine::step_events::DroppedInboxKind;
use perennial_core_store::workflow_engine::stored_run::{
    DurableStepKind, DurableStepMetadata, DurableStepState,
};

async fn insert_inbox_step_end(fx: &DurableFixture, run: Uuid, step_seq: i32, kind: i16) {
    let written = fx
        .db
        .client()
        .execute(
            "INSERT INTO perennial.perennial_workflow_run_inbox ( \
                 workflow_run_id, seq, other_run_id, signal_seq, step_seq, \
                 kind, outcome_kind, command, fact_kind, ending_task_policy \
             ) VALUES ( \
                 $1, nextval('perennial.perennial_workflow_run_inbox_seq'), NULL, NULL, $2, \
                 $3::smallint, 1::smallint, NULL, NULL, NULL \
             )",
            &[&run, &step_seq, &kind],
        )
        .await
        .expect("insert inbox item");
    assert_eq!(written, 1);
}

/// An inbox item of a step of an earlier segment is a duplicate, dropped
/// with the duplicate event; the engine once returned without it.
#[tokio::test]
async fn an_inbox_item_of_an_older_segment_is_dropped_as_a_duplicate_with_an_event() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let first = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let report = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &first,
        &DurableRunOptions::for_test_url(fx.db.url()),
        |ctx| {
            Box::pin(async move {
                let outcome = ctx.record(|| b"\"x\"".to_vec()).await?;
                assert!(matches!(outcome, super::DurableStepOutcome::Succeeded(_)));
                ctx.new_segment(b"{}".to_vec(), None)
            })
        },
    )
    .await
    .expect("the first wake-up runs");
    assert!(
        matches!(
            report.outcome,
            super::DurableTurnOutcome::NewSegment {
                new_segment_first_seq: 1,
                ..
            }
        ),
        "{:?}",
        report.outcome
    );
    insert_inbox_step_end(&fx, run, 1, 1).await;
    let second = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let report = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &second,
        &DurableRunOptions::for_test_url(fx.db.url()),
        |_ctx| Box::pin(async move { Ok(DurableBodyResult::Completed(b"null".to_vec())) }),
    )
    .await
    .expect("the second wake-up runs");
    assert!(matches!(
        report.outcome,
        super::DurableTurnOutcome::Completed { .. }
    ));
    let rows = fx
        .db
        .client()
        .query(
            "SELECT step_seq, code FROM perennial.perennial_workflow_run_events \
             WHERE workflow_run_id = $1 AND kind = $2",
            &[&run, &WorkflowEventKind::DuplicateInboxDropped.to_db_code()],
        )
        .await
        .expect("read the dropped item events");
    assert_eq!(rows.len(), 1, "one dropped duplicate event: {rows:?}");
    assert_eq!(rows[0].get::<_, Option<i32>>("step_seq"), Some(1));
    assert_eq!(
        rows[0].get::<_, Option<i16>>("code"),
        Some(DroppedInboxKind::StepEnded.code())
    );
}

/// An inbox item of the active segment whose step has no row is a history
/// contract error, not an item that the wake-up skips.
#[tokio::test]
async fn an_inbox_item_of_the_active_segment_for_an_unknown_step_fails_loud() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    insert_inbox_step_end(&fx, run, 999, 1).await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let result = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &begun,
        &DurableRunOptions::for_test_url(fx.db.url()),
        |_ctx| Box::pin(async move { Ok(DurableBodyResult::Completed(b"null".to_vec())) }),
    )
    .await;
    match result {
        Err(BrokerError::ReadContract(breach)) => {
            let text = breach.to_string();
            assert!(text.contains("999"), "{text}");
            assert!(text.contains(&run.to_string()), "{text}");
        }
        other => panic!("expected a broken contract, got {other:?}"),
    }
}

/// A step whose kind carries `"HDS1"` metadata and whose stored metadata does
/// not decode is a shape error of the step read, never a step without
/// metadata.
#[tokio::test]
async fn a_step_with_metadata_that_does_not_decode_is_a_shape_error() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let first = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let report = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &first,
        &DurableRunOptions::for_test_url(fx.db.url()),
        |ctx| {
            Box::pin(async move {
                let handle = ctx
                    .start_task(DurableTaskRequest::new("work.echo", b"\"x\"".to_vec()))
                    .await?;
                let _ = ctx.await_step(handle)?;
                Ok(DurableBodyResult::Completed(b"null".to_vec()))
            })
        },
    )
    .await
    .expect("the first wake-up runs");
    assert!(matches!(
        report.outcome,
        super::DurableTurnOutcome::Suspend { .. }
    ));
    let changed = fx
        .db
        .client()
        .execute(
            "UPDATE perennial.perennial_workflow_run_steps SET static_input = $2 \
             WHERE workflow_run_id = $1 AND step_seq = 1",
            &[&run, &b"not-heds1".to_vec()],
        )
        .await
        .expect("plant the malformed metadata");
    assert_eq!(changed, 1);
    let _ = fx.complete_one_queued_task(b"\"x\"").await;
    let second = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let result = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &second,
        &DurableRunOptions::for_test_url(fx.db.url()),
        |ctx| {
            Box::pin(async move {
                let handle = ctx
                    .start_task(DurableTaskRequest::new("work.echo", b"\"x\"".to_vec()))
                    .await?;
                let _ = ctx.await_step(handle)?;
                Ok(DurableBodyResult::Completed(b"null".to_vec()))
            })
        },
    )
    .await;
    match result {
        Err(BrokerError::RowDecode(RowDecodeError::Shape {
            statement: "durable_load_active_segment_steps",
            reason,
        })) => {
            assert!(reason.contains("step 1"), "{reason}");
            assert!(reason.contains("does not decode"), "{reason}");
        }
        other => panic!("expected a row shape error, got {other:?}"),
    }
}

async fn cancelled_step_error(
    kind: DurableStepKind,
    task_run_id: Option<Uuid>,
    child_workflow_run_id: Option<Uuid>,
) -> BrokerError {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let first = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let _ = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &first,
        &DurableRunOptions::for_test_url(fx.db.url()),
        |ctx| {
            Box::pin(async move {
                let handle = ctx
                    .start_task(DurableTaskRequest::new("work.echo", b"\"x\"".to_vec()))
                    .await?;
                let _ = ctx.await_step(handle)?;
                Ok(DurableBodyResult::Completed(b"null".to_vec()))
            })
        },
    )
    .await
    .expect("the first wake-up runs");
    let _ = fx.complete_one_queued_task(b"\"x\"").await;
    let meta = DurableStepMetadata::for_target("work.echo").encode();
    let _covered = perennial_core_store::test_support::partitions::covered_workflow_range(
        &fx.pool,
        fx.wf_rc_id,
        chrono::Utc::now(),
    )
    .await;
    fx.db
        .client()
        .execute(
            "INSERT INTO perennial.perennial_workflow_run_steps ( \
                 workflow_run_id, step_seq, retention_class_id, kind, state, segment, \
                 started_at, ended_at, ended_rank, task_run_id, child_workflow_run_id, \
                 static_input, span_id, wake_up_span_id \
             ) VALUES ( \
                 $1, 2, $2, $3, 7::smallint, 1, perennial.perennial_now(), \
                 perennial.perennial_now(), 1, $4, $5, $6, \
                 perennial.perennial_mint_span_id(), perennial.perennial_mint_span_id() \
             )",
            &[
                &run,
                &fx.wf_rc_id,
                &kind.to_db_code(),
                &task_run_id,
                &child_workflow_run_id,
                &meta,
            ],
        )
        .await
        .expect("insert the cancelled step without its cause fact");
    let second = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    match run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &second,
        &DurableRunOptions::for_test_url(fx.db.url()),
        |_ctx| Box::pin(async move { Ok(DurableBodyResult::Completed(b"null".to_vec())) }),
    )
    .await
    {
        Err(error) => error,
        other => panic!("expected a contract error, got {other:?}"),
    }
}

/// A cancelled task or child step whose cause fact is missing is a contract
/// error, never a cancelled step with no cause.
#[tokio::test]
async fn a_cancelled_step_without_its_cause_fact_fails_loud() {
    let missing_task_id = cancelled_step_error(DurableStepKind::QueuedTask, None, None).await;
    let task_text = breach_text(&missing_task_id);
    assert!(task_text.contains("no task_run_id"), "{task_text}");
    let task_id =
        perennial_core_store::history::identity::uuid7::mint_task_id().expect("a task id");
    let missing_end = cancelled_step_error(DurableStepKind::InlineTask, Some(task_id), None).await;
    let end_text = breach_text(&missing_end);
    assert!(end_text.contains("has no end row"), "{end_text}");
    let missing_child = cancelled_step_error(DurableStepKind::ChildWorkflow, None, None).await;
    let child_text = breach_text(&missing_child);
    assert!(
        child_text.contains("no child_workflow_run_id"),
        "{child_text}"
    );
}

/// A dry replay holds only the run it replays: no wake-up claim fence and no
/// claim generation.
#[test]
fn a_dry_replay_context_has_no_fence_and_no_generation() {
    let run = WorkflowRunLocation {
        workflow_run_id: Uuid::from_u128(0x0193_0000_0000_7000_8000_0000_0000_0001),
        retention_class_id: 4,
    };
    let wake_up = super::frontier::ContextWakeUp::DryReplay { run };
    assert!(wake_up.is_dry_replay());
    assert_eq!(wake_up.location(), run);
    assert_eq!(wake_up.fence(), None);
    assert_eq!(wake_up.generation(), None);
}

/// A cancelled task step without its cause is an unreadable outcome on
/// replay, never a cancelled outcome with no cause; a kind with no cause by
/// design reads as no cause.
#[test]
fn a_cancelled_step_with_a_cause_kind_and_no_cause_does_not_read() {
    let step = |kind: DurableStepKind| RecordedStepRow {
        step_seq: 1,
        kind,
        state: DurableStepState::Cancelled,
        segment: 1,
        task_run_id: Some(Uuid::nil()),
        child_workflow_run_id: None,
        input_digest: None,
        due_at: None,
        started_at: None,
        ended_at: None,
        ended_rank: None,
        wait_member_step_seqs: None,
        remaining_members: None,
        inline_attempt_claimed_at: None,
        inline_attempt_began_at: None,
        inline_attempt_claim_generation: None,
        metadata: Some(DurableStepMetadata::for_target("work.echo")),
    };
    let codec = NoValueCodec;
    let cursor = ReplayCursor::new(
        1,
        0,
        Some(10),
        vec![step(DurableStepKind::QueuedTask)],
        vec![],
    );
    let error = cursor
        .decode_outcome(1, &codec, Uuid::nil(), CodecRole::Output)
        .expect_err("a task step needs its cause");
    let OutcomeNotDecoded::RecordUnreadable(mismatch) = error else {
        panic!("a missing cause is a broken record: {error:?}");
    };
    assert_eq!(mismatch.reason(), QuarantineReason::RecordUnreadable);
    let cursor = ReplayCursor::new(
        1,
        0,
        Some(10),
        vec![step(DurableStepKind::StopSteps)],
        vec![],
    );
    let outcome = cursor
        .decode_outcome(1, &codec, Uuid::nil(), CodecRole::Output)
        .expect("stop_steps has no cause by design");
    assert!(matches!(
        outcome,
        super::DurableStepOutcome::Cancelled {
            cancel_cause: None,
            ..
        }
    ));
}
