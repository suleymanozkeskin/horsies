//! Tests of the settle of a durable body's return against the run as its
//! locked row shows it: a command that moved the run into its ending while the
//! body ran keeps the ending's end and result (the return is dropped); a
//! wake-up that lost its claim writes nothing; a wake-up that ends before
//! it loads a segment reports no segment; and a new segment that meets a
//! pause or an ending writes nothing of the segment, each for its own cause.
//! Each test runs the engine's
//! production path (`run_durable_wake_up`) on PostgreSQL; the command is the
//! operator's command (`run_workflow_run_command`), issued from the body while
//! the wake-up holds its claim.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use uuid::Uuid;

use super::claim_fence_tests::steal_the_claim;
use super::tests::DurableFixture;
use super::*;
use crate::broker::core_rows::StatementLog;
use crate::catalog::{
    EndingTaskPolicy, WorkflowFailureCause, WorkflowRunState, WorkflowStateChangeCause,
};
use crate::core::history::identity::uuid7::mint_workflow_id;
use crate::db::CorePool;
use crate::workflow_engine::args_merge::decode_step_error_envelope;
use crate::workflow_engine::lifecycle::{
    run_workflow_run_command, CommandAnswer, CommandIssuer, WorkflowRunCommand,
    WorkflowRunCommandAction,
};
use crate::workflow_engine::wake_up::BegunWakeUp;

/// The output that the body returns after the command.
const BODY_OUTPUT: &[u8] = b"\"the output of the body\"";

/// The reason of the operator's commands.
const OPERATOR_REASON: &str = "stopped by the operator during the body";

/// Runs the operator's `action` on `run` and requires that it applies.
pub(super) async fn operator_command(
    pool: &CorePool,
    run: Uuid,
    class: i16,
    action: WorkflowRunCommandAction,
) {
    let command = WorkflowRunCommand {
        target: crate::broker::workflow_reads::WorkflowRunLocation {
            workflow_run_id: run,
            retention_class_id: class,
        },
        command_id: mint_workflow_id().expect("command id"),
        operator_reason: OPERATOR_REASON.to_owned(),
        issuer: CommandIssuer::Operator,
        action,
    };
    let answer = Box::pin(run_workflow_run_command(
        pool,
        StatementLog::Off,
        None,
        &command,
    ))
    .await;
    assert!(
        matches!(answer, Ok(CommandAnswer::Applied { .. })),
        "the command {action:?} on {run} applies, got {answer:?}"
    );
}

pub(super) const CANCEL: WorkflowRunCommandAction = WorkflowRunCommandAction::Cancel {
    running_steps: EndingTaskPolicy::IncludeRunning,
};

const FAIL: WorkflowRunCommandAction = WorkflowRunCommandAction::Fail {
    running_steps: EndingTaskPolicy::IncludeRunning,
};

/// One turn of `run` whose body optionally starts a task step, then has the
/// operator run `action` on the run, then returns [`BODY_OUTPUT`].
async fn return_after_command(
    fx: &DurableFixture,
    begun: &BegunWakeUp,
    run: Uuid,
    open_step: bool,
    action: WorkflowRunCommandAction,
) -> DurableWakeUpReport {
    let pool = Arc::clone(&fx.pool);
    let class = fx.wf_rc_id;
    run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        begun,
        &DurableRunOptions::for_test_url(fx.db.url()),
        move |ctx| {
            Box::pin(async move {
                if open_step {
                    let _step = ctx
                        .start_task(DurableTaskRequest::new("work.echo", b"1".to_vec()))
                        .await?;
                }
                operator_command(&pool, run, class, action).await;
                Ok(DurableBodyResult::Completed(BODY_OUTPUT.to_vec()))
            })
        },
    )
    .await
    .expect("the turn runs")
}

/// The stored end facts of `run`: its state, its result or error, and the
/// cause of its ending.
async fn end_of(fx: &DurableFixture, run: Uuid) -> (i16, Option<Vec<u8>>, Option<i16>) {
    let row = fx
        .db
        .client()
        .query_one(
            "SELECT state, result_or_error, ending_cause FROM horsies.horsies_workflow_runs \
             WHERE id = $1",
            &[&run],
        )
        .await
        .expect("read the end of the run");
    (row.get(0), row.get(1), row.get(2))
}

/// A body that returns while an operator's cancel moved its run into its
/// ending (one open step): the ending keeps its end. The run ends cancelled,
/// by the operator's cause, with no result: the body's output is dropped. The
/// engine once ended such a run with the body's output under the end
/// `Cancelled`, which the end statement refuses (the turn failed).
#[tokio::test]
async fn a_return_after_an_operator_cancel_with_an_open_step_ends_cancelled_without_the_output() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;

    let report = return_after_command(&fx, &begun, run, true, CANCEL).await;

    assert!(
        matches!(report.outcome, DurableTurnOutcome::Cancelled { .. }),
        "{:?}",
        report.outcome
    );
    assert_eq!(
        end_of(&fx, run).await,
        (
            WorkflowRunState::Cancelled.to_db_code(),
            None,
            Some(WorkflowStateChangeCause::EndingByOperatorCancel.to_db_code()),
        )
    );
}

/// A body with no open step that returns after an operator's cancel: the run
/// ends cancelled, not completed with the body's output (the engine once
/// ended it completed: the end statement does not compare the end with the
/// ending).
#[tokio::test]
async fn a_return_after_an_operator_cancel_with_no_open_step_ends_cancelled() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;

    let report = return_after_command(&fx, &begun, run, false, CANCEL).await;

    assert!(
        matches!(report.outcome, DurableTurnOutcome::Cancelled { .. }),
        "{:?}",
        report.outcome
    );
    assert_eq!(
        end_of(&fx, run).await,
        (
            WorkflowRunState::Cancelled.to_db_code(),
            None,
            Some(WorkflowStateChangeCause::EndingByOperatorCancel.to_db_code()),
        )
    );
}

/// A body that returns after an operator's fail, with and without an open
/// step: the run ends failed with the operator's error, never completed with
/// the body's output.
#[tokio::test]
async fn a_return_after_an_operator_fail_ends_failed_with_the_operator_error() {
    let fx = DurableFixture::new().await;
    for open_step in [false, true] {
        let run = fx.start_parent(b"{}").await;
        let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;

        let report = return_after_command(&fx, &begun, run, open_step, FAIL).await;

        assert!(
            matches!(report.outcome, DurableTurnOutcome::Failed { .. }),
            "open step {open_step}: {:?}",
            report.outcome
        );
        let (state, stored, cause) = end_of(&fx, run).await;
        assert_eq!(
            state,
            WorkflowRunState::Failed.to_db_code(),
            "open step {open_step}"
        );
        assert_eq!(
            cause,
            Some(WorkflowStateChangeCause::EndingByOperatorFail.to_db_code()),
            "open step {open_step}"
        );
        let stored = stored.expect("a failed run stores its error");
        let error = decode_step_error_envelope(&stored).expect("the stored error decodes");
        assert_eq!(
            (error.code.as_str(), error.message.as_deref()),
            (
                WorkflowFailureCause::FailedByOperator.as_str(),
                Some(OPERATOR_REASON)
            ),
            "open step {open_step}"
        );
    }
}

/// A body whose wake-up lost its claim while it ran, and that returns with an
/// open step: the turn ends `LostClaim` and writes nothing. The run stays
/// active and its step stays queued for the wake-up that holds the claim. The
/// engine once moved the run into its ending and cancelled the step under the
/// lost claim (the ending function has no claim fence).
#[tokio::test]
async fn a_return_whose_wake_up_lost_its_claim_writes_no_ending() {
    let fx = Arc::new(DurableFixture::new().await);
    let run = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let thief = Arc::clone(&fx);

    let report = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &begun,
        &DurableRunOptions::for_test_url(fx.db.url()),
        move |ctx| {
            Box::pin(async move {
                let _step = ctx
                    .start_task(DurableTaskRequest::new("work.echo", b"1".to_vec()))
                    .await?;
                let _generation = steal_the_claim(&thief, run).await;
                Ok(DurableBodyResult::Completed(BODY_OUTPUT.to_vec()))
            })
        },
    )
    .await
    .expect("the turn runs");

    assert_eq!(report.outcome, DurableTurnOutcome::LostClaim);
    let (state, stored, cause) = end_of(&fx, run).await;
    assert_eq!(
        (state, stored, cause),
        (WorkflowRunState::Active.to_db_code(), None, None)
    );
    let queued: i64 = fx
        .db
        .client()
        .query_one(
            "SELECT count(*) FROM horsies.horsies_attempt_queue \
             WHERE workflow_run_id = $1 AND state = 1",
            &[&run],
        )
        .await
        .expect("count the queued step tasks")
        .get(0);
    assert_eq!(queued, 1, "the step task stays queued");
}

/// A wake-up that finds its claim gone before it loads a segment reports no
/// segment: never segment 1 with no step for a run in segment 2, which the
/// report once gave.
#[tokio::test]
async fn a_wake_up_that_lost_its_claim_before_its_load_reports_no_segment() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let first = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let moved = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &first,
        &DurableRunOptions::for_test_url(fx.db.url()),
        |ctx| Box::pin(async move { ctx.new_segment(b"{}".to_vec(), None) }),
    )
    .await
    .expect("the first turn runs");
    assert!(
        matches!(
            moved.outcome,
            DurableTurnOutcome::NewSegment { new_segment: 2, .. }
        ),
        "{:?}",
        moved.outcome
    );

    let second = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let _generation = steal_the_claim(&fx, run).await;
    let ran = Arc::new(AtomicBool::new(false));
    let body_ran = Arc::clone(&ran);
    let report = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &second,
        &DurableRunOptions::for_test_url(fx.db.url()),
        move |_ctx| {
            Box::pin(async move {
                body_ran.store(true, Ordering::SeqCst);
                Ok(DurableBodyResult::Completed(b"null".to_vec()))
            })
        },
    )
    .await
    .expect("the second turn runs");

    assert!(
        !ran.load(Ordering::SeqCst),
        "a wake-up without its claim runs no body"
    );
    assert_eq!(
        report,
        DurableWakeUpReport {
            outcome: DurableTurnOutcome::LostClaim,
            segment: SegmentLoad::NotLoaded,
        }
    );
}

/// One turn of `run` whose body has the operator run `action` on the run,
/// then asks for a new segment.
async fn new_segment_after_command(
    fx: &DurableFixture,
    begun: &BegunWakeUp,
    run: Uuid,
    action: WorkflowRunCommandAction,
) -> DurableWakeUpReport {
    let pool = Arc::clone(&fx.pool);
    let class = fx.wf_rc_id;
    run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        begun,
        &DurableRunOptions::for_test_url(fx.db.url()),
        move |ctx| {
            Box::pin(async move {
                operator_command(&pool, run, class, action).await;
                ctx.new_segment(b"{}".to_vec(), None)
            })
        },
    )
    .await
    .expect("the turn runs")
}

/// The state, the segment and the wake-up state of `run`.
async fn segment_facts_of(fx: &DurableFixture, run: Uuid) -> (i16, Option<i32>, i16) {
    let row = fx
        .db
        .client()
        .query_one(
            "SELECT state, segment, wake_up_state FROM horsies.horsies_workflow_runs \
             WHERE id = $1",
            &[&run],
        )
        .await
        .expect("read the segment of the run");
    (row.get(0), row.get(1), row.get(2))
}

/// A body that asks for a new segment after an operator's pause moved its
/// run to paused (the claim stays): nothing of the segment is written, and
/// the engine yields the wake-up (its state goes back to 1), so the next
/// wake-up finds the run paused. The engine once answered `LostClaim` for
/// the held claim and left the wake-up claimed.
#[tokio::test]
async fn a_new_segment_after_an_operator_pause_writes_no_segment_and_yields_the_wake_up() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;

    let report = new_segment_after_command(&fx, &begun, run, WorkflowRunCommandAction::Pause).await;

    assert!(
        matches!(
            report.outcome,
            DurableTurnOutcome::RunPausedAtNewSegment { .. }
        ),
        "{:?}",
        report.outcome
    );
    assert_eq!(
        segment_facts_of(&fx, run).await,
        (WorkflowRunState::Paused.to_db_code(), Some(1), 1)
    );
}

/// A body that asks for a new segment after an operator's cancel moved its
/// run into its ending: the ending keeps its end, so the new segment is
/// dropped and the ending drains: the run ends cancelled in its first
/// segment. The engine once answered `LostClaim` and left the run ending.
#[tokio::test]
async fn a_new_segment_after_an_operator_cancel_drains_the_ending() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;

    let report = new_segment_after_command(&fx, &begun, run, CANCEL).await;

    assert!(
        matches!(report.outcome, DurableTurnOutcome::Cancelled { .. }),
        "{:?}",
        report.outcome
    );
    let (state, segment, _wake_up_state) = segment_facts_of(&fx, run).await;
    assert_eq!(
        (state, segment),
        (WorkflowRunState::Cancelled.to_db_code(), Some(1))
    );
}
