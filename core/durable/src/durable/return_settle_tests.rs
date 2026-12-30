//! Tests of the settle of a durable body's return against the run as its
//! locked row shows it: a command that moved the run into its ending while the
//! body ran keeps the ending's end and result (the return is dropped); a
//! wake-up that lost its claim writes nothing; a wake-up that ends before
//! it loads a segment reports no segment; a new segment that meets a
//! pause or an ending writes nothing of the segment, each for its own cause;
//! and a returned value that the value codec fails on makes the run due again later.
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
use super::engine_failure_tests::release_as;
use super::tests::DurableFixture;
use super::*;
use crate::durable_test_support::step_attempts::{turn, turn_of};
use perennial_core_db::db::CorePool;
use perennial_core_model::catalog::{
    EndingTaskPolicy, SeatEndCode, WorkflowFailureCause, WorkflowRunState, WorkflowStateChangeCause,
};
use perennial_core_model::core::value_codec::VALUE_CODEC_HEADER_LENGTH;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::history::identity::uuid7::mint_workflow_id;
use perennial_core_store::workflow_engine::args_merge::decode_step_error_envelope;
use perennial_core_store::workflow_engine::lifecycle::{
    run_workflow_run_command, CommandAnswer, CommandIssuer, WorkflowRunCommand,
    WorkflowRunCommandAction,
};
use perennial_core_store::workflow_engine::quarantine::UnreadableRecord;
use perennial_core_store::workflow_engine::unbegun_wake_up::{BegunWakeUp, WakeUpReleaseOutcome};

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
        target: perennial_core_store::broker::workflow_reads::WorkflowRunLocation {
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
            "SELECT state, result_or_error, ending_cause FROM perennial.perennial_workflow_runs \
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
    let queued = queued_step_tasks_of(&fx, run).await;
    assert_eq!(queued, 1, "the step task stays queued");
}

/// The step tasks of `run` that wait in the queue.
async fn queued_step_tasks_of(fx: &DurableFixture, run: Uuid) -> i64 {
    fx.db
        .client()
        .query_one(
            "SELECT count(*) FROM perennial.perennial_attempt_queue \
             WHERE workflow_run_id = $1 AND state = 1",
            &[&run],
        )
        .await
        .expect("count the queued step tasks")
        .get(0)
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
            "SELECT state, segment, wake_up_state FROM perennial.perennial_workflow_runs \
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

/// The data of the declared failure.
const FAILURE_DATA: &[u8] = b"{\"balance\":3}";

/// A codec that stores each value as it is, and raises for a value of this role.
struct RefusingCodec(CodecRole);

impl ValueCodec for RefusingCodec {
    fn encode(&self, data: &[u8], context: &CodecContext) -> Vec<u8> {
        assert_ne!(context.role, self.0, "the codec refuses the value");
        data.to_vec()
    }

    fn decode(&self, data: &[u8], _context: &CodecContext) -> Option<Vec<u8>> {
        Some(data.to_vec())
    }
}

/// The options of a wake-up whose codec raises for a value of `role`.
fn refusing(fx: &DurableFixture, role: CodecRole) -> DurableRunOptions {
    DurableRunOptions {
        codec: Arc::new(RefusingCodec(role)),
        ..DurableRunOptions::for_test_url(fx.db.url())
    }
}

/// A value that the end of a run stores, by the way in which the body gives it.
#[derive(Debug, Clone, Copy)]
enum ReturnedValue {
    Output,
    DataOfReturnedFailure,
    DataOfRaisedFailure,
}

impl ReturnedValue {
    const ALL: [Self; 3] = [
        Self::Output,
        Self::DataOfReturnedFailure,
        Self::DataOfRaisedFailure,
    ];

    const fn role(self) -> CodecRole {
        match self {
            Self::Output => CodecRole::Output,
            Self::DataOfReturnedFailure | Self::DataOfRaisedFailure => CodecRole::ErrorData,
        }
    }

    const fn plain(self) -> &'static [u8] {
        match self {
            Self::Output => BODY_OUTPUT,
            Self::DataOfReturnedFailure | Self::DataOfRaisedFailure => FAILURE_DATA,
        }
    }

    /// The end of a body that gives this value.
    fn end_of_body(self) -> Result<DurableBodyResult, DurableBodyError> {
        let error_code = "APP_DECLARED_ERR".to_owned();
        let error_data = Some(self.plain().to_vec());
        match self {
            Self::Output => Ok(DurableBodyResult::Completed(self.plain().to_vec())),
            Self::DataOfReturnedFailure => Ok(DurableBodyResult::Failed {
                error_code,
                error_message: None,
                error_data,
            }),
            Self::DataOfRaisedFailure => Err(DurableBodyError::WorkflowFailed {
                error_code,
                error_message: None,
                error_data,
            }),
        }
    }

    /// The stored form of this value in `end`, the stored end of the run.
    fn stored_in(self, end: Vec<u8>) -> Vec<u8> {
        match self {
            Self::Output => end,
            Self::DataOfReturnedFailure | Self::DataOfRaisedFailure => {
                decode_step_error_envelope(&end)
                    .expect("the stored failure decodes")
                    .data_stored
                    .expect("the failure keeps its data")
            }
        }
    }
}

/// Asserts that `outcome` released its run with a due time, after `steps` recorded steps.
fn assert_due_again(outcome: &DurableTurnOutcome, steps: i32) {
    assert!(
        matches!(
            outcome,
            DurableTurnOutcome::Suspend {
                next_due_at: Some(_),
                steps_recorded,
            } if *steps_recorded == steps
        ),
        "{outcome:?}"
    );
}

/// Advances the test clock past the delay of a call that is made again.
async fn after_the_release_delay(fx: &DurableFixture) {
    fx.db
        .client()
        .execute(
            "SELECT perennial.perennial_test_clock_advance(interval '61 seconds')",
            &[],
        )
        .await
        .expect("advance the test clock");
}

/// Asserts that `outcome` is the error of an engine whose codec failed on the end of the run.
fn assert_end_not_encoded(outcome: &Result<DurableTurnOutcome, BrokerError>) {
    assert!(
        matches!(outcome, Err(BrokerError::EndNotEncoded(_))),
        "{outcome:?}"
    );
}

/// A result, or the data of a declared failure, that the codec fails on: the run is due
/// again and is not quarantined. The next wake-up replays the body, and with a codec that
/// works the run ends with the value.
#[tokio::test]
async fn a_run_whose_returned_value_the_codec_fails_on_is_due_again_and_then_ends_with_it() {
    for value in ReturnedValue::ALL {
        // Each case moves the clock of its database, so it has its own.
        let fx = DurableFixture::new().await;
        let run = fx.start_parent(b"{}").await;
        let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
        let refused = turn_of(&fx, &begun, &refusing(&fx, value.role()), move |_ctx| {
            Box::pin(async move { value.end_of_body() })
        })
        .await;
        assert_end_not_encoded(&refused);
        let released = release_as(&fx, &begun, SeatEndCode::ResultRefusedByValueCodec).await;
        assert_eq!(released, WakeUpReleaseOutcome::Released, "{value:?}");
        assert_eq!(
            end_of(&fx, run).await,
            (WorkflowRunState::Active.to_db_code(), None, None),
            "{value:?}"
        );

        after_the_release_delay(&fx).await;
        let takes_each_value = DurableRunOptions::for_test_url(fx.db.url());
        let _ended = turn(&fx, &takes_each_value, move |_ctx| {
            Box::pin(async move { value.end_of_body() })
        })
        .await
        .expect("the turn with a codec that works runs");
        let (_state, end, _cause) = end_of(&fx, run).await;
        let stored = value.stored_in(end.expect("the run ended with a value"));
        assert_eq!(
            &stored[VALUE_CODEC_HEADER_LENGTH..],
            value.plain(),
            "{value:?}"
        );
    }
}

/// A codec that stores each value as it is, and raises when it opens a value of this role.
struct UnopeningCodec(CodecRole);

impl ValueCodec for UnopeningCodec {
    fn encode(&self, data: &[u8], _context: &CodecContext) -> Vec<u8> {
        data.to_vec()
    }

    fn decode(&self, data: &[u8], context: &CodecContext) -> Option<Vec<u8>> {
        assert_ne!(context.role, self.0, "the codec does not open the value");
        Some(data.to_vec())
    }
}

/// The codec fails on a stored outcome that the replay reads: the run is due again and is
/// not quarantined, and the body goes on when the codec works.
#[tokio::test]
async fn a_run_whose_stored_outcome_the_codec_fails_on_is_due_again_and_then_goes_on() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let options_with = |codec: Arc<dyn ValueCodec>| DurableRunOptions {
        codec,
        ..DurableRunOptions::for_test_url(fx.db.url())
    };
    let works = options_with(Arc::new(RefusingCodec(CodecRole::Output)));
    let does_not_open = options_with(Arc::new(UnopeningCodec(CodecRole::RecordedValue)));

    let recorded = turn(&fx, &works, |ctx| {
        Box::pin(async move {
            let _id = ctx.new_id().await?;
            Ok(DurableBodyResult::Yield)
        })
    })
    .await
    .expect("the turn that records the id runs");
    assert!(
        matches!(recorded, DurableTurnOutcome::Yield { .. }),
        "{recorded:?}"
    );

    let refused = turn(&fx, &does_not_open, |ctx| {
        Box::pin(async move {
            let _id = ctx.new_id().await?;
            Ok(DurableBodyResult::Completed(BODY_OUTPUT.to_vec()))
        })
    })
    .await
    .expect("the turn that the codec fails in runs");
    assert_due_again(&refused, 0);
    assert_eq!(
        end_of(&fx, run).await,
        (WorkflowRunState::Active.to_db_code(), None, None)
    );

    after_the_release_delay(&fx).await;
    let ended = turn(
        &fx,
        &options_with(Arc::new(UnopeningCodec(CodecRole::Input))),
        |ctx| {
            Box::pin(async move {
                let _id = ctx.new_id().await?;
                Ok(DurableBodyResult::Completed(BODY_OUTPUT.to_vec()))
            })
        },
    )
    .await
    .expect("the turn with a codec that works runs");
    assert!(
        matches!(ended, DurableTurnOutcome::Completed { .. }),
        "{ended:?}"
    );
}

/// A refused result beside an open step starts no ending: an ending would cancel the step,
/// and the replay in the next wake-up could not return the result again.
#[tokio::test]
async fn a_refused_result_beside_an_open_step_leaves_the_step_in_the_queue() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;

    let outcome = turn(&fx, &refusing(&fx, CodecRole::Output), |ctx| {
        Box::pin(async move {
            let _step = ctx
                .start_task(DurableTaskRequest::new("work.echo", b"1".to_vec()))
                .await?;
            Ok(DurableBodyResult::Completed(BODY_OUTPUT.to_vec()))
        })
    })
    .await;

    assert_end_not_encoded(&outcome);
    assert_eq!(
        end_of(&fx, run).await,
        (WorkflowRunState::Active.to_db_code(), None, None)
    );
    assert_eq!(queued_step_tasks_of(&fx, run).await, 1);
}

/// A body whose result the codec refuses after an operator's cancel: the run drops the
/// return, so it ends cancelled and waits for no repair of the codec.
#[tokio::test]
async fn a_refused_result_after_an_operator_cancel_ends_the_run_cancelled() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let (pool, class) = (Arc::clone(&fx.pool), fx.wf_rc_id);

    let outcome = turn(&fx, &refusing(&fx, CodecRole::Output), move |_ctx| {
        Box::pin(async move {
            operator_command(&pool, run, class, CANCEL).await;
            Ok(DurableBodyResult::Completed(BODY_OUTPUT.to_vec()))
        })
    })
    .await
    .expect("the turn runs");

    assert!(
        matches!(outcome, DurableTurnOutcome::Cancelled { .. }),
        "{outcome:?}"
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
