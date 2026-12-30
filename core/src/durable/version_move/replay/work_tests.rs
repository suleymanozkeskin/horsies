//! Live PostgreSQL test of the work that the replay of a version move starts:
//! the next attempt of an open step belongs to the version that the run has
//! after the replay, so it starts only when the move is final. A version that
//! has no row refuses the move.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use uuid::Uuid;

use crate::durable::tests::flaky_retry_options;
use crate::durable::{
    DurableBodyResult, DurableContext, DurableTurnOutcome, InlineStepBodyError, InlineStepConfig,
    StepRetry,
};
use crate::durable_test_support::graph_harness::{
    DurableBodyFuture, GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
};
use perennial_core_db::db::{CheckoutClass, IsolationLevel};
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_store::broker::core_rows::{roll_back, StatementLog};
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::history::identity::uuid7::mint_workflow_id;
use perennial_core_store::test_support::broken_rows::breach_text;
use perennial_core_store::workflow_engine::lifecycle::WorkflowRunCommandAction;
use perennial_core_store::workflow_engine::signals::{
    prepare_signal, send_signal, SignalDedup, SignalMatchKey, SignalSendRequest, SignalSender,
};
use perennial_core_store::workflow_engine::version_move::MoveDifference;

const WORKFLOW: &str = "dur.attempts";
const SIGNAL: &str = "approve";
/// The seconds between the failure of an attempt and the next attempt.
const RETRY_DELAY_SECONDS: u32 = 60;

/// `dur.attempts` versions 1 and 2. Only version 1 accepts `approve`.
async fn fixture() -> GraphTestHarness {
    let version = |version: i16| WorkflowSpecConfig {
        form: WorkflowForm::DurableFunction,
        version,
        ..WorkflowSpecConfig::graph(WORKFLOW)
    };
    let config = HarnessConfig::default()
        .with_workflow(version(1).with_signal(SIGNAL, 4))
        .with_workflow(version(2));
    let h = GraphTestHarness::new(config).await;
    h.install_test_clock().await;
    h
}

/// A code of one inline step. Each attempt adds 1 to `attempts` and fails with
/// `FLAKY`, which is retried once, [`RETRY_DELAY_SECONDS`] later.
fn runs_a_flaky_step(
    attempts: &Arc<AtomicUsize>,
) -> impl for<'a> FnOnce(&'a mut DurableContext) -> DurableBodyFuture<'a> {
    let attempts = Arc::clone(attempts);
    move |ctx| {
        Box::pin(async move {
            let config = InlineStepConfig {
                retry: StepRetry::from_stored_options(&flaky_retry_options(1, RETRY_DELAY_SECONDS)),
                ..InlineStepConfig::default()
            };
            let _ended = ctx
                .inline_step("t.echo", b"{}".to_vec(), config, &[], move |_input| {
                    let _before = attempts.fetch_add(1, Ordering::SeqCst);
                    async {
                        Err::<Vec<u8>, _>(InlineStepBodyError::Declared {
                            error_code: "FLAKY".to_owned(),
                            error_message: None,
                            error_data: None,
                            retryable: true,
                        })
                    }
                })
                .await?;
            Ok(DurableBodyResult::Completed(b"null".to_vec()))
        })
    }
}

/// Sends the signal `approve` to `run`, which has no open wait.
async fn buffer_the_signal(h: &GraphTestHarness, run: Uuid) {
    let request = SignalSendRequest {
        target: WorkflowRunLocation {
            workflow_run_id: run,
            retention_class_id: h.workflow_class_id,
        },
        expected: perennial_core_store::workflow_engine::expected_run::ExpectedWorkflowRun::named(
            WORKFLOW.to_owned(),
        ),
        signal_name: SIGNAL.to_owned(),
        payload: b"{}".to_vec(),
        match_key: SignalMatchKey::NoKey,
        dedup: SignalDedup::ByRequestId,
        request_id: mint_workflow_id().expect("a request id"),
    };
    let prepared = prepare_signal(request, SignalSender::Caller).expect("a valid signal");
    let _accepted = send_signal(&h.pool, StatementLog::Off, None, None, &prepared)
        .await
        .expect("the signal is accepted");
}

/// The recorded steps match, and a buffered signal refuses the move. The code
/// of the refused version runs no attempt of the open step.
#[tokio::test]
async fn a_refused_move_runs_no_next_attempt_of_an_open_step() {
    let h = fixture().await;
    let run = h.start_graph(WORKFLOW, 1, b"{}").await;
    let attempts = Arc::new(AtomicUsize::new(0));
    let failed = h
        .durable_turn_of(WORKFLOW, runs_a_flaky_step(&attempts))
        .await;
    assert!(
        matches!(failed.outcome, DurableTurnOutcome::Suspend { .. }),
        "the step waits for its next attempt: {:?}",
        failed.outcome
    );
    let recorded = h
        .command(run, WorkflowRunCommandAction::MoveToVersion { version: 2 })
        .await;
    assert!(recorded.is_ok(), "{recorded:?}");
    buffer_the_signal(&h, run).await;
    h.advance_clock(i64::from(RETRY_DELAY_SECONDS) + 1).await;

    let replay = h
        .durable_turn_of(WORKFLOW, runs_a_flaky_step(&attempts))
        .await;

    assert!(
        matches!(
            replay.outcome,
            DurableTurnOutcome::VersionMoveRefused {
                difference: MoveDifference::BufferedSignalNotAccepted { .. },
                steps_recorded: 0,
            }
        ),
        "{:?}",
        replay.outcome
    );
    assert_eq!(
        attempts.load(Ordering::SeqCst),
        1,
        "the refused version ran an attempt"
    );
    h.teardown().await;
}

/// The row of a run names the version that it moved to, and no path deletes a
/// version: one with no row is refused with its id.
#[tokio::test]
async fn a_version_with_no_row_refuses_the_move_with_its_id() {
    let h = fixture().await;
    let deadline = h.pool.caller_work_deadline();
    let mut conn = h
        .pool
        .checkout_before(CheckoutClass::Batch, deadline)
        .await
        .expect("checkout");
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");

    let read = super::read_version_meta_in(&mut tx, StatementLog::Off, i32::MAX, deadline).await;

    roll_back(tx, deadline).await.expect("roll back");
    let refused = read.expect_err("no version has the id");
    assert_eq!(
        breach_text(&refused),
        format!(
            "workflow version {}, which a run moved to, has no row in perennial_workflow_versions",
            i32::MAX
        )
    );
    h.teardown().await;
}
