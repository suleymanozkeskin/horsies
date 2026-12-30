//! Tests of the facts that a started durable step always holds: a started
//! child step names its child run, and a durable run holds its segment. A
//! row without such a fact is a defect; the engine fails loud with the
//! statement that read it, never skips the step or reads a made-up segment.
#![cfg_attr(
    not(test),
    allow(
        clippy::unwrap_used,
        clippy::wildcard_enum_match_arm,
        clippy::large_futures,
        clippy::large_stack_frames,
        unused_macros,
        reason = "test helpers, open to the tests of another crate"
    )
)]
#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;

use super::frontier::{load_child_run_row_in, load_durable_run_row_in};
use super::tests::DurableFixture;
use super::*;
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{CheckoutClass, IsolationLevel, ParameterType};
use perennial_core_model::catalog::{EndingTaskPolicy, WorkflowRunState};
use perennial_core_store::broker::core_rows::{execute_unnamed_in, roll_back, StatementLog};
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::history::identity::uuid7::mint_workflow_id;
use perennial_core_store::workflow_engine::lifecycle::{
    run_workflow_run_command, CommandAnswer, CommandIssuer, WorkflowRunCommand,
    WorkflowRunCommandAction,
};

/// One turn of the parent: it starts the child `dur.child` and waits on it.
async fn start_a_child_and_wait(fx: &DurableFixture) -> DurableWakeUpReport {
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &begun,
        &DurableRunOptions::for_test_url(fx.db.url()),
        |ctx| {
            Box::pin(async move {
                let child = ctx
                    .start_child(DurableChildRequest::new("dur.child", b"{}".to_vec()))
                    .await?;
                ctx.await_step(child)?;
                Ok(DurableBodyResult::Completed(b"null".to_vec()))
            })
        },
    )
    .await
    .expect("the turn runs")
}

/// The operator cancels `run`, running steps included.
pub(crate) async fn cancel(fx: &DurableFixture, run: uuid::Uuid) {
    cancel_with(fx, run, EndingTaskPolicy::IncludeRunning).await;
}

/// The operator cancels `run`; `running_steps` says what its running steps do.
pub(super) async fn cancel_with(
    fx: &DurableFixture,
    run: uuid::Uuid,
    running_steps: EndingTaskPolicy,
) {
    let command = WorkflowRunCommand {
        target: perennial_core_store::broker::workflow_reads::WorkflowRunLocation {
            workflow_run_id: run,
            retention_class_id: fx.wf_rc_id,
        },
        command_id: mint_workflow_id().expect("command id"),
        operator_reason: "cancel the parent".to_owned(),
        issuer: CommandIssuer::Operator,
        action: WorkflowRunCommandAction::Cancel { running_steps },
    };
    let answer = Box::pin(run_workflow_run_command(
        &fx.pool,
        StatementLog::Off,
        None,
        &command,
    ))
    .await;
    assert!(
        matches!(answer, Ok(CommandAnswer::Applied { .. })),
        "the cancel applies, got {answer:?}"
    );
}

/// A started child step whose row names no child run (a defect: its start
/// writes the child with the step) is a row shape error of the step read at
/// the parent's ending drain, never a step that the drain skips: the drain
/// once skipped it, so no cancel reached the child, the parent's open step
/// never closed, and its ending suspended again and again.
#[tokio::test]
async fn an_ending_drain_that_meets_a_started_child_step_without_its_child_fails_loud() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let first = start_a_child_and_wait(&fx).await;
    assert!(
        matches!(first.outcome, DurableTurnOutcome::Suspend { .. }),
        "{:?}",
        first.outcome
    );
    let erased = fx
        .db
        .client()
        .execute(
            "UPDATE perennial.perennial_workflow_run_steps SET child_workflow_run_id = NULL \
             WHERE workflow_run_id = $1 AND kind = 4 AND state = 3",
            &[&run],
        )
        .await
        .expect("erase the child of the started child step");
    assert_eq!(erased, 1, "the parent's child step is started");
    cancel(&fx, run).await;

    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let drained = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &begun,
        &DurableRunOptions::for_test_url(fx.db.url()),
        |_ctx| Box::pin(async move { Ok(DurableBodyResult::Completed(b"null".to_vec())) }),
    )
    .await;

    assert!(
        matches!(
            &drained,
            Err(BrokerError::RowDecode(RowDecodeError::Shape {
                statement: "durable_load_active_segment_steps",
                ..
            }))
        ),
        "{drained:?}"
    );
}

/// A durable run's row holds its segment and its first step (CHECK
/// `perennial_workflow_runs_graph_facts_by_form`); a row without them is a row
/// shape error, never segment 1 from step 0, which the read once made up.
/// The parent reads a child of either form with its child read, which needs
/// no segment.
#[tokio::test]
async fn a_durable_run_row_without_its_segment_is_a_shape_error_and_a_child_read_needs_none() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let run_leaf = run_leaf_of(&fx, run).await;
    let lift_the_form_check = perennial_core_store::test_support::schema_rules::lift_statement(
        fx.db.client(),
        "perennial_workflow_runs",
        "perennial_workflow_runs_graph_facts_by_form",
    )
    .await;
    let deadline = fx.pool.worker_parent_work_deadline();
    let mut connection = fx
        .pool
        .checkout_before(CheckoutClass::Batch, deadline)
        .await
        .expect("a connection");
    let mut tx = connection
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("a transaction");
    erase_the_segment_in(&mut tx, &lift_the_form_check, run, deadline).await;

    let durable = load_durable_run_row_in(
        &mut tx,
        StatementLog::Off,
        &run_leaf,
        perennial_core_store::broker::workflow_reads::WorkflowRunLocation {
            workflow_run_id: run,
            retention_class_id: fx.wf_rc_id,
        },
        None,
        false,
        deadline,
    )
    .await;
    assert!(
        matches!(
            &durable,
            Err(BrokerError::RowDecode(RowDecodeError::Shape {
                statement: "durable_load_run_row",
                ..
            }))
        ),
        "{durable:?}"
    );
    let child = load_child_run_row_in(
        &mut tx,
        StatementLog::Off,
        &run_leaf,
        run,
        fx.wf_rc_id,
        deadline,
    )
    .await
    .expect("the child read needs no segment")
    .expect("the run has a row");
    assert_eq!(child.state, WorkflowRunState::Active.to_db_code());
    roll_back(tx, deadline).await.expect("roll back");
}

/// Writes the defect in `tx`: the CHECK holds the segment of a durable run,
/// so `tx` lifts it (`lift_the_form_check`, the lift statement of
/// `perennial_workflow_runs_graph_facts_by_form`) and erases the segment and
/// the first step of `run`; the rollback of `tx` restores both. The update
/// names the partitioned table, which routes it to the leaf of `run`, and
/// sets no partition key.
async fn erase_the_segment_in(
    tx: &mut perennial_core_db::db::Transaction<'_>,
    lift_the_form_check: &str,
    run: uuid::Uuid,
    deadline: perennial_core_db::db::WorkDeadline,
) {
    execute_unnamed_in(
        tx,
        StatementLog::Off,
        "test_drop_form_check",
        lift_the_form_check,
        &[],
        &[],
        deadline,
    )
    .await
    .expect("lift the form CHECK in this transaction");
    execute_unnamed_in(
        tx,
        StatementLog::Off,
        "test_erase_segment",
        "UPDATE perennial.perennial_workflow_runs \
         SET segment = NULL, segment_first_seq = NULL WHERE id = $1",
        &[ParameterType::Uuid],
        &[&run],
        deadline,
    )
    .await
    .expect("erase the segment of the run");
}

/// The name of the run leaf of `run`.
async fn run_leaf_of(fx: &DurableFixture, run: uuid::Uuid) -> String {
    let row = fx
        .db
        .client()
        .query_one(
            "SELECT tableoid::regclass::text FROM perennial.perennial_workflow_runs WHERE id = $1",
            &[&run],
        )
        .await
        .expect("read the leaf of the run");
    let qualified: String = row.get(0);
    qualified
        .strip_prefix("perennial.")
        .unwrap_or(&qualified)
        .to_owned()
}
