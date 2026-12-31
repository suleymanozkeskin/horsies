//! Live PostgreSQL test of a recorded command that meets the stored row of
//! another command with its id. The id is made from the run and the step, so no
//! other command has it.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use uuid::Uuid;

use crate::durable::tests::DurableFixture;
use crate::durable::{DurableBodyResult, DurableRunOptions};
use crate::durable_test_support::step_attempts::turn_of;
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::test_support::broken_rows::{breach_text, change_one_row};
use perennial_core_store::workflow_engine::lifecycle::WorkflowRunCommandAction;

#[tokio::test]
async fn a_recorded_command_whose_id_names_another_command_stops_the_wake_up_with_the_command() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    assert_eq!(begun.workflow_run_id, run);
    let target = fx.start_parent(b"{}").await;
    let location = WorkflowRunLocation {
        workflow_run_id: target,
        retention_class_id: fx.wf_rc_id,
    };
    let another = Uuid::from_u128(1);
    let client = perennial_core_store::test_support::connect(fx.db.url()).await;
    let options = DurableRunOptions::for_test_url(fx.db.url());

    let turn = turn_of(&fx, &begun, &options, move |ctx| {
        Box::pin(async move {
            change_one_row(
                &client,
                "INSERT INTO perennial.perennial_operator_commands \
                     (command_id, subject_id, applied_at, kind, answer, operator_reason) \
                 VALUES ($1, $2, perennial.perennial_now(), 1, 1, 'another command')",
                &[&ctx.recorded_command_id(1), &another],
            )
            .await;
            let _recorded = ctx
                .command_workflow_run(location, WorkflowRunCommandAction::Pause, "a test")
                .await?;
            Ok(DurableBodyResult::Completed(b"1".to_vec()))
        })
    })
    .await;

    let text = breach_text(&turn.expect_err("the id names another command"));
    assert!(
        text.starts_with("the recorded Pause command "),
        "the command: {text}"
    );
    assert!(
        text.ends_with(&format!(
            " on workflow run {target} breaks its contract: its id names another command, \
             OtherCommand {{ kind: 1, subject_id: Some({another}) }}"
        )),
        "{text}"
    );
}
