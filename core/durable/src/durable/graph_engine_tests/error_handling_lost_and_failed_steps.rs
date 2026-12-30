//! The tests of `workflow_engine::port_tests::error_handling::lost_and_failed_steps` that use the layer durable.

use crate::durable_test_support::error_handling_lost_and_failed_steps::held_task;
use crate::durable_test_support::held_graph::HeldGraph;
use perennial_core_model::catalog::{BuiltInCode, WorkflowRunState};
use perennial_core_store::broker::workflow_reads::{
    StepFailureCode, WorkflowStepOutcomeRead, WorkflowStepState,
};
use perennial_core_store::workflow_engine::graph_runtime::{GraphEdge, GraphEndRule};

/// The code of the primary error of a failed run: a run whose end join is
/// not met fails with the code `END_JOIN_NOT_MET` and carries, in its
/// detail, the error code of the first failed step in node order.
fn primary_error_code_of(
    detail: &perennial_core_store::broker::workflow_reads::WorkflowRunDetail,
) -> String {
    use perennial_core_store::history::reads::DecodedValue;

    let failure = detail
        .failure
        .as_ref()
        .expect("a failed run names its failure");
    assert_eq!(failure.code, "END_JOIN_NOT_MET");
    let Some(DecodedValue::Decoded(bytes)) = &failure.data else {
        panic!("an unmet end join carries its detail: {failure:?}");
    };
    let detail: serde_json::Value = serde_json::from_slice(bytes).expect("the detail is JSON");
    detail["primary_error_code"]
        .as_str()
        .unwrap_or_else(|| panic!("no primary error code in {detail}"))
        .to_owned()
}

/// A step whose worker died fails with the code of a lost attempt, skips
/// the steps that need it to succeed, and lets a step that tolerates its
/// failure run.
#[tokio::test]
async fn a_step_whose_worker_is_lost_fails_skips_its_dependents_and_runs_the_tolerant_one() {
    let mut graph = HeldGraph::start(
        vec![
            held_task(1, "lost", vec![]),
            held_task(2, "needs", vec![GraphEdge::succeeded(1)]),
            held_task(3, "tolerant", vec![GraphEdge::ended(1)]),
        ],
        GraphEndRule::all_of(None, vec![GraphEdge::ended(2), GraphEdge::ended(3)]),
    )
    .await;

    graph.lose("lost").await;

    let lost = graph.record("lost").await;
    assert_eq!(lost.state, WorkflowStepState::Failed);
    assert!(
        matches!(
            &lost.outcome,
            Some(WorkflowStepOutcomeRead::SystemFailure {
                code: StepFailureCode::BuiltIn(BuiltInCode::AttemptLostWithWorker),
                ..
            })
        ),
        "{:?}",
        lost.outcome
    );
    assert_eq!(graph.state("needs").await, WorkflowStepState::Skipped);
    assert_eq!(graph.state("tolerant").await, WorkflowStepState::Started);
    graph.succeed("tolerant").await;
    let detail = graph.h.read_run(graph.run, None).await;
    assert_eq!(detail.run.state, WorkflowRunState::Completed);
    graph.finish().await;
}

/// A run whose required step lost its worker fails, and the failure names
/// the code of the lost attempt.
#[tokio::test]
async fn a_run_whose_required_step_lost_its_worker_fails() {
    let mut graph = HeldGraph::start(
        vec![held_task(1, "lost", vec![])],
        GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
    )
    .await;

    graph.lose("lost").await;

    let detail = graph.h.read_run(graph.run, None).await;
    assert_eq!(detail.run.state, WorkflowRunState::Failed);
    assert_eq!(primary_error_code_of(&detail), "ATTEMPT_LOST_WITH_WORKER");
    graph.finish().await;
}

/// A run that is evaluated with two failed steps carries the error of the
/// first of them in node order, whichever step failed first in time.
#[tokio::test]
async fn a_run_with_two_failed_steps_carries_the_error_of_the_first_step_in_node_order() {
    let mut graph = HeldGraph::start(
        vec![
            held_task(1, "first", vec![]),
            held_task(2, "second", vec![]),
        ],
        GraphEndRule::all_of(None, vec![GraphEdge::succeeded(1), GraphEdge::succeeded(2)]),
    )
    .await;

    graph
        .end_only(
            "second",
            crate::durable_test_support::graph_harness::TaskHandlerOutcome::fail("BOOM", "failed"),
        )
        .await;
    graph
        .end_only(
            "first",
            crate::durable_test_support::graph_harness::TaskHandlerOutcome::fail(
                "USER_ERR", "failed",
            ),
        )
        .await;
    graph.settle().await;

    let detail = graph.h.read_run(graph.run, None).await;
    assert_eq!(detail.run.state, WorkflowRunState::Failed);
    assert_eq!(primary_error_code_of(&detail), "USER_ERR");
    graph.finish().await;
}
