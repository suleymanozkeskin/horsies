//! The tests of `workflow_engine::port_tests::error_handling::lost_and_failed_steps` that use the layer worker.

use crate::worker_test_support::reaped_attempts::lose_by_reaper;
use perennial_core_durable::durable_test_support::error_handling_lost_and_failed_steps::held_task;
use perennial_core_durable::durable_test_support::held_graph::HeldGraph;
use perennial_core_model::catalog::BuiltInCode;
use perennial_core_store::broker::workflow_reads::{
    StepFailureCode, WorkflowStepOutcomeRead, WorkflowStepState,
};
use perennial_core_store::test_support::LogCapture;
use perennial_core_store::workflow_engine::graph_runtime::{GraphEdge, GraphEndRule};

/// A step whose attempt the reaper settles after its worker died reads the same failed outcome as a step that
/// the recovery end writes directly: the code of a lost attempt, no retry. The steps that need it are skipped, and
/// a step that tolerates its failure runs.
#[tokio::test]
async fn a_step_attempt_that_the_reaper_settles_after_its_worker_died_reads_as_lost_with_its_worker(
) {
    let mut graph = HeldGraph::start(
        vec![
            held_task(1, "lost", vec![]),
            held_task(2, "needs", vec![GraphEdge::succeeded(1)]),
            held_task(3, "tolerant", vec![GraphEdge::ended(1)]),
        ],
        GraphEndRule::all_of(None, vec![GraphEdge::ended(2), GraphEdge::ended(3)]),
    )
    .await;

    let capture = LogCapture::new();
    let capturing = capture.set_default();
    let report = lose_by_reaper(&mut graph, "lost").await;
    drop(capturing);

    assert_eq!(report.workers.len(), 1, "{report:?}");
    assert_eq!(
        report.workers[0].begun_attempts_handled, 1,
        "the reaper settled the begun attempt of the step: {report:?}"
    );
    let ended = capture.lines_starting(tracing::Level::INFO, "stale RUNNING task marked FAILED");
    assert_eq!(ended.len(), 1, "{ended:?}");
    assert_eq!(
        ["attempt", "workflow_run_id", "step_seq"].map(|name| ended[0].field(name)),
        [Some("1"), Some(graph.run.to_string().as_str()), Some("1")],
        "the record names the attempt and its step: {ended:?}"
    );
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
    graph.finish().await;
}
