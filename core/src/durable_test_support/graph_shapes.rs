//! Helpers of the tests of `workflow_engine::port_tests::graph_shapes`.

use crate::durable_test_support::graph_harness::GraphTestHarness;
use perennial_core_model::catalog::WorkflowRunState;
use perennial_core_store::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
};
use uuid::Uuid;

pub(crate) const GRAPH: &str = "wf.main";

pub(crate) const OTHER_GRAPH: &str = "wf.child";

/// A harness whose two graphs have one task each, in a node of another name.
pub(crate) async fn harness() -> GraphTestHarness {
    let mut h = GraphTestHarness::default_harness().await;
    for (workflow, node) in [(GRAPH, "main"), (OTHER_GRAPH, "other")] {
        h.register_builder(workflow, 1, move |_| {
            let task = GraphTaskNodeSpec::new("t.a");
            Ok(GraphBlueprint {
                nodes: vec![GraphNodeSpec::task(1, node, task, vec![])],
                end: GraphEndRule::all_of(None, vec![GraphEdge::succeeded(1)]),
            })
        });
    }
    h
}

/// Runs a run of `workflow` to its end; answers the run.
pub(crate) async fn completed_run_of(h: &GraphTestHarness, workflow: &str) -> Uuid {
    let run = h.start_graph(workflow, 1, b"{}").await;
    let _driven = h.drive_until_quiescent(None, 10).await;
    assert_eq!(
        h.read_run(run, None).await.run.state,
        WorkflowRunState::Completed
    );
    run
}

/// Deletes the row of `run`, as the end of its retention does.
pub(crate) async fn delete_run(h: &GraphTestHarness, run: Uuid) {
    let deleted =
        h.db.client()
            .execute(
                "DELETE FROM perennial.perennial_workflow_runs WHERE id = $1",
                &[&run],
            )
            .await
            .expect("delete the run");
    assert_eq!(deleted, 1);
}

/// The shape that `run` names.
pub(crate) async fn shape_of_run(h: &GraphTestHarness, run: Uuid) -> i32 {
    h.db.client()
        .query_one(
            "SELECT shape_id FROM perennial.perennial_workflow_runs WHERE id = $1",
            &[&run],
        )
        .await
        .expect("read the run")
        .get(0)
}
