//! The tests of `workflow_engine::port_tests::error_handling::unregistered_targets` that use the layer durable.

use crate::durable::graph_steps::GraphWakeUpOutcome;
use crate::durable_test_support::graph_harness::GraphTestHarness;
use perennial_core_model::catalog::QuarantineReason;
use perennial_core_store::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphChildNodeSpec, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
};

/// The reason that the first wake-up of a run of `node` quarantines the
/// run with.
async fn quarantine_reason_of(node: GraphNodeSpec) -> QuarantineReason {
    let mut h = GraphTestHarness::default_harness().await;
    h.register_builder("wf.main", 1, move |_| {
        Ok(GraphBlueprint {
            nodes: vec![node.clone()],
            end: GraphEndRule::all_of(None, vec![GraphEdge::ended(1)]),
        })
    });
    let _run = h.start_graph("wf.main", 1, br#"{}"#).await;
    let (_, outcome) = h.pump_one_wake_up(None).await.expect("a wake-up executed");
    h.teardown().await;
    match outcome {
        GraphWakeUpOutcome::Quarantined { reason, .. } => reason,
        other => panic!("expected a quarantine, got {other:?}"),
    }
}

/// A node whose queue or child workflow version the registry does not
/// hold quarantines the run as a deployment problem of the step start. A
/// node whose task or child workflow is not among the definitions of the
/// version is a refused build.
#[tokio::test]
async fn a_node_with_a_target_the_registry_lacks_quarantines_the_run() {
    let mut other_queue = GraphTaskNodeSpec::new("t.a");
    other_queue.queue_override = Some("no_such_queue".to_owned());
    let mut other_version = GraphChildNodeSpec::new("wf.child");
    other_version.version = Some(9);
    let cases = [
        (
            GraphNodeSpec::task(1, "n", other_queue, vec![]),
            QuarantineReason::StepStartDeploymentProblem,
        ),
        (
            GraphNodeSpec::child(1, "n", other_version, vec![]),
            QuarantineReason::StepStartDeploymentProblem,
        ),
        (
            GraphNodeSpec::task(1, "n", GraphTaskNodeSpec::new("t.unregistered"), vec![]),
            QuarantineReason::GraphBuildRefused,
        ),
        (
            GraphNodeSpec::child(1, "n", GraphChildNodeSpec::new("wf.unregistered"), vec![]),
            QuarantineReason::GraphBuildRefused,
        ),
    ];
    for (node, expected) in cases {
        let reason = quarantine_reason_of(node.clone()).await;
        assert_eq!(reason, expected, "{node:?}");
    }
}
