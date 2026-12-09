//! Tests for `g.end(output, completes_when)` output-reachability and sink-node
//! validation rules (eliminating unreachable/skipped workflow outputs at build
//! and `check_inputs` time) plus outputless `AnyOf`/`QuorumOf` end-join runs.

use serde_json::json;

use crate::catalog::WorkflowRunState;
use crate::workflow_engine::graph_runtime::{
    validate_graph_blueprint, GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec,
    GraphTaskNodeSpec, GraphValidationProblem,
};
use crate::workflow_engine::port_tests::support::{GraphTestHarness, TaskHandlerOutcome};

#[test]
fn output_node_not_required_to_succeed_by_end_join_is_refused_before_run() {
    // End uses AnyOf([0, 1]) while declaring output = Some(0): if node 1 succeeds
    // and node 0 skips/fails, end join would be met without an output value.
    let bp_any = GraphBlueprint {
        nodes: vec![
            GraphNodeSpec::task(0, "a", GraphTaskNodeSpec::new("t.a"), vec![]),
            GraphNodeSpec::task(1, "b", GraphTaskNodeSpec::new("t.b"), vec![]),
        ],
        end: GraphEndRule::any_of(
            Some(0),
            vec![GraphEdge::succeeded(0), GraphEdge::succeeded(1)],
        ),
    };
    let errs = validate_graph_blueprint(&bp_any).unwrap_err();
    assert!(errs.iter().any(|p| matches!(
        p,
        GraphValidationProblem::OutputNodeNotRequiredByEndJoin { output_step_seq: 0 }
    )));

    // End uses AllOf([0.ended()]) while declaring output = Some(0): also refused!
    let bp_ended = GraphBlueprint {
        nodes: vec![GraphNodeSpec::task(
            0,
            "a",
            GraphTaskNodeSpec::new("t.a"),
            vec![],
        )],
        end: GraphEndRule::all_of(Some(0), vec![GraphEdge::ended(0)]),
    };
    let errs2 = validate_graph_blueprint(&bp_ended).unwrap_err();
    assert!(errs2.iter().any(|p| matches!(
        p,
        GraphValidationProblem::OutputNodeNotRequiredByEndJoin { output_step_seq: 0 }
    )));

    // Omitting a sink node from `completes_when` is also refused!
    let bp_sink = GraphBlueprint {
        nodes: vec![
            GraphNodeSpec::task(0, "a", GraphTaskNodeSpec::new("t.a"), vec![]),
            GraphNodeSpec::task(1, "orphan_sink", GraphTaskNodeSpec::new("t.b"), vec![]),
        ],
        end: GraphEndRule::all_of(Some(0), vec![GraphEdge::succeeded(0)]),
    };
    let errs3 = validate_graph_blueprint(&bp_sink).unwrap_err();
    assert!(errs3.iter().any(|p| matches!(
        p,
        GraphValidationProblem::SinkNodeNotInEndJoin { step_seq: 1, .. }
    )));
}

#[tokio::test]
async fn outputless_graph_with_any_of_end_join_completes_cleanly_with_no_output() {
    let mut h = GraphTestHarness::default_harness().await;
    h.on_task("t.a", |_| {
        TaskHandlerOutcome::ok_json(&json!("branch_a_ok"))
    });
    h.on_task("t.fail", |_| {
        TaskHandlerOutcome::fail("USER_ERR", "branch_b_err")
    });

    h.register_builder("wf.main", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::task(0, "a", GraphTaskNodeSpec::new("t.a"), vec![]),
                GraphNodeSpec::task(1, "b", GraphTaskNodeSpec::new("t.fail"), vec![]),
            ],
            end: GraphEndRule::any_of(None, vec![GraphEdge::succeeded(0), GraphEdge::succeeded(1)]),
        })
    });

    let run_id = h.start_graph("wf.main", 1, br#"{}"#).await;
    let _ = h.drive_until_quiescent(None, 40).await;

    let detail = h.read_run(run_id, None).await;
    assert_eq!(detail.run.state, WorkflowRunState::Completed);
    assert!(detail.result_or_error.is_none());
    assert!(detail.failure.is_none());

    h.teardown().await;
}
