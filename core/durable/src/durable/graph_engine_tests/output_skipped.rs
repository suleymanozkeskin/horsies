//! Tests for `g.end(output, completes_when)` output-reachability and sink-node validation rules (eliminating unreachable/skipped workflow outputs at build and `check_inputs` time) plus outputless `AnyOf`/`QuorumOf` end-join runs.

use crate::durable_test_support::graph_harness::{GraphTestHarness, TaskHandlerOutcome};
use perennial_core_model::catalog::WorkflowRunState;
use perennial_core_store::workflow_engine::graph_runtime::{
    validate_graph_blueprint, GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec,
    GraphTaskNodeSpec, GraphValidationProblem,
};
use serde_json::json;

#[test]
fn output_node_not_required_to_succeed_by_end_join_is_refused_before_run() {
    // End uses AnyOf([1, 2]) while declaring output = Some(1): if node 2 succeeds
    // and node 1 skips/fails, end join would be met without an output value.
    let bp_any = GraphBlueprint {
        nodes: vec![
            GraphNodeSpec::task(1, "a", GraphTaskNodeSpec::new("t.a"), vec![]),
            GraphNodeSpec::task(2, "b", GraphTaskNodeSpec::new("t.b"), vec![]),
        ],
        end: GraphEndRule::any_of(
            Some(1),
            vec![GraphEdge::succeeded(1), GraphEdge::succeeded(2)],
        ),
    };
    let errs = validate_graph_blueprint(&bp_any).unwrap_err();
    assert!(errs.iter().any(|p| matches!(
        p,
        GraphValidationProblem::OutputNodeNotRequiredByEndJoin { output_step_seq: 1 }
    )));

    // End uses AllOf([1.ended()]) while declaring output = Some(1): also refused!
    let bp_ended = GraphBlueprint {
        nodes: vec![GraphNodeSpec::task(
            1,
            "a",
            GraphTaskNodeSpec::new("t.a"),
            vec![],
        )],
        end: GraphEndRule::all_of(Some(1), vec![GraphEdge::ended(1)]),
    };
    let errs2 = validate_graph_blueprint(&bp_ended).unwrap_err();
    assert!(errs2.iter().any(|p| matches!(
        p,
        GraphValidationProblem::OutputNodeNotRequiredByEndJoin { output_step_seq: 1 }
    )));

    // Omitting a sink node from `completes_when` is also refused!
    let bp_sink = GraphBlueprint {
        nodes: vec![
            GraphNodeSpec::task(1, "a", GraphTaskNodeSpec::new("t.a"), vec![]),
            GraphNodeSpec::task(2, "orphan_sink", GraphTaskNodeSpec::new("t.b"), vec![]),
        ],
        end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
    };
    let errs3 = validate_graph_blueprint(&bp_sink).unwrap_err();
    assert!(errs3.iter().any(|p| matches!(
        p,
        GraphValidationProblem::SinkNodeNotInEndJoin { step_seq: 2, .. }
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
                GraphNodeSpec::task(1, "a", GraphTaskNodeSpec::new("t.a"), vec![]),
                GraphNodeSpec::task(2, "b", GraphTaskNodeSpec::new("t.fail"), vec![]),
            ],
            end: GraphEndRule::any_of(None, vec![GraphEdge::succeeded(1), GraphEdge::succeeded(2)]),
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

/// A parent graph of a task `sibling` (step 1), a child workflow `child`
/// (step 2) that fails, and a node `gate` (step 3) joined over both with
/// `rule`. Runs it until nothing is ready and returns the state of `gate`.
async fn state_of_a_join_over_a_sibling_and_a_failed_child(
    sibling_task: &'static str,
    rule: perennial_core_store::workflow_engine::graph_runtime::GraphJoinRule,
) -> perennial_core_store::broker::workflow_reads::WorkflowStepState {
    use perennial_core_store::broker::workflow_reads::{StepSelector, WorkflowStepReadOutcome};
    use perennial_core_store::workflow_engine::graph_runtime::GraphChildNodeSpec;

    let mut h = GraphTestHarness::default_harness().await;
    h.on_task("t.fail", |_| TaskHandlerOutcome::fail("USER_ERR", "failed"));
    h.on_task("t.b", |_| TaskHandlerOutcome::ok_json(&json!(7)));
    h.register_builder("wf.child", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::task(
                1,
                "child_task",
                GraphTaskNodeSpec::new("t.fail"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });
    h.register_builder("wf.main", 1, move |_| {
        Ok(GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::task(1, "sibling", GraphTaskNodeSpec::new(sibling_task), vec![]),
                GraphNodeSpec::child(2, "child", GraphChildNodeSpec::new("wf.child"), vec![]),
                GraphNodeSpec::task(
                    3,
                    "gate",
                    GraphTaskNodeSpec::new("t.a"),
                    vec![GraphEdge::succeeded(1), GraphEdge::succeeded(2)],
                )
                .with_join_rule(rule),
            ],
            end: GraphEndRule::all_of(None, vec![GraphEdge::ended(3)]),
        })
    });
    let run = h.start_graph("wf.main", 1, br#"{}"#).await;
    let _ = h.drive_until_quiescent(None, 80).await;
    let state = match h
        .read_step(run, &StepSelector::ByNodeId("gate".to_owned()), None)
        .await
    {
        WorkflowStepReadOutcome::Found(record) => record.state,
        other => panic!("expected the step gate, got {other:?}"),
    };
    h.teardown().await;
    state
}

/// A child workflow step whose run failed counts toward no any-of join: with
/// its sibling failed too, the any-of node is skipped.
#[tokio::test]
async fn an_any_of_node_does_not_count_a_failed_child_step() {
    use perennial_core_store::workflow_engine::graph_runtime::GraphJoinRule;

    let state =
        state_of_a_join_over_a_sibling_and_a_failed_child("t.fail", GraphJoinRule::AnyOf).await;

    assert_eq!(
        state,
        perennial_core_store::broker::workflow_reads::WorkflowStepState::Skipped
    );
}

/// A failed child workflow step counts toward no quorum: with one sibling
/// succeeded and a quorum of two, the quorum node is skipped.
#[tokio::test]
async fn a_quorum_node_does_not_count_a_failed_child_step() {
    use perennial_core_store::workflow_engine::graph_runtime::GraphJoinRule;

    let state = state_of_a_join_over_a_sibling_and_a_failed_child(
        "t.b",
        GraphJoinRule::QuorumOf { min_met: 2 },
    )
    .await;

    assert_eq!(
        state,
        perennial_core_store::broker::workflow_reads::WorkflowStepState::Skipped
    );
}

/// A child workflow whose graph names no output completes its parent step
/// with the value `null`, and the parent run that outputs that step
/// completes with `null`.
#[tokio::test]
async fn an_outputless_child_completes_its_parent_step_with_a_null_value() {
    use perennial_core_store::broker::workflow_reads::{
        StepSelector, WorkflowStepOutcomeRead, WorkflowStepReadOutcome, WorkflowStepState,
    };
    use perennial_core_store::history::reads::DecodedValue;
    use perennial_core_store::workflow_engine::graph_runtime::GraphChildNodeSpec;

    let mut h = GraphTestHarness::default_harness().await;
    h.on_task("t.a", |_| TaskHandlerOutcome::ok_json(&json!("ignored")));
    h.register_builder("wf.child", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::task(
                1,
                "work",
                GraphTaskNodeSpec::new("t.a"),
                vec![],
            )],
            end: GraphEndRule::all_of(None, vec![GraphEdge::succeeded(1)]),
        })
    });
    h.register_builder("wf.main", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::child(
                1,
                "child",
                GraphChildNodeSpec::new("wf.child"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });
    let run = h.start_graph("wf.main", 1, br#"{}"#).await;
    let _ = h.drive_until_quiescent(None, 60).await;

    let step = match h
        .read_step(run, &StepSelector::ByNodeId("child".to_owned()), None)
        .await
    {
        WorkflowStepReadOutcome::Found(step) => step,
        other => panic!("expected the child step, got {other:?}"),
    };
    assert_eq!(step.state, WorkflowStepState::Succeeded);
    assert_eq!(
        step.outcome,
        Some(WorkflowStepOutcomeRead::Succeeded {
            value: DecodedValue::Decoded(b"null".to_vec())
        })
    );
    let detail = h.read_run(run, None).await;
    assert_eq!(detail.run.state, WorkflowRunState::Completed);
    assert_eq!(
        detail.result_or_error,
        Some(DecodedValue::Decoded(b"null".to_vec()))
    );
    h.teardown().await;
}
