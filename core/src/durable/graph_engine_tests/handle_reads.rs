//! Live PostgreSQL tests for leaf-named workflow run, step, steps, shape, and event reads across unbuilt (`build_stage = 2`), running, completed, failed, and child workflow runs.

use crate::durable_test_support::graph_harness::{GraphTestHarness, TaskHandlerOutcome};
use perennial_core_model::catalog::{GraphBuildStage, WorkflowRunState};
use perennial_core_store::broker::workflow_reads::{
    GraphShapeReadOutcome, StepSelector, WorkflowStepKind, WorkflowStepOutcomeRead,
    WorkflowStepReadOutcome, WorkflowStepState, WorkflowStepsReadOutcome,
};
use perennial_core_store::history::reads::detail::DecodedValue;
use perennial_core_store::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphChildNodeSpec, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
};
use serde_json::json;

#[tokio::test]
async fn step_and_shape_reads_cover_unbuilt_built_succeeded_failed_skipped_and_child_runs() {
    let mut h = GraphTestHarness::default_harness().await;
    h.on_task("t.a", |_| TaskHandlerOutcome::ok_json(&json!({"ok": 1})));
    h.on_task("t.fail", |_| {
        TaskHandlerOutcome::fail_with_data("USER_ERR", "step failed", br#"{"detail":7}"#.to_vec())
    });
    h.on_task("t.b", |_| TaskHandlerOutcome::ok_json(&json!("child_val")));

    h.register_builder("wf.child", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::task(
                1,
                "leaf",
                GraphTaskNodeSpec::new("t.b"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });

    h.register_builder("wf.main", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::task(1, "ok_task", GraphTaskNodeSpec::new("t.a"), vec![]),
                GraphNodeSpec::task(2, "bad_task", GraphTaskNodeSpec::new("t.fail"), vec![]),
                GraphNodeSpec::task(
                    3,
                    "skipped_task",
                    GraphTaskNodeSpec::new("t.a"),
                    vec![GraphEdge::succeeded(2)],
                ),
                GraphNodeSpec::child(
                    4,
                    "sub_call",
                    GraphChildNodeSpec::new("wf.child"),
                    vec![GraphEdge::succeeded(1)],
                ),
            ],
            end: GraphEndRule::all_of(
                Some(4),
                vec![
                    GraphEdge::succeeded(4),
                    GraphEdge::ended(2),
                    GraphEdge::ended(3),
                ],
            ),
        })
    });

    let run_id = h.start_graph("wf.main", 1, br#"{}"#).await;

    // Before first wake-up: build_stage = 2 -> GraphNotBuiltYet!
    assert_eq!(
        h.read_step(run_id, &StepSelector::ByNodeId("ok_task".to_owned()), None)
            .await,
        WorkflowStepReadOutcome::GraphNotBuiltYet
    );
    assert_eq!(
        h.read_steps(run_id, None).await,
        WorkflowStepsReadOutcome::GraphNotBuiltYet
    );
    assert_eq!(
        h.read_shape(run_id).await,
        GraphShapeReadOutcome::GraphNotBuiltYet
    );

    let _ = h.drive_until_quiescent(None, 60).await;

    let run_detail = h.read_run(run_id, None).await;
    assert_eq!(run_detail.run.state, WorkflowRunState::Completed);
    assert_eq!(run_detail.run.build_stage, Some(GraphBuildStage::Built));

    // Shape read returns all 4 canonical nodes.
    let shape = match h.read_shape(run_id).await {
        GraphShapeReadOutcome::Found(s) => s,
        other => panic!("expected Found shape, got {other:?}"),
    };
    assert_eq!(shape.nodes.len(), 4);

    // Nonexistent node ID or out-of-range seq -> StepNotInGraph.
    assert_eq!(
        h.read_step(
            run_id,
            &StepSelector::ByNodeId("no_such_node".to_owned()),
            None
        )
        .await,
        WorkflowStepReadOutcome::StepNotInGraph
    );
    assert_eq!(
        h.read_step(run_id, &StepSelector::BySeq(99), None).await,
        WorkflowStepReadOutcome::StepNotInGraph
    );

    // Read all steps ordered by step_seq.
    let steps = match h.read_steps(run_id, None).await {
        WorkflowStepsReadOutcome::Found(v) => v,
        other => panic!("expected Found steps, got {other:?}"),
    };
    assert_eq!(steps.len(), 4);

    assert_eq!(steps[0].node_id.as_deref(), Some("ok_task"));
    assert_eq!(steps[0].kind, WorkflowStepKind::QueuedTask);
    assert_eq!(steps[0].state, WorkflowStepState::Succeeded);
    assert_eq!(
        steps[0].outcome,
        Some(WorkflowStepOutcomeRead::Succeeded {
            value: DecodedValue::Decoded(br#"{"ok":1}"#.to_vec())
        })
    );

    assert_eq!(steps[1].node_id.as_deref(), Some("bad_task"));
    assert_eq!(steps[1].state, WorkflowStepState::Failed);
    match &steps[1].outcome {
        Some(WorkflowStepOutcomeRead::Failed {
            code,
            message,
            data,
            ..
        }) => {
            assert_eq!(code, "USER_ERR");
            assert_eq!(message.as_deref(), Some("step failed"));
            assert_eq!(
                data,
                &Some(DecodedValue::Decoded(br#"{"detail":7}"#.to_vec()))
            );
        }
        other => panic!("expected Failed outcome on bad_task, got {other:?}"),
    }

    assert_eq!(steps[2].node_id.as_deref(), Some("skipped_task"));
    assert_eq!(steps[2].state, WorkflowStepState::Skipped);
    assert_eq!(
        steps[2].outcome,
        Some(WorkflowStepOutcomeRead::NodeSkipped {
            node: "skipped_task".to_owned()
        })
    );

    assert_eq!(steps[3].node_id.as_deref(), Some("sub_call"));
    assert_eq!(steps[3].kind, WorkflowStepKind::ChildWorkflow);
    assert_eq!(steps[3].state, WorkflowStepState::Succeeded);
    let child_id = steps[3]
        .child_workflow_run_id
        .expect("child_workflow_run_id set");

    // Read the child workflow run & its steps directly by its root-anchored UUIDv8!
    let child_detail = h.read_run(child_id, None).await;
    assert_eq!(child_detail.run.state, WorkflowRunState::Completed);
    assert_eq!(child_detail.run.root_workflow_run_id, run_id);
    assert_eq!(child_detail.run.parent_workflow_run_id, Some(run_id));
    assert_eq!(child_detail.run.parent_step_seq, Some(4));

    let child_step = match h
        .read_step(child_id, &StepSelector::ByNodeId("leaf".to_owned()), None)
        .await
    {
        WorkflowStepReadOutcome::Found(s) => s,
        other => panic!("expected Found child leaf step, got {other:?}"),
    };
    assert_eq!(child_step.state, WorkflowStepState::Succeeded);

    let events = h.read_events(run_id).await;
    assert!(!events.is_empty());

    h.teardown().await;
}
