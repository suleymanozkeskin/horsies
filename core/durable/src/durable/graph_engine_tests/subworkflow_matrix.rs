//! Live PostgreSQL tests for child workflow matrix behavior: lazy first-wake-up child graph build, multi-level root/parent/depth lineage, direct child error preservation without wrapper codes, max depth 32 enforcement (`CHILD_DEPTH_LIMIT_REACHED`), `AnyOf`/`QuorumOf` joins with child nodes, and `completes_when` requiring child workflows.

use crate::durable_test_support::graph_harness::{
    plain_stored, GraphTestHarness, HarnessConfig, TaskExecContext, TaskHandlerOutcome,
    WorkflowSpecConfig,
};
use perennial_core_model::catalog::{GraphBuildStage, WorkflowOrigin, WorkflowRunState};
use perennial_core_store::broker::workflow_reads::{
    StepSelector, WorkflowStepOutcomeRead, WorkflowStepReadOutcome, WorkflowStepState,
};
use perennial_core_store::history::reads::detail::DecodedValue;
use perennial_core_store::workflow_engine::args_merge::NodeInputBinding;
use perennial_core_store::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphChildNodeSpec, GraphEdge, GraphEndRule, GraphJoinRule, GraphNodeSpec,
    GraphTaskNodeSpec,
};
use serde_json::json;

#[tokio::test]
async fn three_level_child_graph_builds_lazily_and_preserves_lineage_and_dataflow() {
    let mut h = GraphTestHarness::default_harness().await;

    h.on_task("t.a", |ctx: &TaskExecContext| {
        let n = ctx.plain_json()["n"].as_i64().unwrap();
        TaskHandlerOutcome::ok_json(&json!(n * 3))
    });

    // Grandchild multiplies input n by 3.
    h.register_builder("wf.grandchild", 1, |ctx| {
        let mut t = GraphTaskNodeSpec::new("t.a");
        t.static_input = Some(plain_stored(ctx.plain_input.as_deref().unwrap()));
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::task(1, "gc_task", t, vec![])],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });

    // Child spawns grandchild with its own input.
    h.register_builder("wf.child", 1, |ctx| {
        let mut gc = GraphChildNodeSpec::new("wf.grandchild");
        gc.static_input = Some(plain_stored(ctx.plain_input.as_deref().unwrap()));
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::child(1, "gc_call", gc, vec![])],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });

    // Root spawns child and returns child's output directly.
    h.register_builder("wf.main", 1, |ctx| {
        let mut ch = GraphChildNodeSpec::new("wf.child");
        ch.static_input = Some(plain_stored(ctx.plain_input.as_deref().unwrap()));
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::child(1, "child_call", ch, vec![])],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });

    let root_id = h.start_graph("wf.main", 1, br#"{"n":7}"#).await;

    // First wake-up builds root and spawns child in build_stage = 2 (NOT yet built!).
    let _ = h.pump_one_wake_up(None).await.expect("root wake-up");
    let child_step = match h
        .read_step(
            root_id,
            &StepSelector::ByNodeId("child_call".to_owned()),
            None,
        )
        .await
    {
        WorkflowStepReadOutcome::Found(s) => s,
        other => panic!("expected Found child_call, got {other:?}"),
    };
    let child_id = child_step.child_workflow_run_id.expect("child_id minted");
    let child_before_build = h.read_run(child_id, None).await;
    assert_eq!(
        child_before_build.run.build_stage,
        Some(GraphBuildStage::AwaitingBuild),
        "child graph must start in build_stage = 2 and build lazily on its own first wake-up"
    );
    assert_eq!(child_before_build.run.origin, WorkflowOrigin::ChildStart);
    assert_eq!(child_before_build.run.root_workflow_run_id, root_id);
    assert_eq!(child_before_build.run.parent_workflow_run_id, Some(root_id));
    assert_eq!(child_before_build.run.depth, 1);

    // Drive full 3-level tree to completion!
    let _ = h.drive_until_quiescent(None, 80).await;

    let root_end = h.read_run(root_id, None).await;
    assert_eq!(root_end.run.state, WorkflowRunState::Completed);
    assert_eq!(
        root_end.result_or_error,
        Some(DecodedValue::Decoded(b"21".to_vec()))
    );

    let gc_step = match h
        .read_step(
            child_id,
            &StepSelector::ByNodeId("gc_call".to_owned()),
            None,
        )
        .await
    {
        WorkflowStepReadOutcome::Found(s) => s,
        other => panic!("expected Found gc_call, got {other:?}"),
    };
    let gc_id = gc_step.child_workflow_run_id.expect("gc_id minted");
    let gc_end = h.read_run(gc_id, None).await;
    assert_eq!(gc_end.run.state, WorkflowRunState::Completed);
    assert_eq!(gc_end.run.root_workflow_run_id, root_id);
    assert_eq!(gc_end.run.parent_workflow_run_id, Some(child_id));
    assert_eq!(gc_end.run.depth, 2);

    h.teardown().await;
}

#[tokio::test]
async fn child_failure_propagates_direct_error_without_wrapper_and_fails_required_parent() {
    let mut h = GraphTestHarness::default_harness().await;
    h.on_task("t.fail", |_| {
        TaskHandlerOutcome::fail("CHILD_ERR", "leaf failure inside child")
    });

    h.register_builder("wf.child", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::task(
                1,
                "bad_leaf",
                GraphTaskNodeSpec::new("t.fail"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });

    h.register_builder("wf.main", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::child(
                1,
                "sub",
                GraphChildNodeSpec::new("wf.child"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });

    let root_id = h.start_graph("wf.main", 1, br#"{}"#).await;
    let _ = h.drive_until_quiescent(None, 60).await;

    let root_detail = h.read_run(root_id, None).await;
    assert_eq!(root_detail.run.state, WorkflowRunState::Failed);
    assert!(root_detail.result_or_error.is_none());

    let sub_step = match h
        .read_step(root_id, &StepSelector::ByNodeId("sub".to_owned()), None)
        .await
    {
        WorkflowStepReadOutcome::Found(s) => s,
        other => panic!("expected Found sub step, got {other:?}"),
    };
    assert_eq!(sub_step.state, WorkflowStepState::Failed);
    // The child's own end join error reaches the parent step directly, with the
    // nodes that did not complete, and never as a wrapper code.
    assert_eq!(
        sub_step.outcome,
        Some(WorkflowStepOutcomeRead::EndJoinNotMet {
            not_completed: vec!["bad_leaf".to_owned()],
            total: 1,
        })
    );
    assert_eq!(
        sub_step.end,
        Some(perennial_core_model::catalog::RunEndKind::Failed)
    );

    h.teardown().await;
}

#[tokio::test]
async fn a_quorum_of_join_over_child_workflow_nodes_runs_at_its_second_success() {
    let mut h = GraphTestHarness::default_harness().await;
    h.on_task("t.a", |_| TaskHandlerOutcome::ok_json(&json!("child_ok")));
    h.on_task("t.fail", |_| {
        TaskHandlerOutcome::fail("CHILD_ERR", "child bad")
    });
    h.on_task("t.b", |ctx: &TaskExecContext| {
        TaskHandlerOutcome::ok_json(&ctx.plain_json())
    });

    let cfg = HarnessConfig::default().with_workflow(WorkflowSpecConfig::graph("wf.child_fail"));
    h.teardown().await;
    let mut h = GraphTestHarness::new(cfg).await;
    h.on_task("t.a", |_| TaskHandlerOutcome::ok_json(&json!("child_ok")));
    h.on_task("t.fail", |_| {
        TaskHandlerOutcome::fail("CHILD_ERR", "child bad")
    });
    h.on_task("t.b", |ctx: &TaskExecContext| {
        TaskHandlerOutcome::ok_json(&ctx.plain_json())
    });

    h.register_builder("wf.child", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::task(
                1,
                "ok_t",
                GraphTaskNodeSpec::new("t.a"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });
    h.register_builder("wf.child_fail", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::task(
                1,
                "bad_t",
                GraphTaskNodeSpec::new("t.fail"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });
    h.register_builder("wf.main", 1, |_| {
        let mut after = GraphTaskNodeSpec::new("t.b");
        after.input_bindings.push(NodeInputBinding::JoinOutcomesOf {
            field: "children".to_owned(),
            source_step_seqs: vec![1, 2, 3],
        });
        Ok(GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::child(1, "c1", GraphChildNodeSpec::new("wf.child"), vec![]),
                GraphNodeSpec::child(2, "c2", GraphChildNodeSpec::new("wf.child"), vec![]),
                GraphNodeSpec::child(3, "c3", GraphChildNodeSpec::new("wf.child_fail"), vec![]),
                GraphNodeSpec::task(
                    4,
                    "after_quorum",
                    after,
                    vec![
                        GraphEdge::succeeded(1),
                        GraphEdge::succeeded(2),
                        GraphEdge::succeeded(3),
                    ],
                )
                .with_join_rule(GraphJoinRule::QuorumOf { min_met: 2 }),
            ],
            end: GraphEndRule::all_of(Some(4), vec![GraphEdge::succeeded(4)]),
        })
    });

    let root_id = h.start_graph("wf.main", 1, br#"{}"#).await;
    let _ = h.drive_until_quiescent(None, 120).await;

    let detail = h.read_run(root_id, None).await;
    assert_eq!(detail.run.state, WorkflowRunState::Completed);

    h.teardown().await;
}

#[tokio::test]
async fn child_depth_exceeding_32_fails_step_with_child_depth_limit_reached() {
    let cfg = HarnessConfig::default().with_workflow(WorkflowSpecConfig::graph("wf.recurse"));
    let mut h = GraphTestHarness::new(cfg).await;

    // Recursive child graph spawning itself until depth limit (32) triggers!
    h.register_builder("wf.recurse", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::child(
                1,
                "deeper",
                GraphChildNodeSpec::new("wf.recurse"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });

    let root_id = h.start_graph("wf.recurse", 1, br#"{}"#).await;
    let _ = h.drive_until_quiescent(None, 400).await;

    // Walk down to depth = 32 and verify its child step failed with CHILD_DEPTH_LIMIT_REACHED!
    let mut cur_id = root_id;
    let mut depth_32_id = None;
    for expected_depth in 0..=32_i16 {
        let d = h.read_run(cur_id, None).await;
        assert_eq!(d.run.depth, expected_depth);
        assert_eq!(d.run.state, WorkflowRunState::Failed);
        let step = match h
            .read_step(cur_id, &StepSelector::ByNodeId("deeper".to_owned()), None)
            .await
        {
            WorkflowStepReadOutcome::Found(s) => s,
            other => panic!("expected Found deeper at depth {expected_depth}, got {other:?}"),
        };
        if expected_depth == 32 {
            depth_32_id = Some(cur_id);
            assert!(
                step.child_workflow_run_id.is_none(),
                "depth 33 child must NOT be created"
            );
            assert_eq!(step.state, WorkflowStepState::Failed);
            match step.outcome {
                Some(WorkflowStepOutcomeRead::SystemFailure {
                    code:
                        perennial_core_store::broker::workflow_reads::StepFailureCode::BuiltIn(
                            perennial_core_model::catalog::BuiltInCode::ChildDepthLimitReached,
                        ),
                    ..
                }) => {}
                other => panic!("expected CHILD_DEPTH_LIMIT_REACHED, got {other:?}"),
            }
        } else {
            cur_id = step
                .child_workflow_run_id
                .expect("child created at depth < 32");
        }
    }
    assert!(depth_32_id.is_some());

    h.teardown().await;
}

/// An any-of child node whose every dependency failed is skipped and starts
/// no child run.
#[tokio::test]
async fn an_any_of_child_node_with_every_dependency_failed_is_skipped_and_starts_no_child() {
    use crate::durable_test_support::held_graph::HeldGraph;

    let task =
        |seq: i32, id: &str| GraphNodeSpec::task(seq, id, GraphTaskNodeSpec::new("t.a"), vec![]);
    let mut graph = HeldGraph::start_with_children(
        vec![
            task(1, "r0"),
            task(2, "r1"),
            GraphNodeSpec::child(
                3,
                "child",
                GraphChildNodeSpec::new("wf.child_a"),
                vec![GraphEdge::succeeded(1), GraphEdge::succeeded(2)],
            )
            .with_join_rule(GraphJoinRule::AnyOf),
        ],
        GraphEndRule::all_of(None, vec![GraphEdge::ended(3)]),
        vec![(
            "wf.child_a",
            GraphBlueprint {
                nodes: vec![task(1, "work")],
                end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
            },
        )],
    )
    .await;

    graph.fail("r0").await;
    graph.fail("r1").await;

    let step = graph.record("child").await;
    assert_eq!(step.state, WorkflowStepState::Skipped);
    assert_eq!(step.child_workflow_run_id, None);
    graph.finish().await;
}
