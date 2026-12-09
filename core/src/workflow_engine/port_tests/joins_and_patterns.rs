//! Live PostgreSQL tests for graph DAG joins (`AllOf`, `AnyOf`, `QuorumOf`),
//! ended-tolerating edges, task-free join nodes, diamonds, fan-out slicing, and
//! `g.end(output, completes_when)` evaluation.

use serde_json::json;

use crate::broker::workflow_reads::{StepSelector, WorkflowStepReadOutcome, WorkflowStepState};
use crate::catalog::{RunEndKind, WorkflowRunState};
use crate::core::history::reads::DecodedValue;
use crate::workflow_engine::args_merge::NodeInputBinding;
use crate::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphEdge, GraphEndRule, GraphJoinRule, GraphNodeSpec, GraphTaskNodeSpec,
};
use crate::workflow_engine::port_tests::support::{
    plain_stored, GraphTestHarness, TaskExecContext, TaskHandlerOutcome,
};

#[tokio::test]
async fn diamond_dag_all_of_completes_with_final_output() {
    let mut h = GraphTestHarness::default_harness().await;

    h.on_task("t.a", |_| TaskHandlerOutcome::ok_json(&json!(10)));
    h.on_task("t.b", |ctx| {
        let v = ctx.plain_json()["src"].as_i64().unwrap();
        TaskHandlerOutcome::ok_json(&json!(v + 1))
    });
    h.on_task("t.c", |ctx| {
        let v = ctx.plain_json()["src"].as_i64().unwrap();
        TaskHandlerOutcome::ok_json(&json!(v * 2))
    });
    h.on_task("t.d", |ctx| {
        let j = ctx.plain_json();
        let sum = j["left"].as_i64().unwrap() + j["right"].as_i64().unwrap();
        TaskHandlerOutcome::ok_json(&json!({"sum": sum}))
    });

    h.register_builder("wf.main", 1, |_| {
        let mut b = GraphTaskNodeSpec::new("t.b");
        b.input_bindings.push(NodeInputBinding::NodeValue {
            field: "src".to_owned(),
            source_step_seq: 0,
        });
        let mut c = GraphTaskNodeSpec::new("t.c");
        c.input_bindings.push(NodeInputBinding::NodeValue {
            field: "src".to_owned(),
            source_step_seq: 0,
        });
        let mut d = GraphTaskNodeSpec::new("t.d");
        d.input_bindings.push(NodeInputBinding::NodeValue {
            field: "left".to_owned(),
            source_step_seq: 1,
        });
        d.input_bindings.push(NodeInputBinding::NodeValue {
            field: "right".to_owned(),
            source_step_seq: 2,
        });

        Ok(GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::task(0, "a", GraphTaskNodeSpec::new("t.a"), vec![]),
                GraphNodeSpec::task(1, "b", b, vec![GraphEdge::succeeded(0)]),
                GraphNodeSpec::task(2, "c", c, vec![GraphEdge::succeeded(0)]),
                GraphNodeSpec::task(
                    3,
                    "d",
                    d,
                    vec![GraphEdge::succeeded(1), GraphEdge::succeeded(2)],
                ),
            ],
            end: GraphEndRule::all_of(Some(3), vec![GraphEdge::succeeded(3)]),
        })
    });

    let run_id = h.start_graph("wf.main", 1, br#"{}"#).await;
    let _ = h.drive_until_quiescent(None, 50).await;

    let detail = h.read_run(run_id, None).await;
    assert_eq!(detail.run.state, WorkflowRunState::Completed);
    assert_eq!(detail.run.end_kind, Some(RunEndKind::Completed));
    assert_eq!(
        detail.result_or_error,
        Some(DecodedValue::Decoded(br#"{"sum":31}"#.to_vec()))
    );
    assert!(detail.failure.is_none());

    h.teardown().await;
}

#[tokio::test]
async fn any_of_join_fires_on_first_success_even_when_sibling_fails() {
    let mut h = GraphTestHarness::default_harness().await;

    h.on_task("t.a", |_| TaskHandlerOutcome::ok_json(&json!("fast_win")));
    h.on_task("t.fail", |_| {
        TaskHandlerOutcome::fail("USER_ERR", "slow fail")
    });
    h.on_task("t.c", |ctx| {
        let outs = ctx.plain_json()["outs"].clone();
        TaskHandlerOutcome::ok_json(&json!({"saw_outcomes": outs}))
    });

    h.register_builder("wf.main", 1, |_| {
        let mut merge = GraphTaskNodeSpec::new("t.c");
        merge.input_bindings.push(NodeInputBinding::JoinOutcomesOf {
            field: "outs".to_owned(),
            source_step_seqs: vec![0, 1],
        });
        Ok(GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::task(0, "ok_branch", GraphTaskNodeSpec::new("t.a"), vec![]),
                GraphNodeSpec::task(1, "bad_branch", GraphTaskNodeSpec::new("t.fail"), vec![]),
                GraphNodeSpec::task(
                    2,
                    "after_any",
                    merge,
                    vec![GraphEdge::succeeded(0), GraphEdge::succeeded(1)],
                )
                .with_join_rule(GraphJoinRule::AnyOf),
            ],
            end: GraphEndRule::all_of(Some(2), vec![GraphEdge::succeeded(2)]),
        })
    });

    let run_id = h.start_graph("wf.main", 1, br#"{}"#).await;
    let _ = h.drive_until_quiescent(None, 50).await;

    let detail = h.read_run(run_id, None).await;
    assert_eq!(detail.run.state, WorkflowRunState::Completed);

    let step_c = match h
        .read_step(
            run_id,
            &StepSelector::ByNodeId("after_any".to_owned()),
            None,
        )
        .await
    {
        WorkflowStepReadOutcome::Found(s) => s,
        other => panic!("expected Found step after_any, got {other:?}"),
    };
    assert_eq!(step_c.state, WorkflowStepState::Succeeded);

    h.teardown().await;
}

#[tokio::test]
async fn quorum_of_and_task_free_join_node_succeed_at_quorum_and_skip_below_quorum() {
    let mut h = GraphTestHarness::default_harness().await;

    h.on_task("t.a", |_| TaskHandlerOutcome::ok_json(&json!(1)));
    h.on_task("t.b", |_| TaskHandlerOutcome::ok_json(&json!(2)));
    h.on_task("t.fail", |_| {
        TaskHandlerOutcome::fail("USER_ERR", "branch 3 failed")
    });
    h.on_task("t.d", |_| {
        TaskHandlerOutcome::ok_json(&json!("quorum_reached"))
    });
    h.on_task("t.e", |_| {
        TaskHandlerOutcome::ok_json(&json!("should_skip"))
    });

    h.register_builder("wf.main", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::task(0, "w1", GraphTaskNodeSpec::new("t.a"), vec![]),
                GraphNodeSpec::task(1, "w2", GraphTaskNodeSpec::new("t.b"), vec![]),
                GraphNodeSpec::task(2, "w3", GraphTaskNodeSpec::new("t.fail"), vec![]),
                // Task-free join node needing 2 of 3 -> succeeds!
                GraphNodeSpec::join(
                    3,
                    "quorum_gate",
                    GraphJoinRule::QuorumOf { min_met: 2 },
                    vec![
                        GraphEdge::succeeded(0),
                        GraphEdge::succeeded(1),
                        GraphEdge::succeeded(2),
                    ],
                ),
                // Downstream of quorum_gate -> runs and succeeds!
                GraphNodeSpec::task(
                    4,
                    "after_quorum",
                    GraphTaskNodeSpec::new("t.d"),
                    vec![GraphEdge::succeeded(3)],
                ),
                // Separate strict AllOf over all 3 -> impossible once w3 fails -> SKIPPED!
                GraphNodeSpec::task(
                    5,
                    "strict_all",
                    GraphTaskNodeSpec::new("t.e"),
                    vec![
                        GraphEdge::succeeded(0),
                        GraphEdge::succeeded(1),
                        GraphEdge::succeeded(2),
                    ],
                ),
            ],
            // End requires after_quorum to succeed and strict_all merely to end (skipped satisfies ended).
            end: GraphEndRule::all_of(Some(4), vec![GraphEdge::succeeded(4), GraphEdge::ended(5)]),
        })
    });

    let run_id = h.start_graph("wf.main", 1, br#"{}"#).await;
    let _ = h.drive_until_quiescent(None, 50).await;

    let detail = h.read_run(run_id, None).await;
    assert_eq!(detail.run.state, WorkflowRunState::Completed);
    assert_eq!(
        detail.result_or_error,
        Some(DecodedValue::Decoded(br#""quorum_reached""#.to_vec()))
    );

    let gate = match h
        .read_step(
            run_id,
            &StepSelector::ByNodeId("quorum_gate".to_owned()),
            None,
        )
        .await
    {
        WorkflowStepReadOutcome::Found(s) => s,
        other => panic!("expected Found quorum_gate, got {other:?}"),
    };
    assert_eq!(gate.state, WorkflowStepState::Succeeded);

    let strict = match h
        .read_step(
            run_id,
            &StepSelector::ByNodeId("strict_all".to_owned()),
            None,
        )
        .await
    {
        WorkflowStepReadOutcome::Found(s) => s,
        other => panic!("expected Found strict_all, got {other:?}"),
    };
    assert_eq!(strict.state, WorkflowStepState::Skipped);

    h.teardown().await;
}

#[tokio::test]
async fn fan_out_exceeding_max_starts_per_slice_yields_and_completes_all_nodes() {
    let mut h = GraphTestHarness::default_harness().await;
    h.wake_up_options.max_starts_per_slice = 3;

    h.on_task("t.echo", |ctx: &TaskExecContext| {
        let j = ctx.plain_json();
        TaskHandlerOutcome::ok_json(&json!(j["i"].as_i64().unwrap() * 10))
    });
    h.on_task("t.d", |ctx: &TaskExecContext| {
        let vals = ctx.plain_json()["items"].as_array().unwrap().clone();
        let total: i64 = vals.iter().map(|v| v.as_i64().unwrap()).sum();
        TaskHandlerOutcome::ok_json(&json!(total))
    });

    h.register_builder("wf.main", 1, |_| {
        let mut nodes = Vec::new();
        let mut deps = Vec::new();
        let mut seqs = Vec::new();
        for i in 0..8_i32 {
            let mut spec = GraphTaskNodeSpec::new("t.echo");
            spec.static_input = Some(plain_stored(format!(r#"{{"i":{i}}}"#).as_bytes()));
            nodes.push(GraphNodeSpec::task(i, format!("fan_{i}"), spec, vec![]));
            deps.push(GraphEdge::succeeded(i));
            seqs.push(i);
        }
        let mut agg = GraphTaskNodeSpec::new("t.d");
        agg.input_bindings.push(NodeInputBinding::ValuesOf {
            field: "items".to_owned(),
            source_step_seqs: seqs,
        });
        nodes.push(GraphNodeSpec::task(8, "sum", agg, deps));
        Ok(GraphBlueprint {
            nodes,
            end: GraphEndRule::all_of(Some(8), vec![GraphEdge::succeeded(8)]),
        })
    });

    let run_id = h.start_graph("wf.main", 1, br#"{}"#).await;
    let report = h.drive_until_quiescent(None, 80).await;
    assert!(
        report.wake_ups_executed >= 3,
        "fan-out of 8 with max_starts_per_slice=3 must yield across multiple wake-up slices"
    );

    let detail = h.read_run(run_id, None).await;
    assert_eq!(detail.run.state, WorkflowRunState::Completed);
    // sum(0..8) * 10 = 28 * 10 = 280
    assert_eq!(
        detail.result_or_error,
        Some(DecodedValue::Decoded(b"280".to_vec()))
    );

    h.teardown().await;
}
