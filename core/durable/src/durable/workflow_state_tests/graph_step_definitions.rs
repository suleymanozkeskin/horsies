//! The tests of `workflow_engine::graph_step_definitions` that use the layer durable.

use crate::durable::graph_steps::GraphWakeUpOutcome;
use crate::durable_test_support::graph_harness::{
    GraphTestHarness, HarnessConfig, TaskHandlerOutcome, WorkflowSpecConfig,
};
use perennial_core_model::catalog::{GraphBuildStage, QuarantineReason, WorkflowRunState};
use perennial_core_model::core::declarations::WaitTarget;
use perennial_core_model::core::id_texts::QuarantineId;
use perennial_core_store::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
};
use perennial_core_store::workflow_engine::lifecycle::WorkflowRunCommandAction;
use perennial_core_store::workflow_engine::quarantine::detail::{
    render_quarantine_detail, QuarantineDetail,
};
use serde_json::json;

fn graph_of(tasks: &[&str]) -> GraphBlueprint {
    let nodes: Vec<GraphNodeSpec> = tasks
        .iter()
        .enumerate()
        .map(|(idx, task)| {
            let seq = i32::try_from(idx + 1).expect("a few nodes");
            GraphNodeSpec::task(
                seq,
                format!("n{seq}"),
                GraphTaskNodeSpec::new(*task),
                vec![],
            )
        })
        .collect();
    let members = (1..=nodes.len())
        .map(|seq| GraphEdge::succeeded(i32::try_from(seq).expect("a few nodes")))
        .collect();
    GraphBlueprint {
        nodes,
        end: GraphEndRule::all_of(None, members),
    }
}

/// Asserts that `run` has no step row and returns its stored detail.
async fn assert_no_step_and_read_detail(h: &GraphTestHarness, run: uuid::Uuid) -> QuarantineDetail {
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let steps: i64 = client
        .query_one(
            "SELECT count(*) FROM perennial.perennial_workflow_run_steps WHERE workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("the step rows")
        .get(0);
    assert_eq!(steps, 0, "a refused build writes no step");
    let stored: Vec<u8> = client
        .query_one(
            "SELECT quarantine_detail FROM perennial.perennial_workflow_runs WHERE id = $1",
            &[&run],
        )
        .await
        .expect("the stored detail")
        .get(0);
    QuarantineDetail::decode(&stored).expect("a typed detail")
}

#[tokio::test]
async fn a_graph_build_with_a_node_outside_step_definitions_is_refused_and_writes_nothing() {
    let cfg = HarnessConfig::default().with_workflow(
        WorkflowSpecConfig::graph("wf.listed")
            .with_step_definitions(vec![WaitTarget::Task("t.a".to_owned())]),
    );
    let mut h = GraphTestHarness::new(cfg).await;
    h.on_task("t.a", |_| TaskHandlerOutcome::ok_json(&json!("a")));
    h.register_builder("wf.listed", 1, |_| {
        Ok(graph_of(&["t.a", "t.b", "t.unknown"]))
    });
    let run = h.start_graph("wf.listed", 1, b"{}").await;
    let (_, outcome) = h.pump_one_wake_up(None).await.expect("the build wake-up");
    assert!(matches!(
        outcome,
        GraphWakeUpOutcome::Quarantined {
            reason: QuarantineReason::GraphBuildRefused,
            ..
        }
    ));
    let read = h.read_run(run, None).await.run;
    assert_eq!(read.build_stage, Some(GraphBuildStage::AwaitingBuild));
    assert_eq!(read.shape_id, None, "a refused build writes no shape");
    let detail = assert_no_step_and_read_detail(&h, run).await;
    let QuarantineDetail::GraphBuildRefused {
        problem_count,
        problems,
    } = &detail
    else {
        panic!("expected a refused build, got {detail:?}")
    };
    assert_eq!(
        *problem_count, 2,
        "t.b is registered and not listed; t.unknown is not registered"
    );
    assert!(problems
        .iter()
        .all(|p| p.code.as_str() == "NODE_DEFINITION_NOT_IN_DEFINITIONS"));
    let text = render_quarantine_detail(&detail);
    assert!(
        text.starts_with("the graph build has 2 problem(s); NODE_DEFINITION_NOT_IN_DEFINITIONS: ")
    );
    assert!(text.contains("t.b") && text.contains("t.unknown") && !text.contains("t.a"));

    h.register_builder("wf.listed", 1, |_| Ok(graph_of(&["t.a"])));
    h.command_applies(
        run,
        WorkflowRunCommandAction::Unblock {
            quarantine: QuarantineId::from_event_seq(
                read.quarantine_event_seq.expect("a quarantine id"),
            ),
        },
    )
    .await;
    let _ = h.drive_until_quiescent(None, 40).await;
    assert_eq!(
        h.read_run(run, None).await.run.state,
        WorkflowRunState::Completed
    );
    h.teardown().await;
}
