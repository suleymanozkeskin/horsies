//! The detail route of a workflow run that waits for child runs, through the
//! handler on a database with real parent and child runs.

use std::time::Duration;

use uuid::Uuid;

use super::db_tests::{get, handler_on};
use super::time_text::workflow_run_text;
use super::StatusCode;
use crate::broker::workflow_reads::{StepSelector, WorkflowStepReadOutcome};
use crate::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphBuildUserError, GraphChildNodeSpec, GraphEdge, GraphEndRule,
    GraphNodeSpec, GraphTimerTarget,
};
use crate::workflow_engine::port_tests::support::{
    GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
};

/// The child that sleeps for an hour: its run stays open.
const SLEEPING_CHILD: &str = "wf.child";
/// The child whose builder fails: its run is quarantined at its first turn.
const BROKEN_CHILD: &str = "wf.grandchild";

fn sleeping_graph() -> GraphBlueprint {
    GraphBlueprint {
        nodes: vec![GraphNodeSpec::sleep(
            1,
            "nap",
            GraphTimerTarget::after_duration(Duration::from_secs(3_600)),
            vec![],
        )],
        end: GraphEndRule::all_of(None, vec![GraphEdge::succeeded(1)]),
    }
}

/// A graph with one child node for each of `children`, named `child_1`,
/// `child_2` and so on in their order.
fn parent_of(children: &[&str]) -> GraphBlueprint {
    let numbered = || (1_i32..).zip(children);
    GraphBlueprint {
        nodes: numbered()
            .map(|(step_seq, workflow)| {
                GraphNodeSpec::child(
                    step_seq,
                    format!("child_{step_seq}"),
                    GraphChildNodeSpec::new(*workflow),
                    vec![],
                )
            })
            .collect(),
        end: GraphEndRule::all_of(
            None,
            numbered()
                .map(|(step_seq, _)| GraphEdge::succeeded(step_seq))
                .collect(),
        ),
    }
}

async fn child_run_of(h: &GraphTestHarness, run: Uuid, node: &str) -> Uuid {
    match h
        .read_step(run, &StepSelector::ByNodeId(node.to_owned()), None)
        .await
    {
        WorkflowStepReadOutcome::Found(step) => step
            .child_workflow_run_id
            .unwrap_or_else(|| panic!("node {node} of run {run} started no child run")),
        other => panic!("node {node} of run {run}: {other:?}"),
    }
}

#[tokio::test]
async fn the_detail_names_the_first_open_child_run_that_is_quarantined() {
    let config = HarnessConfig::default().with_workflow(WorkflowSpecConfig::graph("wf.calm"));
    let mut h = GraphTestHarness::new(config).await;
    h.register_builder(SLEEPING_CHILD, 1, |_| Ok(sleeping_graph()));
    h.register_builder(BROKEN_CHILD, 1, |_| {
        Err(GraphBuildUserError::new("the builder fails"))
    });
    h.register_builder("wf.main", 1, |_| {
        Ok(parent_of(&[SLEEPING_CHILD, BROKEN_CHILD, BROKEN_CHILD]))
    });
    h.register_builder("wf.calm", 1, |_| Ok(parent_of(&[SLEEPING_CHILD])));
    let held = h.start_graph("wf.main", 1, b"{}").await;
    let calm = h.start_graph("wf.calm", 1, b"{}").await;
    let _report = h.drive_until_quiescent(None, 80).await;
    let handler = handler_on(h.db.url());
    let quarantined = workflow_run_text(child_run_of(&h, held, "child_2").await)
        .expect("the text of a workflow run id");

    let (held_status, held_detail) = get(&handler, &format!("/api/workflows/{held}")).await;
    let (calm_status, calm_detail) = get(&handler, &format!("/api/workflows/{calm}")).await;

    assert_eq!(held_status, StatusCode::OK, "{held_detail}");
    assert_eq!(
        held_detail["run"]["wait_summary"],
        format!("waiting on a quarantined child run {quarantined}")
    );
    assert_eq!(calm_status, StatusCode::OK, "{calm_detail}");
    assert_eq!(
        calm_detail["run"]["wait_summary"],
        serde_json::Value::Null,
        "a run whose open child only sleeps waits on no quarantined run: {calm_detail}"
    );
    h.teardown().await;
}
