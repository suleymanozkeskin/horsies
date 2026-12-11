//! Tests of the inputs of a graph's nodes and of its steps: a child node's
//! input from an upstream value, the origin of the root in a child graph's
//! build, the key of a step task run, and the version of a child run.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::{Arc, Mutex};

use serde_json::json;

use crate::catalog::{WorkflowOrigin, WorkflowRunState};
use crate::core::history::reads::DecodedValue;
use crate::workflow_engine::args_merge::NodeInputBinding;
use crate::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphChildNodeSpec, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
};
use crate::workflow_engine::port_tests::support::{
    GraphTestHarness, HarnessConfig, TaskExecContext, TaskHandlerOutcome, WorkflowSpecConfig,
};

/// A child node whose input is bound to the value of an upstream node gets
/// that value as its input field: the upstream task returns 7, the child
/// graph triples its input field `n`, and the root completes with 21.
#[tokio::test]
async fn a_child_node_takes_its_input_from_an_upstream_node_value() {
    let mut h = GraphTestHarness::default_harness().await;
    h.on_task("t.b", |_| TaskHandlerOutcome::ok_json(&json!(7)));
    h.on_task("t.a", |ctx: &TaskExecContext| {
        let n = ctx.plain_json()["n"].as_i64().expect("the field n");
        TaskHandlerOutcome::ok_json(&json!(n * 3))
    });
    h.register_builder("wf.child", 1, |ctx| {
        let mut task = GraphTaskNodeSpec::new("t.a");
        // The input of a child that the parent bound from an upstream value
        // is an opaque bag of stored values: the node takes it as it is.
        task.static_input = Some(ctx.stored_input.clone());
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::task(0, "triple", task, vec![])],
            end: GraphEndRule::all_of(Some(0), vec![GraphEdge::succeeded(0)]),
        })
    });
    h.register_builder("wf.main", 1, |_| {
        let mut child = GraphChildNodeSpec::new("wf.child");
        child.input_bindings.push(NodeInputBinding::NodeValue {
            field: "n".to_owned(),
            source_step_seq: 0,
        });
        Ok(GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::task(0, "up", GraphTaskNodeSpec::new("t.b"), vec![]),
                GraphNodeSpec::child(1, "call", child, vec![GraphEdge::succeeded(0)]),
            ],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });

    let run = h.start_graph("wf.main", 1, b"{}").await;
    let _ = h.drive_until_quiescent(None, 80).await;

    let ended = h.read_run(run, None).await;
    let runs = h
        .db
        .client()
        .query(
            "SELECT id, state, quarantine_reason FROM horsies.horsies_workflow_runs ORDER BY depth",
            &[],
        )
        .await
        .expect("read the runs");
    let facts: Vec<(i16, Option<i16>)> = runs.iter().map(|r| (r.get(1), r.get(2))).collect();
    assert_eq!(ended.run.state, WorkflowRunState::Completed, "{facts:?}");
    assert_eq!(
        ended.result_or_error,
        Some(DecodedValue::Decoded(b"21".to_vec()))
    );
    h.teardown().await;
}

/// The build context of a child graph reads its own origin (a child start)
/// and the origin of its root (the caller's start), not its own origin twice.
#[tokio::test]
async fn a_child_graphs_build_context_reads_its_roots_origin() {
    let mut h = GraphTestHarness::default_harness().await;
    h.on_task("t.a", |_| TaskHandlerOutcome::ok_json(&json!(1)));
    let seen: Arc<Mutex<Vec<(WorkflowOrigin, WorkflowOrigin)>>> = Arc::default();
    let record = Arc::clone(&seen);
    h.register_builder("wf.child", 1, move |ctx| {
        record
            .lock()
            .expect("record")
            .push((ctx.origin, ctx.root_origin));
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::task(
                0,
                "leaf",
                GraphTaskNodeSpec::new("t.a"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(0), vec![GraphEdge::succeeded(0)]),
        })
    });
    h.register_builder("wf.main", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::child(
                0,
                "call",
                GraphChildNodeSpec::new("wf.child"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(0), vec![GraphEdge::succeeded(0)]),
        })
    });

    let run = h.start_graph("wf.main", 1, b"{}").await;
    let _ = h.drive_until_quiescent(None, 80).await;

    assert_eq!(
        h.read_run(run, None).await.run.state,
        WorkflowRunState::Completed
    );
    assert_eq!(
        seen.lock().expect("seen").as_slice(),
        [(WorkflowOrigin::ChildStart, WorkflowOrigin::CallerStart)]
    );
    h.teardown().await;
}

/// The step task run of a graph node carries no caller key: its key digest
/// and key text are null.
#[tokio::test]
async fn a_step_task_run_of_a_graph_carries_no_caller_key() {
    let mut h = GraphTestHarness::default_harness().await;
    h.on_task("t.a", |_| TaskHandlerOutcome::ok_json(&json!(1)));
    h.register_builder("wf.main", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::task(
                0,
                "step",
                GraphTaskNodeSpec::new("t.a"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(0), vec![GraphEdge::succeeded(0)]),
        })
    });
    let run = h.start_graph("wf.main", 1, b"{}").await;
    let _ = h.drive_until_quiescent(None, 40).await;
    let keys: Vec<(bool, bool)> =
        h.db.client()
            .query(
                "SELECT key_digest IS NULL, key_text IS NULL FROM horsies.horsies_task_runs \
             WHERE workflow_run_id = $1",
                &[&run],
            )
            .await
            .expect("read the step task runs")
            .iter()
            .map(|row| (row.get(0), row.get(1)))
            .collect();
    assert_eq!(keys, vec![(true, true)]);
    h.teardown().await;
}

/// The versions of the child runs of `run`, in step order.
async fn child_versions_of(h: &GraphTestHarness, run: uuid::Uuid) -> Vec<i16> {
    h.db.client()
        .query(
            "SELECT v.version FROM horsies.horsies_workflow_run_steps s \
             JOIN horsies.horsies_workflow_runs r ON r.id = s.child_workflow_run_id \
             JOIN horsies.horsies_workflow_versions v \
               ON v.workflow_version_id = r.workflow_version_id \
             WHERE s.workflow_run_id = $1 AND s.child_workflow_run_id IS NOT NULL \
             ORDER BY s.step_seq",
            &[&run],
        )
        .await
        .expect("read the children")
        .iter()
        .map(|row| row.get(0))
        .collect()
}

/// The version that `run` records.
async fn version_of_run(h: &GraphTestHarness, run: uuid::Uuid) -> i16 {
    h.db.client()
        .query_one(
            "SELECT v.version FROM horsies.horsies_workflow_runs r \
             JOIN horsies.horsies_workflow_versions v \
               ON v.workflow_version_id = r.workflow_version_id WHERE r.id = $1",
            &[&run],
        )
        .await
        .expect("read the run")
        .get(0)
}

/// A graph child node starts the version that it names, or the newest
/// registered version when it names none; the parent keeps its own version,
/// and each run records its exact version.
#[tokio::test]
async fn a_graph_child_of_a_parent_on_an_older_version_runs_the_called_or_the_newest_version() {
    let cfg = HarnessConfig::default()
        .with_workflow(WorkflowSpecConfig {
            version: 2,
            ..WorkflowSpecConfig::graph("wf.main")
        })
        .with_workflow(WorkflowSpecConfig {
            version: 2,
            ..WorkflowSpecConfig::graph("wf.child")
        });
    let mut h = GraphTestHarness::new(cfg).await;
    h.on_task("t.a", |_| TaskHandlerOutcome::ok_json(&json!(1)));
    for version in [1, 2] {
        h.register_builder("wf.child", version, |_| {
            Ok(GraphBlueprint {
                nodes: vec![GraphNodeSpec::task(
                    0,
                    "leaf",
                    GraphTaskNodeSpec::new("t.a"),
                    vec![],
                )],
                end: GraphEndRule::all_of(Some(0), vec![GraphEdge::succeeded(0)]),
            })
        });
    }
    h.register_builder("wf.main", 1, |_| {
        let mut called = GraphChildNodeSpec::new("wf.child");
        called.version = Some(1);
        Ok(GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::child(0, "newest", GraphChildNodeSpec::new("wf.child"), vec![]),
                GraphNodeSpec::child(1, "called", called, vec![]),
            ],
            end: GraphEndRule::all_of(
                Some(1),
                vec![GraphEdge::succeeded(0), GraphEdge::succeeded(1)],
            ),
        })
    });
    let run = h.start_graph("wf.main", 1, b"{}").await;
    let _ = h.drive_until_quiescent(None, 120).await;

    assert_eq!(
        h.read_run(run, None).await.run.state,
        WorkflowRunState::Completed
    );
    let versions = child_versions_of(&h, run).await;
    assert_eq!(
        versions,
        vec![2, 1],
        "newest when none is named, else the named"
    );
    let parent_version = version_of_run(&h, run).await;
    assert_eq!(parent_version, 1, "the parent keeps its own version");
    h.teardown().await;
}
