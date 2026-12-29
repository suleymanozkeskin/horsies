//! A built graph run in memory, for the unit tests of the phases of a slice.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::{BTreeMap, BTreeSet, HashMap};

use chrono::{DateTime, Utc};
use uuid::Uuid;

use super::run_steps::{RunSteps, StepEnd};
use super::slice::RUN_ACTIVE;
use super::{initial_steps, RegistryLookup, WorkflowRunLeafRow};
use crate::workflow_engine::durable::origin::RunLineage;
use crate::workflow_engine::graph_runtime::{
    decode_graph_shape, encode_graph_shape, DecodedGraphShape, GraphBlueprint, GraphEdge,
    GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
};
use crate::workflow_engine::join_tree::GraphJoinTree;

/// The time of every start and end in these tests.
pub(super) fn test_time() -> DateTime<Utc> {
    DateTime::from_timestamp_micros(1_700_000_000_000_000).expect("a time")
}

/// A task node that waits for `edges`.
pub(super) fn task(step_seq: i32, edges: Vec<GraphEdge>) -> GraphNodeSpec {
    let spec = GraphTaskNodeSpec::new("t.a");
    GraphNodeSpec::task(step_seq, format!("n{step_seq}"), spec, edges)
}

/// The shape of the graph `nodes` that completes when `completes_when` holds.
pub(super) fn shape_of(
    nodes: Vec<GraphNodeSpec>,
    completes_when: GraphJoinTree,
) -> DecodedGraphShape {
    let graph = GraphBlueprint {
        nodes,
        end: GraphEndRule::new(None, completes_when),
    };
    let encoded = encode_graph_shape(&graph, &BTreeMap::new()).expect("the shape encodes");
    decode_graph_shape(
        1,
        encoded.shape_digest,
        test_time(),
        &encoded.nodes,
        &encoded.edges,
        &encoded.policy,
    )
    .expect("the shape decodes")
}

/// The steps of an active run whose graph `shape` is built and has started
/// nothing.
pub(super) fn built_run_of(shape: &DecodedGraphShape) -> RunSteps {
    let reg = RegistryLookup::default();
    let rows = initial_steps(shape, &reg, &HashMap::new(), &HashMap::new())
        .expect("the steps of the graph");
    let mut steps = RunSteps::new(active_run(), rows, BTreeSet::new());
    steps.make_roots_ready();
    steps
}

/// Starts the step `step_seq` and ends it. No node counts the end yet.
pub(super) fn run_step(steps: &mut RunSteps, step_seq: i32, end: StepEnd) {
    steps.start(step_seq, test_time(), |_step| {});
    steps.end(step_seq, end, test_time());
}

fn active_run() -> Box<WorkflowRunLeafRow> {
    let id = Uuid::from_u128(0x0193_0000_0000_7000_8000_0000_0000_0001);
    Box::new(WorkflowRunLeafRow {
        id,
        root_workflow_run_id: id,
        parent_workflow_run_id: None,
        workflow_version_id: 1,
        shape_id: Some(1),
        open_steps: 0,
        failed_steps: 0,
        next_ended_rank: 1,
        state: RUN_ACTIVE,
        pause_reason: None,
        depth: 0,
        build_stage: Some(1),
        origin: 1,
        wake_up_state: 2,
        wake_up_generation: Some(1),
        wake_up_worker_id: Some(1),
        intended_end: None,
        ending_task_policy: None,
        ending_cause: None,
        input: Vec::new(),
        result_or_error: None,
        trace_id: None,
        trace_carrier: None,
        schedule_name: None,
        lineage: RunLineage {
            parent_step_seq: None,
            started_by_workflow_run_id: None,
            started_by_step_seq: None,
            rerun_of_workflow_run_id: None,
            hook_of_workflow_run_id: None,
            hook_of_step_seq: None,
        },
    })
}
