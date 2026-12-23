//! The steps of a graph run in memory: the counters follow the states, an end
//! counts once in each node after it, and the ends of a wide graph cost their
//! edges.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Instant;

use super::*;
use crate::worker::executor::protocol::LOOP_BLOCK_LIMIT;
use crate::workflow_engine::graph_runtime::{GraphEdge, GraphJoinRule, GraphNodeSpec};
use crate::workflow_engine::join_tree::GraphJoinTree;
use crate::workflow_engine::steps::test_graphs::{
    built_run_of, run_step, shape_of, task, test_time,
};

/// Each side of the wide graph: every node of the second side waits for every
/// node of the first one. A walk of each join for each end reads this many steps
/// to the power of three.
const WIDE_GRAPH_SIDE: i32 = 500;

/// The states of the steps of `steps`, in their order.
fn states(steps: &RunSteps) -> Vec<Option<WorkflowStepState>> {
    steps
        .rows
        .values()
        .map(|step| WorkflowStepState::from_db_code(step.state))
        .collect()
}

#[test]
fn the_counters_follow_the_states_of_the_steps() {
    let nodes = vec![task(1, vec![]), task(2, vec![]), task(3, vec![])];
    let shape = shape_of(nodes, GraphJoinTree::all_of(vec![GraphEdge::succeeded(1)]));
    let mut steps = built_run_of(&shape);
    assert_eq!(steps.ready, BTreeSet::from([1, 2, 3]));
    steps.start(1, test_time(), |_step| {});
    steps.start(2, test_time(), |_step| {});
    assert_eq!((steps.run.open_steps, steps.recorded), (2, 2));
    steps.end(1, StepEnd::Failed, test_time());
    steps.end_unpropagated(2, StepEnd::Cancelled, test_time());
    steps.skip_unstarted(test_time());
    assert_eq!(steps.run.open_steps, 0);
    assert_eq!(steps.run.failed_steps, 1);
    assert_eq!(steps.recorded, 5);
    assert!(steps.ready.is_empty());
    let ranks: Vec<Option<i32>> = steps.rows.values().map(|step| step.ended_rank).collect();
    assert_eq!(ranks, vec![Some(1), Some(2), Some(3)]);
}

#[test]
fn an_end_makes_nodes_ready_and_skips_the_nodes_that_can_not_start_any_more() {
    use WorkflowStepState::{Failed, Ready, Skipped, Succeeded};
    let nodes = vec![
        task(1, vec![]),
        task(2, vec![]),
        GraphNodeSpec::join(
            3,
            "both",
            GraphJoinRule::AllOf,
            vec![GraphEdge::succeeded(1), GraphEdge::succeeded(2)],
        ),
        task(4, vec![GraphEdge::succeeded(3)]),
        task(5, vec![GraphEdge::succeeded(1)]),
        GraphNodeSpec::join(6, "after4", GraphJoinRule::AllOf, vec![GraphEdge::ended(4)]),
        task(7, vec![GraphEdge::succeeded(6)]),
    ];
    let shape = shape_of(nodes, GraphJoinTree::all_of(vec![GraphEdge::succeeded(7)]));
    let mut steps = built_run_of(&shape);
    run_step(&mut steps, 1, StepEnd::Succeeded);
    run_step(&mut steps, 2, StepEnd::Failed);
    steps.propagate(&shape, test_time());
    assert!(steps.every_end_is_propagated());
    assert_eq!(
        states(&steps),
        [Succeeded, Failed, Skipped, Skipped, Ready, Succeeded, Ready].map(Some)
    );
    assert_eq!(steps.ready, BTreeSet::from([5, 7]));
    let counters: Vec<(i16, i16, i16)> = steps
        .rows
        .values()
        .map(|step| {
            (
                step.remaining_dependencies,
                step.succeeded_dependencies,
                step.failed_dependencies,
            )
        })
        .collect();
    assert_eq!(counters[2], (0, 1, 1), "the Join node counts both ends");
    assert_eq!(
        counters[5],
        (0, 1, 0),
        "a skipped member that may fail holds"
    );
}

/// The ends of one slice are one poll of the wake-up, and a poll that is longer
/// than [`LOOP_BLOCK_LIMIT`] ends the process of a shared child.
#[test]
fn the_ends_of_a_wide_graph_propagate_inside_the_time_of_one_poll() {
    let members: Vec<GraphEdge> = (1..=WIDE_GRAPH_SIDE).map(GraphEdge::succeeded).collect();
    let first = (1..=WIDE_GRAPH_SIDE).map(|step| task(step, vec![]));
    let second = (1..=WIDE_GRAPH_SIDE).map(|step| task(WIDE_GRAPH_SIDE + step, members.clone()));
    let end = GraphJoinTree::all_of(vec![GraphEdge::succeeded(2 * WIDE_GRAPH_SIDE)]);
    let shape = shape_of(first.chain(second).collect(), end);
    let mut steps = built_run_of(&shape);
    for step in 1..=WIDE_GRAPH_SIDE {
        run_step(&mut steps, step, StepEnd::Succeeded);
    }
    let started = Instant::now();
    steps.propagate(&shape, test_time());
    let elapsed = started.elapsed();
    let second_side: BTreeSet<i32> = (WIDE_GRAPH_SIDE + 1..=2 * WIDE_GRAPH_SIDE).collect();
    assert_eq!(steps.ready, second_side);
    assert!(
        elapsed < LOOP_BLOCK_LIMIT,
        "{WIDE_GRAPH_SIDE} ends in {WIDE_GRAPH_SIDE} nodes took {elapsed:?}"
    );
}
