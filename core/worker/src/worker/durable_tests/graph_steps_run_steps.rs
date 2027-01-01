//! Tests of `durable::graph_steps::run_steps::tests` that use the layer worker.

use crate::worker::executor::protocol::LOOP_BLOCK_LIMIT;
use perennial_core_durable::durable::graph_steps::run_steps::StepEnd;
use perennial_core_durable::durable::graph_steps::test_graphs::{
    built_run_of, run_step, shape_of, task, test_time,
};
use perennial_core_store::workflow_engine::graph_runtime::GraphEdge;
use perennial_core_store::workflow_engine::join_tree::GraphJoinTree;
use std::collections::BTreeSet;
use std::time::Instant;

/// Each side of the wide graph: every node of the second side waits for every
/// node of the first one. A walk of each join for each end reads this many steps
/// to the power of three.
const WIDE_GRAPH_SIDE: i32 = 500;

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
    steps
        .propagate(&shape, test_time())
        .expect("every node has a row");
    let elapsed = started.elapsed();
    let second_side: BTreeSet<i32> = (WIDE_GRAPH_SIDE + 1..=2 * WIDE_GRAPH_SIDE).collect();
    assert_eq!(steps.ready, second_side);
    assert!(
        elapsed < LOOP_BLOCK_LIMIT,
        "{WIDE_GRAPH_SIDE} ends in {WIDE_GRAPH_SIDE} nodes took {elapsed:?}"
    );
}
