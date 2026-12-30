//! The tests of `workflow_engine::join_tree` that use the layer worker.

use crate::worker::executor::protocol::LOOP_BLOCK_LIMIT;
use perennial_core_store::workflow_engine::args_merge::NodeInputBinding;
use perennial_core_store::workflow_engine::graph_runtime::{
    validate_graph_blueprint, GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec,
    GraphTaskNodeSpec,
};

fn plain_task(step_seq: i32, node_id: &str) -> GraphNodeSpec {
    GraphNodeSpec::task(step_seq, node_id, GraphTaskNodeSpec::new("t.a"), vec![])
}

/// The nodes of each side of the wide graph. A validation that walks the join of a
/// node for each value that the node takes visits this many members to the power of
/// three.
const WIDE_GRAPH_SIDE: i32 = 500;

/// Each task of the second side waits for every task of the first side and takes the
/// value of each.
fn wide_graph() -> GraphBlueprint {
    let first: Vec<i32> = (1..=WIDE_GRAPH_SIDE).collect();
    let second: Vec<i32> = (WIDE_GRAPH_SIDE + 1..=2 * WIDE_GRAPH_SIDE).collect();
    let succeeded = |steps: &[i32]| steps.iter().copied().map(GraphEdge::succeeded).collect();
    let mut nodes: Vec<GraphNodeSpec> = first
        .iter()
        .map(|step| plain_task(*step, &format!("a{step}")))
        .collect();
    for step in &second {
        let mut spec = GraphTaskNodeSpec::new("t.a");
        spec.input_bindings.push(NodeInputBinding::ValuesOf {
            field: "values".to_owned(),
            source_step_seqs: first.clone(),
        });
        let node_id = format!("b{step}");
        nodes.push(GraphNodeSpec::task(*step, node_id, spec, succeeded(&first)));
    }
    GraphBlueprint {
        nodes,
        end: GraphEndRule::all_of(None, succeeded(&second)),
    }
}

/// The validation of a build is one poll of the wake-up, and a poll that is longer
/// than [`LOOP_BLOCK_LIMIT`] ends the process of a shared child.
#[test]
fn a_wide_graph_validates_inside_the_time_of_one_poll() {
    let blueprint = wide_graph();
    let started = std::time::Instant::now();
    let validated = validate_graph_blueprint(&blueprint);
    let elapsed = started.elapsed();
    assert_eq!(validated, Ok(()));
    assert!(
        elapsed < LOOP_BLOCK_LIMIT,
        "{WIDE_GRAPH_SIDE} nodes that take {WIDE_GRAPH_SIDE} values took {elapsed:?}"
    );
}
