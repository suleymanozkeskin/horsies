//! The leaf statements of a graph wake-up are held prepared: a connection prepares each
//! one once for the leaves of its run, not once for each wake-up.

use crate::catalog::WorkflowRunState;
use crate::workflow_engine::args_merge::NodeInputBinding;
use crate::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
};
use crate::workflow_engine::port_tests::support::GraphTestHarness;

/// The statements that name a leaf and run in each wake-up of a chain of tasks that hand
/// their outcome on.
const HELD_OF_A_GRAPH_WAKE_UP: [&str; 7] = [
    "graph_steps_load_run_leaf_on",
    "graph_steps_load_run_leaf_in",
    "graph_steps_load_all_steps",
    "graph_steps_load_outcomes",
    "graph_steps_read_static_inputs",
    "graph_steps_flush_changed_steps",
    "graph_steps_flush_run_counters",
];

/// A chain of `nodes` tasks. Each one after the first takes the outcome of the one before it.
fn chain_of(nodes: i32) -> GraphBlueprint {
    let node = |step_seq: i32| {
        let mut task = GraphTaskNodeSpec::new("t.echo");
        let edges = match step_seq {
            1 => Vec::new(),
            later => {
                task.input_bindings.push(NodeInputBinding::NodeOutcome {
                    field: "before".to_owned(),
                    source_step_seq: later - 1,
                });
                vec![GraphEdge::succeeded(later - 1)]
            }
        };
        GraphNodeSpec::task(step_seq, format!("n{step_seq}"), task, edges)
    };
    GraphBlueprint {
        nodes: (1..=nodes).map(node).collect(),
        end: GraphEndRule::all_of(None, vec![GraphEdge::succeeded(nodes)]),
    }
}

/// The chain has more nodes than the pool has connections, so a statement that is planned
/// at each wake-up goes above the count of the connections.
#[tokio::test]
async fn a_connection_prepares_each_leaf_statement_of_a_graph_wake_up_once() {
    let mut h = GraphTestHarness::default_harness().await;
    let connections = h.pool.status().max_size;
    let nodes = connections + 1;
    let length = i32::try_from(nodes).expect("the length of the chain fits i32");
    h.register_builder("wf.main", 1, move |_| Ok(chain_of(length)));

    let run_id = h.start_graph("wf.main", 1, b"{}").await;
    let driven = h.drive_until_quiescent(None, 4 * nodes).await;

    assert_eq!(
        h.read_run(run_id, None).await.run.state,
        WorkflowRunState::Completed
    );
    assert!(driven.wake_ups_executed >= nodes, "{driven:?}");
    let most = u64::try_from(connections).expect("the size of the pool fits u64");
    for statement in HELD_OF_A_GRAPH_WAKE_UP {
        let prepared = h.pool.leaf_statements_prepared_of(statement);
        assert!(
            (1..=most).contains(&prepared),
            "{statement}: {prepared} prepares for {} wake-ups on at most {connections} connections",
            driven.wake_ups_executed
        );
    }
    h.teardown().await;
}
