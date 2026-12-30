//! Helpers of the tests of `workflow_engine::port_tests::error_handling::lost_and_failed_steps`.

use perennial_core_store::workflow_engine::graph_runtime::{
    GraphEdge, GraphNodeSpec, GraphTaskNodeSpec,
};

pub(crate) fn held_task(
    step_seq: i32,
    node_id: &str,
    dependencies: Vec<GraphEdge>,
) -> GraphNodeSpec {
    GraphNodeSpec::task(
        step_seq,
        node_id,
        GraphTaskNodeSpec::new("t.a"),
        dependencies,
    )
}
