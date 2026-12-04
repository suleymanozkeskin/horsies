// `finish` takes the spec builder by value: no node is added after it.
use std::convert::Infallible;

use horsies::{
    graph_workflow_builder, task, GraphWorkflowSpec, GraphWorkflowSpecBuilder, HorsiesError,
    NoGraphOutput, TaskError,
};

#[task("count")]
async fn count() -> Result<u32, TaskError<Infallible>> {
    Ok(1)
}

#[graph_workflow_builder("late_node")]
fn late_node(mut g: GraphWorkflowSpecBuilder) -> Result<GraphWorkflowSpec<NoGraphOutput>, HorsiesError> {
    let spec = g.finish_without_output();
    let _late = g.task(count::node())?;
    spec
}

fn main() {}
