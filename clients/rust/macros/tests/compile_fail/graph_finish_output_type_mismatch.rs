// The output node of `finish` has the output type of the spec: a child
// graph of output `u32` is not the output of a `GraphWorkflowSpec<String>`.
use std::convert::Infallible;

use horsies::{
    graph_workflow_builder, task, GraphWorkflowSpec, GraphWorkflowSpecBuilder, HorsiesError,
    TaskError,
};

#[task("count")]
async fn count() -> Result<u32, TaskError<Infallible>> {
    Ok(1)
}

#[graph_workflow_builder("counter")]
fn counter(mut g: GraphWorkflowSpecBuilder) -> Result<GraphWorkflowSpec<u32>, HorsiesError> {
    let counted = g.task(count::node())?;
    g.finish(counted)
}

#[graph_workflow_builder("parent")]
fn parent(mut g: GraphWorkflowSpecBuilder) -> Result<GraphWorkflowSpec<String>, HorsiesError> {
    let child = g.graph_workflow(counter::node());
    g.finish(child)
}

fn main() {}
