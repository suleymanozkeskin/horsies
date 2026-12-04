// A child graph node takes an `arg_from` source whose output type is the
// input field's.
use std::convert::Infallible;

use horsies::{
    graph_workflow_builder, task, GraphWorkflowSpec, GraphWorkflowSpecBuilder, HorsiesError,
    NoGraphOutput, TaskError, TaskOutcome,
};

#[task("produce_text")]
async fn produce_text() -> Result<String, TaskError<Infallible>> {
    Ok(String::new())
}

#[graph_workflow_builder("report")]
fn report(
    g: GraphWorkflowSpecBuilder,
    total: TaskOutcome<i64, Infallible>,
) -> Result<GraphWorkflowSpec<NoGraphOutput>, HorsiesError> {
    let _ = total;
    g.finish_without_output()
}

#[graph_workflow_builder("parent")]
fn parent(mut g: GraphWorkflowSpecBuilder) -> Result<GraphWorkflowSpec<NoGraphOutput>, HorsiesError> {
    let produced = g.task(produce_text::node())?;
    g.graph_workflow(report::node().arg_from(report::fields::total(), produced));
    g.finish_without_output()
}

fn main() {}
