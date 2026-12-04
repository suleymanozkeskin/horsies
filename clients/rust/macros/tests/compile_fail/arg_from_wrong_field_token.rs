// `arg_from` takes a field token of the node's own input type.
use std::convert::Infallible;

use horsies::{
    graph_workflow_builder, task, GraphWorkflowSpec, GraphWorkflowSpecBuilder, HorsiesError,
    NoGraphOutput, TaskError, TaskOutcome,
};

#[task("produce_number")]
async fn produce_number() -> Result<i64, TaskError<Infallible>> {
    Ok(1)
}

#[task("consume_number")]
async fn consume_number(value: TaskOutcome<i64, Infallible>) -> Result<(), TaskError<Infallible>> {
    let _ = value;
    Ok(())
}

#[task("other_number")]
async fn other_number(value: TaskOutcome<i64, Infallible>) -> Result<(), TaskError<Infallible>> {
    let _ = value;
    Ok(())
}

#[graph_workflow_builder("wrong_field_token")]
fn wrong_field_token(mut g: GraphWorkflowSpecBuilder) -> Result<GraphWorkflowSpec<NoGraphOutput>, HorsiesError> {
    let produced = g.task(produce_number::node())?;
    let _ = consume_number::node()
        .node_id("consume")
        .arg_from(other_number::fields::value(), produced);
    g.finish_without_output()
}

fn main() {}
