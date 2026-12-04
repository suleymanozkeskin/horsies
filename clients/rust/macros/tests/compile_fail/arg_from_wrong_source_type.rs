// `arg_from` takes a source whose output type is the field's.
use std::convert::Infallible;

use horsies::{
    graph_workflow_builder, task, GraphWorkflowSpec, GraphWorkflowSpecBuilder, HorsiesError,
    NoGraphOutput, TaskError, TaskOutcome,
};

#[task("produce_text")]
async fn produce_text() -> Result<String, TaskError<Infallible>> {
    Ok(String::new())
}

#[task("consume_number")]
async fn consume_number(value: TaskOutcome<i64, Infallible>) -> Result<(), TaskError<Infallible>> {
    let _ = value;
    Ok(())
}

#[graph_workflow_builder("wrong_source_type")]
fn wrong_source_type(mut g: GraphWorkflowSpecBuilder) -> Result<GraphWorkflowSpec<NoGraphOutput>, HorsiesError> {
    let produced = g.task(produce_text::node())?;
    let _ = consume_number::node()
        .node_id("consume")
        .arg_from(consume_number::fields::value(), produced);
    g.finish_without_output()
}

fn main() {}
