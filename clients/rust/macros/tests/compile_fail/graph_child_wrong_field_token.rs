// A child graph node takes a field token of its own builder's input.
use horsies::{
    graph_workflow_builder, GraphWorkflowSpec, GraphWorkflowSpecBuilder, HorsiesError,
    NoGraphOutput,
};

#[graph_workflow_builder("daily_report")]
fn daily_report(
    g: GraphWorkflowSpecBuilder,
    region: String,
) -> Result<GraphWorkflowSpec<NoGraphOutput>, HorsiesError> {
    let _ = region;
    g.finish_without_output()
}

#[graph_workflow_builder("weekly_report")]
fn weekly_report(
    g: GraphWorkflowSpecBuilder,
    region: String,
) -> Result<GraphWorkflowSpec<NoGraphOutput>, HorsiesError> {
    let _ = region;
    g.finish_without_output()
}

#[graph_workflow_builder("parent")]
fn parent(mut g: GraphWorkflowSpecBuilder) -> Result<GraphWorkflowSpec<NoGraphOutput>, HorsiesError> {
    g.graph_workflow(daily_report::node().set(weekly_report::fields::region(), "eu".to_owned())?);
    g.finish_without_output()
}

fn main() {}
