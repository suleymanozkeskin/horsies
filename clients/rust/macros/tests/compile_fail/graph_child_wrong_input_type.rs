// A child graph node takes the whole input of its own builder only.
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
    g.graph_workflow(daily_report::node().set_input(weekly_report::Input {
        region: "eu".to_owned(),
    })?);
    g.finish_without_output()
}

fn main() {}
