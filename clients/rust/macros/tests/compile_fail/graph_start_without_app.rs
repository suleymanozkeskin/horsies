// A graph workflow start names the app that it goes through: the generated
// `start` of a builder takes the app.
use horsies::{
    graph_workflow_builder, GraphWorkflowSpec, GraphWorkflowSpecBuilder, HorsiesError,
    NoGraphOutput,
};

#[graph_workflow_builder("nightly")]
fn nightly(g: GraphWorkflowSpecBuilder) -> Result<GraphWorkflowSpec<NoGraphOutput>, HorsiesError> {
    g.finish_without_output()
}

fn main() {
    let _future = nightly::start();
}
