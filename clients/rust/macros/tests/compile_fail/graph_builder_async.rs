// A builder function only adds nodes: it is a `fn`, not an `async fn`.
use horsies::graph_workflow_builder;

#[graph_workflow_builder("waiting")]
async fn waiting(
    g: horsies::GraphWorkflowSpecBuilder,
) -> Result<horsies::GraphWorkflowSpec<horsies::NoGraphOutput>, horsies::HorsiesError> {
    g.finish_without_output()
}

fn main() {}
