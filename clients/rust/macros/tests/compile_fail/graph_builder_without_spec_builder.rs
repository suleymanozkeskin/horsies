// The first parameter of a builder function is the spec builder, taken by
// value.
use horsies::graph_workflow_builder;

#[graph_workflow_builder("borrowed")]
fn borrowed(
    g: &mut horsies::GraphWorkflowSpecBuilder,
) -> Result<horsies::GraphWorkflowSpec<horsies::NoGraphOutput>, horsies::HorsiesError> {
    let _ = g;
    Err(horsies::HorsiesError::new("no spec"))
}

fn main() {}
