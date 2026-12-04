// A user's function registers graph workflow builders with names that it
// computes, in a loop, with the closure form.
use std::convert::Infallible;

use horsies::{
    task, AppConfig, GraphWorkflowBuilder, GraphWorkflowSpecBuilder, Horsies, HorsiesError,
    TaskError,
};

#[task("count_rows")]
async fn count_rows(region: String) -> Result<u64, TaskError<Infallible>> {
    Ok(region.len() as u64)
}

/// One builder per region, named `rows_<region>`.
fn register_row_counts(
    app: &mut Horsies,
    regions: &[&str],
) -> Result<Vec<GraphWorkflowBuilder<(), u64>>, HorsiesError> {
    regions
        .iter()
        .map(|region| {
            let region = (*region).to_owned();
            app.register_graph_workflow_builder(
                format!("rows_{region}"),
                move |mut g: GraphWorkflowSpecBuilder, (): ()| {
                    let counted =
                        g.task(count_rows::node().set(count_rows::fields::region(), region.clone())?)?;
                    g.finish(counted)
                },
            )
        })
        .collect()
}

fn main() {
    let Ok(mut app) = Horsies::new(AppConfig::from_database_url(
        "postgresql://localhost/horsies",
        horsies::OutageTolerance::none(),
        horsies::KeyHorizon::from_days(1).expect("one day is a key horizon"),
    )) else {
        return;
    };
    let _count_rows = count_rows::register(&mut app);
    let _builders = register_row_counts(&mut app, &["eu", "us"]);
    let _check = app.check();
}
