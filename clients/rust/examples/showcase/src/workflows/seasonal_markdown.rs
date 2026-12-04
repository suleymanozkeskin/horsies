//! The seasonal markdown: mark each SKU down, then roll the sales of the
//! campaign up.

use horsies::{graph_workflow_builder, GraphWorkflowSpec, GraphWorkflowSpecBuilder, HorsiesError};

use crate::domain::SalesRollup;
use crate::tasks::analytics::sales_rollup;
use crate::tasks::promotions::update_price;

/// The campaign that the builder marks down.
pub const CAMPAIGN_ID: &str = "MARKDOWN-CHECK";
/// The SKUs that the builder marks down: `ACME-SKU-0001` to this one.
pub const LAST_SKU: usize = 6;

/// The seasonal markdown workflow. Its result is the rollup.
#[graph_workflow_builder("seasonal_markdown")]
pub fn seasonal_markdown(
    mut g: GraphWorkflowSpecBuilder,
) -> Result<GraphWorkflowSpec<SalesRollup>, HorsiesError> {
    let mut markdowns = Vec::new();
    for (index, sku_number) in (1..=LAST_SKU).enumerate() {
        markdowns.push(
            g.task(
                update_price::node()
                    .node_id(format!("update_price_{index:02}"))
                    .set(
                        update_price::fields::sku(),
                        format!("ACME-SKU-{sku_number:04}"),
                    )?
                    .set(update_price::fields::campaign_id(), CAMPAIGN_ID.to_owned())?,
            )?,
        );
    }
    let rollup = g.task(
        sales_rollup::node()
            .node_id("sales_rollup")
            .set(
                sales_rollup::fields::window(),
                format!("markdown-{CAMPAIGN_ID}"),
            )?
            .waits_for_all(markdowns),
    )?;
    g.finish(rollup)
}
