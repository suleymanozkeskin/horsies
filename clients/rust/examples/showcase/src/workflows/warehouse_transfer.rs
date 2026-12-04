//! The warehouse transfer: pick the source warehouse, then put the units
//! back on the shelf at the destination.

use horsies::{graph_workflow_builder, GraphWorkflowSpec, GraphWorkflowSpecBuilder, HorsiesError};

use crate::domain::StockRelease;
use crate::tasks::inventory::release_stock;
use crate::tasks::orders::allocate_warehouse;

/// The SKU that the builder transfers.
pub const SKU: &str = "ACME-SKU-0001";
/// The units that the builder transfers.
pub const QUANTITY: i32 = 5;

/// The warehouse transfer workflow. Its result is the release.
#[graph_workflow_builder("warehouse_transfer")]
pub fn warehouse_transfer(
    mut g: GraphWorkflowSpecBuilder,
) -> Result<GraphWorkflowSpec<StockRelease>, HorsiesError> {
    let allocate = g.task(
        allocate_warehouse::node()
            .node_id("allocate_warehouse")
            .set(allocate_warehouse::fields::sku(), SKU.to_owned())?
            .set(allocate_warehouse::fields::quantity(), QUANTITY)?,
    )?;
    let release = g.task(
        release_stock::node()
            .node_id("release_stock")
            .set(release_stock::fields::sku(), SKU.to_owned())?
            .set(release_stock::fields::quantity(), QUANTITY)?
            .waits_for(allocate),
    )?;
    g.finish(release)
}
