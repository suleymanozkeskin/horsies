//! The daily report: the sales rollup, then the abandoned-cart sweep, then
//! the win-back send to the swept carts.

use horsies::{graph_workflow_builder, GraphWorkflowSpec, GraphWorkflowSpecBuilder, HorsiesError};

use crate::domain::AbandonedCartSweep;
use crate::tasks::analytics::{abandoned_cart_sweep, sales_rollup};
use crate::tasks::notify::winback_blast;
use crate::tuning;

/// The window that the builder reports.
pub const WINDOW: &str = "CHECK";

/// The daily report workflow. Its result is the sweep.
#[graph_workflow_builder("daily_report")]
pub fn daily_report(
    mut g: GraphWorkflowSpecBuilder,
) -> Result<GraphWorkflowSpec<AbandonedCartSweep>, HorsiesError> {
    let rollup = g.task(
        sales_rollup::node()
            .node_id("sales_rollup")
            .set(sales_rollup::fields::window(), WINDOW.to_owned())?,
    )?;
    let sweep = g.task(
        abandoned_cart_sweep::node()
            .node_id("abandoned_cart_sweep")
            .set(
                abandoned_cart_sweep::fields::older_than_minutes(),
                tuning::ABANDONED_CART_AGE_MINUTES,
            )?
            .waits_for(rollup),
    )?;
    let _blast = g.task(
        winback_blast::node()
            .node_id("winback_blast")
            .set(
                winback_blast::fields::segment(),
                format!("winback-{WINDOW}"),
            )?
            .arg_from(winback_blast::fields::sweep(), sweep),
    )?;
    g.finish(sweep)
}
