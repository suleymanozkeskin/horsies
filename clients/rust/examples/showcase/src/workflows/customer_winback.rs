//! The win-back workflow: sweep the abandoned carts, then send the
//! win-back segment to them.

use horsies::{graph_workflow_builder, GraphWorkflowSpec, GraphWorkflowSpecBuilder, HorsiesError};

use crate::domain::MarketingBlast;
use crate::tasks::analytics::abandoned_cart_sweep;
use crate::tasks::notify::winback_blast;
use crate::tuning;

/// The segment that the builder sends to.
pub const SEGMENT: &str = "CHECK-SEGMENT";

/// The win-back workflow. Its result is the send.
#[graph_workflow_builder("customer_winback")]
pub fn customer_winback(
    mut g: GraphWorkflowSpecBuilder,
) -> Result<GraphWorkflowSpec<MarketingBlast>, HorsiesError> {
    let sweep = g.task(
        abandoned_cart_sweep::node()
            .node_id("abandoned_cart_sweep")
            .set(
                abandoned_cart_sweep::fields::older_than_minutes(),
                tuning::ABANDONED_CART_AGE_MINUTES,
            )?,
    )?;
    let blast = g.task(
        winback_blast::node()
            .node_id("winback_blast")
            .set(winback_blast::fields::segment(), SEGMENT.to_owned())?
            .arg_from(winback_blast::fields::sweep(), sweep),
    )?;
    g.finish(blast)
}
