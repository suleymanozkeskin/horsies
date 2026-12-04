//! The price sync: publish a price to the CDN and the origin, then warm the
//! edge cache.

use horsies::{graph_workflow_builder, GraphWorkflowSpec, GraphWorkflowSpecBuilder, HorsiesError};

use crate::domain::CacheWarm;
use crate::tasks::promotions::{publish_cdn, publish_origin, warm_cache_edge};

/// The campaign that the builder publishes.
pub const CAMPAIGN_ID: &str = "SYNC-CHECK";
/// The SKU that the builder publishes.
pub const SKU: &str = "ACME-SKU-0001";

/// The price sync workflow. Its result is the edge cache warm-up.
#[graph_workflow_builder("price_sync")]
pub fn price_sync(
    mut g: GraphWorkflowSpecBuilder,
) -> Result<GraphWorkflowSpec<CacheWarm>, HorsiesError> {
    let cdn = g.task(
        publish_cdn::node()
            .node_id("publish_cdn")
            .set(publish_cdn::fields::campaign_id(), CAMPAIGN_ID.to_owned())?
            .set(publish_cdn::fields::sku(), SKU.to_owned())?,
    )?;
    let origin = g.task(
        publish_origin::node()
            .node_id("publish_origin")
            .set(
                publish_origin::fields::campaign_id(),
                CAMPAIGN_ID.to_owned(),
            )?
            .set(publish_origin::fields::sku(), SKU.to_owned())?,
    )?;
    let warm = g.task(
        warm_cache_edge::node()
            .node_id("warm_cache_edge")
            .set(
                warm_cache_edge::fields::campaign_id(),
                CAMPAIGN_ID.to_owned(),
            )?
            .waits_for(cdn)
            .waits_for(origin),
    )?;
    g.finish(warm)
}
