//! The flash sale: publish the price to the CDN and the origin, warm the
//! search index, and warm the edge cache as soon as one publish completed.
//! The sale succeeds when either publish completed; the search warm-up may
//! fail.

use horsies::{
    graph_workflow_builder, GraphWorkflowSpec, GraphWorkflowSpecBuilder, HorsiesError, SuccessCase,
    SuccessPolicy,
};

use crate::domain::CacheWarm;
use crate::tasks::promotions::{prewarm_search, publish_cdn, publish_origin, warm_cache_edge};

/// The campaign that the builder publishes.
pub const CAMPAIGN_ID: &str = "FLASH-CHECK";
/// The SKU that the builder publishes.
pub const SKU: &str = "ACME-SKU-0001";

/// The flash sale workflow. Its result is the edge cache warm-up.
#[graph_workflow_builder("flash_sale")]
pub fn flash_sale(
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
    let search = g.task(prewarm_search::node().node_id("prewarm_search").set(
        prewarm_search::fields::campaign_id(),
        CAMPAIGN_ID.to_owned(),
    )?)?;
    let warm = g.task(
        warm_cache_edge::node()
            .node_id("warm_cache_edge")
            .set(
                warm_cache_edge::fields::campaign_id(),
                CAMPAIGN_ID.to_owned(),
            )?
            .waits_for(cdn)
            .waits_for(origin)
            .join_any(),
    )?;
    let policy = SuccessPolicy::new(vec![SuccessCase::new([cdn]), SuccessCase::new([origin])])
        .optional([search]);
    g.success_policy(policy);
    g.finish(warm)
}
