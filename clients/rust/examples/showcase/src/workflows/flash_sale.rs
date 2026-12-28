//! The flash sale: publish the price to the CDN and the origin, warm the
//! search index, and warm the edge cache as soon as one publish completed.
//! The graph ends when the cache warm-up completed.

use std::time::Duration;

use perennial::Task;
use perennial::{AllOf, AnyOf, Execution, Graph, GraphBuilder, GraphEnd, GraphSpec, RunDeadline};

use crate::domain::CacheWarm;
use crate::tasks::promotions::{
    PrewarmSearch, PrewarmSearchInput, PublishCdn, PublishCdnInput, PublishOrigin,
    PublishOriginInput, WarmCacheEdge, WarmCacheEdgeInput,
};

/// The campaign that the graph publishes.
pub const CAMPAIGN_ID: &str = "FLASH-CHECK";
/// The SKU that the graph publishes.
pub const SKU: &str = "ACME-SKU-0001";

/// The flash sale workflow. Its output is the edge cache warm-up.
pub struct FlashSale;

#[perennial::workflow]
impl Graph for FlashSale {
    const NAME: &'static str = "flash_sale";
    const VERSION: u16 = 1;
    type Input = ();
    type Output = CacheWarm;

    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(
            Execution::Shared,
            RunDeadline::After(Duration::from_secs(3_600)),
            (),
        )
    }

    fn build(g: &mut GraphBuilder, _input: ()) -> GraphEnd<CacheWarm> {
        let cdn = g.task(
            "publish_cdn",
            PublishCdn::node_call(PublishCdnInput {
                campaign_id: CAMPAIGN_ID.to_owned(),
                sku: SKU.to_owned(),
            }),
        );
        let origin = g.task(
            "publish_origin",
            PublishOrigin::node_call(PublishOriginInput {
                campaign_id: CAMPAIGN_ID.to_owned(),
                sku: SKU.to_owned(),
            }),
        );
        let search = g.task(
            "prewarm_search",
            PrewarmSearch::node_call(PrewarmSearchInput {
                campaign_id: CAMPAIGN_ID.to_owned(),
            }),
        );
        let warm = g.task_after(
            "warm_cache_edge",
            WarmCacheEdge::node_call(WarmCacheEdgeInput {
                campaign_id: CAMPAIGN_ID.to_owned(),
            }),
            AnyOf::new().completed(&cdn).completed(&origin),
        );
        g.end(&warm, AllOf::new().completed(&warm).ended(&search))
    }
}
