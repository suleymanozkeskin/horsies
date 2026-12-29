//! The price sync: publish a price to the CDN and the origin, then warm the
//! edge cache.

use std::time::Duration;

use perennial::Task;
use perennial::{AllOf, Execution, Graph, GraphBuilder, GraphEnd, GraphSpec, RunDeadline};

use crate::domain::CacheWarm;
use crate::tasks::promotions::{
    PublishCdn, PublishCdnInput, PublishOrigin, PublishOriginInput, WarmCacheEdge,
    WarmCacheEdgeInput,
};

/// The campaign that the graph publishes.
pub const CAMPAIGN_ID: &str = "SYNC-CHECK";
/// The SKU that the graph publishes.
pub const SKU: &str = "ACME-SKU-0001";

/// The price sync workflow. Its output is the edge cache warm-up.
pub struct PriceSync;

#[perennial::workflow]
impl Graph for PriceSync {
    const NAME: &'static str = "price_sync";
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
        let warm = g.task_after(
            "warm_cache_edge",
            WarmCacheEdge::node_call(WarmCacheEdgeInput {
                campaign_id: CAMPAIGN_ID.to_owned(),
            }),
            AllOf::new().completed(&cdn).completed(&origin),
        );
        g.end(&warm, AllOf::new().completed(&warm))
    }
}
