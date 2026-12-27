//! The supplier restock: read every supplier feed, then apply the stock
//! levels once a quorum of feeds completed. The feeds reach the update as
//! its node outcomes. The workflow succeeds when the update completed; a
//! feed may fail.

use std::time::Duration;

use perennial::Task;
use perennial::{
    outcomes_of, AllOf, Execution, Graph, GraphBuilder, GraphEnd, GraphSpec, QuorumOf, RunDeadline,
};

use crate::domain::StockUpdate;
use crate::tasks::inventory::{
    SyncSupplierFeed, SyncSupplierFeedInput, UpdateStockLevels, UpdateStockLevelsInput,
};
use crate::tuning;

/// The node id of the feed of `supplier`.
pub fn feed_node_id(supplier: &str) -> String {
    format!("feed_{}", supplier.replace('-', "_"))
}

/// The restock workflow. Its output is the stock update.
pub struct Restock;

#[perennial::workflow]
impl Graph for Restock {
    const NAME: &'static str = "restock";
    const VERSION: u16 = 1;
    type Input = ();
    type Output = StockUpdate;

    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(
            Execution::Shared,
            RunDeadline::After(Duration::from_secs(3_600)),
            (),
        )
    }

    fn build(g: &mut GraphBuilder, _input: ()) -> GraphEnd<StockUpdate> {
        let mut feeds = Vec::new();
        let mut feed_ids = Vec::new();
        for supplier in tuning::SUPPLIERS {
            let node_id = feed_node_id(supplier);
            feeds.push(g.task(
                node_id.clone(),
                SyncSupplierFeed::node_call(SyncSupplierFeedInput {
                    supplier: (*supplier).to_owned(),
                }),
            ));
            feed_ids.push(node_id);
        }
        let quorum = tuning::RESTOCK_MIN_SUCCESSFUL_FEEDS.min(feeds.len()).max(1);
        let update = g.task_after(
            "update_stock_levels",
            UpdateStockLevels::node_call(UpdateStockLevelsInput {
                feed_node_ids: feed_ids,
                feeds: outcomes_of(&feeds),
            }),
            QuorumOf::new(quorum).all_completed(&feeds),
        );
        g.end(&update, AllOf::new().completed(&update))
    }
}
