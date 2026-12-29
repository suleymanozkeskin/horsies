//! Stock tasks: reservations, releases, the nightly stocktake, and the
//! supplier feeds that the restock workflow aggregates.

use perennial::{Attempt, AttemptStop, Execution, NodeOutcome, NodeOutcomeValue, Task, TaskSpec};
use serde::{Deserialize, Serialize};

use crate::domain::{
    AcmeCode, StockRelease, StockReservation, StockUpdate, StocktakeSummary, SupplierFeed,
};
use crate::{simulate, tuning};

use super::{
    crash_retry, payload_len, supplier_retry, task_store, ISOLATED_TASK_TIMEOUT, QUEUE_ANALYTICS,
    QUEUE_FULFILLMENT, SHARED_TASK_TIMEOUT,
};

use super::runtime;

/// The supplier name of the stock update that the restock workflow writes.
pub const RESTOCK_SOURCE: &str = "restock";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReserveStockInput {
    pub order_id: String,
    pub line_no: i32,
    pub sku: String,
    pub quantity: i32,
}

/// Reserve the units of one order line. A refused reservation fails the
/// order and releases its other reservations.
pub struct ReserveStock;

#[perennial::task]
impl Task for ReserveStock {
    const NAME: &'static str = "reserve_stock";
    type Input = ReserveStockInput;
    type Output = StockReservation;
    type Error = AcmeCode;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, ISOLATED_TASK_TIMEOUT)
            .queue(QUEUE_FULFILLMENT)
            .retry(crash_retry())
    }

    async fn run(
        _attempt: Attempt,
        input: ReserveStockInput,
    ) -> Result<StockReservation, AttemptStop<AcmeCode>> {
        let store = task_store().await?;
        Ok(runtime::reserve(
            &store,
            &input.order_id,
            input.line_no,
            &input.sku,
            input.quantity,
        )
        .await?)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReleaseStockInput {
    pub sku: String,
    pub quantity: i32,
}

/// Put units back on the shelf.
pub struct ReleaseStock;

#[perennial::task]
impl Task for ReleaseStock {
    const NAME: &'static str = "release_stock";
    type Input = ReleaseStockInput;
    type Output = StockRelease;
    type Error = AcmeCode;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, ISOLATED_TASK_TIMEOUT)
            .queue(QUEUE_FULFILLMENT)
            .retry(crash_retry())
    }

    async fn run(
        _attempt: Attempt,
        input: ReleaseStockInput,
    ) -> Result<StockRelease, AttemptStop<AcmeCode>> {
        let store = task_store().await?;
        Ok(runtime::release(&store, &input.sku, input.quantity).await?)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReplenishCatalogInput {
    pub target_units: i32,
}

/// The nightly stocktake: top every SKU up and clear the reservations that
/// no live order holds.
pub struct ReplenishCatalog;

#[perennial::task]
impl Task for ReplenishCatalog {
    const NAME: &'static str = "replenish_catalog";
    type Input = ReplenishCatalogInput;
    type Output = StocktakeSummary;
    type Error = AcmeCode;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, ISOLATED_TASK_TIMEOUT)
            .queue(QUEUE_ANALYTICS)
            .retry(crash_retry())
    }

    async fn run(
        _attempt: Attempt,
        input: ReplenishCatalogInput,
    ) -> Result<StocktakeSummary, AttemptStop<AcmeCode>> {
        let store = task_store().await?;
        Ok(runtime::replenish(&store, input.target_units).await?)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SyncSupplierFeedInput {
    pub supplier: String,
}

/// Read the stock feed of one supplier.
pub struct SyncSupplierFeed;

#[perennial::task]
impl Task for SyncSupplierFeed {
    const NAME: &'static str = "sync_supplier_feed";
    type Input = SyncSupplierFeedInput;
    type Output = SupplierFeed;
    type Error = AcmeCode;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, SHARED_TASK_TIMEOUT)
            .queue(QUEUE_ANALYTICS)
            .retry(supplier_retry())
    }

    async fn run(
        _attempt: Attempt,
        input: SyncSupplierFeedInput,
    ) -> Result<SupplierFeed, AttemptStop<AcmeCode>> {
        let changed_count = simulate::integer(0, 5, &[&input.supplier, "changed"]);
        Ok(SupplierFeed {
            sku_count: payload_len(tuning::RESTOCK_SKUS_PER_SUPPLIER),
            changed_count: i32::try_from(changed_count).unwrap_or(i32::MAX),
            supplier: input.supplier,
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UpdateStockLevelsInput {
    pub feed_node_ids: Vec<String>,
    pub feeds: Vec<NodeOutcomeValue<SupplierFeed, AcmeCode>>,
}

/// Apply the supplier feeds that the restock workflow passes. The restock
/// workflow starts this node when a quorum of feeds completed; a feed that
/// failed or has not ended is skipped.
pub struct UpdateStockLevels;

#[perennial::task]
impl Task for UpdateStockLevels {
    const NAME: &'static str = "update_stock_levels";
    type Input = UpdateStockLevelsInput;
    type Output = StockUpdate;
    type Error = AcmeCode;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, SHARED_TASK_TIMEOUT)
            .queue(QUEUE_ANALYTICS)
            .retry(crash_retry())
    }

    async fn run(
        _attempt: Attempt,
        input: UpdateStockLevelsInput,
    ) -> Result<StockUpdate, AttemptStop<AcmeCode>> {
        let mut applied = 0;
        let mut skipped = 0;
        for outcome in input.feeds {
            match outcome.into_inner() {
                NodeOutcome::Completed(feed) => applied += feed.changed_count,
                NodeOutcome::Failed(_)
                | NodeOutcome::NotCompleted(_)
                | NodeOutcome::NodeNotEnded(_) => skipped += 1,
            }
        }
        let required =
            payload_len(tuning::RESTOCK_MIN_SUCCESSFUL_FEEDS.min(input.feed_node_ids.len()));
        let reporting = payload_len(input.feed_node_ids.len()) - skipped;
        if reporting < required {
            return Err(AcmeCode::QuorumNotMet.into());
        }
        Ok(StockUpdate {
            supplier: RESTOCK_SOURCE.to_owned(),
            applied,
            skipped,
        })
    }
}
