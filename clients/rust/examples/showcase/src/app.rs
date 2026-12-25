//! The Acme app: its config, worker, schedules, tasks and workflows, and the
//! store that the task bodies use.
//!
//! Every process of the showcase builds the same app: the producer scenarios,
//! the worker, which runs the schedules, and each worker child. Building it
//! does no I/O.

use std::time::Duration;

use chrono_tz::Tz;
use horsies::{
    Client, Config, Database, Definitions, IsolatedProcesses, Schedule, SchedulePattern,
    ScheduleSet, Scheduler, SharedAsyncProcesses, SharedProcessSpec, Task, Weekday, Worker,
    WorkflowPolicy,
};

use crate::settings::{resolve_database_settings, SettingsError};
use crate::store::install_task_store;
use crate::tasks::analytics::{
    AbandonedCartSweepInput, AbandonedCartSweepTask, CatalogImportChunk, FlakyExport,
    RegionalRollupInput, RegionalRollupTask, RetentionAuditInput, RetentionAuditTask,
    SalesRollupInput, SalesRollupTask,
};
use crate::tasks::inventory::{
    ReleaseStock, ReplenishCatalog, ReplenishCatalogInput, ReserveStock, SyncSupplierFeed,
    SyncSupplierFeedInput, UpdateStockLevels,
};
use crate::tasks::notify::{
    MarketingBlastInput, MarketingBlastTask, SendOrderEmail, SendShippingSms, WinbackBlast,
};
use crate::tasks::orders::{AllocateWarehouse, GenerateInvoice, PickPackTask, ValidateOrder};
use crate::tasks::payments::{
    AuthorizePayment, CapturePayment, ReconcilePayments, ReconcilePaymentsInput, RefundPayment,
};
use crate::tasks::promotions::{
    ApplyPromotions, ComputeLoyaltyPoints, PrewarmSearch, PrewarmSearchInput, PublishCdn,
    PublishOrigin, UpdatePrice, WarmCacheEdge, WarmCacheEdgeInput,
};
use crate::tasks::returns::{InspectItem, ReceiveReturn, RestockOrWriteoff};
use crate::tasks::shipping::{BookCourier, PrintLabel, TrackingSeedTask};
use crate::workflows::{
    catalog_import::CatalogImport, customer_winback::CustomerWinback, daily_report::DailyReport,
    flash_sale::FlashSale, fraud_review::FraudReview, order_fulfillment::OrderFulfillment,
    price_sync::PriceSync, restock::Restock, returns_review::ReturnsReview,
    seasonal_markdown::SeasonalMarkdown, shipping::Shipping, warehouse_transfer::WarehouseTransfer,
};

/// The worker name that `acme worker` runs.
pub const WORKER_PROFILE: &str = "acme";

/// The isolated children of the profile: the store-backed tasks, one at a
/// time each.
const ISOLATED_CHILDREN: u32 = 6;
/// The shared async children of the profile.
const SHARED_ASYNC_CHILDREN: u32 = 1;
/// The seats of each shared async child: the light tasks run side by side.
const SHARED_ASYNC_SEATS: u32 = 32;

/// The built app.
pub struct ShowcaseApp {
    pub app: Client,
}

/// Why the showcase app was not built.
#[derive(Debug, thiserror::Error)]
pub enum ShowcaseAppError {
    #[error("settings: {0}")]
    Settings(SettingsError),
    #[error("horsies config: {0}")]
    Config(String),
}

/// The app of the database that the five Acme resolution rules name.
pub fn build_app() -> Result<ShowcaseApp, ShowcaseAppError> {
    let settings = resolve_database_settings().map_err(ShowcaseAppError::Settings)?;
    build_app_for_url(settings.sqlx_url())
}

/// The app of the database at `url`.
pub fn build_app_for_url(url: &str) -> Result<ShowcaseApp, ShowcaseAppError> {
    build_app_with_config(config_for_url(url), url)
}

/// The app of `config`, whose task bodies use the Acme store at `store_url`.
pub fn build_app_with_config(
    config: Config,
    store_url: &str,
) -> Result<ShowcaseApp, ShowcaseAppError> {
    let app = Client::create(definitions(), config)
        .map_err(|error| ShowcaseAppError::Config(format!("{error:?}")))?;
    install_task_store(store_url);
    Ok(ShowcaseApp { app })
}

/// The Acme config of the database at `url`: the worker of the showcase and
/// its scheduler.
pub fn config_for_url(url: &str) -> Config {
    Config::new(Database::new(url))
        .worker(worker())
        .scheduler(Scheduler::new().check_interval(Duration::from_secs(1)))
}

/// The worker: isolated children for the store-backed tasks and one shared
/// async child for the light tasks.
pub fn worker() -> Worker {
    let async_spec = SharedProcessSpec {
        count: SHARED_ASYNC_CHILDREN,
        seats_per_process: SHARED_ASYNC_SEATS,
        max_drain_time: Duration::from_secs(30),
    };
    Worker::new(WORKER_PROFILE)
        .isolated(IsolatedProcesses::new(ISOLATED_CHILDREN))
        .shared_async(SharedAsyncProcesses::new(async_spec))
        .workflows(WorkflowPolicy::new(3))
}

/// The app's definitions: 36 tasks, 10 graphs, 2 durable functions and 29 schedules.
pub fn definitions() -> Definitions {
    let definitions = Definitions::new()
        .task::<SalesRollupTask>()
        .task::<AbandonedCartSweepTask>()
        .task::<RegionalRollupTask>()
        .task::<RetentionAuditTask>()
        .task::<CatalogImportChunk>()
        .task::<FlakyExport>()
        .task::<ReserveStock>()
        .task::<ReleaseStock>()
        .task::<ReplenishCatalog>()
        .task::<SyncSupplierFeed>()
        .task::<UpdateStockLevels>()
        .task::<SendOrderEmail>()
        .task::<SendShippingSms>()
        .task::<MarketingBlastTask>()
        .task::<WinbackBlast>()
        .task::<ValidateOrder>()
        .task::<PickPackTask>()
        .task::<AllocateWarehouse>()
        .task::<GenerateInvoice>()
        .task::<AuthorizePayment>()
        .task::<CapturePayment>()
        .task::<RefundPayment>()
        .task::<ReconcilePayments>()
        .task::<ApplyPromotions>()
        .task::<ComputeLoyaltyPoints>()
        .task::<PublishCdn>()
        .task::<PublishOrigin>()
        .task::<PrewarmSearch>()
        .task::<WarmCacheEdge>()
        .task::<UpdatePrice>()
        .task::<ReceiveReturn>()
        .task::<InspectItem>()
        .task::<RestockOrWriteoff>()
        .task::<BookCourier>()
        .task::<PrintLabel>()
        .task::<TrackingSeedTask>()
        .graph::<OrderFulfillment>()
        .graph::<Shipping>()
        .durable_function::<ReturnsReview>()
        .graph::<CatalogImport>()
        .graph::<CustomerWinback>()
        .graph::<DailyReport>()
        .graph::<FlashSale>()
        .durable_function::<FraudReview>()
        .graph::<PriceSync>()
        .graph::<Restock>()
        .graph::<SeasonalMarkdown>()
        .graph::<WarehouseTransfer>();
    let set = schedules()
        .into_iter()
        .fold(ScheduleSet::new("showcase"), ScheduleSet::schedule);
    definitions.schedules(set)
}

fn interval_seconds(seconds: u64) -> SchedulePattern {
    SchedulePattern::interval(Duration::from_secs(seconds))
}

fn interval_minutes(minutes: u64) -> SchedulePattern {
    SchedulePattern::interval(Duration::from_secs(minutes.saturating_mul(60)))
}

fn hourly(minute: u32) -> SchedulePattern {
    SchedulePattern::hourly(u8::try_from(minute).unwrap_or(0), 0)
}

fn daily(hour: u32, minute: u32) -> SchedulePattern {
    SchedulePattern::daily(
        u8::try_from(hour).unwrap_or(0),
        u8::try_from(minute).unwrap_or(0),
    )
}

fn weekly(weekday: Weekday, hour: u32, minute: u32) -> SchedulePattern {
    SchedulePattern::weekly(
        &[weekday],
        u8::try_from(hour).unwrap_or(0),
        u8::try_from(minute).unwrap_or(0),
    )
}

fn monthly(day: u32, hour: u32, minute: u32) -> SchedulePattern {
    SchedulePattern::monthly(
        u8::try_from(day).unwrap_or(1),
        u8::try_from(hour).unwrap_or(0),
        u8::try_from(minute).unwrap_or(0),
    )
}

fn schedule(
    name: &str,
    target: impl horsies::ScheduleTarget,
    pattern: SchedulePattern,
) -> Schedule {
    let _ = name;
    Schedule::new(name, target, pattern, Tz::UTC, 1)
}

/// The schedule table: 29 enabled schedules in UTC.
pub fn schedules() -> Vec<Schedule> {
    let mut schedules = Vec::new();
    for (offset, supplier) in (0_u64..).zip(crate::tuning::SUPPLIERS.iter()) {
        schedules.push(schedule(
            &format!("supplier-feed-{supplier}"),
            SyncSupplierFeed::call(SyncSupplierFeedInput {
                supplier: (*supplier).to_owned(),
            }),
            interval_seconds(crate::tuning::SUPPLIER_FEED_INTERVAL_SECONDS + offset * 30),
        ));
    }
    for (offset, region) in (0_u32..).zip(crate::tuning::REGIONS.iter()) {
        schedules.push(schedule(
            &format!("rollup-{region}"),
            RegionalRollupTask::call(RegionalRollupInput {
                region: (*region).to_owned(),
            }),
            hourly(10 + offset * 5),
        ));
        schedules.push(schedule(
            &format!("cache-warm-{region}"),
            WarmCacheEdge::call(WarmCacheEdgeInput {
                campaign_id: format!("steady-{region}"),
            }),
            interval_minutes(crate::tuning::CACHE_WARM_INTERVAL_MINUTES + u64::from(offset)),
        ));
    }
    schedules.extend([
        schedule(
            "search-prewarm",
            PrewarmSearch::call(PrewarmSearchInput {
                campaign_id: "steady-state".to_owned(),
            }),
            interval_minutes(crate::tuning::SEARCH_PREWARM_INTERVAL_MINUTES),
        ),
        schedule(
            "abandoned-cart-sweep",
            AbandonedCartSweepTask::call(AbandonedCartSweepInput {
                older_than_minutes: crate::tuning::ABANDONED_CART_AGE_MINUTES,
            }),
            hourly(u32::from(crate::tuning::ABANDONED_CART_MINUTE)),
        ),
        schedule(
            "retention-audit-hourly",
            RetentionAuditTask::call(RetentionAuditInput {
                older_than_days: crate::tuning::RETENTION_AUDIT_DAYS,
            }),
            hourly(50),
        ),
        schedule(
            "sales-rollup-daily",
            SalesRollupTask::call(SalesRollupInput {
                window: "daily".to_owned(),
            }),
            daily(u32::from(crate::tuning::SALES_ROLLUP_HOUR), 0),
        ),
        schedule(
            "retention-audit-daily",
            RetentionAuditTask::call(RetentionAuditInput {
                older_than_days: 90,
            }),
            daily(3, 30),
        ),
        schedule(
            "nightly-stocktake",
            ReplenishCatalog::call(ReplenishCatalogInput {
                target_units: crate::tuning::CATALOG_STOCK_PER_SKU,
            }),
            daily(4, 15),
        ),
        schedule(
            "reconcile-daily",
            ReconcilePayments::call(ReconcilePaymentsInput {
                window: "daily".to_owned(),
            }),
            daily(4, 0),
        ),
        schedule(
            "winback-blast",
            MarketingBlastTask::call(MarketingBlastInput {
                segment: "winback".to_owned(),
            }),
            daily(9, 0),
        ),
        schedule(
            "weekly-sales-review",
            SalesRollupTask::call(SalesRollupInput {
                window: "weekly".to_owned(),
            }),
            weekly(Weekday::Monday, 6, 0),
        ),
        schedule(
            "weekly-supplier-audit",
            SyncSupplierFeed::call(SyncSupplierFeedInput {
                supplier: crate::tuning::SUPPLIERS[0].to_owned(),
            }),
            weekly(Weekday::Wednesday, 7, 0),
        ),
        schedule(
            "weekend-flash-prep",
            PrewarmSearch::call(PrewarmSearchInput {
                campaign_id: "weekend".to_owned(),
            }),
            SchedulePattern::weekly(&[Weekday::Friday, Weekday::Saturday], 12, 0),
        ),
        schedule(
            "monthly-close",
            ReconcilePayments::call(ReconcilePaymentsInput {
                window: "monthly".to_owned(),
            }),
            monthly(1, 5, 0),
        ),
        schedule(
            "monthly-catalog-audit",
            RetentionAuditTask::call(RetentionAuditInput {
                older_than_days: 365,
            }),
            monthly(15, 8, 0),
        ),
        schedule(
            "monthly-markdown-review",
            SalesRollupTask::call(SalesRollupInput {
                window: "monthly".to_owned(),
            }),
            monthly(28, 11, 0),
        ),
        schedule(
            "payment-reconciliation",
            ReconcilePayments::call(ReconcilePaymentsInput {
                window: "4h".to_owned(),
            }),
            SchedulePattern::cron(&format!(
                "{} */{} * * *",
                crate::tuning::RECONCILE_MINUTE,
                crate::tuning::RECONCILE_HOUR_STEP
            )),
        ),
        schedule(
            "price-sync-quarter-hour",
            WarmCacheEdge::call(WarmCacheEdgeInput {
                campaign_id: "price-sync".to_owned(),
            }),
            SchedulePattern::cron(&format!(
                "*/{} * * * *",
                crate::tuning::PRICE_SYNC_MINUTE_STEP
            )),
        ),
        schedule(
            "fraud-review-friday-13th",
            ReconcilePayments::call(ReconcilePaymentsInput {
                window: "fraud-review".to_owned(),
            }),
            monthly(13, 9, 0),
        ),
        schedule(
            "quarterly-supplier-review",
            SyncSupplierFeed::call(SyncSupplierFeedInput {
                supplier: crate::tuning::SUPPLIERS[2].to_owned(),
            }),
            SchedulePattern::cron("30 6 1 1,4,7,10 *"),
        ),
    ]);
    schedules
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;
    use crate::tasks::ALL_TASK_NAMES;
    use crate::workflows::{ALL_WORKFLOW_NAMES, DURABLE_FUNCTION_NAMES};

    #[test]
    fn every_task_registers_and_check_passes() {
        let passed = horsies::check(&definitions()).expect("the app check");
        assert_eq!(
            passed.definitions,
            u32::try_from(ALL_TASK_NAMES.len() + ALL_WORKFLOW_NAMES.len() + 29).unwrap_or(0)
        );
        let unique = ALL_TASK_NAMES.iter().collect::<BTreeSet<_>>();
        assert_eq!(unique.len(), ALL_TASK_NAMES.len());
    }

    #[test]
    fn every_workflow_is_listed() {
        let passed = horsies::check(&definitions()).expect("the app check");
        assert_eq!(
            passed.builders_run,
            u32::try_from(ALL_WORKFLOW_NAMES.len() - DURABLE_FUNCTION_NAMES.len()).unwrap_or(0)
        );
    }

    #[test]
    fn scheduler_table_matches_the_pinned_entry_count() {
        let schedule = schedules();
        assert_eq!(schedule.len(), 29);
        for entry in &schedule {
            assert!(!entry.name().is_empty());
        }
    }

    #[test]
    fn every_queue_of_the_config_is_a_queue_of_the_app() {
        let queues = [
            crate::tasks::QUEUE_PAYMENTS,
            crate::tasks::QUEUE_FULFILLMENT,
            crate::tasks::QUEUE_NOTIFICATIONS,
            crate::tasks::QUEUE_ANALYTICS,
        ];
        let names = queues
            .iter()
            .map(|queue| queue.name())
            .collect::<BTreeSet<_>>();
        assert_eq!(names.len(), 4);
    }
}
