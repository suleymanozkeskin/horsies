//! The Acme tasks.
//!
//! Every task declares `AcmeCode` as its error type. The tasks that read or
//! write the Acme tables run in isolated children and reach the store through
//! the process-local `TaskStore`; the other tasks run on the seats of a
//! shared async child.

use std::time::Duration;

use perennial::{Cap, Queue, Retry, PROCESS_LOSS_CODES};

use crate::domain::AcmeCode;
use crate::store::{current_task_store, Store};
use crate::tuning;

pub mod analytics;
pub mod inventory;
pub mod notify;
pub mod orders;
pub mod payments;
pub mod promotions;
pub mod returns;
pub mod runtime;
pub mod shipping;

/// The maximum run time of a shared async Acme task.
pub(crate) const SHARED_TASK_TIMEOUT: Duration = Duration::from_secs(30);
/// The maximum run time of an isolated Acme task that touches the store.
pub(crate) const ISOLATED_TASK_TIMEOUT: Duration = Duration::from_secs(30);

/// The payments queue: priority 1, at most 4 runs at once.
pub const QUEUE_PAYMENTS: Queue = Queue::new("payments", 1).cap(Cap::AtMost(4));
/// The fulfillment queue: priority 10, at most 8 runs at once.
pub const QUEUE_FULFILLMENT: Queue = Queue::new("fulfillment", 10).cap(Cap::AtMost(8));
/// The notifications queue: priority 50, at most 6 runs at once.
pub const QUEUE_NOTIFICATIONS: Queue = Queue::new("notifications", 50).cap(Cap::AtMost(6));
/// The analytics queue: priority 90, at most 4 runs at once.
pub const QUEUE_ANALYTICS: Queue = Queue::new("analytics", 90).cap(Cap::AtMost(4));

/// The complete task surface of the showcase.
pub const ALL_TASK_NAMES: &[&str] = &[
    "sales_rollup",
    "abandoned_cart_sweep",
    "regional_rollup",
    "retention_audit",
    "catalog_import_chunk",
    "flaky_export",
    "reserve_stock",
    "release_stock",
    "replenish_catalog",
    "sync_supplier_feed",
    "update_stock_levels",
    "send_order_email",
    "send_shipping_sms",
    "marketing_blast",
    "winback_blast",
    "validate_order",
    "pick_pack",
    "allocate_warehouse",
    "generate_invoice",
    "authorize_payment",
    "capture_payment",
    "refund_payment",
    "reconcile_payments",
    "apply_promotions",
    "compute_loyalty_points",
    "publish_cdn",
    "publish_origin",
    "prewarm_search",
    "warm_cache_edge",
    "update_price",
    "receive_return",
    "inspect_item",
    "restock_or_writeoff",
    "book_courier",
    "print_label",
    "tracking_seed",
];

/// A retry policy from tuned base and maximum intervals. A sequence of tuned
/// intervals becomes an exponential policy with the first interval as its
/// base and the last as its maximum delay.
fn tuned_retry(intervals: &[u32]) -> Retry<AcmeCode> {
    let base = intervals.first().copied().unwrap_or(1);
    let last = intervals.last().copied().unwrap_or(base);
    let attempts = u32::try_from(intervals.len())
        .unwrap_or(u32::MAX)
        .saturating_add(1);
    Retry::exponential(
        attempts.max(2),
        Duration::from_secs(u64::from(base)),
        Duration::from_secs(u64::from(last.max(base))),
    )
}

fn on_process_loss(retry: Retry<AcmeCode>) -> Retry<AcmeCode> {
    retry.on_built_in(PROCESS_LOSS_CODES)
}

/// The retry of a task that a lost process ended: the codes of `PROCESS_LOSS_CODES` only.
pub fn crash_retry() -> Retry<AcmeCode> {
    on_process_loss(tuned_retry(tuning::CRASH_RETRY_INTERVALS_SECONDS))
}

/// The retry of `flaky_export`: wider intervals, so a restarted worker is
/// back before the retry.
pub fn export_retry() -> Retry<AcmeCode> {
    on_process_loss(tuned_retry(tuning::CHAOS_EXPORT_RETRY_INTERVALS_SECONDS))
}

/// The retry of `sync_supplier_feed` on `SUPPLIER_TIMEOUT` and a crash.
pub fn supplier_retry() -> Retry<AcmeCode> {
    on_process_loss(tuned_retry(tuning::SUPPLIER_RETRY_INTERVALS_SECONDS))
        .on(AcmeCode::SUPPLIER_TIMEOUT)
}

fn exponential_retry(base_seconds: u32, max_retries: u32) -> Retry<AcmeCode> {
    let attempts = max_retries.saturating_add(1);
    let base = Duration::from_secs(u64::from(base_seconds));
    let factor = 1_u32
        .checked_shl(max_retries.saturating_sub(1))
        .unwrap_or(u32::MAX);
    let max_delay = base.saturating_mul(factor);
    Retry::exponential(attempts.max(2), base, max_delay)
}

/// The retry of `authorize_payment` on `PSP_UNAVAILABLE` and a crash.
pub fn psp_retry() -> Retry<AcmeCode> {
    on_process_loss(exponential_retry(
        tuning::PSP_RETRY_BASE_SECONDS,
        tuning::PSP_MAX_RETRIES,
    ))
    .on(AcmeCode::PSP_UNAVAILABLE)
}

/// The retry of `book_courier` on `COURIER_UNAVAILABLE` and a crash.
pub fn courier_retry() -> Retry<AcmeCode> {
    on_process_loss(exponential_retry(
        tuning::COURIER_RETRY_BASE_SECONDS,
        tuning::COURIER_MAX_RETRIES,
    ))
    .on(AcmeCode::COURIER_UNAVAILABLE)
}

/// The Acme store of the process that runs the task.
///
/// Errors: `STORE_UNAVAILABLE` when the app installed no `TaskStore`, or the
/// store does not connect.
pub async fn task_store() -> Result<Store, AcmeCode> {
    current_task_store()
        .await
        .map_err(|_| AcmeCode::StoreUnavailable)
}

/// The task error of a failed store `operation`.
pub fn store_failure(_operation: &str, _message: impl std::fmt::Display) -> AcmeCode {
    AcmeCode::StoreUnavailable
}

/// A count of the store as the `i32` of a payload. A count above `i32::MAX`
/// rows does not occur in the demo tables; it is reported as `i32::MAX`.
pub(crate) fn payload_count(count: i64) -> i32 {
    i32::try_from(count).unwrap_or(i32::MAX)
}

/// A length as the `i32` of a payload, as [`payload_count`].
pub(crate) fn payload_len(length: usize) -> i32 {
    i32::try_from(length).unwrap_or(i32::MAX)
}
