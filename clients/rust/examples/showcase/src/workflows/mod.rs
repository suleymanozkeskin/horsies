//! The Acme workflow definitions.
//!
//! Ten workflows are graphs. `returns_review` and `fraud_review` are durable
//! functions: they decide at run time whether to wait for a person. Each graph
//! has a check input, so `perennial::check` builds it.

use perennial::PublishedValue;
use serde::{Deserialize, Serialize};

pub mod catalog_import;
pub mod customer_winback;
pub mod daily_report;
pub mod flash_sale;
pub mod fraud_review;
pub mod order_fulfillment;
pub mod price_sync;
pub mod restock;
pub mod returns_review;
pub mod seasonal_markdown;
pub mod shipping;
pub mod warehouse_transfer;

/// Where a review workflow stands. A run that needs no decision publishes
/// nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ReviewStage {
    WaitingForPerson,
    Decided,
}

/// The stage of a `returns_review` or a `fraud_review` run.
pub const REVIEW_STAGE: PublishedValue<ReviewStage> = PublishedValue::new("review_stage");

/// The name of every Acme workflow.
pub const ALL_WORKFLOW_NAMES: &[&str] = &[
    "order_fulfillment",
    "shipping",
    "returns_review",
    "catalog_import",
    "customer_winback",
    "daily_report",
    "flash_sale",
    "fraud_review",
    "price_sync",
    "restock",
    "seasonal_markdown",
    "warehouse_transfer",
];

/// The workflows that are durable functions. The others are graphs.
pub const DURABLE_FUNCTION_NAMES: &[&str] = &["returns_review", "fraud_review"];
