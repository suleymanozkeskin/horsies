//! The Acme workflow definitions.
//!
//! Every workflow is a graph listed in the app's `Definitions`. The three
//! graphs with parameters (`order_fulfillment`, `shipping`, `returns_review`)
//! take their parameters as their input; each has a check input, so
//! `horsies::check` builds it.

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
