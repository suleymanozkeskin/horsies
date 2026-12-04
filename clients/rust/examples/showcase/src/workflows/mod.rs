//! The Acme graph workflow builders.
//!
//! Three builders take inputs (`order_fulfillment`, `shipping`,
//! `returns_review`); each has a check case, so `check()` builds it. The
//! other nine have no input and build one fixed spec each.

use horsies::{GraphWorkflowBuilder, Horsies, HorsiesError, NoGraphOutput};

use crate::domain::{
    AbandonedCartSweep, CacheWarm, MarketingBlast, PaymentCapture, PaymentRefund, RestockDecision,
    SalesRollup, StockRelease, StockUpdate, TrackingSeed,
};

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

/// The registered workflows, for the scenarios that start them.
#[derive(Clone)]
pub struct RegisteredWorkflows {
    pub order_fulfillment:
        GraphWorkflowBuilder<order_fulfillment::order_fulfillment::Input, PaymentCapture>,
    pub shipping: GraphWorkflowBuilder<shipping::shipping::Input, TrackingSeed>,
    pub returns_review:
        GraphWorkflowBuilder<returns_review::returns_review::Input, RestockDecision>,
    pub catalog_import: GraphWorkflowBuilder<(), NoGraphOutput>,
    pub customer_winback: GraphWorkflowBuilder<(), MarketingBlast>,
    pub daily_report: GraphWorkflowBuilder<(), AbandonedCartSweep>,
    pub flash_sale: GraphWorkflowBuilder<(), CacheWarm>,
    pub fraud_review: GraphWorkflowBuilder<(), PaymentRefund>,
    pub price_sync: GraphWorkflowBuilder<(), CacheWarm>,
    pub restock: GraphWorkflowBuilder<(), StockUpdate>,
    pub seasonal_markdown: GraphWorkflowBuilder<(), SalesRollup>,
    pub warehouse_transfer: GraphWorkflowBuilder<(), StockRelease>,
}

impl RegisteredWorkflows {
    /// The name of each registered workflow, in field order.
    pub fn names(&self) -> Vec<&str> {
        vec![
            self.order_fulfillment.name(),
            self.shipping.name(),
            self.returns_review.name(),
            self.catalog_import.name(),
            self.customer_winback.name(),
            self.daily_report.name(),
            self.flash_sale.name(),
            self.fraud_review.name(),
            self.price_sync.name(),
            self.restock.name(),
            self.seasonal_markdown.name(),
            self.warehouse_transfer.name(),
        ]
    }
}

/// Register every Acme workflow on `app`, after the tasks: a builder
/// without input builds its spec at registration, from the registered
/// tasks. The shipping builder comes before the order builder, whose child
/// graph node it is.
///
/// Errors: the first registration refusal.
pub fn register_all(app: &mut Horsies) -> Result<RegisteredWorkflows, HorsiesError> {
    let shipping = shipping::shipping::registration()
        .add_check_case(shipping::check_params())
        .register(app)?;
    let order_fulfillment = order_fulfillment::order_fulfillment::registration()
        .add_check_case(order_fulfillment::check_input())
        .register(app)?;
    let returns_review = returns_review::returns_review::registration()
        .add_check_case(returns_review::check_params())
        .register(app)?;

    Ok(RegisteredWorkflows {
        order_fulfillment,
        shipping,
        returns_review,
        catalog_import: catalog_import::catalog_import::register(app)?,
        customer_winback: customer_winback::customer_winback::register(app)?,
        daily_report: daily_report::daily_report::register(app)?,
        flash_sale: flash_sale::flash_sale::register(app)?,
        fraud_review: fraud_review::fraud_review::register(app)?,
        price_sync: price_sync::price_sync::register(app)?,
        restock: restock::restock::register(app)?,
        seasonal_markdown: seasonal_markdown::seasonal_markdown::register(app)?,
        warehouse_transfer: warehouse_transfer::warehouse_transfer::register(app)?,
    })
}
