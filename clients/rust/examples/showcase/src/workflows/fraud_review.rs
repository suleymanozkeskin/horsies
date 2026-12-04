//! The fraud review: reconcile the disputed window, then refund the order.
//! A failed step pauses the workflow for an operator.

use horsies::{
    graph_workflow_builder, GraphWorkflowSpec, GraphWorkflowSpecBuilder, HorsiesError, OnError,
};

use crate::domain::PaymentRefund;
use crate::tasks::payments::{reconcile_payments, refund_payment};

/// The disputed order of the builder.
pub const ORDER_ID: &str = "ACME-CHECK-0001";
/// The refunded amount.
pub const AMOUNT_CENTS: i32 = 4_900;

/// The fraud review workflow. Its result is the refund.
#[graph_workflow_builder("fraud_review")]
pub fn fraud_review(
    mut g: GraphWorkflowSpecBuilder,
) -> Result<GraphWorkflowSpec<PaymentRefund>, HorsiesError> {
    g.on_error(OnError::Pause);
    let reconcile = g.task(
        reconcile_payments::node()
            .node_id("reconcile_payments")
            .set(
                reconcile_payments::fields::window(),
                format!("dispute-{ORDER_ID}"),
            )?,
    )?;
    let refund = g.task(
        refund_payment::node()
            .node_id("refund_payment")
            .set(refund_payment::fields::order_id(), ORDER_ID.to_owned())?
            .set(refund_payment::fields::amount_cents(), AMOUNT_CENTS)?
            .waits_for(reconcile),
    )?;
    g.finish(refund)
}
