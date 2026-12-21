//! The fraud review: reconcile the disputed window, then refund the order.

use std::time::Duration;

use horsies::Task;
use horsies::{AllOf, Execution, Graph, GraphBuilder, GraphEnd, GraphSpec, RunDeadline};

use crate::domain::PaymentRefund;
use crate::tasks::payments::{
    ReconcilePayments, ReconcilePaymentsInput, RefundPayment, RefundPaymentInput,
};

/// The disputed order of the graph.
pub const ORDER_ID: &str = "ACME-CHECK-0001";
/// The refunded amount.
pub const AMOUNT_CENTS: i32 = 4_900;

/// The fraud review workflow. Its output is the refund.
pub struct FraudReview;

#[horsies::workflow]
impl Graph for FraudReview {
    const NAME: &'static str = "fraud_review";
    const VERSION: u16 = 1;
    type Input = ();
    type Output = PaymentRefund;

    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(
            Execution::Shared,
            RunDeadline::After(Duration::from_secs(3_600)),
            (),
        )
    }

    fn build(g: &mut GraphBuilder, _input: ()) -> GraphEnd<PaymentRefund> {
        let reconcile = g.task(
            "reconcile_payments",
            ReconcilePayments::call(ReconcilePaymentsInput {
                window: format!("dispute-{ORDER_ID}"),
            }),
        );
        let refund = g.task_after(
            "refund_payment",
            RefundPayment::call(RefundPaymentInput {
                order_id: ORDER_ID.to_owned(),
                amount_cents: AMOUNT_CENTS,
            }),
            AllOf::new().completed(&reconcile),
        );
        g.end(&refund, AllOf::new().completed(&refund))
    }
}
