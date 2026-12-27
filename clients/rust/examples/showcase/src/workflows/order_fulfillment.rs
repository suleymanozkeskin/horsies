//! The order workflow: validate, reserve each line, authorize, pick and
//! invoice, ship (a sub-workflow), capture, and email the customer.

use std::time::Duration;

use chrono::{TimeZone, Utc};
use perennial::Task;
use perennial::{AllOf, Execution, Graph, GraphBuilder, GraphEnd, GraphSpec, RunDeadline};

use crate::domain::{EmailReceipt, Order, OrderLine};
use crate::tasks::inventory::{ReserveStock, ReserveStockInput};
use crate::tasks::notify::{SendOrderEmail, SendOrderEmailInput};
use crate::tasks::orders::{
    GenerateInvoice, GenerateInvoiceInput, PickPackInput, PickPackTask, ValidateOrder,
    ValidateOrderInput,
};
use crate::tasks::payments::{
    AuthorizePayment, AuthorizePaymentInput, CapturePayment, CapturePaymentInput,
};
use crate::{simulate, tuning};

use super::shipping::{Shipping, ShippingParams};

/// The order workflow. Its input is the order. Its output is the receipt of the email that tells the customer how the
/// order went: the email runs after a failure too, so the end needs only the email.
pub struct OrderFulfillment;

#[perennial::workflow]
impl Graph for OrderFulfillment {
    const NAME: &'static str = "order_fulfillment";
    const VERSION: u16 = 1;
    type Input = Order;
    type Output = EmailReceipt;

    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(
            Execution::Shared,
            RunDeadline::After(Duration::from_secs(3_600)),
            check_order(),
        )
    }

    fn build(g: &mut GraphBuilder, order: Order) -> GraphEnd<EmailReceipt> {
        let order_id = order.order_id.clone();
        let validate = g.task(
            "validate_order",
            ValidateOrder::node_call(ValidateOrderInput {
                order_id: order_id.clone(),
            }),
        );
        let mut reservations = Vec::new();
        for line in &order.lines {
            reservations.push(g.task_after(
                format!("reserve_stock_{}", line.line_no),
                ReserveStock::node_call(ReserveStockInput {
                    order_id: order_id.clone(),
                    line_no: line.line_no,
                    sku: line.sku.clone(),
                    quantity: line.quantity,
                }),
                AllOf::new().completed(&validate),
            ));
        }
        let authorize_join = match reservations.is_empty() {
            true => AllOf::new().completed(&validate),
            false => AllOf::new().all_completed(&reservations),
        };
        let authorize = g.task_after(
            "authorize_payment",
            AuthorizePayment::node_call(AuthorizePaymentInput {
                order_id: order_id.clone(),
                amount_cents: order.total_cents,
            }),
            authorize_join,
        );
        let pick = g.task_after(
            "pick_pack",
            PickPackTask::node_call(PickPackInput {
                order_id: order_id.clone(),
            }),
            AllOf::new().completed(&authorize),
        );
        let invoice = g.task_after(
            "generate_invoice",
            GenerateInvoice::node_call(GenerateInvoiceInput {
                order_id: order_id.clone(),
            }),
            AllOf::new().completed(&authorize),
        );
        let shipment = g.child_after(
            "shipping",
            Shipping::child_call(ShippingParams {
                order_id: order_id.clone(),
                courier: simulate::choice(tuning::COURIERS, &[&order_id, "courier"]).to_owned(),
                express: simulate::draw(tuning::EXPRESS_RATE, &[&order_id, "express"]),
            }),
            AllOf::new().completed(&pick).completed(&invoice),
        );
        let capture = g.task_after(
            "capture_payment",
            CapturePayment::node_call(CapturePaymentInput {
                order_id: order_id.clone(),
                authorization: authorize.outcome(),
            }),
            AllOf::new().ended(&authorize).completed(&shipment),
        );
        let email = g.task_after(
            "send_order_email",
            SendOrderEmail::node_call(SendOrderEmailInput {
                order_id,
                capture: capture.outcome(),
            }),
            AllOf::new().ended(&capture),
        );
        g.end(&email, AllOf::new().completed(&email))
    }
}

/// The check case of the order graph: an order of the most lines.
pub fn check_order() -> Order {
    Order {
        order_id: "ACME-CHECK-0001".to_owned(),
        customer_id: "CUS-CHECK".to_owned(),
        status: "placed".to_owned(),
        total_cents: 9_900,
        lines: (1..=tuning::MAX_LINES_PER_ORDER)
            .map(|line_no| OrderLine {
                line_no: i32::try_from(line_no).unwrap_or(i32::MAX),
                sku: format!("ACME-SKU-{line_no:04}"),
                size_code: tuning::SIZE_CODES[0].to_owned(),
                quantity: 1,
                unit_price_cents: 3_300,
            })
            .collect(),
        created_at: Utc
            .with_ymd_and_hms(2026, 1, 1, 0, 0, 0)
            .single()
            .expect("2026-01-01T00:00:00Z is one instant"),
    }
}
