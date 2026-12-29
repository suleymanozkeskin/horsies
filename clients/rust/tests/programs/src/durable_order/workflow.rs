//! Durable function process_order: reserve stock, await payment with reply, cool-off sleep, ship with compensation.
//!
//! A step that did not complete ends the run as failed with that step as the typed cause (`?`, or
//! `Err(failure.into())`), so the body writes no error of its own for it.

use std::time::Duration;

use perennial::{
    BoundedWaitAnswer, DurableFunction, DurableFunctionSpec, Execution, Retention, RunStop,
    StepError, Task, WorkflowContext,
};

use crate::durable_order::domain::{
    OrderInput, PaymentAck, RefundPaymentInput, ReleaseStockInput, ReserveStockInput,
    ShipOrderInput, ShipmentRecord,
};
use crate::durable_order::shared::{
    DAY, HOUR, ORDERS, OrderError, PAYMENT_CONFIRMED, ReserveStockError, ShipOrderError,
};
use crate::durable_order::tasks::{RefundPayment, ReleaseStock, ReserveStock, ShipOrder};

pub struct ProcessOrder;

#[perennial::workflow]
impl DurableFunction for ProcessOrder {
    const NAME: &'static str = "process_order";
    const VERSION: u16 = 1;
    type Input = OrderInput;
    type Output = ShipmentRecord;
    type Error = OrderError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, Duration::from_secs(7 * DAY))
            .queue(ORDERS)
            .retention(Retention::days(90))
            .signal(PAYMENT_CONFIRMED)
    }

    async fn run(
        ctx: WorkflowContext,
        input: OrderInput,
    ) -> Result<ShipmentRecord, RunStop<OrderError>> {
        // Step 1: reserve stock.
        let reserve_call = ReserveStock::step_call(ReserveStockInput {
            order_id: input.order_id.clone(),
            sku: input.sku.clone(),
            quantity: input.quantity,
        });
        let reservation = match ctx.run_step(reserve_call).await {
            Ok(reservation) => reservation,
            Err(StepError::Failed(ReserveStockError::OutOfStock { sku, available })) => {
                return Err(OrderError::OutOfStock { sku, available }.into());
            }
            Err(StepError::NotCompleted(failure)) => return Err(failure.into()),
        };

        // Step 2: wait for the payment confirmation, at most 3 days.
        let payment_id = match ctx
            .wait(PAYMENT_CONFIRMED.arrival(), Duration::from_secs(3 * DAY))
            .await
        {
            BoundedWaitAnswer::Member(received) => {
                let recorded_at = ctx.now().await;
                ctx.reply(
                    &received,
                    PaymentAck {
                        order_id: input.order_id.clone(),
                        recorded_at,
                    },
                )
                .await;
                received.payload.payment_id
            }
            BoundedWaitAnswer::TimeReached(_) => {
                let release_call = ReleaseStock::step_call(ReleaseStockInput {
                    reservation_id: reservation.reservation_id,
                    reason: "payment expired".to_string(),
                });
                // `?` compiles because release_stock declares no error.
                ctx.run_step(release_call).await?;
                return Err(OrderError::PaymentExpired {
                    order_id: input.order_id,
                }
                .into());
            }
        };

        // Step 3: durable 1-hour cool-off sleep.
        ctx.sleep(Duration::from_secs(HOUR)).await;

        // Step 4: ship the order, with compensation when the carrier rejects it.
        let ship_call = ShipOrder::step_call(ShipOrderInput {
            order_id: input.order_id.clone(),
            reservation_id: reservation.reservation_id.clone(),
            destination: input.destination,
        });
        match ctx.run_step(ship_call).await {
            Ok(shipment) => Ok(shipment),
            Err(StepError::Failed(ShipOrderError::CarrierRejected { reason })) => {
                let release_call = ReleaseStock::step_call(ReleaseStockInput {
                    reservation_id: reservation.reservation_id,
                    reason: format!("carrier rejected: {reason}"),
                });
                ctx.run_step(release_call).await?;
                let refund_call = RefundPayment::step_call(RefundPaymentInput {
                    payment_id,
                    order_id: input.order_id,
                    reason: format!("carrier rejected: {reason}"),
                });
                let _confirmation = ctx.run_step(refund_call).await?;
                Err(OrderError::ShippingFailed { reason }.into())
            }
            Err(StepError::NotCompleted(failure)) => Err(failure.into()),
        }
    }
}
