use std::convert::Infallible;
use std::time::Duration;

use perennial::{
    BoundedWaitAnswer, DurableFunction, DurableFunctionSpec, Execution, PerennialError,
    PublishedValue, Queue, Retention, RunStop, Signal, StepError, Task, WorkflowContext,
};
use serde::{Deserialize, Serialize};

use super::domain::{
    CheckoutInput, CheckoutOutput, CheckoutStage, PaymentDecision, PaymentResultPayload,
    ReleaseStockInput, RequestPaymentInput, ReserveStockInput, ShipOrderInput,
};
use super::tasks::{
    PaymentRequestError, ReleaseStock, RequestPayment, ReserveStock, ShipOrder, ShippingError,
    StockError,
};

pub const CHECKOUT_WORKFLOW_QUEUE: Queue = Queue::new("shop.checkout.workflow", 15);
pub const CHECKOUT_STAGE: PublishedValue<CheckoutStage> = PublishedValue::new("checkout_stage");
pub const PAYMENT_RESULT: Signal<PaymentResultPayload, Infallible> =
    Signal::new("payment_result", 16);

/// What happened to the checkout. A step that did not complete is not here: the run ends failed with that step as
/// its typed cause.
#[derive(Debug, Clone, Serialize, Deserialize, PerennialError)]
pub enum CheckoutError {
    #[perennial(code = "OUT_OF_STOCK")]
    OutOfStock { sku: String },
    #[perennial(code = "INVENTORY_UNAVAILABLE")]
    InventoryUnavailable { message: String },
    #[perennial(code = "PAYMENT_REQUEST_FAILED")]
    PaymentRequestFailed { detail: String },
    #[perennial(code = "PAYMENT_TIMED_OUT")]
    PaymentTimedOut { order_id: String },
    #[perennial(code = "PAYMENT_DECLINED")]
    PaymentDeclined { reason: String },
    #[perennial(code = "SHIPPING_FAILED")]
    ShippingFailed { detail: String },
}

/// Releases the stock of a checkout that will not ship. A release that fails changes nothing for the checkout,
/// which already fails; the stock release has its own retry policy and its own run record.
async fn release_reserved_stock(
    ctx: &WorkflowContext,
    order_id: &str,
    reservation_id: &str,
    reason: &str,
) {
    let call = ReleaseStock::step_call(ReleaseStockInput {
        order_id: order_id.to_string(),
        reservation_id: reservation_id.to_string(),
        reason: reason.to_string(),
    });
    match ctx.run_step(call).await {
        Ok(()) => {}
        Err(StepError::Failed(
            StockError::OutOfStock { .. } | StockError::InventoryUnavailable { .. },
        )) => {}
        Err(StepError::NotCompleted(_)) => {}
    }
}

pub struct CheckoutWorkflow;

#[perennial::workflow]
impl DurableFunction for CheckoutWorkflow {
    const NAME: &'static str = "shop.checkout";
    const VERSION: u16 = 1;
    type Input = CheckoutInput;
    type Output = CheckoutOutput;
    type Error = CheckoutError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, Duration::from_secs(2 * 3600))
            .queue(CHECKOUT_WORKFLOW_QUEUE)
            .retention(Retention::days(365))
            .signal(PAYMENT_RESULT)
            .publish(CHECKOUT_STAGE)
            .other_target(ReserveStock::definition())
            .other_target(RequestPayment::definition())
            .other_target(ReleaseStock::definition())
            .other_target(ShipOrder::definition())
    }

    async fn run(
        ctx: WorkflowContext,
        input: Self::Input,
    ) -> Result<Self::Output, RunStop<Self::Error>> {
        ctx.publish(CHECKOUT_STAGE, CheckoutStage::ReservingStock)
            .await;

        let reserve_call = ReserveStock::step_call(ReserveStockInput {
            order_id: input.order_id.clone(),
            items: input.items.clone(),
        });
        let reservation = match ctx.run_step(reserve_call).await {
            Ok(reservation) => reservation,
            Err(StepError::Failed(StockError::OutOfStock { sku })) => {
                ctx.publish(CHECKOUT_STAGE, CheckoutStage::Failed).await;
                return Err(CheckoutError::OutOfStock { sku }.into());
            }
            Err(StepError::Failed(StockError::InventoryUnavailable { message })) => {
                ctx.publish(CHECKOUT_STAGE, CheckoutStage::Failed).await;
                return Err(CheckoutError::InventoryUnavailable { message }.into());
            }
            Err(StepError::NotCompleted(failure)) => {
                ctx.publish(CHECKOUT_STAGE, CheckoutStage::Failed).await;
                return Err(failure.into());
            }
        };

        ctx.publish(CHECKOUT_STAGE, CheckoutStage::AwaitingPayment)
            .await;

        let pay_request_call = RequestPayment::step_call(RequestPaymentInput {
            order_id: input.order_id.clone(),
            customer_id: input.customer_id.clone(),
            total_cents: input.total_cents,
        });
        match ctx.run_step(pay_request_call).await {
            Ok(_payment_request) => {}
            Err(StepError::Failed(PaymentRequestError::InvalidCustomer { customer_id })) => {
                release_reserved_stock(
                    &ctx,
                    &input.order_id,
                    &reservation.reservation_id,
                    "invalid_customer",
                )
                .await;
                ctx.publish(CHECKOUT_STAGE, CheckoutStage::Failed).await;
                let detail = format!("invalid customer {customer_id}");
                return Err(CheckoutError::PaymentRequestFailed { detail }.into());
            }
            Err(StepError::Failed(PaymentRequestError::ProviderUnavailable { message })) => {
                let reason = "payment_provider_unavailable";
                release_reserved_stock(&ctx, &input.order_id, &reservation.reservation_id, reason)
                    .await;
                ctx.publish(CHECKOUT_STAGE, CheckoutStage::Failed).await;
                return Err(CheckoutError::PaymentRequestFailed { detail: message }.into());
            }
            Err(StepError::NotCompleted(failure)) => {
                let reason = "payment_request_not_completed";
                release_reserved_stock(&ctx, &input.order_id, &reservation.reservation_id, reason)
                    .await;
                ctx.publish(CHECKOUT_STAGE, CheckoutStage::Failed).await;
                return Err(failure.into());
            }
        }

        let payment = match ctx
            .wait(PAYMENT_RESULT.arrival(), Duration::from_secs(30 * 60))
            .await
        {
            BoundedWaitAnswer::Member(received) => received.payload,
            BoundedWaitAnswer::TimeReached(_) => {
                release_reserved_stock(
                    &ctx,
                    &input.order_id,
                    &reservation.reservation_id,
                    "payment_timeout_30m",
                )
                .await;
                ctx.publish(CHECKOUT_STAGE, CheckoutStage::PaymentTimedOut)
                    .await;
                return Err(CheckoutError::PaymentTimedOut {
                    order_id: input.order_id,
                }
                .into());
            }
        };

        match payment.decision {
            PaymentDecision::Succeeded => {}
            PaymentDecision::Declined => {
                release_reserved_stock(
                    &ctx,
                    &input.order_id,
                    &reservation.reservation_id,
                    "payment_declined",
                )
                .await;
                ctx.publish(CHECKOUT_STAGE, CheckoutStage::PaymentDeclined)
                    .await;
                let reason = payment
                    .failure_reason
                    .unwrap_or_else(|| "payment declined".to_string());
                return Err(CheckoutError::PaymentDeclined { reason }.into());
            }
        }

        ctx.publish(CHECKOUT_STAGE, CheckoutStage::Shipping).await;

        let ship_call = ShipOrder::step_call(ShipOrderInput {
            order_id: input.order_id.clone(),
            reservation_id: reservation.reservation_id.clone(),
            shipping_address: input.shipping_address.clone(),
        });
        let shipment = match ctx.run_step(ship_call).await {
            Ok(receipt) => receipt,
            Err(StepError::Failed(
                ShippingError::InvalidAddress { detail }
                | ShippingError::CarrierUnavailable { message: detail },
            )) => {
                ctx.publish(CHECKOUT_STAGE, CheckoutStage::Failed).await;
                return Err(CheckoutError::ShippingFailed { detail }.into());
            }
            Err(StepError::NotCompleted(failure)) => {
                ctx.publish(CHECKOUT_STAGE, CheckoutStage::Failed).await;
                return Err(failure.into());
            }
        };

        ctx.publish(CHECKOUT_STAGE, CheckoutStage::Completed).await;

        Ok(CheckoutOutput {
            order_id: input.order_id,
            reservation_id: reservation.reservation_id,
            payment_id: payment.payment_id,
            tracking_number: shipment.tracking_number,
        })
    }
}
