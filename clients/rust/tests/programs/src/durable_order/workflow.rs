//! Durable function process_order: reserve stock, await payment with reply, cool-off sleep, ship with compensation.

use std::convert::Infallible;
use std::time::Duration;

use horsies::{
    DurableFunction, DurableFunctionDefinitionSpec, Execution, FirstOf1, Retention, StepError,
    Task, WorkflowContext, WorkflowResult,
};

use crate::durable_order::domain::{
    OrderInput, PaymentAck, RefundPaymentInput, ReleaseStockInput, ReserveStockInput,
    ShipOrderInput, ShipmentRecord,
};
use crate::durable_order::shared::{
    OrderError, ReserveStockError, ShipOrderError, DAY, HOUR, ORDERS, PAYMENT_CONFIRMED,
};
use crate::durable_order::tasks::{RefundPayment, ReleaseStock, ReserveStock, ShipOrder};

fn step_unavailable_infallible(step: &str, error: StepError<Infallible>) -> OrderError {
    match error {
        StepError::Failed(never) => match never {},
        StepError::SystemFailure(failure) => OrderError::StepUnavailable {
            step: step.to_string(),
            detail: format!("{:?}: {}", failure.code, failure.detail),
        },
        StepError::Cancelled(cancelled) => OrderError::StepUnavailable {
            step: step.to_string(),
            detail: format!("cancelled: {:?}", cancelled.cause),
        },
        StepError::DeadlinePassed(deadline) => OrderError::StepUnavailable {
            step: step.to_string(),
            detail: format!("deadline passed: {:?}", deadline.cause),
        },
    }
}

pub struct ProcessOrder;

impl DurableFunction for ProcessOrder {
    const NAME: &'static str = "process_order";
    const VERSION: u16 = 1;
    type Input = OrderInput;
    type Output = ShipmentRecord;
    type Error = OrderError;

    fn spec() -> DurableFunctionDefinitionSpec<Self> {
        let execution = Execution::shared_async(ORDERS, Duration::from_secs(1));
        let retention = Retention::days(90);
        DurableFunctionDefinitionSpec::new(execution, Some(Duration::from_secs(7 * DAY)), retention)
            .signal(PAYMENT_CONFIRMED)
    }

    async fn run(
        ctx: WorkflowContext,
        input: OrderInput,
    ) -> WorkflowResult<ShipmentRecord, OrderError> {
        // Step 1: reserve stock.
        let reserve_call = ReserveStock::call(ReserveStockInput {
            order_id: input.order_id.clone(),
            sku: input.sku.clone(),
            quantity: input.quantity,
        });
        let reservation = match ctx.run_step(reserve_call).await {
            Ok(reservation) => reservation,
            Err(StepError::Failed(ReserveStockError::OutOfStock { sku, available })) => {
                return WorkflowResult::Failed(OrderError::OutOfStock { sku, available });
            }
            Err(StepError::SystemFailure(failure)) => {
                return WorkflowResult::Failed(OrderError::StepUnavailable {
                    step: "reserve_stock".to_string(),
                    detail: format!("{:?}: {}", failure.code, failure.detail),
                });
            }
            Err(StepError::Cancelled(cancelled)) => {
                return WorkflowResult::Failed(OrderError::StepUnavailable {
                    step: "reserve_stock".to_string(),
                    detail: format!("cancelled: {:?}", cancelled.cause),
                });
            }
            Err(StepError::DeadlinePassed(deadline)) => {
                return WorkflowResult::Failed(OrderError::StepUnavailable {
                    step: "reserve_stock".to_string(),
                    detail: format!("deadline passed: {:?}", deadline.cause),
                });
            }
        };

        // Step 2: wait for payment confirmation signal, at most 3 days.
        let payment_id = match ctx
            .wait_first((PAYMENT_CONFIRMED.arrival(),), Duration::from_secs(3 * DAY))
            .await
        {
            FirstOf1::First(received) => {
                let recorded_at = ctx.now().await;
                let ack = PaymentAck {
                    order_id: input.order_id.clone(),
                    recorded_at,
                };
                match ctx.reply(&received, ack).await {
                    Ok(()) => {}
                    Err(already) => {
                        let _ = already.replied_at;
                    }
                }
                received.payload.payment_id
            }
            FirstOf1::TimeReached(_) => {
                let release_call = ReleaseStock::call(ReleaseStockInput {
                    reservation_id: reservation.reservation_id,
                    reason: "payment expired".to_string(),
                });
                match ctx.run_step(release_call).await {
                    Ok(()) => {
                        return WorkflowResult::Failed(OrderError::PaymentExpired {
                            order_id: input.order_id,
                        })
                    }
                    Err(error) => {
                        return WorkflowResult::Failed(step_unavailable_infallible(
                            "release_stock",
                            error,
                        ))
                    }
                }
            }
        };

        // Step 3: durable 1-hour cool-off sleep.
        ctx.sleep(Duration::from_secs(HOUR)).await;

        // Step 4: ship the order, with compensation on carrier rejection.
        let ship_call = ShipOrder::call(ShipOrderInput {
            order_id: input.order_id.clone(),
            reservation_id: reservation.reservation_id.clone(),
            destination: input.destination,
        });
        match ctx.run_step(ship_call).await {
            Ok(shipment) => WorkflowResult::Completed(shipment),
            Err(StepError::Failed(ShipOrderError::CarrierRejected { reason })) => {
                let release_call = ReleaseStock::call(ReleaseStockInput {
                    reservation_id: reservation.reservation_id,
                    reason: format!("carrier rejected: {reason}"),
                });
                match ctx.run_step(release_call).await {
                    Ok(()) => {}
                    Err(error) => {
                        return WorkflowResult::Failed(step_unavailable_infallible(
                            "release_stock",
                            error,
                        ))
                    }
                }
                let refund_call = RefundPayment::call(RefundPaymentInput {
                    payment_id,
                    order_id: input.order_id,
                    reason: format!("carrier rejected: {reason}"),
                });
                match ctx.run_step(refund_call).await {
                    Ok(_confirmation) => {
                        WorkflowResult::Failed(OrderError::ShippingFailed { reason })
                    }
                    Err(error) => {
                        WorkflowResult::Failed(step_unavailable_infallible("refund_payment", error))
                    }
                }
            }
            Err(StepError::SystemFailure(failure)) => {
                WorkflowResult::Failed(OrderError::StepUnavailable {
                    step: "ship_order".to_string(),
                    detail: format!("{:?}: {}", failure.code, failure.detail),
                })
            }
            Err(StepError::Cancelled(cancelled)) => {
                WorkflowResult::Failed(OrderError::StepUnavailable {
                    step: "ship_order".to_string(),
                    detail: format!("cancelled: {:?}", cancelled.cause),
                })
            }
            Err(StepError::DeadlinePassed(deadline)) => {
                WorkflowResult::Failed(OrderError::StepUnavailable {
                    step: "ship_order".to_string(),
                    detail: format!("deadline passed: {:?}", deadline.cause),
                })
            }
        }
    }
}
