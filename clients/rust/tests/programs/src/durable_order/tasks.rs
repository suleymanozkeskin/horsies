//! Tasks called by the process_order durable function.

use std::convert::Infallible;
use std::time::Duration;

use horsies::{Attempt, Execution, Retention, Retry, Task, TaskDefinitionSpec, PROCESS_LOSS_CODES};

use crate::durable_order::clients::{INVENTORY, PAYMENTS, SHIPPING};
use crate::durable_order::domain::{
    RefundConfirmation, RefundPaymentInput, ReleaseStockInput, ReserveStockInput, ShipOrderInput,
    ShipmentRecord, StockReservation,
};
use crate::durable_order::shared::{ReserveStockError, ShipOrderError, ORDERS};

pub struct ReserveStock;

impl Task for ReserveStock {
    const NAME: &'static str = "reserve_stock";
    type Input = ReserveStockInput;
    type Output = StockReservation;
    type Error = ReserveStockError;

    fn spec() -> TaskDefinitionSpec<Self> {
        let retry = Retry::fixed(3, Duration::from_secs(2)).on_built_in(PROCESS_LOSS_CODES);
        let execution = Execution::shared_async(ORDERS, Duration::from_secs(2));
        let retention = Retention::days(30);
        TaskDefinitionSpec::new(execution, Duration::from_secs(30), retry, retention)
    }

    async fn run(
        attempt: Attempt,
        input: ReserveStockInput,
    ) -> Result<StockReservation, ReserveStockError> {
        let outcome = INVENTORY
            .reserve(
                &input.order_id,
                &input.sku,
                input.quantity,
                attempt.operation_key(),
            )
            .await;
        if outcome.out_of_stock {
            return Err(ReserveStockError::OutOfStock {
                sku: input.sku,
                available: outcome.available,
            });
        }
        Ok(StockReservation {
            reservation_id: outcome.reservation_id,
        })
    }
}

pub struct ReleaseStock;

impl Task for ReleaseStock {
    const NAME: &'static str = "release_stock";
    type Input = ReleaseStockInput;
    type Output = ();
    type Error = Infallible;

    fn spec() -> TaskDefinitionSpec<Self> {
        let retry = Retry::fixed(3, Duration::from_secs(2)).on_built_in(PROCESS_LOSS_CODES);
        let execution = Execution::shared_async(ORDERS, Duration::from_secs(2));
        let retention = Retention::days(30);
        TaskDefinitionSpec::new(execution, Duration::from_secs(30), retry, retention)
    }

    async fn run(attempt: Attempt, input: ReleaseStockInput) -> Result<(), Infallible> {
        INVENTORY
            .release(
                &input.reservation_id,
                &input.reason,
                attempt.operation_key(),
            )
            .await;
        Ok(())
    }
}

pub struct ShipOrder;

impl Task for ShipOrder {
    const NAME: &'static str = "ship_order";
    type Input = ShipOrderInput;
    type Output = ShipmentRecord;
    type Error = ShipOrderError;

    fn spec() -> TaskDefinitionSpec<Self> {
        let retry = Retry::fixed(3, Duration::from_secs(2)).on_built_in(PROCESS_LOSS_CODES);
        let execution = Execution::shared_async(ORDERS, Duration::from_secs(2));
        let retention = Retention::days(30);
        TaskDefinitionSpec::new(execution, Duration::from_secs(30), retry, retention)
    }

    async fn run(
        attempt: Attempt,
        input: ShipOrderInput,
    ) -> Result<ShipmentRecord, ShipOrderError> {
        let outcome = SHIPPING
            .ship(
                &input.order_id,
                &input.reservation_id,
                &input.destination,
                attempt.operation_key(),
            )
            .await;
        if outcome.rejected {
            return Err(ShipOrderError::CarrierRejected {
                reason: outcome.reason,
            });
        }
        Ok(ShipmentRecord {
            order_id: input.order_id,
            carrier: outcome.carrier,
            tracking_number: outcome.tracking_number,
        })
    }
}

pub struct RefundPayment;

impl Task for RefundPayment {
    const NAME: &'static str = "refund_payment";
    type Input = RefundPaymentInput;
    type Output = RefundConfirmation;
    type Error = Infallible;

    fn spec() -> TaskDefinitionSpec<Self> {
        let retry = Retry::fixed(3, Duration::from_secs(2)).on_built_in(PROCESS_LOSS_CODES);
        let execution = Execution::shared_async(ORDERS, Duration::from_secs(2));
        let retention = Retention::days(30);
        TaskDefinitionSpec::new(execution, Duration::from_secs(30), retry, retention)
    }

    async fn run(
        attempt: Attempt,
        input: RefundPaymentInput,
    ) -> Result<RefundConfirmation, Infallible> {
        let refund_id = PAYMENTS
            .refund(
                &input.payment_id,
                &input.order_id,
                &input.reason,
                attempt.operation_key(),
            )
            .await;
        Ok(RefundConfirmation { refund_id })
    }
}
