//! Tasks called by the process_order durable function.

use std::time::Duration;

use perennial::{
    Attempt, AttemptStop, Execution, NoError, PROCESS_LOSS_CODES, Retention, Retry, Task, TaskSpec,
};

use crate::durable_order::clients::{INVENTORY, PAYMENTS, SHIPPING};
use crate::durable_order::domain::{
    RefundConfirmation, RefundPaymentInput, ReleaseStockInput, ReserveStockInput, ShipOrderInput,
    ShipmentRecord, StockReservation,
};
use crate::durable_order::shared::{ORDERS, ReserveStockError, ShipOrderError};

/// Every order task: shared, 30 s per attempt, three attempts on a process loss, 30 days of records.
fn order_task_spec<D: Task>() -> TaskSpec<D> {
    let retry = Retry::fixed(3, Duration::from_secs(2)).on_built_in(PROCESS_LOSS_CODES);
    TaskSpec::new(Execution::Shared, Duration::from_secs(30))
        .queue(ORDERS)
        .retry(retry)
        .retention(Retention::days(30))
        .cancel_grace(Duration::from_secs(2))
}

pub struct ReserveStock;

#[perennial::task]
impl Task for ReserveStock {
    const NAME: &'static str = "reserve_stock";
    type Input = ReserveStockInput;
    type Output = StockReservation;
    type Error = ReserveStockError;

    fn spec() -> TaskSpec<Self> {
        order_task_spec()
    }

    async fn run(
        attempt: Attempt,
        input: ReserveStockInput,
    ) -> Result<StockReservation, AttemptStop<ReserveStockError>> {
        let outcome = INVENTORY
            .reserve(
                &input.order_id,
                &input.sku,
                input.quantity,
                attempt.operation_key(),
            )
            .await;
        if outcome.out_of_stock {
            return Err(AttemptStop::Failed(ReserveStockError::OutOfStock {
                sku: input.sku,
                available: outcome.available,
            }));
        }
        Ok(StockReservation {
            reservation_id: outcome.reservation_id,
        })
    }
}

pub struct ReleaseStock;

#[perennial::task]
impl Task for ReleaseStock {
    const NAME: &'static str = "release_stock";
    type Input = ReleaseStockInput;
    type Output = ();
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        order_task_spec()
    }

    async fn run(attempt: Attempt, input: ReleaseStockInput) -> Result<(), AttemptStop<NoError>> {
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

#[perennial::task]
impl Task for ShipOrder {
    const NAME: &'static str = "ship_order";
    type Input = ShipOrderInput;
    type Output = ShipmentRecord;
    type Error = ShipOrderError;

    fn spec() -> TaskSpec<Self> {
        order_task_spec()
    }

    async fn run(
        attempt: Attempt,
        input: ShipOrderInput,
    ) -> Result<ShipmentRecord, AttemptStop<ShipOrderError>> {
        let outcome = SHIPPING
            .ship(
                &input.order_id,
                &input.reservation_id,
                &input.destination,
                attempt.operation_key(),
            )
            .await;
        if outcome.rejected {
            return Err(AttemptStop::Failed(ShipOrderError::CarrierRejected {
                reason: outcome.reason,
            }));
        }
        Ok(ShipmentRecord {
            order_id: input.order_id,
            carrier: outcome.carrier,
            tracking_number: outcome.tracking_number,
        })
    }
}

pub struct RefundPayment;

#[perennial::task]
impl Task for RefundPayment {
    const NAME: &'static str = "refund_payment";
    type Input = RefundPaymentInput;
    type Output = RefundConfirmation;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        order_task_spec()
    }

    async fn run(
        attempt: Attempt,
        input: RefundPaymentInput,
    ) -> Result<RefundConfirmation, AttemptStop<NoError>> {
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
