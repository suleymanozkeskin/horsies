use std::time::Duration;

use horsies::{
    Attempt, AttemptStop, Execution, HorsiesError, PROCESS_LOSS_CODES, Queue, Retention, Retry,
    Task, TaskSpec,
};
use serde::{Deserialize, Serialize};

use super::clients::{
    InventoryClient, InventoryClientError, PaymentClientError, PaymentGatewayClient,
    ShippingClient, ShippingClientError,
};
use super::domain::{
    PaymentRequestRecord, ReleaseStockInput, RequestPaymentInput, ReserveStockInput,
    ShipOrderInput, ShipmentReceipt, StockReservation,
};

pub const CHECKOUT_TASKS_QUEUE: Queue = Queue::new("shop.checkout.tasks", 15);

/// The cancel grace of every checkout task.
const CHECKOUT_TASK_CANCEL_GRACE: Duration = Duration::from_secs(15);

#[derive(Debug, Clone, Serialize, Deserialize, HorsiesError)]
pub enum StockError {
    #[horsies(code = "OUT_OF_STOCK")]
    OutOfStock { sku: String },
    #[horsies(code = "INVENTORY_UNAVAILABLE")]
    InventoryUnavailable { message: String },
}

#[derive(Debug, Clone, Serialize, Deserialize, HorsiesError)]
pub enum PaymentRequestError {
    #[horsies(code = "PROVIDER_UNAVAILABLE")]
    ProviderUnavailable { message: String },
    #[horsies(code = "INVALID_CUSTOMER")]
    InvalidCustomer { customer_id: String },
}

#[derive(Debug, Clone, Serialize, Deserialize, HorsiesError)]
pub enum ShippingError {
    #[horsies(code = "CARRIER_UNAVAILABLE")]
    CarrierUnavailable { message: String },
    #[horsies(code = "INVALID_ADDRESS")]
    InvalidAddress { detail: String },
}

fn stock_error(err: InventoryClientError) -> StockError {
    match err {
        InventoryClientError::OutOfStock(sku) => StockError::OutOfStock { sku },
        InventoryClientError::ServiceUnavailable(message) => {
            StockError::InventoryUnavailable { message }
        }
    }
}

fn payment_request_error(err: PaymentClientError) -> PaymentRequestError {
    match err {
        PaymentClientError::ProviderUnavailable(message) => {
            PaymentRequestError::ProviderUnavailable { message }
        }
        PaymentClientError::InvalidCustomer(customer_id) => {
            PaymentRequestError::InvalidCustomer { customer_id }
        }
    }
}

fn shipping_error(err: ShippingClientError) -> ShippingError {
    match err {
        ShippingClientError::CarrierUnavailable(message) => {
            ShippingError::CarrierUnavailable { message }
        }
        ShippingClientError::InvalidAddress(detail) => ShippingError::InvalidAddress { detail },
    }
}

pub struct ReserveStock;

#[horsies::task]
impl Task for ReserveStock {
    const NAME: &'static str = "shop.reserve_stock";
    type Input = ReserveStockInput;
    type Output = StockReservation;
    type Error = StockError;

    fn spec() -> TaskSpec<Self> {
        let retry = Retry::exponential(5, Duration::from_secs(2), Duration::from_secs(60))
            .jitter_pct(20)
            .on(StockError::INVENTORY_UNAVAILABLE)
            .on_built_in(PROCESS_LOSS_CODES);
        TaskSpec::new(Execution::Shared, Duration::from_secs(60))
            .queue(CHECKOUT_TASKS_QUEUE)
            .retry(retry)
            .retention(Retention::days(90))
            .cancel_grace(CHECKOUT_TASK_CANCEL_GRACE)
    }

    async fn run(
        attempt: Attempt,
        input: Self::Input,
    ) -> Result<Self::Output, AttemptStop<Self::Error>> {
        let client = InventoryClient::connect();
        client
            .reserve_stock(&input.order_id, &input.items, attempt.operation_key())
            .await
            .map_err(|err| AttemptStop::Failed(stock_error(err)))
    }
}

pub struct RequestPayment;

#[horsies::task]
impl Task for RequestPayment {
    const NAME: &'static str = "shop.request_payment";
    type Input = RequestPaymentInput;
    type Output = PaymentRequestRecord;
    type Error = PaymentRequestError;

    fn spec() -> TaskSpec<Self> {
        let retry = Retry::exponential(4, Duration::from_secs(2), Duration::from_secs(30))
            .jitter_pct(20)
            .on(PaymentRequestError::PROVIDER_UNAVAILABLE)
            .on_built_in(PROCESS_LOSS_CODES);
        TaskSpec::new(Execution::Shared, Duration::from_secs(60))
            .queue(CHECKOUT_TASKS_QUEUE)
            .retry(retry)
            .retention(Retention::days(90))
            .cancel_grace(CHECKOUT_TASK_CANCEL_GRACE)
    }

    async fn run(
        attempt: Attempt,
        input: Self::Input,
    ) -> Result<Self::Output, AttemptStop<Self::Error>> {
        let client = PaymentGatewayClient::connect();
        client
            .create_payment_request(
                &input.order_id,
                &input.customer_id,
                input.total_cents,
                attempt.operation_key(),
            )
            .await
            .map_err(|err| AttemptStop::Failed(payment_request_error(err)))
    }
}

pub struct ReleaseStock;

#[horsies::task]
impl Task for ReleaseStock {
    const NAME: &'static str = "shop.release_stock";
    type Input = ReleaseStockInput;
    type Output = ();
    type Error = StockError;

    fn spec() -> TaskSpec<Self> {
        let retry = Retry::exponential(6, Duration::from_secs(5), Duration::from_secs(120))
            .jitter_pct(20)
            .on(StockError::INVENTORY_UNAVAILABLE)
            .on_built_in(PROCESS_LOSS_CODES);
        TaskSpec::new(Execution::Shared, Duration::from_secs(60))
            .queue(CHECKOUT_TASKS_QUEUE)
            .retry(retry)
            .retention(Retention::days(90))
            .cancel_grace(CHECKOUT_TASK_CANCEL_GRACE)
    }

    async fn run(
        attempt: Attempt,
        input: Self::Input,
    ) -> Result<Self::Output, AttemptStop<Self::Error>> {
        let client = InventoryClient::connect();
        client
            .release_stock(
                &input.reservation_id,
                &input.reason,
                attempt.operation_key(),
            )
            .await
            .map_err(|err| AttemptStop::Failed(stock_error(err)))
    }
}

pub struct ShipOrder;

#[horsies::task]
impl Task for ShipOrder {
    const NAME: &'static str = "shop.ship_order";
    type Input = ShipOrderInput;
    type Output = ShipmentReceipt;
    type Error = ShippingError;

    fn spec() -> TaskSpec<Self> {
        let retry = Retry::exponential(5, Duration::from_secs(5), Duration::from_secs(120))
            .jitter_pct(20)
            .on(ShippingError::CARRIER_UNAVAILABLE)
            .on_built_in(PROCESS_LOSS_CODES);
        TaskSpec::new(Execution::Shared, Duration::from_secs(120))
            .queue(CHECKOUT_TASKS_QUEUE)
            .retry(retry)
            .retention(Retention::days(90))
            .cancel_grace(CHECKOUT_TASK_CANCEL_GRACE)
    }

    async fn run(
        attempt: Attempt,
        input: Self::Input,
    ) -> Result<Self::Output, AttemptStop<Self::Error>> {
        let client = ShippingClient::connect();
        client
            .create_shipment(
                &input.order_id,
                &input.reservation_id,
                &input.shipping_address,
                attempt.operation_key(),
            )
            .await
            .map_err(|err| AttemptStop::Failed(shipping_error(err)))
    }
}
