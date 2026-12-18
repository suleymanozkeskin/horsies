use super::domain::{
    OrderItem, PaymentRequestRecord, ShipmentReceipt, StockReservation,
};

#[derive(Debug, Clone)]
pub enum InventoryClientError {
    OutOfStock(String),
    ServiceUnavailable(String),
}

#[derive(Debug, Clone)]
pub enum PaymentClientError {
    ProviderUnavailable(String),
    InvalidCustomer(String),
}

#[derive(Debug, Clone)]
pub enum ShippingClientError {
    CarrierUnavailable(String),
    InvalidAddress(String),
}

pub struct InventoryClient;

impl InventoryClient {
    pub fn connect() -> Self {
        Self
    }

    /// Reserves stock idempotently using the attempt's operation_key alone.
    pub async fn reserve_stock(
        &self,
        order_id: &str,
        items: &[OrderItem],
        operation_key: &str,
    ) -> Result<StockReservation, InventoryClientError> {
        let _ = (order_id, items);
        Ok(StockReservation {
            reservation_id: format!("res:{operation_key}"),
        })
    }

    /// Releases a stock reservation idempotently using the attempt's operation_key alone.
    pub async fn release_stock(
        &self,
        reservation_id: &str,
        reason: &str,
        operation_key: &str,
    ) -> Result<(), InventoryClientError> {
        let _ = (reservation_id, reason, operation_key);
        Ok(())
    }
}

pub struct PaymentGatewayClient;

impl PaymentGatewayClient {
    pub fn connect() -> Self {
        Self
    }

    pub async fn create_payment_request(
        &self,
        order_id: &str,
        customer_id: &str,
        total_cents: u64,
        operation_key: &str,
    ) -> Result<PaymentRequestRecord, PaymentClientError> {
        let _ = (order_id, customer_id, total_cents);
        Ok(PaymentRequestRecord {
            payment_intent_id: format!("pi:{operation_key}"),
            checkout_url: format!("https://pay.example.test/checkout/{operation_key}"),
        })
    }
}

pub struct ShippingClient;

impl ShippingClient {
    pub fn connect() -> Self {
        Self
    }

    pub async fn create_shipment(
        &self,
        order_id: &str,
        reservation_id: &str,
        shipping_address: &str,
        operation_key: &str,
    ) -> Result<ShipmentReceipt, ShippingClientError> {
        let _ = (order_id, reservation_id, shipping_address);
        Ok(ShipmentReceipt {
            tracking_number: format!("trk:{operation_key}"),
        })
    }
}
