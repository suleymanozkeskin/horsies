//! Outside inventory, shipping and payment clients. Declared, not implemented. No Perennial name.

#[derive(Debug, Clone)]
pub struct InventoryReserveOutcome {
    pub reservation_id: String,
    pub out_of_stock: bool,
    pub available: u32,
}

#[derive(Debug, Clone)]
pub struct ShippingOutcome {
    pub carrier: String,
    pub tracking_number: String,
    pub rejected: bool,
    pub reason: String,
}

pub struct InventoryClient;

impl InventoryClient {
    pub async fn reserve(
        &self,
        order_id: &str,
        sku: &str,
        quantity: u32,
        idempotency_key: &str,
    ) -> InventoryReserveOutcome {
        let _ = (order_id, sku, quantity, idempotency_key);
        todo!("outside client")
    }

    pub async fn release(&self, reservation_id: &str, reason: &str, idempotency_key: &str) {
        let _ = (reservation_id, reason, idempotency_key);
        todo!("outside client")
    }
}

pub struct ShippingClient;

impl ShippingClient {
    pub async fn ship(
        &self,
        order_id: &str,
        reservation_id: &str,
        destination: &str,
        idempotency_key: &str,
    ) -> ShippingOutcome {
        let _ = (order_id, reservation_id, destination, idempotency_key);
        todo!("outside client")
    }
}

pub struct PaymentsClient;

impl PaymentsClient {
    pub async fn refund(
        &self,
        payment_id: &str,
        order_id: &str,
        reason: &str,
        idempotency_key: &str,
    ) -> String {
        let _ = (payment_id, order_id, reason, idempotency_key);
        todo!("outside client")
    }
}

pub static INVENTORY: InventoryClient = InventoryClient;
pub static SHIPPING: ShippingClient = ShippingClient;
pub static PAYMENTS: PaymentsClient = PaymentsClient;
