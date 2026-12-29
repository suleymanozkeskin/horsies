//! Outside inventory, shipping and payment clients. The test doubles answer from their arguments alone: the sku `sku-out` is out of stock, the destination
//! `nowhere` is rejected by the carrier. No Perennial name.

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
        let _ = idempotency_key;
        if sku == "sku-out" {
            return InventoryReserveOutcome {
                reservation_id: String::new(),
                out_of_stock: true,
                available: 0,
            };
        }
        InventoryReserveOutcome {
            reservation_id: format!("res-{order_id}"),
            out_of_stock: false,
            available: quantity + 10,
        }
    }

    pub async fn release(&self, reservation_id: &str, reason: &str, idempotency_key: &str) {
        let _ = (reservation_id, reason, idempotency_key);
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
        let _ = (order_id, idempotency_key);
        if destination == "nowhere" {
            return ShippingOutcome {
                carrier: String::new(),
                tracking_number: String::new(),
                rejected: true,
                reason: "no route".to_string(),
            };
        }
        ShippingOutcome {
            carrier: "acme-post".to_string(),
            tracking_number: format!("trk-{reservation_id}"),
            rejected: false,
            reason: String::new(),
        }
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
        let _ = (order_id, reason, idempotency_key);
        format!("re-{payment_id}")
    }
}

pub static INVENTORY: InventoryClient = InventoryClient;
pub static SHIPPING: ShippingClient = ShippingClient;
pub static PAYMENTS: PaymentsClient = PaymentsClient;
