//! Shared Perennial declarations of durable order: queue, signal and declared errors.

use perennial::{PerennialError, Queue, Signal};
use serde::{Deserialize, Serialize};

use crate::durable_order::domain::{PaymentAck, PaymentConfirmation};

pub const HOUR: u64 = 3_600;
pub const DAY: u64 = 24 * HOUR;

pub const ORDERS: Queue = Queue::new("orders", 1);

pub const PAYMENT_CONFIRMED: Signal<PaymentConfirmation, PaymentAck> =
    Signal::new("payment_confirmed", 10);

#[derive(Debug, Clone, PerennialError, Serialize, Deserialize)]
pub enum ReserveStockError {
    #[perennial(code = "OUT_OF_STOCK")]
    OutOfStock { sku: String, available: u32 },
}

#[derive(Debug, Clone, PerennialError, Serialize, Deserialize)]
pub enum ShipOrderError {
    #[perennial(code = "CARRIER_REJECTED")]
    CarrierRejected { reason: String },
}

#[derive(Debug, Clone, PerennialError, Serialize, Deserialize)]
pub enum OrderError {
    #[perennial(code = "OUT_OF_STOCK")]
    OutOfStock { sku: String, available: u32 },
    #[perennial(code = "PAYMENT_EXPIRED")]
    PaymentExpired { order_id: String },
    #[perennial(code = "SHIPPING_FAILED")]
    ShippingFailed { reason: String },
}
