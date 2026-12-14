//! Shared horsies declarations of durable order: queue, signal and declared errors.

use horsies::{HorsiesError, Queue, Signal};
use serde::{Deserialize, Serialize};

use crate::durable_order::domain::{PaymentAck, PaymentConfirmation};

pub const HOUR: u64 = 3_600;
pub const DAY: u64 = 24 * HOUR;

pub const ORDERS: Queue = Queue::new("orders", 1);

pub const PAYMENT_CONFIRMED: Signal<PaymentConfirmation, PaymentAck> =
    Signal::new("payment_confirmed", 10);

#[derive(Debug, Clone, HorsiesError, Serialize, Deserialize)]
pub enum ReserveStockError {
    #[horsies(code = "OUT_OF_STOCK")]
    OutOfStock { sku: String, available: u32 },
}

#[derive(Debug, Clone, HorsiesError, Serialize, Deserialize)]
pub enum ShipOrderError {
    #[horsies(code = "CARRIER_REJECTED")]
    CarrierRejected { reason: String },
}

#[derive(Debug, Clone, HorsiesError, Serialize, Deserialize)]
pub enum OrderError {
    #[horsies(code = "OUT_OF_STOCK")]
    OutOfStock { sku: String, available: u32 },
    #[horsies(code = "PAYMENT_EXPIRED")]
    PaymentExpired { order_id: String },
    #[horsies(code = "SHIPPING_FAILED")]
    ShippingFailed { reason: String },
    #[horsies(code = "STEP_UNAVAILABLE")]
    StepUnavailable { step: String, detail: String },
}
