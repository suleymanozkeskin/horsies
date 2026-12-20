use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrderItem {
    pub sku: String,
    pub quantity: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrderRecord {
    pub order_id: String,
    pub customer_id: String,
    pub items: Vec<OrderItem>,
    pub total_cents: u64,
    pub shipping_address: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CheckoutInput {
    pub order_id: String,
    pub customer_id: String,
    pub items: Vec<OrderItem>,
    pub total_cents: u64,
    pub shipping_address: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CheckoutOutput {
    pub order_id: String,
    pub reservation_id: String,
    pub payment_id: String,
    pub tracking_number: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum CheckoutStage {
    ReservingStock,
    AwaitingPayment,
    Shipping,
    Completed,
    PaymentDeclined,
    PaymentTimedOut,
    Failed,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReserveStockInput {
    pub order_id: String,
    pub items: Vec<OrderItem>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StockReservation {
    pub reservation_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RequestPaymentInput {
    pub order_id: String,
    pub customer_id: String,
    pub total_cents: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PaymentRequestRecord {
    pub payment_intent_id: String,
    pub checkout_url: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReleaseStockInput {
    pub order_id: String,
    pub reservation_id: String,
    pub reason: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShipOrderInput {
    pub order_id: String,
    pub reservation_id: String,
    pub shipping_address: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShipmentReceipt {
    pub tracking_number: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum PaymentDecision {
    Succeeded,
    Declined,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PaymentResultPayload {
    pub payment_id: String,
    pub decision: PaymentDecision,
    pub failure_reason: Option<String>,
}

#[derive(Debug, Clone)]
pub enum OrderRunStatus {
    Exists {
        run_id_text: String,
    },
    /// The checkout key names a run of another request (a key conflict is an answer, not a failure).
    KeyHeldByAnotherRequest {
        run_id_text: String,
    },
    CommitPending,
    ApplyingAfterCommit,
    OrderRolledBack,
}

#[derive(Debug, Clone)]
pub enum PaymentWebhookStatus {
    AcceptedNew,
    DuplicateIgnored,
    CheckoutNotFound,
    CheckoutAlreadyClosed,
}

#[derive(Debug, Clone)]
pub struct CheckoutOpsError {
    pub code: String,
    pub retry_guidance: String,
    pub detail: Option<String>,
}

pub fn checkout_idempotency_key(order_id: &str) -> String {
    format!("checkout:order:{order_id}")
}
