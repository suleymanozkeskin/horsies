//! horsies declarations and the plain records of acme-billing. Pure values; no client.

use horsies::{
    HorsiesError, MatchKeyRequired, NodeOutcomeValue, PublishedValue, Queue, RunLimit, Signal,
    WhenFull,
};
use serde::{Deserialize, Serialize};

// Queues (priority 1 is the highest). A definition that names no queue uses the default queue.
pub const PAYMENTS: Queue = Queue::new("payments", 1);
pub const WORKFLOWS: Queue = Queue::new("workflows", 2);
pub const NOTIFICATIONS: Queue = Queue::new("notifications", 3);

/// Where an invoice is, for dashboards.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum InvoiceStage {
    AwaitingFinanceApproval,
    Denied,
    Cancelled,
    ApprovalExpired,
    ChargeNoticeSent,
    Charging,
    Declined,
    PaymentUnavailable,
    Paid,
    Refunded,
    RefundRejected,
}

impl InvoiceStage {
    pub fn as_text(self) -> &'static str {
        match self {
            Self::AwaitingFinanceApproval => "AWAITING_FINANCE_APPROVAL",
            Self::Denied => "DENIED",
            Self::Cancelled => "CANCELLED",
            Self::ApprovalExpired => "APPROVAL_EXPIRED",
            Self::ChargeNoticeSent => "CHARGE_NOTICE_SENT",
            Self::Charging => "CHARGING",
            Self::Declined => "DECLINED",
            Self::PaymentUnavailable => "PAYMENT_UNAVAILABLE",
            Self::Paid => "PAID",
            Self::Refunded => "REFUNDED",
            Self::RefundRejected => "REFUND_REJECTED",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApprovalAck {
    pub accepted: bool,
    pub recorded_by: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InvoiceInput {
    pub invoice_id: String,
    pub tenant_id: String,
    pub customer_id: String,
    pub customer_email: String,
    pub amount_cents: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InvoiceReceipt {
    pub invoice_id: String,
    pub charge_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InvoiceEmailInput {
    pub invoice_id: String,
    pub to_email: String,
    pub subject: String,
    pub body: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChargeInput {
    pub invoice_id: String,
    pub customer_id: String,
    pub amount_cents: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChargeReceipt {
    pub charge_id: String,
    pub amount_cents: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PaymentPosting {
    pub tenant_id: String,
    pub invoice_id: String,
    pub charge_id: String,
    pub amount_cents: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LedgerEntry {
    pub entry_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RefundInput {
    pub charge_id: String,
    pub reason: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RefundReceipt {
    pub refund_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DunningSweepInput {
    pub lookback_hours: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DunningSummary {
    pub reminders_sent: u32,
    /// Refused, or the reply was lost; the next sweep tries again.
    pub reminders_not_confirmed: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReconcileInput {
    pub tenant_id: String,
    pub account_ids: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LedgerRowInput {
    pub tenant_id: String,
    pub account_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LedgerRowResult {
    pub account_id: String,
    pub discrepancy_cents: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReconcileSummary {
    pub tenant_id: String,
    pub checked: u32,
    pub failed: u32,
    pub total_discrepancy_cents: i64,
}

/// At most one open reconciliation per tenant. A second start is refused while one is open.
pub const PER_TENANT_RECONCILE: RunLimit =
    RunLimit::new("per_tenant_reconcile", 1, WhenFull::Refuse);

pub fn tenant_of(input: &ReconcileInput) -> String {
    input.tenant_id.clone()
}

// Published values (read with `app.published`).
pub const CHARGE_PROGRESS: PublishedValue<u8> = PublishedValue::new("charge_progress_pct");
pub const INVOICE_STAGE: PublishedValue<InvoiceStage> = PublishedValue::new("invoice_stage");

/// The finance decision on a high-value invoice. The invoice run replies with an `ApprovalAck`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FinanceApproval {
    pub approved: bool,
    pub reviewer: String,
    pub note: String,
}

pub const FINANCE_APPROVAL: Signal<FinanceApproval, ApprovalAck, MatchKeyRequired> =
    Signal::new("finance_approval", 10).match_key_required();

// Declared errors: a code and its data are one fact. `horsies check` refuses a code that is the
// name of a built-in code.
// language rule: Rust has no union of types, so the declared errors of one definition are one enum.

#[derive(Debug, Clone, HorsiesError, Serialize, Deserialize)]
pub enum ChargeError {
    #[horsies(code = "CARD_DECLINED")]
    CardDeclined { decline_code: String },
    #[horsies(code = "GATEWAY_TIMEOUT")]
    GatewayTimeout { provider: String },
}

#[derive(Debug, Clone, HorsiesError, Serialize, Deserialize)]
pub enum RefundError {
    #[horsies(code = "REFUND_REJECTED")]
    RefundRejected { reason: String },
}

#[derive(Debug, Clone, HorsiesError, Serialize, Deserialize)]
pub enum LedgerPostError {
    #[horsies(code = "LEDGER_REJECTED")]
    LedgerRejected { reason: String },
}

#[derive(Debug, Clone, HorsiesError, Serialize, Deserialize)]
pub enum LedgerCheckError {
    #[horsies(code = "LEDGER_API_UNAVAILABLE")]
    LedgerApiUnavailable { account_id: String },
}

/// The errors of an invoice run. Each one says what happened to the invoice, not to a step.
#[derive(Debug, Clone, HorsiesError, Serialize, Deserialize)]
pub enum InvoiceError {
    #[horsies(code = "APPROVAL_DENIED")]
    ApprovalDenied { by: String },
    #[horsies(code = "APPROVAL_EXPIRED")]
    ApprovalExpired,
    #[horsies(code = "PAYMENT_DECLINED")]
    PaymentDeclined { decline_code: String },
    #[horsies(code = "PAYMENT_UNAVAILABLE")]
    PaymentUnavailable { provider: String },
    /// The ledger refused the payment, and the charge went back to the customer.
    #[horsies(code = "PAYMENT_REVERSED")]
    PaymentReversed { reason: String },
    /// The ledger refused the payment, and the payment provider refused the refund. A person must
    /// act.
    #[horsies(code = "REVERSAL_REJECTED")]
    ReversalRejected { charge_id: String, reason: String },
}

/// The input of the finalizer: the outcome of every account node of one reconciliation.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FinalizeReconcileInput {
    pub tenant_id: String,
    // A node outcome is NodeOutcomeValue<T, E>: the graph builder puts a stand-in in the input, and horsies
    // puts the real outcome there before the later node runs. Its into_inner() has the names of a
    // step outcome, Result<T, StepError<E, N>>, with the reasons of a node (NodeSkipped).
    pub outcomes: Vec<NodeOutcomeValue<LedgerRowResult, LedgerCheckError>>,
}
