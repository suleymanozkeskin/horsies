//! horsies declarations shared by the tasks, the workflows and the HTTP handlers. Constants; no client.

use horsies::{HorsiesError, NodeOutcome, PublishedValue, Queue, RunLimit, Signal, WhenFull};
use serde::{Deserialize, Serialize};

use crate::domain::{ApprovalAck, FinanceApproval, InvoiceStage, LedgerRowResult, ReconcileInput};

pub const HOUR: u64 = 3_600;
pub const DAY: u64 = 24 * HOUR;

// Queues (priority 1 is the highest).
pub const PAYMENTS: Queue = Queue::new("payments", 1);
pub const WORKFLOWS: Queue = Queue::new("workflows", 2);
pub const NOTIFICATIONS: Queue = Queue::new("notifications", 3);

/// At most one open reconciliation per tenant. A new run waits for the place.
pub const PER_TENANT_RECONCILE: RunLimit = RunLimit::new("per_tenant_reconcile", 1, WhenFull::Wait);

pub fn tenant_of(input: &ReconcileInput) -> String {
    input.tenant_id.clone()
}

// Published values (read with `app.published`).
pub const CHARGE_PROGRESS: PublishedValue<u8> = PublishedValue::new("charge_progress_pct");
pub const INVOICE_STAGE: PublishedValue<InvoiceStage> = PublishedValue::new("invoice_stage");

pub const FINANCE_APPROVAL: Signal<FinanceApproval, ApprovalAck> =
    Signal::new("finance_approval", 10);

// Declared errors: a code and its data are one fact.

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
pub enum InvoiceError {
    #[horsies(code = "APPROVAL_DENIED")]
    ApprovalDenied { by: String },
    #[horsies(code = "APPROVAL_EXPIRED")]
    ApprovalExpired,
    #[horsies(code = "PAYMENT_DECLINED")]
    PaymentDeclined { code: String },
    #[horsies(code = "PAYMENT_UNAVAILABLE")]
    PaymentUnavailable { detail: String },
}

#[derive(Debug, Clone, HorsiesError, Serialize, Deserialize)]
pub enum LedgerError {
    #[horsies(code = "LEDGER_API_UNAVAILABLE")]
    LedgerApiUnavailable { account_id: String },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FinalizeReconcileInput {
    pub tenant_id: String,
    pub outcomes: Vec<NodeOutcome<LedgerRowResult, LedgerError>>,
}
