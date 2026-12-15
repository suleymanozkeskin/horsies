//! The plain domain of acme-billing: records and closed choices. No horsies name.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

/// Where an invoice is, for dashboards.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum InvoiceStage {
    AwaitingFinanceApproval,
    Denied,
    Cancelled,
    ApprovalExpired,
    Charging,
    Paid,
    Declined,
    PaymentUnavailable,
}

impl InvoiceStage {
    pub fn as_text(&self) -> &'static str {
        match self {
            InvoiceStage::AwaitingFinanceApproval => "AWAITING_FINANCE_APPROVAL",
            InvoiceStage::Denied => "DENIED",
            InvoiceStage::Cancelled => "CANCELLED",
            InvoiceStage::ApprovalExpired => "APPROVAL_EXPIRED",
            InvoiceStage::Charging => "CHARGING",
            InvoiceStage::Paid => "PAID",
            InvoiceStage::Declined => "DECLINED",
            InvoiceStage::PaymentUnavailable => "PAYMENT_UNAVAILABLE",
        }
    }
}

/// The payload of the finance approval signal.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FinanceApproval {
    pub approved: bool,
    pub reviewer: String,
    pub note: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApprovalAck {
    pub accepted: bool,
    pub recorded_by: String,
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
pub struct RefundInput {
    pub charge_id: String,
    pub reason: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RefundReceipt {
    pub refund_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InvoiceEmailInput {
    pub invoice_id: String,
    pub to_email: String,
    pub subject: String,
    pub body: String,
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
pub struct DunningSweepInput {
    pub lookback_hours: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DunningSummary {
    pub reminders_sent: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReconcileSummary {
    pub tenant_id: String,
    pub checked: u32,
    pub failed: u32,
    pub total_discrepancy_cents: i64,
}

/// The response of an HTTP handler: a status code and text fields.
#[derive(Debug, Clone)]
pub struct Reply {
    pub status: u16,
    pub body: BTreeMap<String, String>,
}

impl Reply {
    pub fn new<const N: usize>(status: u16, fields: [(&str, String); N]) -> Reply {
        let body = fields
            .into_iter()
            .map(|(name, text)| (name.to_string(), text))
            .collect();
        Reply { status, body }
    }
}
