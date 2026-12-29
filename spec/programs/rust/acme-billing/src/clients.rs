//! Outside services of acme-billing. Declared, not built here. No Perennial name.

// The bodies are the outside services, which this program does not build.
#![allow(unused_variables)]

#[derive(Debug, Clone)]
pub struct StripeChargeOutcome {
    pub id: String,
    pub declined: bool,
    pub decline_code: String,
    pub timed_out: bool,
}

#[derive(Debug, Clone)]
pub struct StripeRefundOutcome {
    pub id: String,
    pub rejected: bool,
    pub reason: String,
}

#[derive(Debug, Clone)]
pub struct OverdueInvoice {
    pub id: String,
    pub customer_email: String,
    pub amount_cents: i64,
}

#[derive(Debug, Clone)]
pub struct LedgerPostOutcome {
    pub entry_id: String,
    pub rejected: bool,
    pub reason: String,
}

#[derive(Debug, Clone)]
pub struct LedgerCompareOutcome {
    pub diff_cents: i64,
    pub api_down: bool,
}

/// How an invoice run ended, as the metrics system records it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InvoiceEnd {
    Completed,
    Failed,
    Cancelled,
    DeadlinePassed,
}

pub struct StripeClient;

impl StripeClient {
    pub async fn charge(
        &self,
        customer_id: &str,
        amount_cents: i64,
        idempotency_key: &str,
    ) -> StripeChargeOutcome {
        todo!("outside service")
    }

    pub async fn refund(
        &self,
        charge_id: &str,
        reason: &str,
        idempotency_key: &str,
    ) -> StripeRefundOutcome {
        todo!("outside service")
    }

    pub async fn list_overdue(&self, lookback_hours: u32) -> Vec<OverdueInvoice> {
        todo!("outside service")
    }
}

pub struct MailerClient;

impl MailerClient {
    pub async fn send(&self, to: &str, subject: &str, body: &str) {
        todo!("outside service")
    }
}

pub struct MetricsClient;

impl MetricsClient {
    pub async fn record_invoice_end(&self, invoice_id: &str, tenant_id: &str, end: InvoiceEnd) {
        todo!("outside service")
    }
}

pub struct LedgerClient;

impl LedgerClient {
    pub async fn post_payment(
        &self,
        tenant_id: &str,
        invoice_id: &str,
        charge_id: &str,
        amount_cents: i64,
        idempotency_key: &str,
    ) -> LedgerPostOutcome {
        todo!("outside service")
    }

    pub async fn compare_account(&self, tenant_id: &str, account_id: &str) -> LedgerCompareOutcome {
        todo!("outside service")
    }

    /// Saves the summary only when `fencing_token` is above the token stored for the tenant (the
    /// store compares tokens: `WHERE last_fencing_token < $token`), so an older attempt never
    /// overwrites a newer summary.
    pub async fn save_summary(
        &self,
        tenant_id: &str,
        checked: u32,
        failed: u32,
        total_discrepancy_cents: i64,
        fencing_token: u64,
    ) {
        todo!("outside service")
    }
}

pub static STRIPE: StripeClient = StripeClient;
pub static MAILER: MailerClient = MailerClient;
pub static METRICS: MetricsClient = MetricsClient;
pub static LEDGER: LedgerClient = LedgerClient;
