//! Outside clients of acme-billing. Declared, not implemented. No horsies name.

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
        let _ = (customer_id, amount_cents);
        StripeChargeOutcome {
            id: format!("ch_{idempotency_key}"),
            declined: false,
            decline_code: String::new(),
            timed_out: false,
        }
    }
    pub async fn refund(
        &self,
        charge_id: &str,
        reason: &str,
        idempotency_key: &str,
    ) -> StripeRefundOutcome {
        let _ = (charge_id, reason);
        StripeRefundOutcome {
            id: format!("re_{idempotency_key}"),
            rejected: false,
            reason: String::new(),
        }
    }
    pub async fn list_overdue(&self, _lookback_hours: u32) -> Vec<OverdueInvoice> {
        Vec::new()
    }
}

pub struct MailerClient;

impl MailerClient {
    pub async fn send(&self, to: &str, subject: &str, body: &str) {
        let _ = (to, subject, body);
    }
}

pub struct MetricsClient;

impl MetricsClient {
    pub async fn record_invoice_end(&self, invoice_id: &str, tenant_id: &str, end: InvoiceEnd) {
        let _ = (invoice_id, tenant_id, end);
    }
}

pub struct LedgerClient;

impl LedgerClient {
    pub async fn compare_account(&self, tenant_id: &str, account_id: &str) -> LedgerCompareOutcome {
        let _ = (tenant_id, account_id);
        LedgerCompareOutcome {
            diff_cents: 0,
            api_down: false,
        }
    }
    /// Saves the summary only when `fencing_token` is above the token stored for the tenant (the store compares
    /// tokens: `WHERE last_fencing_token < $token`), so an older attempt never overwrites a newer summary.
    pub async fn save_summary(
        &self,
        tenant_id: &str,
        checked: u32,
        failed: u32,
        total_discrepancy_cents: i64,
        fencing_token: u64,
    ) {
        let _ = (
            tenant_id,
            checked,
            failed,
            total_discrepancy_cents,
            fencing_token,
        );
    }
}

/// A failed statement of the app's driver.
#[derive(Debug, Clone)]
pub struct DbError {
    pub sqlstate: String,
    pub message: String,
}

/// The app's own async driver connection. The caller of a handler owns it.
pub struct AppConnection;

impl AppConnection {
    pub async fn run_statement(
        &mut self,
        statement: &str,
        params: &[&str],
    ) -> Result<u64, DbError> {
        let _ = (statement, params);
        todo!("outside client")
    }
    pub async fn run_query(
        &mut self,
        statement: &str,
        params: &[&str],
    ) -> Result<Vec<Vec<Option<String>>>, DbError> {
        let _ = (statement, params);
        todo!("outside client")
    }
}

pub static STRIPE: StripeClient = StripeClient;
pub static MAILER: MailerClient = MailerClient;
pub static METRICS: MetricsClient = MetricsClient;
pub static LEDGER: LedgerClient = LedgerClient;
