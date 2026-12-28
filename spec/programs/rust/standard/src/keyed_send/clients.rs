//! Outside report generator client. Declared, not implemented. No Perennial name.

use crate::keyed_send::domain::ReportFormat;

#[derive(Debug, Clone)]
pub struct ReportSourceOutcome {
    pub download_url: String,
    pub unavailable: bool,
    pub source_name: String,
}

pub struct ReportGeneratorClient;

impl ReportGeneratorClient {
    pub async fn generate(
        &self,
        report_id: &str,
        format: ReportFormat,
        idempotency_key: &str,
    ) -> ReportSourceOutcome {
        let _ = (report_id, format, idempotency_key);
        todo!("outside client")
    }
}

pub static REPORT_GENERATOR: ReportGeneratorClient = ReportGeneratorClient;
