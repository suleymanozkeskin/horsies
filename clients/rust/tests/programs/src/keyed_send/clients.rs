//! Outside report generator client. The test double answers from its arguments alone: a report id that starts with `unavailable` has no source;
//! every other report has a download address. No Perennial name.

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
        let _ = idempotency_key;
        if report_id.starts_with("unavailable") {
            return ReportSourceOutcome {
                download_url: String::new(),
                unavailable: true,
                source_name: "warehouse".to_string(),
            };
        }
        ReportSourceOutcome {
            download_url: format!("https://reports.test/{report_id}.{format:?}"),
            unavailable: false,
            source_name: "warehouse".to_string(),
        }
    }
}

pub static REPORT_GENERATOR: ReportGeneratorClient = ReportGeneratorClient;
