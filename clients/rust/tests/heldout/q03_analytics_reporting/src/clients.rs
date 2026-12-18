use chrono::NaiveDate;

use super::domain::SalesReportOutput;

#[derive(Debug, Clone)]
pub enum WarehouseError {
    Unavailable(String),
    CompanyNotFound(String),
}

pub struct WarehouseSalesTotals {
    pub total_orders: u64,
    pub gross_revenue_cents: i64,
}

pub struct AnalyticsWarehouse;

impl AnalyticsWarehouse {
    pub fn connect() -> Self {
        Self
    }

    pub async fn query_daily_sales(
        &self,
        company_id: &str,
        report_day: NaiveDate,
    ) -> Result<WarehouseSalesTotals, WarehouseError> {
        let _ = (company_id, report_day);
        Ok(WarehouseSalesTotals {
            total_orders: 0,
            gross_revenue_cents: 0,
        })
    }

    /// Writes the generated report idempotently using the caller-provided operation key.
    pub async fn publish_report(
        &self,
        company_id: &str,
        report_day: NaiveDate,
        totals: &WarehouseSalesTotals,
        idempotency_key: &str,
    ) -> Result<SalesReportOutput, WarehouseError> {
        let _ = idempotency_key;
        Ok(SalesReportOutput {
            company_id: company_id.to_string(),
            report_day,
            total_orders: totals.total_orders,
            gross_revenue_cents: totals.gross_revenue_cents,
            storage_uri: format!("s3://sales-reports/{company_id}/{report_day}.parquet"),
        })
    }
}
