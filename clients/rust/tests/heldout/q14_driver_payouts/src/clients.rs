use super::domain::{DriverPayoutInput, DriverPayoutReceipt, DriverWeeklyEarnings};

#[derive(Debug, Clone)]
pub enum PayoutClientError {
    LedgerUnavailable(String),
    BankGatewayUnavailable(String),
    InvalidBankAccount(String),
}

pub struct DriverLedgerClient;

impl DriverLedgerClient {
    pub fn connect() -> Self {
        Self
    }

    pub async fn list_weekly_earnings(
        &self,
        region: &str,
        week_id: &str,
    ) -> Result<Vec<DriverWeeklyEarnings>, PayoutClientError> {
        let _ = (region, week_id);
        Ok(Vec::new())
    }
}

pub struct PayoutGatewayClient;

impl PayoutGatewayClient {
    pub fn connect() -> Self {
        Self
    }

    /// Sends a bank transfer idempotently using the attempt's operation_key alone.
    pub async fn send_transfer(
        &self,
        input: &DriverPayoutInput,
        operation_key: &str,
    ) -> Result<DriverPayoutReceipt, PayoutClientError> {
        Ok(DriverPayoutReceipt {
            driver_id: input.driver_id.clone(),
            week_id: input.week_id.clone(),
            transfer_id: format!("xfer:{operation_key}"),
        })
    }
}
