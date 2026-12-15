//! Tasks that the nodes of the nightly_reconcile graph run.

use std::time::Duration;

use horsies::{
    Attempt, Execution, NoError, NodeOutcome, Retention, Retry, Task, TaskDefinitionSpec,
    PROCESS_LOSS_CODES,
};

use crate::clients::LEDGER;
use crate::domain::{LedgerRowInput, LedgerRowResult, ReconcileSummary};
use crate::shared::{FinalizeReconcileInput, LedgerError, PAYMENTS};

pub struct VerifyLedgerRow;

impl Task for VerifyLedgerRow {
    const NAME: &'static str = "verify_ledger_row";
    type Input = LedgerRowInput;
    type Output = LedgerRowResult;
    type Error = LedgerError;

    fn spec() -> TaskDefinitionSpec<Self> {
        let retry = Retry::exponential(3, Duration::from_secs(1), Duration::from_secs(30), 20)
            .on_error(LedgerError::LEDGER_API_UNAVAILABLE)
            .on_built_in(PROCESS_LOSS_CODES);
        let execution = Execution::shared_async(PAYMENTS, Duration::from_secs(1));
        TaskDefinitionSpec::new(
            execution,
            Duration::from_secs(20),
            retry,
            Retention::days(14),
        )
    }

    async fn run(_attempt: Attempt, input: LedgerRowInput) -> Result<LedgerRowResult, LedgerError> {
        let row = LEDGER
            .compare_account(&input.tenant_id, &input.account_id)
            .await;
        if row.api_down {
            return Err(LedgerError::LedgerApiUnavailable {
                account_id: input.account_id,
            });
        }
        Ok(LedgerRowResult {
            account_id: input.account_id,
            discrepancy_cents: row.diff_cents,
        })
    }
}

pub struct FinalizeReconciliation;

impl Task for FinalizeReconciliation {
    const NAME: &'static str = "finalize_reconciliation";
    type Input = FinalizeReconcileInput;
    type Output = ReconcileSummary;
    type Error = NoError;

    fn spec() -> TaskDefinitionSpec<Self> {
        let retry = Retry::fixed(2, Duration::from_secs(5)).on_built_in(PROCESS_LOSS_CODES);
        let execution = Execution::shared_async(PAYMENTS, Duration::from_secs(1));
        TaskDefinitionSpec::new(
            execution,
            Duration::from_secs(30),
            retry,
            Retention::days(30),
        )
    }

    async fn run(
        attempt: Attempt,
        input: FinalizeReconcileInput,
    ) -> Result<ReconcileSummary, NoError> {
        let mut checked = 0;
        let mut failed = 0;
        let mut total_discrepancy = 0;
        for outcome in &input.outcomes {
            match outcome {
                NodeOutcome::Completed(row) => {
                    checked += 1;
                    total_discrepancy += row.discrepancy_cents.abs();
                }
                NodeOutcome::Failed(LedgerError::LedgerApiUnavailable { .. })
                | NodeOutcome::SystemFailure(_)
                | NodeOutcome::Cancelled(_)
                | NodeOutcome::DeadlinePassed(_)
                | NodeOutcome::NodeSkipped(_) => failed += 1,
            }
        }
        // The ledger store compares fencing tokens, so an older attempt never overwrites a newer summary.
        LEDGER
            .save_summary(
                &input.tenant_id,
                checked,
                failed,
                total_discrepancy,
                attempt.fencing_token(),
            )
            .await;
        Ok(ReconcileSummary {
            tenant_id: input.tenant_id,
            checked,
            failed,
            total_discrepancy_cents: total_discrepancy,
        })
    }
}
