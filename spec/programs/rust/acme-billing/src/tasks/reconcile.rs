//! Tasks that the nodes of the nightly_reconcile graph run.

use std::time::Duration;

use perennial::{
    Attempt, AttemptStop, Execution, NoError, NodeOutcome, PROCESS_LOSS_CODES, Retention, Retry,
    Task, TaskSpec,
};

use crate::clients::LEDGER;
use crate::shared::{
    FinalizeReconcileInput, LedgerCheckError, LedgerRowInput, LedgerRowResult, PAYMENTS,
    ReconcileSummary,
};

pub struct VerifyLedgerRow;

#[perennial::task]
impl Task for VerifyLedgerRow {
    const NAME: &'static str = "verify_ledger_row";
    type Input = LedgerRowInput;
    type Output = LedgerRowResult;
    type Error = LedgerCheckError;

    fn spec() -> TaskSpec<Self> {
        let retry = Retry::exponential(3, Duration::from_secs(1), Duration::from_secs(30))
            .jitter_pct(20)
            .on(LedgerCheckError::LEDGER_API_UNAVAILABLE)
            .on_built_in(PROCESS_LOSS_CODES);
        TaskSpec::new(Execution::Shared, Duration::from_secs(20))
            .queue(PAYMENTS)
            .retry(retry)
    }

    async fn run(
        _attempt: Attempt,
        input: LedgerRowInput,
    ) -> Result<LedgerRowResult, AttemptStop<LedgerCheckError>> {
        let row = LEDGER
            .compare_account(&input.tenant_id, &input.account_id)
            .await;
        if row.api_down {
            return Err(AttemptStop::Failed(
                LedgerCheckError::LedgerApiUnavailable {
                    account_id: input.account_id,
                },
            ));
        }
        Ok(LedgerRowResult {
            account_id: input.account_id,
            discrepancy_cents: row.diff_cents,
        })
    }
}

pub struct FinalizeReconciliation;

#[perennial::task]
impl Task for FinalizeReconciliation {
    const NAME: &'static str = "finalize_reconciliation";
    type Input = FinalizeReconcileInput;
    type Output = ReconcileSummary;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
            .queue(PAYMENTS)
            .retry(Retry::fixed(2, Duration::from_secs(5)).on_built_in(PROCESS_LOSS_CODES))
            .retention(Retention::days(30))
    }

    async fn run(
        attempt: Attempt,
        input: FinalizeReconcileInput,
    ) -> Result<ReconcileSummary, AttemptStop<NoError>> {
        let mut checked = 0;
        let mut failed = 0;
        let mut total_discrepancy = 0;
        for outcome in input.outcomes {
            // A skipped node is NodeOutcome::NotCompleted with the reason NodeSkipped. The finalizer waits
            // for every node to end, so NodeNotEnded does not happen here; it counts as failed.
            match outcome.into_inner() {
                NodeOutcome::Completed(row) => {
                    checked += 1;
                    total_discrepancy += row.discrepancy_cents.abs();
                }
                NodeOutcome::Failed(LedgerCheckError::LedgerApiUnavailable { .. })
                | NodeOutcome::NotCompleted(_)
                | NodeOutcome::NodeNotEnded(_) => failed += 1,
            }
        }
        // The ledger store compares fencing tokens, so an older attempt never overwrites a newer
        // summary.
        let token = attempt.fencing_token();
        LEDGER
            .save_summary(&input.tenant_id, checked, failed, total_discrepancy, token)
            .await;
        Ok(ReconcileSummary {
            tenant_id: input.tenant_id,
            checked,
            failed,
            total_discrepancy_cents: total_discrepancy,
        })
    }
}
