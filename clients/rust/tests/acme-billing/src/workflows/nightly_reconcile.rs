//! The nightly reconciliation graph: one node per ledger account, built from the input.

use std::time::Duration;

use horsies::{
    outcomes_of, AllOf, Graph, GraphBuilder, GraphDefinitionSpec, GraphEnd, QuorumOf, Retention,
    Task, WorkflowExecution,
};

use crate::domain::{LedgerRowInput, ReconcileInput, ReconcileSummary};
use crate::shared::{tenant_of, FinalizeReconcileInput, HOUR, PER_TENANT_RECONCILE, WORKFLOWS};
use crate::tasks::reconcile::{FinalizeReconciliation, VerifyLedgerRow};

const QUORUM_PERCENT: usize = 80;

pub struct NightlyReconcile;

impl Graph for NightlyReconcile {
    const NAME: &'static str = "nightly_reconcile";
    const VERSION: u16 = 1;
    type Input = ReconcileInput;
    type Output = ReconcileSummary;

    fn spec() -> GraphDefinitionSpec<Self> {
        let check_input = ReconcileInput {
            tenant_id: "check".to_string(),
            account_ids: vec![
                "acct-1".to_string(),
                "acct-2".to_string(),
                "acct-3".to_string(),
            ],
        };
        let execution = WorkflowExecution::shared_async(WORKFLOWS);
        GraphDefinitionSpec::new(
            execution,
            Some(Duration::from_secs(4 * HOUR)),
            Retention::days(30),
            (check_input, Vec::new()),
        )
        .run_limit(PER_TENANT_RECONCILE.per_key("tenant_id", tenant_of))
    }

    fn build(g: &mut GraphBuilder, input: ReconcileInput) -> GraphEnd<ReconcileSummary> {
        let checks: Vec<_> = input
            .account_ids
            .iter()
            .enumerate()
            .map(|(i, account_id)| {
                let row = LedgerRowInput {
                    tenant_id: input.tenant_id.clone(),
                    account_id: account_id.clone(),
                };
                g.task(format!("verify_{i}"), VerifyLedgerRow::call(row))
            })
            .collect();
        let quorum = g.join(
            "quorum",
            QuorumOf::new((checks.len() * QUORUM_PERCENT / 100).max(1)).all_completed(&checks),
        );
        // The finalizer gets every account's outcome, so it waits for every account node to end, with any outcome.
        let finalize = FinalizeReconciliation::call(FinalizeReconcileInput {
            tenant_id: input.tenant_id.clone(),
            outcomes: outcomes_of(&checks),
        });
        let summary = g.task_after(
            "finalize",
            finalize,
            AllOf::new().completed(&quorum).all_ended(&checks),
        );
        // A graph takes no end request: a graceful stop is a cancel with LetRunningStepsFinish.
        g.end(&summary, AllOf::new().completed(&summary))
    }
}
