//! The nightly reconciliation graph: one node per ledger account, built from the input.

use std::time::Duration;

use horsies::{
    AllOf, Execution, Graph, GraphBuilder, GraphEnd, GraphSpec, QuorumOf, Retention, Task,
    outcomes_of,
};

use crate::shared::{
    FinalizeReconcileInput, LedgerRowInput, PER_TENANT_RECONCILE, ReconcileInput, ReconcileSummary,
    WORKFLOWS, tenant_of,
};
use crate::tasks::reconcile::{FinalizeReconciliation, VerifyLedgerRow};

const QUORUM_PERCENT: usize = 80;

pub struct NightlyReconcile;

#[horsies::workflow]
impl Graph for NightlyReconcile {
    const NAME: &'static str = "nightly_reconcile";
    const VERSION: u16 = 1;
    type Input = ReconcileInput;
    type Output = ReconcileSummary;

    fn spec() -> GraphSpec<Self> {
        let check_input = ReconcileInput {
            tenant_id: "check".to_string(),
            account_ids: vec![
                "acct-1".to_string(),
                "acct-2".to_string(),
                "acct-3".to_string(),
            ],
        };
        GraphSpec::new(Execution::Shared, Duration::from_hours(4), check_input)
            .queue(WORKFLOWS)
            .retention(Retention::days(30))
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
                g.task(format!("verify_{i}"), VerifyLedgerRow::node_call(row))
            })
            .collect();
        let at_least = (checks.len() * QUORUM_PERCENT / 100).max(1);
        let quorum = g.join("quorum", QuorumOf::new(at_least).all_completed(&checks));
        // The finalizer gets the outcome of every account node, so it waits for every node to end,
        // with any outcome.
        let finalize = FinalizeReconciliation::node_call(FinalizeReconcileInput {
            tenant_id: input.tenant_id.clone(),
            outcomes: outcomes_of(&checks),
        });
        let waits_for = AllOf::new().completed(&quorum).all_ended(&checks);
        let summary = g.task_after("finalize", finalize, waits_for);
        // A graph takes no end request: a graceful stop is a cancel with LetRunningStepsFinish.
        g.end(&summary, AllOf::new().completed(&summary))
    }
}
