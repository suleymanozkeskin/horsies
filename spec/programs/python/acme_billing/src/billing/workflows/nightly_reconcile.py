"""The nightly reconciliation graph: one node per ledger account, built from the input."""

from datetime import timedelta

import perennial
from perennial import AllOf, Execution, GraphBuilder, GraphEnd, QuorumOf, Retention, outcomes_of

from billing.shared import (
    PER_TENANT_RECONCILE,
    WORKFLOWS,
    FinalizeReconcileInput,
    LedgerRowInput,
    ReconcileInput,
    ReconcileSummary,
)
from billing.tasks.reconcile import finalize_reconciliation, verify_ledger_row

QUORUM_PERCENT = 80


@perennial.graph(
    "nightly_reconcile",
    version=1,
    execution=Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(hours=4)),
    queue=WORKFLOWS,
    retention=Retention.days(30),
    check_inputs=(ReconcileInput(tenant_id="check", account_ids=("acct-1", "acct-2", "acct-3")),),
    run_limit=PER_TENANT_RECONCILE.per_key(field="tenant_id"),
)
def nightly_reconcile(g: GraphBuilder, input: ReconcileInput) -> GraphEnd[ReconcileSummary]:
    checks = [
        g.task(f"verify_{i}", verify_ledger_row, LedgerRowInput(tenant_id=input.tenant_id, account_id=account_id))
        for i, account_id in enumerate(input.account_ids)
    ]
    quorum = g.join("quorum", QuorumOf(max(1, len(checks) * QUORUM_PERCENT // 100), *checks))
    # The finalizer gets the outcome of every account node, so it waits for every node to end, with any outcome.
    summary = g.task(
        "finalize",
        finalize_reconciliation,
        FinalizeReconcileInput(tenant_id=input.tenant_id, outcomes=outcomes_of(checks)),
        waits_for=AllOf(quorum, *(check.ended() for check in checks)),
    )
    # A graph takes no end request: a graceful stop is a cancel with LET_RUNNING_STEPS_FINISH.
    return g.end(output=summary, completes_when=AllOf(summary))
