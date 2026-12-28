"""Tasks that the nodes of the nightly_reconcile graph run."""

from datetime import timedelta

import perennial
from perennial import (
    PROCESS_LOSS_CODES,
    AsyncAttempt,
    Completed,
    Err,
    Execution,
    NodeNotEnded,
    NotCompleted,
    Ok,
    Retention,
    Retry,
    TaskResult,
)

from billing.clients import ledger_client
from billing.shared import (
    PAYMENTS,
    FinalizeReconcileInput,
    LedgerApiUnavailable,
    LedgerRowInput,
    LedgerRowResult,
    ReconcileSummary,
)


@perennial.task(
    "verify_ledger_row",
    execution=Execution.SHARED,
    timeout=timedelta(seconds=20),
    queue=PAYMENTS,
    retry=Retry.exponential(
        max_attempts=3,
        base=timedelta(seconds=1),
        max_delay=timedelta(seconds=30),
        jitter_pct=20,
        on=(LedgerApiUnavailable, *PROCESS_LOSS_CODES),
    ),
)
async def verify_ledger_row(
    attempt: AsyncAttempt, input: LedgerRowInput
) -> TaskResult[LedgerRowResult, LedgerApiUnavailable]:
    row = await ledger_client.compare_account(input.tenant_id, input.account_id)
    if row.api_down:
        return Err(LedgerApiUnavailable(account_id=input.account_id))
    return Ok(LedgerRowResult(account_id=input.account_id, discrepancy_cents=row.diff_cents))


@perennial.task(
    "finalize_reconciliation",
    execution=Execution.SHARED,
    timeout=timedelta(seconds=30),
    queue=PAYMENTS,
    retry=Retry.fixed(max_attempts=2, delay=timedelta(seconds=5), on=PROCESS_LOSS_CODES),
    retention=Retention.days(30),
)
async def finalize_reconciliation(attempt: AsyncAttempt, input: FinalizeReconcileInput) -> TaskResult[ReconcileSummary]:
    checked = 0
    failed = 0
    total_discrepancy = 0
    for outcome in input.outcomes:
        # A graph node outcome has the names of a step outcome; a skipped node is NotCompleted(NodeSkipped).
        match outcome:
            case Completed(row):
                checked += 1
                total_discrepancy += abs(row.discrepancy_cents)
            case LedgerApiUnavailable() | NotCompleted() | NodeNotEnded():
                failed += 1
    # The ledger store compares fencing tokens, so an older attempt never overwrites a newer summary.
    await ledger_client.save_summary(
        tenant_id=input.tenant_id,
        checked=checked,
        failed=failed,
        total_discrepancy_cents=total_discrepancy,
        fencing_token=attempt.fencing_token,
    )
    return Ok(
        ReconcileSummary(
            tenant_id=input.tenant_id,
            checked=checked,
            failed=failed,
            total_discrepancy_cents=total_discrepancy,
        )
    )
