// Tasks that the nodes of the nightly_reconcile graph run.

import {
  defineTask,
  Duration,
  err,
  h,
  implement,
  ok,
  PROCESS_LOSS_CODES,
  Retention,
  Retry,
  type TaskResult,
} from "perennial-engine";

import { ledgerClient } from "../clients";
import { LedgerApiUnavailable, LedgerRowInput, LedgerRowResult, PAYMENTS, ReconcileSummary } from "../shared";

export const verifyLedgerRow = defineTask({
  name: "verify_ledger_row",
  input: LedgerRowInput,
  output: LedgerRowResult,
  errors: [LedgerApiUnavailable],
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(20),
  queue: PAYMENTS,
  retry: Retry.exponential({
    maxAttempts: 3,
    base: Duration.seconds(1),
    maxDelay: Duration.seconds(30),
    jitterPct: 20,
    on: [LedgerApiUnavailable, ...PROCESS_LOSS_CODES],
  }),
});

export const verifyLedgerRowBody = implement(
  verifyLedgerRow,
  async (_attempt, input): Promise<TaskResult<LedgerRowResult, LedgerApiUnavailable>> => {
    const row = await ledgerClient.compareAccount(input.tenantId, input.accountId);
    if (row.apiDown) {
      return err(LedgerApiUnavailable({ accountId: input.accountId }));
    }
    return ok({ accountId: input.accountId, discrepancyCents: row.diffCents });
  },
);

// language rule: a schema is a run-time value, and h.nodeOutcome reads the task definition, so the input of the
// finalizer lives here, after verifyLedgerRow, and not in shared.ts.
export const FinalizeReconcileInput = h.object({
  tenantId: h.string(),
  outcomes: h.array(h.nodeOutcome(verifyLedgerRow)),
});
export type FinalizeReconcileInput = h.infer<typeof FinalizeReconcileInput>;

export const finalizeReconciliation = defineTask({
  name: "finalize_reconciliation",
  input: FinalizeReconcileInput,
  output: ReconcileSummary,
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
  queue: PAYMENTS,
  retry: Retry.fixed({ maxAttempts: 2, delay: Duration.seconds(5), on: PROCESS_LOSS_CODES }),
  retention: Retention.days(30),
});

export const finalizeReconciliationBody = implement(
  finalizeReconciliation,
  async (attempt, input): Promise<TaskResult<ReconcileSummary>> => {
    let checked = 0;
    let failed = 0;
    let totalDiscrepancy = 0;
    for (const outcome of input.outcomes) {
      // a graph node outcome has the kinds of a step outcome; a skipped node is NOT_COMPLETED with
      // the reason NODE_SKIPPED.
      switch (outcome.kind) {
        case "COMPLETED":
          checked += 1;
          totalDiscrepancy += Math.abs(outcome.value.discrepancyCents);
          break;
        case "LEDGER_API_UNAVAILABLE":
        case "NOT_COMPLETED":
        case "NODE_NOT_ENDED":
          failed += 1;
          break;
        default:
          // language rule: TypeScript checks a switch for every case only through a never check: this line fails
          // the type check when a case is missing.
          return outcome satisfies never;
      }
    }
    // The ledger store compares fencing tokens, so an older attempt never overwrites a newer summary.
    await ledgerClient.saveSummary({
      tenantId: input.tenantId,
      checked,
      failed,
      totalDiscrepancyCents: totalDiscrepancy,
      fencingToken: attempt.fencingToken,
    });
    return ok({
      tenantId: input.tenantId,
      checked,
      failed,
      totalDiscrepancyCents: totalDiscrepancy,
    });
  },
);
