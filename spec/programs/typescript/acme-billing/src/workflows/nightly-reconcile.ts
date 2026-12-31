// The nightly reconciliation graph: one node per ledger account, built from the input.

import { AllOf, defineGraph, Duration, implement, outcomesOf, QuorumOf, Retention, RunDeadline } from "perennial-engine";

import { PER_TENANT_RECONCILE, ReconcileInput, ReconcileSummary, WORKFLOWS } from "../shared";
import { finalizeReconciliation, verifyLedgerRow } from "../tasks/reconcile";

const QUORUM_PERCENT = 80;

// a graph takes the flat form of defineTask, as a durable function does.
export const nightlyReconcile = defineGraph({
  name: "nightly_reconcile",
  version: 1,
  input: ReconcileInput,
  output: ReconcileSummary,
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.hours(4)),
  queue: WORKFLOWS,
  retention: Retention.days(30),
  runLimit: PER_TENANT_RECONCILE.perKey({ field: "tenantId" }),
});

export const nightlyReconcileBody = implement(nightlyReconcile, {
  checkInputs: [{ tenantId: "check", accountIds: ["acct-1", "acct-2", "acct-3"] }],
  build(g, input) {
    const checks = input.accountIds.map((accountId, i) =>
      g.task(`verify_${i}`, verifyLedgerRow, { tenantId: input.tenantId, accountId }),
    );
    // A join needs at least one member: with no account there is nothing to verify and the finalizer waits for nothing.
    const [firstCheck, ...otherChecks] = checks;
    // The finalizer gets the outcome of every account node, so it waits for every node to end, with any outcome.
    const waitsFor =
      firstCheck === undefined
        ? undefined
        : AllOf([
            g.join("quorum", QuorumOf(Math.max(1, Math.floor((checks.length * QUORUM_PERCENT) / 100)), [firstCheck, ...otherChecks])),
            firstCheck.ended(),
            ...otherChecks.map((check) => check.ended()),
          ]);
    const summary = g.task(
      "finalize",
      finalizeReconciliation,
      { tenantId: input.tenantId, outcomes: outcomesOf(checks) },
      { waitsFor },
    );
    // A graph takes no end request: a graceful stop is a cancel with LET_RUNNING_STEPS_FINISH.
    return g.end({ output: summary, completesWhen: AllOf([summary]) });
  },
});
