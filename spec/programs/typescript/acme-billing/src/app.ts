// The registry, the worker, and the two app builders: a sender-only app for the HTTP server, and a worker app.

import { Definitions, Duration, Perennial, Retention, ScheduleSet, type Err, type InvalidConfig, type Ok, type Worker } from "perennial-engine";

import { DAILY_RECONCILE, HOURLY_DUNNING_SWEEP } from "./schedules";
import {
  chargeCardBody,
  emitInvoiceMetricsBody,
  postPaymentBody,
  refundChargeBody,
  sendInvoiceEmailBody,
  sweepOverdueInvoicesBody,
} from "./tasks/payments";
import { finalizeReconciliationBody, verifyLedgerRowBody } from "./tasks/reconcile";
import { invoiceLifecycleBody } from "./workflows/invoice-lifecycle";
import { nightlyReconcileBody } from "./workflows/nightly-reconcile";

// One pure registry for `perennial check`, the HTTP app, the worker app and the test runtime. The queues, the run
// limit, the signal and the published values come from the definitions.
// language rule: the registry lists the bodies (from implement), because a TypeScript definition holds no body.
export const DEFINITIONS = Definitions({
  tasks: [
    chargeCardBody,
    refundChargeBody,
    postPaymentBody,
    sendInvoiceEmailBody,
    sweepOverdueInvoicesBody,
    emitInvoiceMetricsBody,
    verifyLedgerRowBody,
    finalizeReconciliationBody,
  ],
  workflows: [invoiceLifecycleBody, nightlyReconcileBody],
  // the schedules have a name of their own, so another service on this database keeps its schedules.
  schedules: ScheduleSet({ name: "billing", schedules: [DAILY_RECONCILE, HOURLY_DUNNING_SWEEP] }),
  // the retention default of the app lives with the definitions, so `perennial check` prints it.
  defaultRetention: Retention.days(14),
});

// Every definition is SHARED_ASYNC, so one group of shared async processes serves them all.
const WORKER: Worker = {
  name: "billing-default",
  sharedAsync: {
    count: 2,
    seatsPerProcess: 32,
    maxDrainTime: Duration.seconds(30),
  },
  workflows: { wakeUpCrashLimit: 3 },
  shutdownWaitLimit: Duration.seconds(45),
};

// A call of the HTTP app repeats a lost write and retries a passing fault for at most this long, always with the
// same run id. After that: NOT_SENT if no try can have written, MAYBE_SENT if one may have. The default is 5 seconds.
const HTTP_CALL_BOUND = Duration.seconds(3);

// language rule: the TypeScript app is async only, so it has one app type, Perennial, and no AsyncPerennial.

/** The sender-only app of the HTTP server (no worker, no scheduler). */
export function createApiApp(databaseUrl: string): Ok<Perennial> | Err<InvalidConfig> {
  return Perennial.create(DEFINITIONS, {
    database: { url: databaseUrl },
    giveUpAfter: HTTP_CALL_BOUND,
  });
}

/** The worker app of the background process. Its scheduler fires the schedules of the definitions. */
export function createWorkerApp(databaseUrl: string): Ok<Perennial> | Err<InvalidConfig> {
  return Perennial.create(DEFINITIONS, {
    database: { url: databaseUrl },
    worker: WORKER,
    scheduler: {},
  });
}
