// Caller entry point for durable_order: keyed start, payment signal, 5 s reply wait, 10 s order wait.

import {
  Definitions,
  Duration,
  Perennial,
  Once,
  type Database,
  type DurableRunRef,
  type Reason,
  type Worker,
} from "perennial-engine";
import type { WorkflowRunEndReason } from "perennial-engine/sets";

import { exitProcess, printLine, readSetting } from "./clients";
import type { OrderInput, ShipmentRecord } from "./domain";
import { paymentConfirmed, type OrderError } from "./shared";
import { refundPaymentBody, releaseStockBody, reserveStockBody, shipOrderBody } from "./tasks";
import { processOrder, processOrderBody } from "./workflow";

export const DEFINITIONS = Definitions({
  tasks: [reserveStockBody, releaseStockBody, shipOrderBody, refundPaymentBody],
  workflows: [processOrderBody],
});

const DATABASE: Database = { url: readSetting("DATABASE_URL") };

export const WORKER: Worker = {
  name: "order-worker",
  sharedAsync: {
    count: 1,
    seatsPerProcess: 16,
    maxDrainTime: Duration.seconds(30),
  },
  workflows: { wakeUpCrashLimit: 3 },
};

export function buildApp(): Perennial {
  const created = Perennial.create(DEFINITIONS, { database: DATABASE, worker: WORKER });
  if (created.kind !== "OK") {
    return exitProcess(`invalid config: ${JSON.stringify(created.error.problems)}`);
  }
  return created.value;
}

interface ExitOutcome {
  readonly ok: boolean;
  readonly message: string;
}

type OrderRun = DurableRunRef<OrderInput, ShipmentRecord, OrderError>;

function refusal(what: string, reason: Reason): ExitOutcome {
  return { ok: false, message: `${what} (${reason.code}, retry=${reason.retry}): ${reason.detail}` };
}

/** Says how an order run ended with no output. */
function endMessage(reason: WorkflowRunEndReason): string {
  switch (reason.kind) {
    case "BUILT_IN_FAILURE":
      return `order system failure (${reason.code}): ${reason.detail}`;
    case "CANCELLED":
      return `order cancelled (${reason.code})`;
    case "DEADLINE_PASSED":
      return `order deadline passed (${reason.code})`;
    case "FAILED_OUTCOME_RETURNED":
      return `order failed: the body returned a failed outcome (${reason.code})`;
    default:
      return reason satisfies never;
  }
}

/** One keyed start. The key is the same in every call, so the same call again is safe after a lost reply. */
function startOrder(app: Perennial, order: OrderInput) {
  const key = Once(`order-${order.orderId}`, { keep: Duration.days(7) });
  return app.startKeyed(processOrder, order, { key });
}

/** One signal with a dedup key, so the same call again is safe after a lost reply. */
function sendPayment(app: Perennial, run: OrderRun, order: OrderInput, paymentId: string) {
  return app.signal(run, paymentConfirmed, { paymentId }, { dedupKey: `payment-${order.orderId}-${paymentId}` });
}

async function runOrderFlow(app: Perennial, order: OrderInput, paymentId: string): Promise<ExitOutcome> {
  // Start the order with an idempotency key. A lost reply is repaired once, by the same call again.
  let started = await startOrder(app, order);
  if (started.kind === "MAYBE_KEYED_STARTED") {
    started = await startOrder(app, order);
  }
  let run;
  switch (started.kind) {
    case "STARTED":
      run = started.run;
      break;
    case "ALREADY_STARTED":
      run = started.run;
      printLine(`replayed existing order run: ${run.id.toText()}`);
      break;
    case "KEY_CONFLICT":
      return { ok: false, message: `order key conflict: already names run ${started.run.id.toText()}` };
    case "NOT_STARTED":
      return refusal("order start refused", started.reason);
    case "MAYBE_KEYED_STARTED":
      return refusal(`order start reply lost again; run ${started.run.id.toText()} may exist`, started.reason);
    default:
      return started satisfies never;
  }

  // Send the payment confirmation signal. A lost reply is repaired once, by the same call again.
  let signaled = await sendPayment(app, run, order, paymentId);
  if (signaled.kind === "MAYBE_KEYED_SIGNALED") {
    signaled = await sendPayment(app, run, order, paymentId);
  }
  let awaitingReply;
  switch (signaled.kind) {
    case "SIGNALED":
      awaitingReply = signaled.sent;
      break;
    case "NOT_SIGNALED":
      return refusal("payment signal refused", signaled.reason);
    case "MAYBE_KEYED_SIGNALED":
      return refusal("payment signal reply lost again", signaled.reason);
    default:
      return signaled satisfies never;
  }

  // Wait up to 5 s for the signal reply.
  const reply = await app.waitReply(awaitingReply, { maxWait: Duration.seconds(5) });
  switch (reply.kind) {
    case "REPLIED":
      printLine(
        `payment acknowledged: order=${reply.value.orderId} recordedAt=${reply.value.recordedAt.toDate().toISOString()}`,
      );
      break;
    case "STILL_OPEN":
      printLine(`payment reply timed out after 5s (order run ${run.id.toText()} is ${reply.state})`);
      break;
    case "REPLY_NOT_COMING":
      return { ok: false, message: `payment reply not coming (${reply.cause}, receiverEnd=${reply.receiverEnd})` };
    case "NOT_READ":
      return refusal("reply wait refused", reply.reason);
    default:
      return reply satisfies never;
  }

  // Wait up to 10 s for the order result.
  const outcome = await app.wait(run, { maxWait: Duration.seconds(10) });
  switch (outcome.kind) {
    case "COMPLETED":
      return {
        ok: true,
        message:
          `order shipped: order=${outcome.value.orderId} carrier=${outcome.value.carrier} ` +
          `tracking=${outcome.value.trackingNumber}`,
      };
    case "ORDER_OUT_OF_STOCK":
      return { ok: false, message: `order failed: out of stock (sku=${outcome.sku})` };
    case "PAYMENT_EXPIRED":
      return { ok: false, message: `order failed: payment expired (order=${outcome.orderId})` };
    case "SHIPPING_FAILED":
      return { ok: false, message: `order failed: shipping rejected and compensated (${outcome.reason})` };
    case "ORDER_STEP_FAILED":
      return { ok: false, message: `order failed at step ${outcome.step}: ${outcome.detail}` };
    case "NOT_COMPLETED":
      return { ok: false, message: endMessage(outcome.reason) };
    case "STILL_OPEN":
      return { ok: true, message: `order still in progress after 10s: run=${run.id.toText()} state=${outcome.state}` };
    case "NOT_READ":
      return refusal("order wait refused", outcome.reason);
    default:
      return outcome satisfies never;
  }
}

export async function main(order: OrderInput, paymentId: string): Promise<void> {
  const app = buildApp();
  let outcome: ExitOutcome;
  try {
    outcome = await runOrderFlow(app, order, paymentId);
  } finally {
    await app.close();
  }
  if (outcome.ok) {
    printLine(outcome.message);
    return;
  }
  exitProcess(outcome.message);
}
