// Real-PostgreSQL tests of invoiceLifecycle with the test runtime: a crash and a lost reply, a 24 h clock jump, an
// approval with its reply, and the refund when the ledger refuses the payment.

import assert from "node:assert/strict";
import { test } from "node:test";

import {
  Duration,
  err,
  ok,
  TestRuntime,
  type Attempt,
  type DurableRunRef,
  type RunEndHookInput,
  type TaskResult,
} from "perennial-engine";

import { DEFINITIONS } from "../src/app";
import {
  FinanceApproval,
  LedgerRejected,
  type ChargeError,
  type ChargeInput,
  type ChargeReceipt,
  type InvoiceEmailInput,
  type InvoiceError,
  type InvoiceInput,
  type InvoiceReceipt,
  type LedgerEntry,
  type PaymentPosting,
  type RefundInput,
  type RefundReceipt,
  type RefundRejected,
} from "../src/shared";
import { chargeCard, emitInvoiceMetrics, postPayment, refundCharge, sendInvoiceEmail } from "../src/tasks/payments";
import { APPROVAL_WINDOW, CHARGE_NOTICE, invoiceLifecycle } from "../src/workflows/invoice-lifecycle";

// DurableRunRef, the ref type of a durable-function run (a graph run has GraphRunRef).
type InvoiceRun = DurableRunRef<InvoiceInput, InvoiceReceipt, InvoiceError>;

const MAX_STEPS = 500;
const WAIT = Duration.seconds(5);

function invoice(invoiceId: string, amountCents: number): InvoiceInput {
  return {
    invoiceId,
    tenantId: "acme",
    customerId: "cus_42",
    customerEmail: "buyer@acme.test",
    amountCents,
  };
}

// Stand-in bodies: a test calls no outside service.

async function emailSent(_attempt: Attempt, _input: InvoiceEmailInput): Promise<TaskResult<null>> {
  return ok(null);
}

async function metricsRecorded(
  _attempt: Attempt,
  _hook: RunEndHookInput<InvoiceInput, InvoiceReceipt, InvoiceError>,
): Promise<TaskResult<null>> {
  return ok(null);
}

async function cardCharged(_attempt: Attempt, input: ChargeInput): Promise<TaskResult<ChargeReceipt, ChargeError>> {
  return ok({ chargeId: `ch_${input.invoiceId}`, amountCents: input.amountCents });
}

async function paymentPosted(
  _attempt: Attempt,
  input: PaymentPosting,
): Promise<TaskResult<LedgerEntry, LedgerRejected>> {
  return ok({ entryId: `le_${input.invoiceId}` });
}

async function periodClosed(
  _attempt: Attempt,
  _input: PaymentPosting,
): Promise<TaskResult<LedgerEntry, LedgerRejected>> {
  return err(LedgerRejected({ reason: "the accounting period is closed" }));
}

async function openRuntime(): Promise<TestRuntime> {
  // language rule: a missing setting reads as undefined in TypeScript, not as an error, so the test checks it.
  const url = process.env["PERENNIAL_TEST_DATABASE_URL"];
  if (url === undefined) {
    return assert.fail("PERENNIAL_TEST_DATABASE_URL is not set");
  }
  const created = await TestRuntime.create(DEFINITIONS, { url });
  if (created.kind !== "OK") {
    // The definitions are checked first: INVALID_CONFIG lists every problem at once.
    if (created.error.kind === "INVALID_CONFIG") {
      return assert.fail(`test runtime not created: ${JSON.stringify(created.error.problems)}`);
    }
    return assert.fail(`test runtime not created: ${created.error.code}: ${created.error.detail}`);
  }
  const runtime = created.value;
  runtime.withBody(sendInvoiceEmail, emailSent);
  runtime.withBody(emitInvoiceMetrics, metricsRecorded);
  runtime.withBody(chargeCard, cardCharged);
  runtime.withBody(postPayment, paymentPosted);
  return runtime;
}

async function runUntilIdle(rt: TestRuntime): Promise<void> {
  const idle = await rt.runUntilIdle({ maxItems: MAX_STEPS });
  if (idle.kind !== "OK") {
    assert.fail(`not idle: ${idle.error.code}`);
  }
}

/** Moves the database clock (perennial_now()) with no real sleep, then runs the work that became due. */
async function advanceClock(rt: TestRuntime, by: Duration): Promise<void> {
  const advanced = await rt.clock.advance(by);
  if (advanced.kind !== "OK") {
    assert.fail(`clock not advanced: ${advanced.error.code}`);
  }
  await runUntilIdle(rt);
}

async function startInvoice(rt: TestRuntime, input: InvoiceInput): Promise<InvoiceRun> {
  const started = await rt.app.start(invoiceLifecycle, input);
  if (started.kind !== "STARTED") {
    return assert.fail(`invoice run not started: ${started.reason.code}`);
  }
  return started.run;
}

test("a high-value invoice expires after 24 h", async () => {
  // the test runtime closes at the end of the block with `await using`, as with `async with`.
  await using rt = await openRuntime();
  rt.crashAt("AFTER_CLAIM_COMMIT");
  // The start repeats its lost write inside the call, with the same run id, so the test still sees STARTED.
  rt.loseNextReply("START");
  const run = await startInvoice(rt, invoice("inv-100", 250_000));
  await runUntilIdle(rt);
  await advanceClock(rt, APPROVAL_WINDOW);
  const outcome = await rt.app.wait(run, { maxWait: WAIT });
  assert.equal(outcome.kind, "APPROVAL_EXPIRED", `expected APPROVAL_EXPIRED, got ${outcome.kind}`);
});

test("a high-value invoice is approved and charged", async () => {
  await using rt = await openRuntime();
  const run = await startInvoice(rt, invoice("inv-200", 150_000));
  await runUntilIdle(rt);
  const approval = { approved: true, reviewer: "alice", note: "" };
  const signaled = await rt.app.signal(run, FinanceApproval, approval, { matchKey: "inv-200" });
  if (signaled.kind !== "SIGNALED") {
    return assert.fail(`approval not signaled: ${signaled.reason.code}`);
  }
  await runUntilIdle(rt);
  const reply = await rt.app.waitReply(signaled.sent, { maxWait: WAIT });
  if (reply.kind !== "REPLIED") {
    return assert.fail(`expected the approval reply, got ${reply.kind}`);
  }
  assert.equal(reply.value.accepted, true);
  await advanceClock(rt, CHARGE_NOTICE);
  const outcome = await rt.app.wait(run, { maxWait: WAIT });
  if (outcome.kind !== "COMPLETED") {
    return assert.fail(`expected the receipt, got ${outcome.kind}`);
  }
  assert.equal(outcome.value.chargeId, "ch_inv-200");
});

test("a refused ledger posting refunds the charge", async () => {
  const refunded: string[] = [];

  async function refundRecorded(
    _attempt: Attempt,
    input: RefundInput,
  ): Promise<TaskResult<RefundReceipt, RefundRejected>> {
    refunded.push(input.chargeId);
    return ok({ refundId: `re_${input.chargeId}` });
  }

  await using rt = await openRuntime();
  rt.withBody(postPayment, periodClosed);
  rt.withBody(refundCharge, refundRecorded);
  const run = await startInvoice(rt, invoice("inv-300", 4_000));
  await runUntilIdle(rt);
  await advanceClock(rt, CHARGE_NOTICE);
  const outcome = await rt.app.wait(run, { maxWait: WAIT });
  if (outcome.kind !== "PAYMENT_REVERSED") {
    return assert.fail(`expected PAYMENT_REVERSED, got ${outcome.kind}`);
  }
  assert.equal(outcome.reason, "the accounting period is closed");
  assert.deepEqual(refunded, ["ch_inv-300"]);
});
