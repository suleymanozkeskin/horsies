// Payment, refund, ledger posting, email, dunning sweep and end hook tasks.

import {
  defineTask,
  Duration,
  err,
  h,
  implement,
  ok,
  Once,
  PROCESS_LOSS_CODES,
  Retention,
  Retry,
  type RunEndKind,
  type TaskResult,
} from "horsies";

import { ledgerClient, mailer, metrics, stripeClient, type InvoiceEnd } from "../clients";
import {
  CHARGE_ERRORS,
  CHARGE_PROGRESS,
  CardDeclined,
  ChargeInput,
  ChargeReceipt,
  DunningSummary,
  DunningSweepInput,
  GatewayTimeout,
  INVOICE_ERRORS,
  InvoiceEmailInput,
  InvoiceInput,
  InvoiceReceipt,
  LedgerEntry,
  LedgerRejected,
  NOTIFICATIONS,
  PAYMENTS,
  PaymentPosting,
  RefundInput,
  RefundReceipt,
  RefundRejected,
  type ChargeError,
} from "../shared";

// A task runs at most one attempt unless it names a retry. The payment and ledger tasks name one: their provider
// deduplicates by the operation key, and the key is the same in every attempt, so a retry never charges, refunds or
// posts two times.

// language rule: TypeScript has no function decorators, so a definition and its body are two values: defineTask
// holds the decisions, and implement gives the body. The workflows import only the definitions.
// language rule: each body writes its return type, so a type error in a body is reported on its own line, not on the
// implement line.

const UTF8 = new TextEncoder();

export const chargeCard = defineTask({
  name: "charge_card",
  input: ChargeInput,
  output: ChargeReceipt,
  errors: CHARGE_ERRORS,
  // language rule: every TypeScript body is async, so the execution word also names the seat: SHARED_ASYNC,
  // SHARED_THREAD (a worker thread) or ISOLATED.
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
  queue: PAYMENTS,
  retry: Retry.exponential({
    maxAttempts: 3,
    base: Duration.seconds(1),
    maxDelay: Duration.minutes(2),
    jitterPct: 25,
    on: [GatewayTimeout, ...PROCESS_LOSS_CODES],
  }),
  retention: Retention.days(30),
  published: [CHARGE_PROGRESS],
});

export const chargeCardBody = implement(
  chargeCard,
  async (attempt, input): Promise<TaskResult<ChargeReceipt, ChargeError>> => {
    await attempt.output.write(UTF8.encode(`charging invoice ${input.invoiceId}\n`));
    await attempt.publish(CHARGE_PROGRESS, 30);
    const charge = await stripeClient.charge({
      customerId: input.customerId,
      amountCents: input.amountCents,
      idempotencyKey: attempt.operationKey,
    });
    if (charge.declined) {
      return err(CardDeclined({ declineCode: charge.declineCode }));
    }
    if (charge.timedOut) {
      return err(GatewayTimeout({ provider: "stripe" }));
    }
    await attempt.publish(CHARGE_PROGRESS, 100);
    await attempt.output.write(UTF8.encode(`charged ${charge.id}\n`));
    return ok({ chargeId: charge.id, amountCents: input.amountCents });
  },
);

export const refundCharge = defineTask({
  name: "refund_charge",
  input: RefundInput,
  output: RefundReceipt,
  errors: [RefundRejected],
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
  queue: PAYMENTS,
  retry: Retry.exponential({
    maxAttempts: 3,
    base: Duration.seconds(2),
    maxDelay: Duration.minutes(5),
    jitterPct: 20,
    on: PROCESS_LOSS_CODES,
  }),
  retention: Retention.days(30),
});

export const refundChargeBody = implement(
  refundCharge,
  async (attempt, input): Promise<TaskResult<RefundReceipt, RefundRejected>> => {
    const refund = await stripeClient.refund({
      chargeId: input.chargeId,
      reason: input.reason,
      idempotencyKey: attempt.operationKey,
    });
    if (refund.rejected) {
      return err(RefundRejected({ reason: refund.reason }));
    }
    return ok({ refundId: refund.id });
  },
);

export const postPayment = defineTask({
  name: "post_payment",
  input: PaymentPosting,
  output: LedgerEntry,
  errors: [LedgerRejected],
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(20),
  queue: PAYMENTS,
  retry: Retry.exponential({
    maxAttempts: 3,
    base: Duration.seconds(1),
    maxDelay: Duration.seconds(30),
    jitterPct: 20,
    on: PROCESS_LOSS_CODES,
  }),
  retention: Retention.days(30),
});

export const postPaymentBody = implement(
  postPayment,
  async (attempt, input): Promise<TaskResult<LedgerEntry, LedgerRejected>> => {
    const posted = await ledgerClient.postPayment({
      tenantId: input.tenantId,
      invoiceId: input.invoiceId,
      chargeId: input.chargeId,
      amountCents: input.amountCents,
      idempotencyKey: attempt.operationKey,
    });
    if (posted.rejected) {
      return err(LedgerRejected({ reason: posted.reason }));
    }
    return ok({ entryId: posted.entryId });
  },
);

export const sendInvoiceEmail = defineTask({
  name: "send_invoice_email",
  input: InvoiceEmailInput,
  output: h.none(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(15),
  queue: NOTIFICATIONS,
  // The mailer does not deduplicate: after a lost process, an email can go out two times. Billing accepts that.
  retry: Retry.fixed({ maxAttempts: 3, delay: Duration.seconds(5), on: PROCESS_LOSS_CODES }),
});

export const sendInvoiceEmailBody = implement(sendInvoiceEmail, async (_attempt, input): Promise<TaskResult<null>> => {
  await mailer.send({ to: input.toEmail, subject: input.subject, body: input.body });
  return ok(null);
});

export const sweepOverdueInvoices = defineTask({
  name: "sweep_overdue_invoices",
  input: DunningSweepInput,
  output: DunningSummary,
  execution: "SHARED_ASYNC",
  timeout: Duration.minutes(2),
  queue: PAYMENTS,
  retry: Retry.fixed({ maxAttempts: 2, delay: Duration.seconds(10), on: PROCESS_LOSS_CODES }),
});

export const sweepOverdueInvoicesBody = implement(
  sweepOverdueInvoices,
  async (attempt, input): Promise<TaskResult<DunningSummary>> => {
    const overdue = await stripeClient.listOverdue({ lookbackHours: input.lookbackHours });
    let sent = 0;
    let notConfirmed = 0;
    for (const invoice of overdue) {
      const reminder: InvoiceEmailInput = {
        invoiceId: invoice.id,
        toEmail: invoice.customerEmail,
        subject: `Payment reminder: invoice ${invoice.id}`,
        body: `Amount due: $${(invoice.amountCents / 100).toFixed(2)}`,
      };
      // The key names the invoice: one reminder per invoice and day, from every hourly sweep and every retry.
      const key = Once(`dunning-${invoice.id}`, { keep: Duration.days(1) });
      // This switch looks at every outcome of the send. A failed outcome that a task body never looks at ends the
      // task as failed with the built-in code UNHANDLED_FAILED_OUTCOME, which no retry takes unless Retry.on lists it.
      const reminderSent = await attempt.app.sendKeyed(sendInvoiceEmail, reminder, { key });
      switch (reminderSent.kind) {
        case "SENT":
          if (!reminderSent.alreadySent) {
            sent += 1;
          }
          break;
        case "KEY_CONFLICT":
          break; // an earlier sweep sent today's reminder
        case "NOT_SENT":
        case "MAYBE_SENT":
          notConfirmed += 1; // the next hourly sweep tries again with the same key
          break;
        default:
          // language rule: TypeScript checks a switch for every case only through a never check: this line fails
          // the type check when a case is missing.
          return reminderSent satisfies never;
      }
    }
    return ok({ remindersSent: sent, remindersNotConfirmed: notConfirmed });
  },
);

export const emitInvoiceMetrics = defineTask({
  name: "emit_invoice_metrics",
  // language rule: types vanish at run time, so the input of a run end hook is a schema made of the invoice schemas.
  input: h.runEndHookInput({ input: InvoiceInput, output: InvoiceReceipt, errors: INVOICE_ERRORS }),
  output: h.none(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(15),
  queue: NOTIFICATIONS,
  retry: Retry.fixed({ maxAttempts: 3, delay: Duration.seconds(5), on: PROCESS_LOSS_CODES }),
});

export const emitInvoiceMetricsBody = implement(
  emitInvoiceMetrics,
  async (_attempt, hook): Promise<TaskResult<null>> => {
    await metrics.recordInvoiceEnd({
      invoiceId: hook.input.invoiceId,
      tenantId: hook.input.tenantId,
      end: invoiceEnd(hook.endKind),
    });
    return ok(null);
  },
);

function invoiceEnd(kind: RunEndKind): InvoiceEnd {
  switch (kind) {
    case "COMPLETED":
      return "COMPLETED";
    case "FAILED":
      return "FAILED";
    case "CANCELLED":
      return "CANCELLED";
    case "DEADLINE_PASSED":
      return "DEADLINE_PASSED";
    default:
      return kind satisfies never;
  }
}
