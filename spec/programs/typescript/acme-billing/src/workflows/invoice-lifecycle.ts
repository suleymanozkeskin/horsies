// The invoice durable function: finance approval with a reply, an end request, a charge notice and a sleep, the
// charge, the ledger posting with a refund when the ledger refuses it, and a receipt email.

import {
  defineDurableFunction,
  Duration,
  EndHook,
  EndRequest,
  err,
  ignore,
  implement,
  ok,
  Retention,
  type Err,
  type NotCompleted,
  RunDeadline,
  type WorkflowContext,
  type WorkflowResult,
} from "perennial-engine";

import {
  ApprovalDenied,
  ApprovalExpired,
  FinanceApproval,
  INVOICE_ERRORS,
  INVOICE_STAGE,
  InvoiceInput,
  InvoiceReceipt,
  PaymentDeclined,
  PaymentReversed,
  PaymentUnavailable,
  ReversalRejected,
  WORKFLOWS,
  type ChargeReceipt,
  type InvoiceEmailInput,
  type InvoiceError,
} from "../shared";
import { chargeCard, emitInvoiceMetrics, postPayment, refundCharge, sendInvoiceEmail } from "../tasks/payments";

const ON_INVOICE_END = EndHook.task(emitInvoiceMetrics, { startWithin: Duration.hours(1) });
const APPROVAL_THRESHOLD_CENTS = 100_000;
export const APPROVAL_WINDOW = Duration.hours(24);
// The customer gets notice this long before the card is charged.
const CHARGE_NOTICE_DAYS = 2;
export const CHARGE_NOTICE = Duration.days(CHARGE_NOTICE_DAYS);

// a durable function takes the flat form of defineTask: the schemas, the execution word and the
// queue are members of their own.
export const invoiceLifecycle = defineDurableFunction({
  name: "invoice_lifecycle",
  version: 1,
  input: InvoiceInput,
  output: InvoiceReceipt,
  errors: INVOICE_ERRORS,
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.days(7)),
  queue: WORKFLOWS,
  retention: Retention.days(90),
  signals: [FinanceApproval],
  published: [INVOICE_STAGE],
  endHooks: [ON_INVOICE_END],
  otherTargets: [sendInvoiceEmail, chargeCard, postPayment, refundCharge],
});

/** What the body returns: the receipt, an invoice error, or the failure of a step. */
type InvoiceResult = WorkflowResult<InvoiceReceipt, InvoiceError>;

export const invoiceLifecycleBody = implement(invoiceLifecycle, async (ctx, input): Promise<InvoiceResult> => {
  if (input.amountCents >= APPROVAL_THRESHOLD_CENTS) {
    await ctx.publish(INVOICE_STAGE, "AWAITING_FINANCE_APPROVAL");
    const decision = await ctx.waitFirst(
      { financeApproval: FinanceApproval.arrival({ matchKey: input.invoiceId }), endRequest: EndRequest.arrival() },
      { until: APPROVAL_WINDOW },
    );
    if (decision.kind === "TIME_REACHED") {
      await ctx.publish(INVOICE_STAGE, "APPROVAL_EXPIRED");
      return err(ApprovalExpired());
    }
    switch (decision.member) {
      case "financeApproval": {
        const approval = decision.answer;
        await ctx.reply(approval, { accepted: true, recordedBy: "invoice_lifecycle" });
        if (!approval.payload.approved) {
          await ctx.publish(INVOICE_STAGE, "DENIED");
          return err(ApprovalDenied({ by: approval.payload.reviewer }));
        }
        break;
      }
      case "endRequest":
        await ctx.publish(INVOICE_STAGE, "CANCELLED");
        return decision.answer.endRunCancelled();
      default:
        // language rule: TypeScript checks a switch for every case only through a never check: this line fails
        // the type check when a case is missing.
        return decision satisfies never;
    }
  }

  // No charge without a notice. A failed notice ends the run as failed, and its cause names this step.
  const notice = await ctx.runStep(sendInvoiceEmail, chargeNotice(input));
  if (notice.kind !== "COMPLETED") return notice;
  await ctx.publish(INVOICE_STAGE, "CHARGE_NOTICE_SENT");
  await ctx.sleep(CHARGE_NOTICE);

  await ctx.publish(INVOICE_STAGE, "CHARGING");
  const charge = { invoiceId: input.invoiceId, customerId: input.customerId, amountCents: input.amountCents };
  const charged = await ctx.runStep(chargeCard, charge);
  if (charged.kind === "CARD_DECLINED") {
    await ctx.publish(INVOICE_STAGE, "DECLINED");
    return err(PaymentDeclined({ declineCode: charged.declineCode }));
  }
  if (charged.kind === "GATEWAY_TIMEOUT") {
    await ctx.publish(INVOICE_STAGE, "PAYMENT_UNAVAILABLE");
    return err(PaymentUnavailable({ provider: charged.provider }));
  }
  if (charged.kind !== "COMPLETED") return charged;
  const receipt = charged.value;

  const posted = await ctx.runStep(postPayment, {
    tenantId: input.tenantId,
    invoiceId: input.invoiceId,
    chargeId: receipt.chargeId,
    amountCents: receipt.amountCents,
  });
  if (posted.kind === "LEDGER_REJECTED") {
    return refundUnpostedCharge(ctx, receipt, posted.reason);
  }
  // The charge stays. The failed run names this step, and the nightly reconciliation shows the gap.
  if (posted.kind !== "COMPLETED") return posted;

  // The receipt email is a run of its own: this run does not wait for it, and a failed send changes nothing.
  ignore(await ctx.send(sendInvoiceEmail, receiptEmail(input, receipt)));
  await ctx.publish(INVOICE_STAGE, "PAID");
  return ok({ invoiceId: input.invoiceId, chargeId: receipt.chargeId });
});

/** The ledger refused the payment, so the charge goes back to the customer. */
async function refundUnpostedCharge(
  ctx: WorkflowContext,
  receipt: ChargeReceipt,
  ledgerReason: string,
): Promise<Err<PaymentReversed | ReversalRejected> | NotCompleted> {
  const refunded = await ctx.runStep(refundCharge, {
    chargeId: receipt.chargeId,
    reason: `the ledger refused the payment: ${ledgerReason}`,
  });
  if (refunded.kind === "REFUND_REJECTED") {
    await ctx.publish(INVOICE_STAGE, "REFUND_REJECTED");
    return err(ReversalRejected({ chargeId: receipt.chargeId, reason: refunded.reason }));
  }
  if (refunded.kind !== "COMPLETED") return refunded;
  await ctx.publish(INVOICE_STAGE, "REFUNDED");
  return err(PaymentReversed({ reason: ledgerReason }));
}

function chargeNotice(input: InvoiceInput): InvoiceEmailInput {
  return {
    invoiceId: input.invoiceId,
    toEmail: input.customerEmail,
    subject: `Invoice ${input.invoiceId}: your card is charged in ${CHARGE_NOTICE_DAYS} days`,
    body: `Amount: $${(input.amountCents / 100).toFixed(2)}`,
  };
}

function receiptEmail(input: InvoiceInput, receipt: ChargeReceipt): InvoiceEmailInput {
  return {
    invoiceId: input.invoiceId,
    toEmail: input.customerEmail,
    subject: `Receipt for invoice ${input.invoiceId}`,
    body: `Paid $${(receipt.amountCents / 100).toFixed(2)} (charge ${receipt.chargeId})`,
  };
}
