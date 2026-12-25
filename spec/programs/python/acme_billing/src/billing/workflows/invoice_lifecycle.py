"""The invoice durable function: finance approval with a reply, an end request, a charge notice and a sleep, the
charge, the ledger posting with a refund when the ledger refuses it, and a receipt email."""

from datetime import timedelta

import horsies
from horsies import (
    AsyncWorkflowContext,
    Completed,
    EndHook,
    EndRequest,
    EndRequested,
    Err,
    Execution,
    First,
    NotCompleted,
    Ok,
    Retention,
    Second,
    SignalReceived,
    TimeReached,
    WorkflowResult,
    ignore,
)

from billing.shared import (
    INVOICE_STAGE,
    WORKFLOWS,
    ApprovalAck,
    ApprovalDenied,
    ApprovalExpired,
    CardDeclined,
    ChargeInput,
    ChargeReceipt,
    FinanceApproval,
    GatewayTimeout,
    InvoiceEmailInput,
    InvoiceError,
    InvoiceInput,
    InvoiceReceipt,
    InvoiceStage,
    LedgerRejected,
    PaymentDeclined,
    PaymentPosting,
    PaymentReversed,
    PaymentUnavailable,
    RefundInput,
    RefundRejected,
    ReversalRejected,
)
from billing.tasks.payments import (
    charge_card,
    emit_invoice_metrics,
    post_payment,
    refund_charge,
    send_invoice_email,
)

ON_INVOICE_END = EndHook.task(emit_invoice_metrics, deadline_after=timedelta(hours=1))
APPROVAL_THRESHOLD_CENTS = 100_000
APPROVAL_WINDOW = timedelta(hours=24)
# The customer gets notice this long before the card is charged.
CHARGE_NOTICE = timedelta(days=2)


@horsies.durable_function(
    "invoice_lifecycle",
    version=1,
    execution=Execution.SHARED,
    deadline=timedelta(days=7),
    queue=WORKFLOWS,
    retention=Retention.days(90),
    signals=(FinanceApproval,),
    published=(INVOICE_STAGE,),
    end_hooks=(ON_INVOICE_END,),
)
async def invoice_lifecycle(
    ctx: AsyncWorkflowContext, input: InvoiceInput
) -> WorkflowResult[InvoiceReceipt, InvoiceError]:
    if input.amount_cents >= APPROVAL_THRESHOLD_CENTS:
        await ctx.publish(INVOICE_STAGE, InvoiceStage.AWAITING_FINANCE_APPROVAL)
        match await ctx.wait_first(
            FinanceApproval.arrival(match_key=input.invoice_id),
            EndRequest.arrival(),
            until=APPROVAL_WINDOW,
        ):
            case First(SignalReceived(payload=FinanceApproval(approved=approved, reviewer=reviewer)) as approval):
                await ctx.reply(approval, ApprovalAck(accepted=True, recorded_by="invoice_lifecycle"))
                if not approved:
                    await ctx.publish(INVOICE_STAGE, InvoiceStage.DENIED)
                    return Err(ApprovalDenied(by=reviewer))
            case Second(EndRequested() as request):
                await ctx.publish(INVOICE_STAGE, InvoiceStage.CANCELLED)
                return request.end_run_cancelled()
            case TimeReached():
                await ctx.publish(INVOICE_STAGE, InvoiceStage.APPROVAL_EXPIRED)
                return Err(ApprovalExpired())

    # No charge without a notice. A failed notice ends the run as failed, and its cause names this step.
    notice = await ctx.run_step(send_invoice_email, charge_notice(input))
    if not isinstance(notice, Completed):
        return notice
    await ctx.publish(INVOICE_STAGE, InvoiceStage.CHARGE_NOTICE_SENT)
    await ctx.sleep(CHARGE_NOTICE)

    await ctx.publish(INVOICE_STAGE, InvoiceStage.CHARGING)
    charge = ChargeInput(invoice_id=input.invoice_id, customer_id=input.customer_id, amount_cents=input.amount_cents)
    match await ctx.run_step(charge_card, charge):
        case Completed(receipt):
            pass
        case CardDeclined(decline_code=decline_code):
            await ctx.publish(INVOICE_STAGE, InvoiceStage.DECLINED)
            return Err(PaymentDeclined(decline_code=decline_code))
        case GatewayTimeout(provider=provider):
            await ctx.publish(INVOICE_STAGE, InvoiceStage.PAYMENT_UNAVAILABLE)
            return Err(PaymentUnavailable(provider=provider))
        case NotCompleted() as failure:
            return failure

    posting = PaymentPosting(
        tenant_id=input.tenant_id,
        invoice_id=input.invoice_id,
        charge_id=receipt.charge_id,
        amount_cents=receipt.amount_cents,
    )
    match await ctx.run_step(post_payment, posting):
        case Completed():
            pass
        case LedgerRejected(reason=reason):
            return await refund_unposted_charge(ctx, receipt, reason)
        case NotCompleted() as failure:
            # The charge stays. The failed run names this step, and the nightly reconciliation shows the gap.
            return failure

    # The receipt email is a run of its own: this run does not wait for it, and a failed send changes nothing.
    ignore(await ctx.send(send_invoice_email, receipt_email(input, receipt)))
    await ctx.publish(INVOICE_STAGE, InvoiceStage.PAID)
    return Ok(InvoiceReceipt(invoice_id=input.invoice_id, charge_id=receipt.charge_id))


async def refund_unposted_charge(
    ctx: AsyncWorkflowContext, receipt: ChargeReceipt, ledger_reason: str
) -> Err[PaymentReversed | ReversalRejected] | NotCompleted:
    """The ledger refused the payment, so the charge goes back to the customer."""
    refund = RefundInput(charge_id=receipt.charge_id, reason=f"the ledger refused the payment: {ledger_reason}")
    match await ctx.run_step(refund_charge, refund):
        case Completed():
            await ctx.publish(INVOICE_STAGE, InvoiceStage.REFUNDED)
            return Err(PaymentReversed(reason=ledger_reason))
        case RefundRejected(reason=refund_reason):
            await ctx.publish(INVOICE_STAGE, InvoiceStage.REFUND_REJECTED)
            return Err(ReversalRejected(charge_id=receipt.charge_id, reason=refund_reason))
        case NotCompleted() as failure:
            return failure


def charge_notice(input: InvoiceInput) -> InvoiceEmailInput:
    return InvoiceEmailInput(
        invoice_id=input.invoice_id,
        to_email=input.customer_email,
        subject=f"Invoice {input.invoice_id}: your card is charged in {CHARGE_NOTICE.days} days",
        body=f"Amount: ${input.amount_cents / 100:.2f}",
    )


def receipt_email(input: InvoiceInput, receipt: ChargeReceipt) -> InvoiceEmailInput:
    return InvoiceEmailInput(
        invoice_id=input.invoice_id,
        to_email=input.customer_email,
        subject=f"Receipt for invoice {input.invoice_id}",
        body=f"Paid ${receipt.amount_cents / 100:.2f} (charge {receipt.charge_id})",
    )
