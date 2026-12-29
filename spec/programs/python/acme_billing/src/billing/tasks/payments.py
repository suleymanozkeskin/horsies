"""Payment, refund, ledger posting, email, dunning sweep and end hook tasks."""

from datetime import timedelta

import perennial
from perennial import (
    AlreadySent,
    AsyncAttempt,
    Err,
    Execution,
    KeyConflict,
    MaybeKeyedSent,
    NotSent,
    Ok,
    Once,
    PROCESS_LOSS_CODES,
    Retention,
    Retry,
    RunEndHookInput,
    RunEndKind,
    Sent,
    TaskResult,
)

from billing.clients import InvoiceEnd, ledger_client, mailer, metrics, stripe_client
from billing.shared import (
    CHARGE_PROGRESS,
    NOTIFICATIONS,
    PAYMENTS,
    CardDeclined,
    ChargeError,
    ChargeInput,
    ChargeReceipt,
    DunningSummary,
    DunningSweepInput,
    GatewayTimeout,
    InvoiceEmailInput,
    InvoiceError,
    InvoiceInput,
    InvoiceReceipt,
    LedgerEntry,
    LedgerRejected,
    PaymentPosting,
    RefundInput,
    RefundReceipt,
    RefundRejected,
)

# A task runs at most one attempt unless it names a retry. The payment and ledger tasks name one: their provider
# deduplicates by the operation key, and the key is the same in every attempt, so a retry never charges, refunds or
# posts two times.


@perennial.task(
    "charge_card",
    execution=Execution.SHARED,
    timeout=timedelta(seconds=30),
    queue=PAYMENTS,
    retry=Retry.exponential(
        max_attempts=3,
        base=timedelta(seconds=1),
        max_delay=timedelta(minutes=2),
        jitter_pct=25,
        on=(GatewayTimeout, *PROCESS_LOSS_CODES),
    ),
    retention=Retention.days(30),
    published=(CHARGE_PROGRESS,),
)
async def charge_card(attempt: AsyncAttempt, input: ChargeInput) -> TaskResult[ChargeReceipt, ChargeError]:
    await attempt.output.write(f"charging invoice {input.invoice_id}\n".encode())
    await attempt.publish(CHARGE_PROGRESS, 30)
    charge = await stripe_client.charge(
        customer_id=input.customer_id,
        amount_cents=input.amount_cents,
        idempotency_key=attempt.operation_key,
    )
    if charge.declined:
        return Err(CardDeclined(decline_code=charge.decline_code))
    if charge.timed_out:
        return Err(GatewayTimeout(provider="stripe"))
    await attempt.publish(CHARGE_PROGRESS, 100)
    await attempt.output.write(f"charged {charge.id}\n".encode())
    return Ok(ChargeReceipt(charge_id=charge.id, amount_cents=input.amount_cents))


@perennial.task(
    "refund_charge",
    execution=Execution.SHARED,
    timeout=timedelta(seconds=30),
    queue=PAYMENTS,
    retry=Retry.exponential(
        max_attempts=3,
        base=timedelta(seconds=2),
        max_delay=timedelta(minutes=5),
        jitter_pct=20,
        on=PROCESS_LOSS_CODES,
    ),
    retention=Retention.days(30),
)
async def refund_charge(attempt: AsyncAttempt, input: RefundInput) -> TaskResult[RefundReceipt, RefundRejected]:
    refund = await stripe_client.refund(
        charge_id=input.charge_id,
        reason=input.reason,
        idempotency_key=attempt.operation_key,
    )
    if refund.rejected:
        return Err(RefundRejected(reason=refund.reason))
    return Ok(RefundReceipt(refund_id=refund.id))


@perennial.task(
    "post_payment",
    execution=Execution.SHARED,
    timeout=timedelta(seconds=20),
    queue=PAYMENTS,
    retry=Retry.exponential(
        max_attempts=3,
        base=timedelta(seconds=1),
        max_delay=timedelta(seconds=30),
        jitter_pct=20,
        on=PROCESS_LOSS_CODES,
    ),
    retention=Retention.days(30),
)
async def post_payment(attempt: AsyncAttempt, input: PaymentPosting) -> TaskResult[LedgerEntry, LedgerRejected]:
    posted = await ledger_client.post_payment(
        tenant_id=input.tenant_id,
        invoice_id=input.invoice_id,
        charge_id=input.charge_id,
        amount_cents=input.amount_cents,
        idempotency_key=attempt.operation_key,
    )
    if posted.rejected:
        return Err(LedgerRejected(reason=posted.reason))
    return Ok(LedgerEntry(entry_id=posted.entry_id))


@perennial.task(
    "send_invoice_email",
    execution=Execution.SHARED,
    timeout=timedelta(seconds=15),
    queue=NOTIFICATIONS,
    # The mailer does not deduplicate: after a lost process, an email can go out two times. Billing accepts that.
    retry=Retry.fixed(max_attempts=3, delay=timedelta(seconds=5), on=PROCESS_LOSS_CODES),
)
async def send_invoice_email(attempt: AsyncAttempt, input: InvoiceEmailInput) -> TaskResult[None]:
    await mailer.send(to=input.to_email, subject=input.subject, body=input.body)
    return Ok(None)


@perennial.task(
    "sweep_overdue_invoices",
    execution=Execution.SHARED,
    timeout=timedelta(minutes=2),
    queue=PAYMENTS,
    retry=Retry.fixed(max_attempts=2, delay=timedelta(seconds=10), on=PROCESS_LOSS_CODES),
)
async def sweep_overdue_invoices(attempt: AsyncAttempt, input: DunningSweepInput) -> TaskResult[DunningSummary]:
    overdue = await stripe_client.list_overdue(lookback_hours=input.lookback_hours)
    sent = 0
    not_confirmed = 0
    for invoice in overdue:
        reminder = InvoiceEmailInput(
            invoice_id=invoice.id,
            to_email=invoice.customer_email,
            subject=f"Payment reminder: invoice {invoice.id}",
            body=f"Amount due: ${invoice.amount_cents / 100:.2f}",
        )
        # The key names the invoice: one reminder per invoice and day, from every hourly sweep and every retry.
        key = Once(f"dunning-{invoice.id}", keep=timedelta(days=1))
        # This match looks at every outcome of the send. A failed outcome that a task body never looks at ends the
        # task as failed with the built-in code UNHANDLED_FAILED_OUTCOME, which no retry takes unless Retry.on
        # lists it.
        match await attempt.app.send_keyed(send_invoice_email, reminder, key=key):
            case Sent():
                sent += 1
            case AlreadySent() | KeyConflict():
                pass  # an earlier sweep sent today's reminder
            case NotSent() | MaybeKeyedSent():
                not_confirmed += 1  # the next hourly sweep tries again with the same key
    return Ok(DunningSummary(reminders_sent=sent, reminders_not_confirmed=not_confirmed))


@perennial.task(
    "emit_invoice_metrics",
    execution=Execution.SHARED,
    timeout=timedelta(seconds=15),
    queue=NOTIFICATIONS,
    retry=Retry.fixed(max_attempts=3, delay=timedelta(seconds=5), on=PROCESS_LOSS_CODES),
)
async def emit_invoice_metrics(
    attempt: AsyncAttempt,
    hook: RunEndHookInput[InvoiceInput, InvoiceReceipt, InvoiceError],
) -> TaskResult[None]:
    match hook.end_kind:
        case RunEndKind.COMPLETED:
            end = InvoiceEnd.COMPLETED
        case RunEndKind.FAILED:
            end = InvoiceEnd.FAILED
        case RunEndKind.CANCELLED:
            end = InvoiceEnd.CANCELLED
        case RunEndKind.DEADLINE_PASSED:
            end = InvoiceEnd.DEADLINE_PASSED
    await metrics.record_invoice_end(invoice_id=hook.input.invoice_id, tenant_id=hook.input.tenant_id, end=end)
    return Ok(None)
