"""Real-PostgreSQL tests of invoice_lifecycle with the test runtime: a crash and a lost reply, a 24 h clock jump, an
approval with its reply, and the refund when the ledger refuses the payment."""

import os
from datetime import timedelta

from perennial import (
    AsyncAttempt,
    CallName,
    Completed,
    CrashPoint,
    DurableRunRef,
    Err,
    MaybeStarted,
    NotStarted,
    Ok,
    Replied,
    RunEndHookInput,
    Signaled,
    Started,
    TaskResult,
    TestRuntime,
)

from billing.app import DEFINITIONS
from billing.shared import (
    ApprovalExpired,
    ChargeError,
    ChargeInput,
    ChargeReceipt,
    FinanceApproval,
    InvoiceEmailInput,
    InvoiceError,
    InvoiceInput,
    InvoiceReceipt,
    LedgerEntry,
    LedgerRejected,
    PaymentPosting,
    PaymentReversed,
    RefundInput,
    RefundReceipt,
    RefundRejected,
)
from billing.tasks.payments import charge_card, emit_invoice_metrics, post_payment, refund_charge, send_invoice_email
from billing.workflows.invoice_lifecycle import APPROVAL_WINDOW, CHARGE_NOTICE, invoice_lifecycle

# DurableRunRef: the ref type of a durable-function run (a graph run has GraphRunRef).
type InvoiceRun = DurableRunRef[InvoiceInput, InvoiceReceipt, InvoiceError]

MAX_STEPS = 500
WAIT = timedelta(seconds=5)


def invoice(invoice_id: str, amount_cents: int) -> InvoiceInput:
    return InvoiceInput(
        invoice_id=invoice_id,
        tenant_id="acme",
        customer_id="cus_42",
        customer_email="buyer@acme.test",
        amount_cents=amount_cents,
    )


# Stand-in bodies: a test calls no outside service.


async def email_sent(attempt: AsyncAttempt, input: InvoiceEmailInput) -> TaskResult[None]:
    return Ok(None)


async def metrics_recorded(
    attempt: AsyncAttempt, hook: RunEndHookInput[InvoiceInput, InvoiceReceipt, InvoiceError]
) -> TaskResult[None]:
    return Ok(None)


async def card_charged(attempt: AsyncAttempt, input: ChargeInput) -> TaskResult[ChargeReceipt, ChargeError]:
    return Ok(ChargeReceipt(charge_id=f"ch_{input.invoice_id}", amount_cents=input.amount_cents))


async def payment_posted(attempt: AsyncAttempt, input: PaymentPosting) -> TaskResult[LedgerEntry, LedgerRejected]:
    return Ok(LedgerEntry(entry_id=f"le_{input.invoice_id}"))


async def period_closed(attempt: AsyncAttempt, input: PaymentPosting) -> TaskResult[LedgerEntry, LedgerRejected]:
    return Err(LedgerRejected(reason="the accounting period is closed"))


async def open_runtime() -> TestRuntime:
    created = await TestRuntime.create(DEFINITIONS, url=os.environ["PERENNIAL_TEST_DATABASE_URL"])
    if not isinstance(created, Ok):
        raise AssertionError(f"test runtime not created: {created.error.code}: {created.error.detail}")
    runtime = created.value
    runtime.with_body(send_invoice_email, email_sent)
    runtime.with_body(emit_invoice_metrics, metrics_recorded)
    runtime.with_body(charge_card, card_charged)
    runtime.with_body(post_payment, payment_posted)
    return runtime


async def run_until_idle(rt: TestRuntime) -> None:
    idle = await rt.run_until_idle(max_items=MAX_STEPS)
    if not isinstance(idle, Ok):
        raise AssertionError(f"not idle: {idle.error.code}")


async def advance_clock(rt: TestRuntime, by: timedelta) -> None:
    """Moves the database clock (perennial_now()) with no real sleep, then runs the work that became due."""
    advanced = await rt.clock.advance(by)
    if not isinstance(advanced, Ok):
        raise AssertionError(f"clock not advanced: {advanced.error.code}")
    await run_until_idle(rt)


async def start_invoice(rt: TestRuntime, input: InvoiceInput) -> InvoiceRun:
    match await rt.app.start(invoice_lifecycle, input):
        case Started(run):
            return run
        case NotStarted(reason) | MaybeStarted(reason):
            raise AssertionError(f"invoice run not started: {reason.code}")


async def test_high_value_invoice_expires_after_24h() -> None:
    async with await open_runtime() as rt:
        rt.crash_at(CrashPoint.AFTER_CLAIM_COMMIT)
        # The start repeats its lost write inside the call, with the same run id, so the test still sees Started.
        rt.lose_next_reply(CallName.START)
        run = await start_invoice(rt, invoice("inv-100", amount_cents=250_000))
        await run_until_idle(rt)
        await advance_clock(rt, APPROVAL_WINDOW)
        outcome = await rt.app.wait(run, max_wait=WAIT)
        assert isinstance(outcome, ApprovalExpired), f"expected ApprovalExpired, got {outcome}"


async def test_high_value_invoice_approved_and_charged() -> None:
    async with await open_runtime() as rt:
        run = await start_invoice(rt, invoice("inv-200", amount_cents=150_000))
        await run_until_idle(rt)
        approval = FinanceApproval(approved=True, reviewer="alice", note="")
        signaled = await rt.app.signal(run, approval, match_key="inv-200")
        if not isinstance(signaled, Signaled):
            raise AssertionError(f"approval not signaled: {signaled.reason.code}")
        await run_until_idle(rt)
        match await rt.app.wait_reply(signaled.sent, max_wait=WAIT):
            case Replied(ack):
                assert ack.accepted
            case other:
                raise AssertionError(f"expected the approval reply, got {other}")
        await advance_clock(rt, CHARGE_NOTICE)
        match await rt.app.wait(run, max_wait=WAIT):
            case Completed(receipt):
                assert receipt.charge_id == "ch_inv-200"
            case other:
                raise AssertionError(f"expected the receipt, got {other}")


async def test_a_refused_ledger_posting_refunds_the_charge() -> None:
    refunded: list[str] = []

    async def refund_recorded(attempt: AsyncAttempt, input: RefundInput) -> TaskResult[RefundReceipt, RefundRejected]:
        refunded.append(input.charge_id)
        return Ok(RefundReceipt(refund_id=f"re_{input.charge_id}"))

    async with await open_runtime() as rt:
        rt.with_body(post_payment, period_closed)
        rt.with_body(refund_charge, refund_recorded)
        run = await start_invoice(rt, invoice("inv-300", amount_cents=4_000))
        await run_until_idle(rt)
        await advance_clock(rt, CHARGE_NOTICE)
        match await rt.app.wait(run, max_wait=WAIT):
            case PaymentReversed(reason):
                assert reason == "the accounting period is closed"
            case other:
                raise AssertionError(f"expected PaymentReversed, got {other}")
        assert refunded == ["ch_inv-300"]
