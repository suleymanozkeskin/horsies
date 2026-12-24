"""HTTP handlers of acme-billing, as plain functions. The web framework calls them; each returns a `Reply`."""

import os
from dataclasses import dataclass
from datetime import timedelta

from psycopg import AsyncConnection

from horsies import (
    Completed,
    Deadline,
    DurableRunRef,
    EarlierEndRequestKept,
    EndRequestRecorded,
    Err,
    Found,
    InvalidCall,
    InvalidConfig,
    KeyConflict,
    MaybeApplied,
    MaybeScheduleCreated,
    MaybeSent,
    MaybeSignaled,
    MaybeStarted,
    NotApplied,
    NotCompleted,
    ScheduleNotCreated,
    NotPublishedYet,
    NotRead,
    NotSent,
    NotSignaled,
    NotStarted,
    Ok,
    Once,
    Published,
    Reason,
    Replied,
    ReplyNotComing,
    RetryCondition,
    RunEnded,
    RunLimitFull,
    RunNotFound,
    ScheduleAlreadyCreated,
    ScheduleCreated,
    ScheduleNameTaken,
    Sent,
    SentOnCommit,
    SignalAwaitingReply,
    Signaled,
    StartHeld,
    Started,
    StillOpen,
    TaskRunRef,
    WorkflowRunId,
    WorkflowRunOpen,
    WorkflowRunPaused,
    WorkflowRunQuarantined,
    WorkflowRunQuarantinedWhilePaused,
    WorkflowRunStatus,
)

from billing.app import create_api_app
from billing.schedules import enable_tenant_reconcile
from billing.shared import (
    INVOICE_STAGE,
    ApprovalAck,
    CardDeclined,
    ChargeError,
    ChargeInput,
    ChargeReceipt,
    FinanceApproval,
    GatewayTimeout,
    InvoiceEmailInput,
    InvoiceError,
    InvoiceInput,
    InvoiceReceipt,
    ReconcileInput,
)
from billing.tasks.payments import charge_card, send_invoice_email
from billing.workflows.invoice_lifecycle import invoice_lifecycle
from billing.workflows.nightly_reconcile import nightly_reconcile


def workflow_state_label(status: WorkflowRunStatus) -> str:
    """The state of a workflow run as text, for a reply or a log line."""
    match status:
        case WorkflowRunOpen(code=code) | WorkflowRunQuarantined(code=code):
            return code.value
        case WorkflowRunPaused():
            return "PAUSED"
        case WorkflowRunQuarantinedWhilePaused():
            return "QUARANTINED_WHILE_PAUSED"
        case RunEnded(end=end):
            return f"ENDED ({end.value})"

CHARGE_WAIT = timedelta(seconds=30)
REPLY_WAIT = timedelta(seconds=10)
# An invoice run that is still open this long after an end request ends cancelled.
END_WINDOW = timedelta(hours=1)

type ChargeRun = TaskRunRef[ChargeInput, ChargeReceipt, ChargeError]
# A durable-function run and a graph run have their own ref types; request_end takes only a DurableRunRef.
type InvoiceRun = DurableRunRef[InvoiceInput, InvoiceReceipt, InvoiceError]


@dataclass(frozen=True)
class Reply:
    """The response of an HTTP handler: a status code and text fields."""

    status: int
    body: dict[str, str]


match create_api_app(os.environ["DATABASE_URL"]):
    case Ok(created):
        app = created
    case Err(InvalidConfig(problems=problems)):
        raise SystemExit(f"invalid horsies config of the HTTP app: {problems}")


def reply_for(reason: Reason) -> Reply:
    """The answer of the service to a reason. It follows what must change before a second try can work, so a new
    reason gets its answer without a change here."""
    if isinstance(reason, RunNotFound):
        return Reply(404, {"error": reason.code})  # this service tells "not found" apart from "gone for good"
    match reason.retry:
        case RetryCondition.AFTER_CALL_CHANGE:  # the call is wrong
            return Reply(400, {"error": reason.code, "detail": reason.detail or reason.code.value})
        case RetryCondition.NEVER:  # the target is gone for good
            return Reply(410, {"error": reason.code})
        case RetryCondition.AFTER_TARGET_STATE_CHANGE:  # not now: the target must change first
            return Reply(409, {"error": reason.code})
        case RetryCondition.ONLY_AS_REPEAT | RetryCondition.RECONCILE_BY_IDS:  # it may have happened
            return Reply(202, {"status": "not confirmed yet", "error": reason.code})
        case (
            RetryCondition.LATER
            | RetryCondition.SAME_CALL_AGAIN
            | RetryCondition.SAME_CALL_READS_THE_STATE
            | RetryCondition.AFTER_DEPLOYMENT_CHANGE
            | RetryCondition.AFTER_CALLER_TRANSACTION_RESTART
        ):  # the same call later can work
            return Reply(503, {"error": reason.code})


def reply_for_send(outcome: Sent | NotSent | MaybeSent) -> Reply:
    """The answer of a handler whose only call is a send."""
    match outcome:
        case Sent(run):
            return Reply(202, {"run_id": run.id.to_text()})
        case NotSent(reason):
            return reply_for(reason)
        case MaybeSent() as maybe:
            return Reply(202, {"run_id": maybe.run.id.to_text(), "status": "not confirmed yet"})


def invoice_run(run_id: str) -> Ok[InvoiceRun] | Err[InvalidCall]:
    """The invoice run that a run id text names."""
    match WorkflowRunId.parse(run_id):
        case Ok(parsed_id):
            return Ok(invoice_lifecycle.ref(parsed_id))
        case Err() as failure:
            return failure


async def create_invoice(conn: AsyncConnection, invoice: InvoiceInput) -> Reply:
    """The invoice row, its first email and its run commit together, or not at all."""
    async with conn.transaction():
        inserted = await conn.execute(
            "INSERT INTO invoices (id, tenant_id, amount_cents) VALUES (%s, %s, %s) ON CONFLICT (id) DO NOTHING",
            (invoice.invoice_id, invoice.tenant_id, invoice.amount_cents),
        )
        # The primary key stops a second request here, so the start needs no key.
        if inserted.rowcount == 0:
            return Reply(409, {"error": f"invoice {invoice.invoice_id} exists"})
        tx = app.transaction(conn)
        email = await tx.now.send(send_invoice_email, created_email(invoice))
        if not isinstance(email, SentOnCommit):
            return reply_for(email.reason)  # this transaction can only roll back now
        # A start in a caller transaction is held: horsies applies it after the commit. `run` is the run it makes;
        # `app.call_answer(started.call)` reads the answer of the apply.
        started = await tx.after_commit.start(invoice_lifecycle, invoice)
        if not isinstance(started, StartHeld):
            return reply_for(started.reason)  # this transaction can only roll back now
    return Reply(201, {"run_id": started.run.id.to_text()})


async def resend_invoice_email(email: InvoiceEmailInput) -> Reply:
    """Sends an invoice email again, when the customer asks for it."""
    return reply_for_send(await app.send(send_invoice_email, email))


async def charge_one_off(charge: ChargeInput) -> Reply:
    """A keyed charge, then a bounded wait for its result."""
    key = Once(f"charge-{charge.invoice_id}", keep=timedelta(days=1))
    deadline = Deadline.every_attempt(start_by=timedelta(hours=1))
    match await app.send_keyed(charge_card, charge, key=key, deadline=deadline):
        case Sent(run):
            return await charge_result(run)
        case KeyConflict(other):
            return Reply(409, {"error": "this invoice has a charge with another input", "run_id": other.id.to_text()})
        case NotSent(reason):
            return reply_for(reason)
        case MaybeSent() as maybe:
            answer = reply_for(maybe.reason)
            return Reply(answer.status, answer.body | {"run_id": maybe.run.id.to_text()})


async def charge_result(run: ChargeRun) -> Reply:
    """Waits a bounded time for the result of a charge run."""
    match await app.wait(run, max_wait=CHARGE_WAIT):
        case Completed(receipt):
            return Reply(200, {"charge_id": receipt.charge_id})
        case CardDeclined(decline_code):
            return Reply(402, {"error": f"card declined: {decline_code}"})
        case GatewayTimeout():
            return Reply(504, {"error": "the payment gateway timed out"})
        case NotCompleted(reason):
            return Reply(500, {"error": reason.code})
        case StillOpen():
            return Reply(202, {"run_id": run.id.to_text(), "status": "charging"})
        case NotRead(reason):
            return reply_for(reason)


async def approve_invoice(run_id: str, invoice_id: str, approval: FinanceApproval) -> Reply:
    """Sends the finance decision to the invoice run, then waits for its reply."""
    parsed = invoice_run(run_id)
    if not isinstance(parsed, Ok):
        return reply_for(parsed.error)
    dedup_key = f"approval-{invoice_id}-{approval.reviewer}"
    match await app.signal(parsed.value, approval, match_key=invoice_id, dedup_key=dedup_key):
        case Signaled(sent):
            return await decision_reply(sent)
        case NotSignaled(reason) | MaybeSignaled(reason):
            return reply_for(reason)


async def decision_reply(sent: SignalAwaitingReply[ApprovalAck]) -> Reply:
    """Waits a bounded time for the reply of the invoice run to a finance decision."""
    match await app.wait_reply(sent, max_wait=REPLY_WAIT):
        case Replied(ack):
            return Reply(200, {"accepted": str(ack.accepted), "recorded_by": ack.recorded_by})
        case ReplyNotComing(cause):
            return Reply(409, {"error": f"no reply will come: {cause.value}"})
        case StillOpen():
            return Reply(202, {"status": "the decision is delivered; no reply yet"})
        case NotRead(reason):
            return reply_for(reason)


async def cancel_invoice(run_id: str, note: str) -> Reply:
    """Asks the invoice run to end. At its approval wait the run ends itself; a run still open at the end of the
    window ends cancelled."""
    parsed = invoice_run(run_id)
    if not isinstance(parsed, Ok):
        return reply_for(parsed.error)
    match await app.request_end(parsed.value, window=END_WINDOW, reason=note):
        case EndRequestRecorded(window_ends_at) | EarlierEndRequestKept(window_ends_at):
            return Reply(202, {"status": "end requested", "window_ends_at": window_ends_at.isoformat()})
        case NotApplied(reason) | MaybeApplied(reason):
            return reply_for(reason)


async def invoice_status(run_id: str) -> Reply:
    """The run state and the latest published stage. "Not published yet" is a fact, not a failure."""
    parsed = invoice_run(run_id)
    if not isinstance(parsed, Ok):
        return reply_for(parsed.error)
    run = parsed.value
    match await app.state(run):
        case Found(found):
            state = workflow_state_label(found.state)
        case NotRead(reason):
            return reply_for(reason)
    match await app.published(run, INVOICE_STAGE):
        case Published(stage):
            return Reply(200, {"state": state, "stage": stage.value})
        case NotPublishedYet():
            return Reply(200, {"state": state, "stage": "STARTING"})
        case NotRead(reason):
            return reply_for(reason)


async def reconcile_now(tenant_id: str, account_ids: tuple[str, ...]) -> Reply:
    """Starts a reconciliation of one tenant now, outside the nightly schedule."""
    match await app.start(nightly_reconcile, ReconcileInput(tenant_id=tenant_id, account_ids=account_ids)):
        case Started(run):
            return Reply(202, {"run_id": run.id.to_text()})
        case NotStarted(RunLimitFull()):
            return Reply(429, {"error": f"a reconciliation of tenant {tenant_id} is open; try later"})
        case NotStarted(reason):
            return reply_for(reason)
        case MaybeStarted() as maybe:
            return Reply(202, {"run_id": maybe.run.id.to_text(), "status": "not confirmed yet"})


async def enable_nightly_reconcile(tenant_id: str, account_ids: tuple[str, ...]) -> Reply:
    """Gives one tenant its own nightly reconciliation schedule."""
    match await enable_tenant_reconcile(app, tenant_id, account_ids):
        case ScheduleCreated(name):
            return Reply(201, {"schedule": name})
        case ScheduleAlreadyCreated(name):
            return Reply(200, {"schedule": name})
        case ScheduleNameTaken():
            return Reply(409, {"error": f"tenant {tenant_id} has another nightly reconciliation"})
        case ScheduleNotCreated(reason) | MaybeScheduleCreated(reason):
            return reply_for(reason)


def created_email(invoice: InvoiceInput) -> InvoiceEmailInput:
    return InvoiceEmailInput(
        invoice_id=invoice.invoice_id,
        to_email=invoice.customer_email,
        subject=f"Invoice {invoice.invoice_id} created",
        body="Your invoice is now being processed.",
    )
