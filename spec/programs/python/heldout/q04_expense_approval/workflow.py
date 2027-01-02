from dataclasses import dataclass
from datetime import timedelta

import perennial
from perennial import (
    PROCESS_LOSS_CODES,
    AsyncAttempt,
    AsyncWorkflowContext,
    Completed,
    Definitions,
    Err,
    Execution,
    NotCompleted,
    Ok,
    Queue,
    Retention,
    Retry,
    Signal,
    SignalReceived,
    TaskResult,
    TimeReached,
    WorkflowResult,
    ignore,
)

from .clients import (
    AccountInvalid,
    BankUnavailable,
    NoticeProviderDown,
    NoticeSent,
    TransferCompleted,
    get_notice_client,
    get_payout_client,
)
from .domain import (
    DecisionKind,
    EmployeeNotice,
    ExpenseOutcome,
    ExpenseStatus,
    ExpenseSubmission,
    PayoutReceipt,
    PayoutRequest,
)

EXPENSE_QUEUE = Queue("expense_approval", priority=40)
MANAGER_WINDOW = timedelta(days=7)


class BankUnavailableError(perennial.Error, code="BANK_UNAVAILABLE"):
    detail: str


class AccountInvalidError(perennial.Error, code="ACCOUNT_INVALID"):
    detail: str


class NoticeProviderDownError(perennial.Error, code="NOTICE_PROVIDER_DOWN"):
    detail: str


class ExpensePayoutFailedError(perennial.Error, code="EXPENSE_PAYOUT_FAILED"):
    expense_id: str
    reason: str


@perennial.signal("manager_decision", buffer_limit=10)
@dataclass(frozen=True)
class ManagerDecision(Signal):
    kind: DecisionKind
    manager_id: str
    note: str


PAYOUT_RETRY = Retry.exponential(
    max_attempts=5,
    base=timedelta(seconds=10),
    max_delay=timedelta(minutes=5),
    jitter_pct=15,
    on=(BankUnavailableError, *PROCESS_LOSS_CODES),
)

NOTICE_RETRY = Retry.exponential(
    max_attempts=5,
    base=timedelta(seconds=5),
    max_delay=timedelta(minutes=2),
    jitter_pct=15,
    on=(NoticeProviderDownError, *PROCESS_LOSS_CODES),
)


@perennial.task(
    "pay_expense",
    execution=Execution.SHARED,
    timeout=timedelta(seconds=30),
    queue=EXPENSE_QUEUE,
    retry=PAYOUT_RETRY,
    retention=Retention.days(90),
    cancel_grace=timedelta(seconds=20),
)
async def pay_expense(
    attempt: AsyncAttempt,
    req: PayoutRequest,
) -> TaskResult[PayoutReceipt, BankUnavailableError | AccountInvalidError]:
    res = await get_payout_client().pay_employee(
        expense_id=req.expense_id,
        employee_id=req.employee_id,
        amount_cents=req.amount_cents,
        currency=req.currency,
        idempotency_key=attempt.operation_key,
    )
    match res:
        case TransferCompleted(transfer_id=transfer_id):
            return Ok(PayoutReceipt(transfer_id=transfer_id))
        case BankUnavailable(detail=detail):
            return Err(BankUnavailableError(detail=detail))
        case AccountInvalid(detail=detail):
            return Err(AccountInvalidError(detail=detail))


@perennial.task(
    "notify_employee",
    execution=Execution.SHARED,
    timeout=timedelta(seconds=20),
    queue=EXPENSE_QUEUE,
    retry=NOTICE_RETRY,
    retention=Retention.days(90),
    cancel_grace=timedelta(seconds=20),
)
async def notify_employee(
    attempt: AsyncAttempt,
    notice: EmployeeNotice,
) -> TaskResult[str, NoticeProviderDownError]:
    res = await get_notice_client().notify_employee(
        expense_id=notice.expense_id,
        employee_id=notice.employee_id,
        message=notice.message,
        idempotency_key=attempt.operation_key,
    )
    match res:
        case NoticeSent(message_id=msg_id):
            return Ok(msg_id)
        case NoticeProviderDown(detail=detail):
            return Err(NoticeProviderDownError(detail=detail))


type ExpenseEnd = Ok[ExpenseOutcome] | Err[ExpensePayoutFailedError]


async def tell_employee(ctx: AsyncWorkflowContext, sub: ExpenseSubmission, message: str) -> None:
    """Sends the employee a notice and waits for it. The expense outcome does not depend on the notice, so a failed
    notice is discarded on purpose."""
    notice = EmployeeNotice(expense_id=sub.expense_id, employee_id=sub.employee_id, message=message)
    ignore(await ctx.run_step(notify_employee, notice))


async def pay_approved_expense(
    ctx: AsyncWorkflowContext,
    sub: ExpenseSubmission,
    decision: ManagerDecision,
) -> ExpenseEnd:
    pay_req = PayoutRequest(
        expense_id=sub.expense_id,
        employee_id=sub.employee_id,
        amount_cents=sub.amount_cents,
        currency=sub.currency,
    )
    match await ctx.run_step(pay_expense, pay_req):
        case Completed(receipt):
            await tell_employee(ctx, sub, f"Expense approved and paid ({receipt.transfer_id}).")
            return Ok(
                ExpenseOutcome(
                    expense_id=sub.expense_id,
                    status=ExpenseStatus.PAID,
                    detail=f"transfer={receipt.transfer_id}; note={decision.note}",
                )
            )
        case BankUnavailableError(detail=detail) | AccountInvalidError(detail=detail):
            return Err(ExpensePayoutFailedError(expense_id=sub.expense_id, reason=detail))
        case NotCompleted(reason):
            # The run keeps its declared end for a payout that did not complete; the
            # short form `return failure` would end the run as failed with the step as cause instead.
            return Err(ExpensePayoutFailedError(expense_id=sub.expense_id, reason=f"{reason.code}: {reason.detail}"))


@perennial.durable_function(
    "expense_approval",
    version=1,
    execution=Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(days=8)),
    queue=EXPENSE_QUEUE,
    retention=Retention.days(90),
    signals=(ManagerDecision,),
)
async def expense_approval(
    ctx: AsyncWorkflowContext,
    sub: ExpenseSubmission,
) -> WorkflowResult[ExpenseOutcome, ExpensePayoutFailedError]:
    match await ctx.wait(ManagerDecision.arrival(), until=MANAGER_WINDOW):
        case SignalReceived(payload=decision):
            match decision.kind:
                case DecisionKind.APPROVE:
                    return await pay_approved_expense(ctx, sub, decision)
                case DecisionKind.REJECT:
                    await tell_employee(ctx, sub, f"Expense rejected by {decision.manager_id}: {decision.note}")
                    return Ok(
                        ExpenseOutcome(
                            expense_id=sub.expense_id,
                            status=ExpenseStatus.REJECTED,
                            detail=decision.note,
                        )
                    )
        case TimeReached():
            await tell_employee(ctx, sub, "Expense closed after 7 days with no manager answer.")
            return Ok(
                ExpenseOutcome(
                    expense_id=sub.expense_id,
                    status=ExpenseStatus.NO_ANSWER,
                    detail="no manager decision within 7 days",
                )
            )


DEFINITIONS = Definitions(
    tasks=(pay_expense, notify_employee),
    workflows=(expense_approval,),
)
