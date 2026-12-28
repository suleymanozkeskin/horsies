from datetime import timedelta

from perennial import (
    AlreadyStarted,
    AsyncPerennial,
    Err,
    KeyConflict,
    MaybeKeyedSignaled,
    MaybeKeyedStarted,
    NotSignaled,
    NotStarted,
    Ok,
    Once,
    Reason,
    RunAlreadyEnded,
    RunNotFound,
    RunOfAnotherDefinition,
    SignalBufferFull,
    SignalDedupKeyConflict,
    SignalDelivery,
    SignalRefusedWorkflowRunEnding,
    SignalSent,
    Signaled,
    Started,
    WorkflowRunId,
)

from .domain import (
    DecisionKind,
    DecisionRecorded,
    DecisionRefused,
    DecisionResult,
    ExpenseSubmission,
    SubmitAccepted,
    SubmitRefused,
    SubmitResult,
)
from .workflow import ManagerDecision, expense_approval

# A lost reply of a keyed call is repaired by the same call again. The call is made at most this many times.
MAX_CALLS = 2


async def submit_expense(app: AsyncPerennial, sub: ExpenseSubmission) -> SubmitResult:
    key = Once(f"expense:{sub.expense_id}", keep=timedelta(days=30))
    for _ in range(MAX_CALLS):
        match await app.start_keyed(expense_approval, sub, key=key):
            case Started(run=ref):
                return SubmitAccepted(run_id=ref.id.to_text(), replayed=False)
            case AlreadyStarted(run=ref):
                return SubmitAccepted(run_id=ref.id.to_text(), replayed=True)
            case KeyConflict(run=existing):
                return SubmitAccepted(run_id=existing.id.to_text(), replayed=True)
            case NotStarted(reason):
                return SubmitRefused(reason=f"{reason.code}: {reason.detail}")
            case MaybeKeyedStarted():
                continue  # the key makes the same call again safe
    return SubmitRefused(reason="the reply of the start was lost twice; try again later")


def _interpret_signal_sent(sent: SignalSent) -> DecisionResult:
    match sent.delivery:
        case SignalDelivery.DELIVERED | SignalDelivery.BUFFERED:
            return DecisionRecorded(run_id=sent.run_id.to_text(), already_recorded=False)
        case SignalDelivery.DUPLICATE:
            return DecisionRecorded(run_id=sent.run_id.to_text(), already_recorded=True)


def _refusal_for_signal(reason: Reason) -> DecisionRefused:
    match reason:
        case RunNotFound():
            return DecisionRefused(reason="expense run not found")
        case RunOfAnotherDefinition(found=found):
            return DecisionRefused(reason=f"wrong run type: {found.name}")
        case SignalRefusedWorkflowRunEnding():
            return DecisionRefused(reason="expense approval is already ending")
        case RunAlreadyEnded():
            return DecisionRefused(reason="expense approval already finished")
        case SignalDedupKeyConflict(first_sent_at=first_at):
            return DecisionRefused(
                reason=f"decision already locked at {first_at.isoformat()}; second click refused"
            )
        case SignalBufferFull():
            return DecisionRefused(reason="decision buffer full; try again later")
        case _:
            return DecisionRefused(reason=f"{reason.code}: {reason.detail}")


async def submit_manager_decision(
    app: AsyncPerennial,
    run_id_text: str,
    expense_id: str,
    *,
    kind: DecisionKind,
    manager_id: str,
    note: str,
) -> DecisionResult:
    match WorkflowRunId.parse(run_id_text):
        case Ok(run_id):
            ref = expense_approval.ref(run_id)
        case Err(error):
            return DecisionRefused(reason=f"invalid expense run id: {error.code.value}")

    payload = ManagerDecision(kind=kind, manager_id=manager_id, note=note)
    dedup = f"decision:{expense_id}"
    for _ in range(MAX_CALLS):
        match await app.signal(ref, payload, dedup_key=dedup):
            case Signaled(sent):
                return _interpret_signal_sent(sent)
            case NotSignaled(reason):
                return _refusal_for_signal(reason)
            case MaybeKeyedSignaled():
                continue  # the dedup key makes the same call again safe
    return DecisionRefused(reason="the reply of the decision was lost twice; try again later")
