from dataclasses import dataclass

import perennial
from perennial import (
    AnyWorkflowRunRef,
    AsyncPerennial,
    MaybeKeyedSignaled,
    NotSignaled,
    Signal,
    Signaled,
)

# A lost reply of a signal with a dedup key is repaired by the same call again. This bounds the tries.
SAME_CALL_TRIES = 3


@perennial.signal("quarantine_ticket_opened", buffer_limit=500)
@dataclass(frozen=True)
class QuarantineTicketOpened(Signal):
    ticket_id: str
    quarantined_run_id: str
    reason_code: str
    detail: str


@dataclass(frozen=True)
class EscalationTold:
    """The escalation case has the signal."""


@dataclass(frozen=True)
class EscalationNotTold:
    """The signal was refused: the escalation case does not have it."""

    code: str


@dataclass(frozen=True)
class EscalationMaybeTold:
    """The reply was lost on every try: the escalation case may have the signal."""


type EscalationNotice = EscalationTold | EscalationNotTold | EscalationMaybeTold


async def notify_escalation_case(
    app: AsyncPerennial,
    escalation_ref: AnyWorkflowRunRef,
    payload: QuarantineTicketOpened,
    *,
    dedup_key: str,
) -> EscalationNotice:
    for _ in range(SAME_CALL_TRIES):
        match await app.signal(escalation_ref, payload, dedup_key=dedup_key):
            case Signaled():
                return EscalationTold()  # delivered, buffered or a duplicate of an earlier send: the case has the signal
            case NotSignaled(refused):
                return EscalationNotTold(code=refused.code.value)
            case MaybeKeyedSignaled():
                continue  # the dedup key makes the same call again safe
    return EscalationMaybeTold()
