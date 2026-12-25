from dataclasses import dataclass

import horsies
from horsies import (
    AnyWorkflowRunRef,
    AsyncHorsies,
    MaybeKeyedSignaled,
    NotSignaled,
    Signal,
    Signaled,
)

# A lost reply of a signal with a dedup key is repaired by the same call again. This bounds the tries.
SAME_CALL_TRIES = 3


@horsies.signal("quarantine_ticket_opened", buffer_limit=500)
@dataclass(frozen=True)
class QuarantineTicketOpened(Signal):
    ticket_id: str
    quarantined_run_id: str
    reason_code: str
    detail: str


async def notify_escalation_case(
    app: AsyncHorsies,
    escalation_ref: AnyWorkflowRunRef,
    payload: QuarantineTicketOpened,
    *,
    dedup_key: str,
) -> bool:
    for _ in range(SAME_CALL_TRIES):
        match await app.signal(escalation_ref, payload, dedup_key=dedup_key):
            case Signaled():
                return True  # delivered, buffered or a duplicate of an earlier send: the case has the signal
            case NotSignaled():
                return False
            case MaybeKeyedSignaled():
                continue  # the dedup key makes the same call again safe
    return False
