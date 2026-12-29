from datetime import timedelta

import perennial
from perennial import (
    PROCESS_LOSS_CODES,
    AsyncAttempt,
    Definitions,
    Err,
    Execution,
    NoStopRequest,
    NotPublishedYet,
    NotRead,
    Ok,
    OnStopRequest,
    Published,
    PublishedValue,
    Queue,
    Retention,
    Retry,
    RunLimit,
    StopCause,
    StopRequested,
    TaskResult,
    WhenFull,
)

from .clients import (
    ReleaseEmailsQueued,
    ReleaseMailUnavailable,
    SeatAllocated,
    SeatStoreUnavailable,
    StaleLeaderRejected,
    TicketBackendDown,
    TicketInventorySoldOut,
    TicketIssued,
    get_ticketing_backend,
    write_seat_allocation,
)
from .domain import (
    ReleaseBatchInput,
    ReleaseBatchSummary,
    ReleaseProgress,
    TicketSaleInput,
    TicketSaleReceipt,
)

SALES_QUEUE = Queue("event_ticket_sales", priority=10)
LEADER_QUEUE = Queue("seat_release_leader", priority=20)

SALES_CANCEL_GRACE = timedelta(seconds=20)
LEADER_CANCEL_GRACE = timedelta(seconds=30)

SEAT_LEADER_LIMIT = RunLimit(
    "single_seat_release_leader",
    initial_max_open=1,
    when_full=WhenFull.REFUSE,
)
RELEASE_PROGRESS = PublishedValue("release_progress", ReleaseProgress)


class TicketBackendDownError(perennial.Error, code="TICKET_BACKEND_DOWN"):
    detail: str


class TicketSoldOutError(perennial.Error, code="TICKET_SOLD_OUT"):
    seat_section: str


class SeatStoreDownError(perennial.Error, code="SEAT_STORE_DOWN"):
    detail: str


class ReleaseMailDownError(perennial.Error, code="RELEASE_MAIL_DOWN"):
    detail: str


class StaleLeaderFencedError(perennial.Error, code="STALE_LEADER_FENCED"):
    sent_token: int
    current_leader_token: int


class LeaderClaimLostError(perennial.Error, code="LEADER_CLAIM_LOST"):
    detail: str


type LeaderError = SeatStoreDownError | ReleaseMailDownError | StaleLeaderFencedError | LeaderClaimLostError


SALES_RETRY = Retry.exponential(
    max_attempts=6,
    base=timedelta(seconds=2),
    max_delay=timedelta(minutes=1),
    jitter_pct=20,
    on=(TicketBackendDownError, *PROCESS_LOSS_CODES),
)

LEADER_RETRY = Retry.exponential(
    max_attempts=20,
    base=timedelta(seconds=3),
    max_delay=timedelta(seconds=30),
    jitter_pct=15,
    on=(SeatStoreDownError, ReleaseMailDownError, *PROCESS_LOSS_CODES),
)


@perennial.task(
    "fulfill_ticket_sale",
    execution=Execution.SHARED,
    timeout=timedelta(seconds=30),
    queue=SALES_QUEUE,
    cancel_grace=SALES_CANCEL_GRACE,
    retry=SALES_RETRY,
    retention=Retention.days(90),
)
async def fulfill_ticket_sale(
    attempt: AsyncAttempt,
    sale: TicketSaleInput,
) -> TaskResult[TicketSaleReceipt, TicketBackendDownError | TicketSoldOutError]:
    res = await get_ticketing_backend().issue_ticket(
        event_id=sale.event_id,
        sale_id=sale.sale_id,
        buyer_email=sale.buyer_email,
        seat_section=sale.seat_section,
        quantity=sale.quantity,
        idempotency_key=attempt.operation_key,
    )
    match res:
        case TicketIssued(confirmation_code=code):
            return Ok(TicketSaleReceipt(sale_id=sale.sale_id, confirmation_code=code))
        case TicketInventorySoldOut(seat_section=sec):
            return Err(TicketSoldOutError(seat_section=sec))
        case TicketBackendDown(detail=detail):
            return Err(TicketBackendDownError(detail=detail))


def _stop_error(attempt: AsyncAttempt) -> LeaderClaimLostError | SeatStoreDownError | None:
    """The error that ends the leader, if a stop request reached this attempt."""
    # `attempt.publish` gives no outcome, so a lost claim is not seen at a publish. The leader
    # reads it from the stop request (`CLAIM_LOST`) at the top of each seat; the fenced seat write guards the rest.
    match attempt.stop_request():
        case StopRequested(cause=StopCause.CLAIM_LOST):
            return LeaderClaimLostError(detail="leader lost claim; newer leader took over")
        case StopRequested():
            return SeatStoreDownError(detail="leader stopping cleanly on stop request")
        case NoStopRequest():
            return None


@perennial.task(
    "seat_and_release_leader",
    execution=Execution.ISOLATED,
    timeout=timedelta(minutes=10),
    queue=LEADER_QUEUE,
    cancel_grace=LEADER_CANCEL_GRACE,
    on_stop_request=OnStopRequest.LEAVE_TO_BODY,
    retry=LEADER_RETRY,
    retention=Retention.days(90),
    published=(RELEASE_PROGRESS,),
    run_limit=SEAT_LEADER_LIMIT,
)
async def seat_and_release_leader(
    attempt: AsyncAttempt,
    batch: ReleaseBatchInput,
) -> TaskResult[ReleaseBatchSummary, LeaderError]:
    match await attempt.read_published(RELEASE_PROGRESS):
        case Published(progress):
            start_index = progress.seats_written
        case NotPublishedYet():
            start_index = 0
        case NotRead(refused):
            return Err(SeatStoreDownError(detail=f"checkpoint read failed: {refused.code}"))

    for idx in range(start_index, len(batch.seat_codes)):
        stopped = _stop_error(attempt)
        if stopped is not None:
            return Err(stopped)

        wrote = await write_seat_allocation(
            event_id=batch.event_id,
            release_wave_id=batch.release_wave_id,
            seat_code=batch.seat_codes[idx],
            fencing_token=attempt.fencing_token,
        )
        match wrote:
            case SeatAllocated():
                pass
            case StaleLeaderRejected(sent_token=sent_tok, current_leader_token=cur_tok):
                return Err(StaleLeaderFencedError(sent_token=sent_tok, current_leader_token=cur_tok))
            case SeatStoreUnavailable(detail=detail):
                return Err(SeatStoreDownError(detail=detail))

        # No outcome: a failed progress write is recorded by Perennial, and the leader goes on.
        await attempt.publish(
            RELEASE_PROGRESS,
            ReleaseProgress(
                event_id=batch.event_id,
                release_wave_id=batch.release_wave_id,
                seats_written=idx + 1,
            ),
        )

    mailed = await get_ticketing_backend().send_release_emails(
        event_id=batch.event_id,
        release_wave_id=batch.release_wave_id,
        idempotency_key=attempt.operation_key,
    )
    match mailed:
        case ReleaseEmailsQueued(batch_id=batch_id):
            return Ok(
                ReleaseBatchSummary(
                    event_id=batch.event_id,
                    release_wave_id=batch.release_wave_id,
                    seats_written=len(batch.seat_codes),
                    email_batch_id=batch_id,
                )
            )
        case ReleaseMailUnavailable(detail=detail):
            return Err(ReleaseMailDownError(detail=detail))


DEFINITIONS = Definitions(tasks=(fulfill_ticket_sale, seat_and_release_leader))
