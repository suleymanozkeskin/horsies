from datetime import timedelta

import perennial
from perennial import (
    PROCESS_LOSS_CODES,
    AsyncAttempt,
    Err,
    Execution,
    Ok,
    Queue,
    Retention,
    Retry,
    TaskResult,
)

from .clients import (
    CardDeclined,
    CardProcessorDown,
    ChargeCapturedOk,
    HoldAuthorized,
    HoldReleasedOk,
    get_card_gateway,
)
from .domain import (
    ChargeReceipt,
    HoldChargeRequest,
    HoldPlaceRequest,
    HoldReceipt,
    HoldReleaseRequest,
)

RENTAL_QUEUE = Queue("car_rental_deposits", priority=40)
RENTAL_CANCEL_GRACE = timedelta(seconds=20)


class CardProcessorDownError(perennial.Error, code="CARD_PROCESSOR_DOWN"):
    detail: str


class CardDeclinedError(perennial.Error, code="CARD_DECLINED"):
    reason: str


type CardPaymentError = CardProcessorDownError | CardDeclinedError

CARD_RETRY = Retry.exponential(
    max_attempts=6,
    base=timedelta(seconds=10),
    max_delay=timedelta(minutes=5),
    jitter_pct=15,
    on=(CardProcessorDownError, *PROCESS_LOSS_CODES),
)


@perennial.task(
    "place_deposit_hold",
    execution=Execution.SHARED,
    timeout=timedelta(seconds=30),
    queue=RENTAL_QUEUE,
    cancel_grace=RENTAL_CANCEL_GRACE,
    retry=CARD_RETRY,
    retention=Retention.days(180),
)
async def place_deposit_hold(
    attempt: AsyncAttempt,
    req: HoldPlaceRequest,
) -> TaskResult[HoldReceipt, CardPaymentError]:
    res = await get_card_gateway().place_hold(
        rental_id=req.rental_id,
        card_token=req.card_token,
        deposit_cents=req.deposit_cents,
        reference_id=req.reference_id,
        idempotency_key=attempt.operation_key,
    )
    match res:
        case HoldAuthorized(hold_id=hold_id):
            return Ok(HoldReceipt(hold_id=hold_id))
        case CardProcessorDown(detail=detail):
            return Err(CardProcessorDownError(detail=detail))
        case CardDeclined(reason=reason):
            return Err(CardDeclinedError(reason=reason))


@perennial.task(
    "release_deposit_hold",
    execution=Execution.SHARED,
    timeout=timedelta(seconds=30),
    queue=RENTAL_QUEUE,
    cancel_grace=RENTAL_CANCEL_GRACE,
    retry=CARD_RETRY,
    retention=Retention.days(180),
)
async def release_deposit_hold(
    attempt: AsyncAttempt,
    req: HoldReleaseRequest,
) -> TaskResult[str, CardProcessorDownError]:
    res = await get_card_gateway().release_hold(
        rental_id=req.rental_id,
        hold_id=req.hold_id,
        idempotency_key=attempt.operation_key,
    )
    match res:
        case HoldReleasedOk(release_ref=ref):
            return Ok(ref)
        case CardProcessorDown(detail=detail):
            return Err(CardProcessorDownError(detail=detail))


@perennial.task(
    "charge_late_fee",
    execution=Execution.SHARED,
    timeout=timedelta(seconds=30),
    queue=RENTAL_QUEUE,
    cancel_grace=RENTAL_CANCEL_GRACE,
    retry=CARD_RETRY,
    retention=Retention.days(180),
)
async def charge_late_fee(
    attempt: AsyncAttempt,
    req: HoldChargeRequest,
) -> TaskResult[ChargeReceipt, CardPaymentError]:
    res = await get_card_gateway().charge_card(
        rental_id=req.rental_id,
        hold_id=req.hold_id,
        amount_cents=req.amount_cents,
        idempotency_key=attempt.operation_key,
    )
    match res:
        case ChargeCapturedOk(charge_id=cid, amount_cents=amt):
            return Ok(ChargeReceipt(charge_id=cid, amount_cents=amt))
        case CardProcessorDown(detail=detail):
            return Err(CardProcessorDownError(detail=detail))
        case CardDeclined(reason=reason):
            return Err(CardDeclinedError(reason=reason))


@perennial.task(
    "charge_full_value",
    execution=Execution.SHARED,
    timeout=timedelta(seconds=30),
    queue=RENTAL_QUEUE,
    cancel_grace=RENTAL_CANCEL_GRACE,
    retry=CARD_RETRY,
    retention=Retention.days(180),
)
async def charge_full_value(
    attempt: AsyncAttempt,
    req: HoldChargeRequest,
) -> TaskResult[ChargeReceipt, CardPaymentError]:
    res = await get_card_gateway().charge_card(
        rental_id=req.rental_id,
        hold_id=req.hold_id,
        amount_cents=req.amount_cents,
        idempotency_key=attempt.operation_key,
    )
    match res:
        case ChargeCapturedOk(charge_id=cid, amount_cents=amt):
            return Ok(ChargeReceipt(charge_id=cid, amount_cents=amt))
        case CardProcessorDown(detail=detail):
            return Err(CardProcessorDownError(detail=detail))
        case CardDeclined(reason=reason):
            return Err(CardDeclinedError(reason=reason))
