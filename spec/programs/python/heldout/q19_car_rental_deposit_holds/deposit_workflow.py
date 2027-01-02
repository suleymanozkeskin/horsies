from dataclasses import dataclass
from datetime import timedelta

import perennial
from perennial import (
    AsyncWorkflowContext,
    Completed,
    Definitions,
    Err,
    Execution,
    NotCompleted,
    Ok,
    Retention,
    Signal,
    SignalReceived,
    TimeReached,
    WorkflowResult,
)
from perennial.sets import RunEndReason

from .domain import (
    HoldChargeRequest,
    HoldPlaceRequest,
    HoldReleaseRequest,
    RentalHoldInput,
    RentalHoldOutcome,
    RentalHoldStatus,
)
from .tasks import (
    RENTAL_QUEUE,
    CardDeclinedError,
    CardProcessorDownError,
    charge_full_value,
    charge_late_fee,
    place_deposit_hold,
    release_deposit_hold,
)


class DepositHoldFailedError(perennial.Error, code="DEPOSIT_HOLD_FAILED"):
    rental_id: str
    stage: str
    reason: str


@perennial.signal("car_returned", buffer_limit=10)
@dataclass(frozen=True)
class CarReturned(Signal):
    station: str
    odometer_km: int


def stage_failure(rental_id: str, stage: str, reason: str) -> Err[DepositHoldFailedError]:
    return Err(DepositHoldFailedError(rental_id=rental_id, stage=stage, reason=reason))


def not_completed_reason(ended: RunEndReason) -> str:
    return f"{ended.code.value}: {ended.detail}"


@perennial.durable_function(
    "car_rental_deposit_hold",
    version=1,
    execution=Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(days=35)),
    queue=RENTAL_QUEUE,
    retention=Retention.days(180),
    signals=(CarReturned,),
)
async def car_rental_deposit_hold(
    ctx: AsyncWorkflowContext,
    inp: RentalHoldInput,
) -> WorkflowResult[RentalHoldOutcome, DepositHoldFailedError]:
    opened_at = await ctx.now()
    hold_ref_id = str(await ctx.new_id())
    opened_iso = opened_at.isoformat()

    placed = await ctx.run_step(
        place_deposit_hold,
        HoldPlaceRequest(
            rental_id=inp.rental_id,
            card_token=inp.card_token,
            deposit_cents=inp.deposit_cents,
            reference_id=hold_ref_id,
        ),
    )
    match placed:
        case Completed(hold_receipt):
            hold_id = hold_receipt.hold_id
        case CardProcessorDownError(detail=reason) | CardDeclinedError(reason=reason):
            return stage_failure(inp.rental_id, "place_hold", reason)
        case NotCompleted(ended):
            return stage_failure(inp.rental_id, "place_hold", not_completed_reason(ended))

    due_3_days = opened_at + timedelta(days=3)
    due_30_days = opened_at + timedelta(days=30)

    waited = await ctx.wait(CarReturned.arrival(), until=due_3_days)
    match waited:
        case SignalReceived(payload=returned):
            released = await ctx.run_step(
                release_deposit_hold,
                HoldReleaseRequest(
                    rental_id=inp.rental_id,
                    hold_id=hold_id,
                    station=returned.station,
                ),
            )
            match released:
                case Completed(release_ref):
                    return Ok(
                        RentalHoldOutcome(
                            rental_id=inp.rental_id,
                            status=RentalHoldStatus.HOLD_RELEASED,
                            opened_at_iso=opened_iso,
                            late_fee_charge_id=None,
                            final_reference=release_ref,
                        )
                    )
                case CardProcessorDownError(detail=detail):
                    return stage_failure(inp.rental_id, "release_hold", detail)
                case NotCompleted(ended):
                    return stage_failure(inp.rental_id, "release_hold", not_completed_reason(ended))
        case TimeReached(reached_at=late_at):
            late_res = await ctx.run_step(
                charge_late_fee,
                HoldChargeRequest(
                    rental_id=inp.rental_id,
                    hold_id=hold_id,
                    amount_cents=inp.late_fee_cents,
                    recorded_at_iso=late_at.isoformat(),
                ),
            )
            match late_res:
                case Completed(late_receipt):
                    late_charge_id = late_receipt.charge_id
                case CardProcessorDownError(detail=reason) | CardDeclinedError(reason=reason):
                    return stage_failure(inp.rental_id, "late_fee", reason)
                case NotCompleted(ended):
                    return stage_failure(inp.rental_id, "late_fee", not_completed_reason(ended))

            await ctx.sleep(due_30_days)
            at_day_30 = await ctx.now()
            full_res = await ctx.run_step(
                charge_full_value,
                HoldChargeRequest(
                    rental_id=inp.rental_id,
                    hold_id=hold_id,
                    amount_cents=inp.full_value_cents,
                    recorded_at_iso=at_day_30.isoformat(),
                ),
            )
            match full_res:
                case Completed(full_receipt):
                    return Ok(
                        RentalHoldOutcome(
                            rental_id=inp.rental_id,
                            status=RentalHoldStatus.FULL_VALUE_CHARGED,
                            opened_at_iso=opened_iso,
                            late_fee_charge_id=late_charge_id,
                            final_reference=full_receipt.charge_id,
                        )
                    )
                case CardProcessorDownError(detail=reason) | CardDeclinedError(reason=reason):
                    return stage_failure(inp.rental_id, "full_value", reason)
                case NotCompleted(ended):
                    return stage_failure(inp.rental_id, "full_value", not_completed_reason(ended))


DEFINITIONS = Definitions(
    tasks=(place_deposit_hold, release_deposit_hold, charge_late_fee, charge_full_value),
    workflows=(car_rental_deposit_hold,),
)
