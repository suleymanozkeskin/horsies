from datetime import timedelta

from perennial import (
    AsyncAttempt,
    Completed,
    DurableRunRef,
    Err,
    MaybeSignaled,
    MaybeStarted,
    NotSignaled,
    NotStarted,
    Ok,
    Signaled,
    Started,
    TaskResult,
    TestRuntime,
)

from .deposit_workflow import (
    DEFINITIONS,
    CarReturned,
    DepositHoldFailedError,
    car_rental_deposit_hold,
)
from .domain import (
    ChargeReceipt,
    HoldChargeRequest,
    HoldPlaceRequest,
    HoldReceipt,
    HoldReleaseRequest,
    RentalHoldInput,
    RentalHoldOutcome,
    RentalHoldStatus,
)
from .tasks import (
    CardPaymentError,
    CardProcessorDownError,
    charge_full_value,
    charge_late_fee,
    place_deposit_hold,
    release_deposit_hold,
)

type HoldRun = DurableRunRef[RentalHoldInput, RentalHoldOutcome, DepositHoldFailedError]

MAX_STEPS = 200
WAIT = timedelta(seconds=5)


def _sample_rental(rental_id: str) -> RentalHoldInput:
    return RentalHoldInput(
        rental_id=rental_id,
        customer_id="cust-101",
        card_token="tok-card-9",
        deposit_cents=50_000,
        late_fee_cents=15_000,
        full_value_cents=2_500_000,
    )


async def _open_runtime(test_db_url: str) -> TestRuntime:
    match await TestRuntime.create(DEFINITIONS, url=test_db_url):
        case Ok(rt):
            return rt
        case Err(refused):
            raise AssertionError(f"test runtime not created: {refused.code}: {refused.detail}")


async def _start_hold(rt: TestRuntime, rental: RentalHoldInput) -> HoldRun:
    match await rt.app.start(car_rental_deposit_hold, rental):
        case Started(run):
            return run
        case NotStarted(refused) | MaybeStarted(refused):
            raise AssertionError(f"start not confirmed: {refused.code}: {refused.detail}")


async def _run_idle(rt: TestRuntime) -> None:
    match await rt.run_until_idle(max_items=MAX_STEPS):
        case Ok():
            return
        case Err(refused):
            raise AssertionError(f"run_until_idle refused: {refused.code}: {refused.detail}")


async def _advance(rt: TestRuntime, by: timedelta) -> None:
    match await rt.clock.advance(by):
        case Ok():
            return
        case Err(refused):
            raise AssertionError(f"clock.advance refused: {refused.code}: {refused.detail}")


async def test_3_day_late_fee_and_30_day_full_charge(test_db_url: str) -> None:
    rt = await _open_runtime(test_db_url)
    events: list[str] = []

    async def fake_place(attempt: AsyncAttempt, req: HoldPlaceRequest) -> TaskResult[HoldReceipt, CardPaymentError]:
        events.append(f"place:{req.rental_id}")
        return Ok(HoldReceipt(hold_id=f"hold-{req.rental_id}"))

    async def fake_release(attempt: AsyncAttempt, req: HoldReleaseRequest) -> TaskResult[str, CardProcessorDownError]:
        events.append(f"release:{req.hold_id}")
        return Ok(f"rel-{req.hold_id}")

    async def fake_late(attempt: AsyncAttempt, req: HoldChargeRequest) -> TaskResult[ChargeReceipt, CardPaymentError]:
        events.append(f"late:{req.recorded_at_iso}")
        return Ok(ChargeReceipt(charge_id="chg-late-1", amount_cents=req.amount_cents))

    async def fake_full(attempt: AsyncAttempt, req: HoldChargeRequest) -> TaskResult[ChargeReceipt, CardPaymentError]:
        events.append(f"full:{req.recorded_at_iso}")
        return Ok(ChargeReceipt(charge_id="chg-full-1", amount_cents=req.amount_cents))

    async with rt:
        rt.with_body(place_deposit_hold, fake_place)
        rt.with_body(release_deposit_hold, fake_release)
        rt.with_body(charge_late_fee, fake_late)
        rt.with_body(charge_full_value, fake_full)

        run = await _start_hold(rt, _sample_rental("rent-30d"))
        await _run_idle(rt)
        assert len(events) == 1

        await _advance(rt, timedelta(days=3))
        await _run_idle(rt)
        assert len(events) == 2
        assert events[1].startswith("late:")

        await _advance(rt, timedelta(days=27))
        await _run_idle(rt)
        assert len(events) == 3
        assert events[2].startswith("full:")

        match await rt.app.wait(run, max_wait=WAIT):
            case Completed(result):
                assert result.status is RentalHoldStatus.FULL_VALUE_CHARGED
                assert result.late_fee_charge_id == "chg-late-1"
            case other:
                raise AssertionError(f"expected completed outcome, got {other}")


async def test_simultaneous_return_and_3_day_boundary(test_db_url: str) -> None:
    rt = await _open_runtime(test_db_url)
    released_calls: list[str] = []
    late_fee_calls: list[str] = []

    async def fake_place(attempt: AsyncAttempt, req: HoldPlaceRequest) -> TaskResult[HoldReceipt, CardPaymentError]:
        return Ok(HoldReceipt(hold_id=f"hold-{req.rental_id}"))

    async def fake_release(attempt: AsyncAttempt, req: HoldReleaseRequest) -> TaskResult[str, CardProcessorDownError]:
        released_calls.append(req.hold_id)
        return Ok(f"rel-{req.hold_id}")

    async def fake_late(attempt: AsyncAttempt, req: HoldChargeRequest) -> TaskResult[ChargeReceipt, CardPaymentError]:
        late_fee_calls.append(req.hold_id)
        return Ok(ChargeReceipt(charge_id="chg-late-race", amount_cents=req.amount_cents))

    async def fake_full(attempt: AsyncAttempt, req: HoldChargeRequest) -> TaskResult[ChargeReceipt, CardPaymentError]:
        return Ok(ChargeReceipt(charge_id="chg-full-race", amount_cents=req.amount_cents))

    async with rt:
        rt.with_body(place_deposit_hold, fake_place)
        rt.with_body(release_deposit_hold, fake_release)
        rt.with_body(charge_late_fee, fake_late)
        rt.with_body(charge_full_value, fake_full)

        run = await _start_hold(rt, _sample_rental("rent-race"))
        await _run_idle(rt)

        # Advance to the exact 3-day boundary and deliver the return signal before stepping.
        await _advance(rt, timedelta(days=3))
        match await rt.app.signal(run, CarReturned(station="SFO", odometer_km=42_100)):
            case Signaled():
                pass
            case NotSignaled(refused) | MaybeSignaled(refused):
                raise AssertionError(f"signal not confirmed: {refused.code}: {refused.detail}")

        await _run_idle(rt)
        if len(late_fee_calls) == 1:
            await _advance(rt, timedelta(days=27))
            await _run_idle(rt)

        assert (len(released_calls) + len(late_fee_calls)) == 1
