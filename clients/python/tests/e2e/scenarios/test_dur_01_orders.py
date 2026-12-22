# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario DUR-01 (durable): order fulfilment on live workers, a worker killed while one order sleeps and another ships."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Final

import pytest

import horsies
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import open_app, wait_until, when_range_open
from tests.e2e.scenarios.helpers_a import (
    RECOVERY_BOUND,
    STEP_BOUND,
    check_attempts_match_ledger,
    check_fresh_app_reads,
    live_worker_id,
    open_step_of_kind,
    step_numbers_of_kind,
    step_record_times,
    suspended_in_step_of_kind,
    wait_for_end,
    wait_for_open_step,
)
from tests.e2e.scenarios.programs.common import Mode
from tests.e2e.scenarios.programs.orders import (
    COOL_OFF,
    PAID_ORDER_WINDOW,
    PAYMENT_WINDOW,
    PaymentAck,
    PaymentConfirmed,
    PaymentExpired,
    OrderInput,
    Program,
    Shipment,
    ShippingFailed,
    program,
    ship_gate,
)

MODE_PARAMS: Final = [pytest.param(mode, id=mode.value) for mode in Mode]

ORDERS: Final = {
    'A': OrderInput(order_id='A', inventory_busy_once=True, carrier_rejects=False, payment_window=PAID_ORDER_WINDOW),
    'B': OrderInput(order_id='B', inventory_busy_once=False, carrier_rejects=True, payment_window=PAID_ORDER_WINDOW),
    'C': OrderInput(order_id='C', inventory_busy_once=False, carrier_rejects=False, payment_window=PAYMENT_WINDOW),
    'D': OrderInput(order_id='D', inventory_busy_once=False, carrier_rejects=False, payment_window=PAID_ORDER_WINDOW),
}
"""A ships after one InventoryBusy; B is rejected by the carrier; C never gets a payment; D's ship attempt is lost."""

# The specification of DUR-01, written out from the scenario (not read from the program under test).
EXPECTED_EFFECTS: Final = {
    'reserve': {'A', 'B', 'C', 'D'},
    'release': {'B', 'C', 'D'},
    'refund': {'B', 'D'},
    'ship': {'A'},
}
EXPECTED_BODY_STARTS: Final = {
    ('reserve', 'A'): 2, ('reserve', 'B'): 1, ('reserve', 'C'): 1, ('reserve', 'D'): 1,
    ('ship', 'A'): 1, ('ship', 'B'): 1, ('ship', 'D'): 1,
    ('release', 'B'): 1, ('release', 'C'): 1, ('release', 'D'): 1,
    ('refund', 'B'): 1, ('refund', 'D'): 1,
}


async def signal_payment(
    app: horsies.AsyncHorsies, prog: Program, run: horsies.AnyDurableRunRef, order_id: str
) -> horsies.SignalAwaitingReply[PaymentAck]:
    """Signal PaymentConfirmed once the order waits for it (so it is delivered, never buffered); give the reply handle."""
    await wait_for_open_step(app, run, horsies.StepKind.WAIT_FOR_FIRST, what=f'order {order_id} waiting for its payment')
    sent = await app.signal(run, PaymentConfirmed(payment_id=f'pay-{order_id}'), match_key=order_id)
    # guarantee: D01p
    assert isinstance(sent, horsies.Signaled), f'signal to {order_id}: {sent}'
    return sent.sent


async def read_ack(app: horsies.AsyncHorsies, handle: horsies.SignalAwaitingReply[PaymentAck], order_id: str) -> PaymentAck:
    replied = await app.wait_reply(handle, max_wait=STEP_BOUND)
    # guarantee: D21p
    assert isinstance(replied, horsies.Replied), f'order {order_id}: reply read {replied}'
    # guarantee: D22p
    assert isinstance(replied.value, PaymentAck), replied
    return replied.value


def lost_attempt_is_recovered(facts: inv.AttemptTuple, worker: horsies.WorkerId, subject: str) -> None:
    """crash_traceable: the one attempt ended ATTEMPT_LOST_WITH_WORKER, ended by recovery, on the killed worker."""
    # guarantee: D05p
    assert len(facts) == 1, f'{subject}: {len(facts)} attempts, expected one: {facts}'
    attempt = facts[0]
    # guarantee: R14p
    assert isinstance(attempt, horsies.AttemptEnded), f'{subject}: {attempt}'
    end = attempt.end
    # guarantee: D24p
    assert isinstance(end, horsies.AttemptEndedByHorsies), f'{subject}: {end}'
    # guarantee: D25p
    assert end.code is horsies.BuiltInCode.ATTEMPT_LOST_WITH_WORKER, f'{subject}: {end}'
    # guarantee: D36p
    assert end.ended_by is horsies.EndedBy.RECOVERY, f'{subject}: {end}'
    # guarantee: P8-2
    assert attempt.worker == worker, f'{subject}: lost on {attempt.worker}, the killed worker is {worker}'


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODE_PARAMS)
async def test_dur_01_orders_pay_cool_off_and_ship_through_a_kill_with_compensation(
    scenario: Scenario, mode: Mode
) -> None:
    prog = program(mode)
    locator = f'tests.e2e.scenarios.programs.orders:app_{mode.value}'
    first = scenario.workers.start(locator, name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        killed_worker = await live_worker_id(app, first.pid)
        runs: dict[str, Any] = {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
        for order_id, order in ORDERS.items():
            started = await when_range_open(lambda order=order: app.start(prog.process_order, order))
            # guarantee: RR4
            assert isinstance(started, horsies.Started), started
            runs[order_id] = started.run

        # D is paid first: its cool-off ends while A and B are paid, so the kill finds D's ship body at its gate
        # while A and B sleep.
        handles: dict[str, Any] = {'D': await signal_payment(app, prog, runs['D'], 'D')}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key

        async def d_ship_stands() -> bool | None:
            return True if any(s.key == 'D' for s in ledger.body_starts(scenario.url, 'ship')) else None

        await wait_until(d_ship_stands, bound=STEP_BOUND + COOL_OFF, what="D's ship body at its gate")
        for order_id in ('A', 'B'):
            handles[order_id] = await signal_payment(app, prog, runs[order_id], order_id)

        async def cooling_off() -> bool | None:
            for order_id in ('A', 'B'):
                if not await suspended_in_step_of_kind(app, runs[order_id], horsies.StepKind.SLEEP):
                    return None
            return True

        await wait_until(cooling_off, bound=STEP_BOUND, what='A and B asleep in their cool-off')
        a_wake_ups = inv.events_of(await inv.history(app, runs['A']), horsies.WakeUpEndedEvent)
        assert a_wake_ups and a_wake_ups[-1].ended_how is horsies.WakeUpEndCode.SUSPENDED, a_wake_ups
        assert a_wake_ups[-1].ended_at <= datetime.now(timezone.utc), a_wake_ups[-1]
        killed_pids = {p.pid for p in first.descendants()} | {first.pid}
        kill_time = datetime.now(timezone.utc)
        first.kill_tree()
        ship_starts_at_kill = ledger.body_starts(scenario.url, 'ship')
        assert [s.key for s in ship_starts_at_kill] == ['D'], (
            f'only the ship body of D may have started at the kill (the cool-off of A or B ended before it): {ship_starts_at_kill}'
        )
        assert ship_starts_at_kill[0].pid in killed_pids

        second = scenario.workers.start(locator, name='w2')
        replacement_started_at = datetime.now(timezone.utc)
        await live_worker_id(app, second.pid)
        for order_id in ORDERS:
            ledger.open_gate(scenario.url, ship_gate(order_id))  # D's gate opens too: its attempt is gone, no body starts

        ends = {order_id: await wait_for_end(app, run, bound=RECOVERY_BOUND) for order_id, run in runs.items()}

        # The outcomes, from the scenario's specification.
        assert ends['A'] == horsies.Completed(Shipment(order_id='A')), ends['A']
        assert ends['B'] == ShippingFailed(order_id='B'), ends['B']
        assert ends['C'] == PaymentExpired(order_id='C'), ends['C']
        lost = ends['D']
        assert isinstance(lost, horsies.NotCompleted) and isinstance(lost.reason, horsies.FailedOutcomeReturned), lost
        assert lost.reason.code is horsies.BuiltInCode.FAILED_OUTCOME_RETURNED, lost
        assert lost.reason.detail is not None and 'ATTEMPT_LOST_WITH_WORKER' in lost.reason.detail, lost.reason.detail

        # outcome_everywhere: wait, state, history end event, the step of each run, and a fresh app.
        expected_kinds = {
            'A': horsies.RunEndKind.COMPLETED, 'B': horsies.RunEndKind.FAILED, 'C': horsies.RunEndKind.FAILED,
            'D': horsies.RunEndKind.FAILED,
        }
        for order_id, run in runs.items():
            await inv.check_workflow_end(app, run, expected_kinds[order_id], ends[order_id])
        await check_fresh_app_reads(prog.definitions, scenario.url, [(runs[o], ends[o]) for o in ORDERS])

        # The step runs of each order, by position in the program: reserve, then ship, then the compensations.
        task_runs: dict[tuple[str, str], Any] = {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
        task_steps: dict[str, list[int]] = {}
        for order_id, run in runs.items():
            task_steps[order_id] = await step_numbers_of_kind(app, run, horsies.StepKind.TASK)
        assert [len(task_steps[o]) for o in ORDERS] == [2, 4, 2, 4], task_steps  # A: reserve, ship; B: + release, refund
        # A: reserve, ship. B: reserve, ship, release, refund. C: reserve, release. D: reserve, ship, release, refund.
        layout = {
            'A': (('reserve', prog.reserve_stock), ('ship', prog.ship_order)),
            'B': (('reserve', prog.reserve_stock), ('ship', prog.ship_order), ('release', prog.release_stock), ('refund', prog.refund_payment)),
            'C': (('reserve', prog.reserve_stock), ('release', prog.release_stock)),
            'D': (('reserve', prog.reserve_stock), ('ship', prog.ship_order), ('release', prog.release_stock), ('refund', prog.refund_payment)),
        }
        for order_id, steps in layout.items():
            assert len(task_steps[order_id]) == len(steps), (order_id, task_steps[order_id])
            for number, (body, definition) in zip(task_steps[order_id], steps, strict=True):
                made = await inv.step_run_id(app, runs[order_id], number, definition)
                assert made is not None, f'{order_id} step {number} ({body}) made no run'
                task_runs[(body, order_id)] = definition.ref(made)

        # effects_once, bodies_bounded, history_matches_effects, no_overlap.
        inv.check_effects_once(scenario.url, EXPECTED_EFFECTS)
        inv.check_body_starts(scenario.url, EXPECTED_BODY_STARTS)
        await check_attempts_match_ledger(app, scenario.url, task_runs)
        reserve_attempts = {o: await inv.attempts(app, r) for (b, o), r in task_runs.items() if b == 'reserve'}
        ship_attempts = {o: await inv.attempts(app, r) for (b, o), r in task_runs.items() if b == 'ship'}
        inv.check_tokens_grow(scenario.url, 'reserve', attempts_by_key=reserve_attempts)
        inv.check_tokens_grow(scenario.url, 'ship', attempts_by_key=ship_attempts)
        for order_id, steps in layout.items():
            for number, (body, definition) in zip(task_steps[order_id], steps, strict=True):
                await inv.check_completed_iff_effect(
                    app, scenario.url, runs[order_id], number, definition, effect=body, key=order_id
                )

        # crash_traceable: D's ship attempt; no wake-up end names another worker than the killed one.
        lost_attempt_is_recovered(await inv.attempts(app, task_runs[('ship', 'D')]), killed_worker, 'ship D')
        step = await app.step(runs['D'], task_steps['D'][1], prog.ship_order)
        assert isinstance(step, horsies.Found), step
        cause = step.value.outcome
        assert isinstance(cause, horsies.NotCompleted) and isinstance(cause.reason, horsies.SystemFailure), cause
        assert cause.reason.code is horsies.BuiltInCode.ATTEMPT_LOST_WITH_WORKER, cause
        lost_wake_ups = {order_id: await inv.check_lost_wake_ups(app, run, killed_worker, require_loss=False) for order_id, run in runs.items()}
        assert lost_wake_ups['A'] == 0, (
            f"A's wake-up ended SUSPENDED before the kill (no seat held), so no wake-up of A reads WORKER_LOST: {lost_wake_ups}"
        )

        # A: reserve attempt 1 ended by the declared error INVENTORY_BUSY, attempt 2 completed.
        reserve_a = await inv.attempts(app, task_runs[('reserve', 'A')])
        assert len(reserve_a) == 2, reserve_a
        first_attempt, second_attempt = reserve_a
        assert isinstance(first_attempt, horsies.AttemptEnded) and isinstance(first_attempt.end, horsies.AttemptFailed), first_attempt
        assert first_attempt.end.error.code == 'INVENTORY_BUSY', first_attempt
        assert isinstance(second_attempt, horsies.AttemptEnded) and isinstance(second_attempt.end, horsies.AttemptCompleted), second_attempt

        # A: the cool-off is one SLEEP step that ran at least COOL_OFF, and it ended after the recovery of the worker.
        records = await step_record_times(app, runs['A'], horsies.StepKind.SLEEP)
        started_at = [at for at, state in records if state is horsies.StepStateCode.STARTED]
        succeeded_at = [at for at, state in records if state is horsies.StepStateCode.SUCCEEDED]
        assert len(started_at) == 1 and len(succeeded_at) == 1, records
        assert succeeded_at[0] - started_at[0] >= COOL_OFF, f'A slept {succeeded_at[0] - started_at[0]}, the cool-off is {COOL_OFF}'
        assert succeeded_at[0] >= kill_time, (succeeded_at[0], kill_time)
        assert succeeded_at[0] >= replacement_started_at, (succeeded_at[0], replacement_started_at)
        assert not await open_step_of_kind(app, runs['A'], horsies.StepKind.SLEEP)

        # signals_once, and the reply of each paid order (the ack carries a time between the signal and the end).
        for order_id in ('A', 'B', 'D'):
            await inv.check_signals_once(app, runs[order_id], [(horsies.SignalDelivery.DELIVERED, inv.SignalResolution.CONSUMED)])
            ack = await read_ack(app, handles[order_id], order_id)
            events = await inv.history(app, runs[order_id])
            accepted_at = next(at for at, e in events if isinstance(e, horsies.SignalAcceptedEvent))
            ended_at = next(at for at, e in events if isinstance(e, horsies.WorkflowRunEndedEvent))
            assert accepted_at <= ack.recorded_at <= ended_at, (order_id, accepted_at, ack, ended_at)
            assert len(inv.events_of(events, horsies.SignalConsumedEvent)) == 1, events
            assert inv.events_of(events, horsies.SignalNotConsumedAtEndEvent) == [], events
        await inv.check_signals_once(app, runs['C'], [])

        # lineage and no_stuck_run.
        for run in runs.values():
            await inv.check_origin(app, run, horsies.SentByCaller())
        for (body, order_id), task_run in task_runs.items():
            state = await app.state(task_run)
            assert isinstance(state, horsies.Found), state
            number = task_steps[order_id][[b for b, _ in layout[order_id]].index(body)]
            assert state.value.origin == horsies.SentByRun(run=runs[order_id].id, step=number), (body, order_id, state.value.origin)
        await inv.check_no_stuck_run(app)
