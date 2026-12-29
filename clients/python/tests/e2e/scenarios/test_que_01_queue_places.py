"""Scenario QUE-01, the places of a capped queue and the queue of a wake-up: a claimed run, a stopping run and an open wake-up
each keep a place of their queue, and a wake-up waits on the queue that its function declares."""

from __future__ import annotations

from datetime import timedelta
from typing import Final

import pytest

import perennial
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import live_worker_id, open_app, wait_until, when_range_open
from tests.e2e.scenarios.helpers_a import describe_run, last_wake_up_suspended
from tests.e2e.scenarios.helpers_g import pass_database_time, pids_of
from tests.e2e.scenarios.helpers_j import attempts_of_run
from tests.e2e.scenarios.mix import STEP_BOUND, send_task, start_run, wait_body_starts
from tests.e2e.scenarios.programs.queue_places import (
    CAP,
    EAST,
    STAY_AWAKE_GATE,
    WEST,
    Go,
    Placed,
    PlaceIn,
    Program,
    awake_step_keys,
    hold_gate,
    program,
)

LOCATOR: Final = 'tests.e2e.scenarios.programs.queue_places'
PAUSE_HELD_FOR: Final = timedelta(seconds=2)
"""How long a signalled run must stay open on its paused queue. A wake-up that no pause holds has ended 0.03 to 0.05 s after
the signal (Python client, 16 cores, three test processes at once)."""

RUNNING: Final = perennial.TaskRunStateCode.RUNNING
CLAIMED: Final = perennial.TaskRunStateCode.CLAIMED
WAITING: Final = perennial.TaskRunStateCode.WAITING
CANCELLING: Final = perennial.TaskRunStateCode.CANCELLING


async def open_code(app: perennial.AsyncPerennial, run: perennial.AnyTaskRunRef) -> perennial.TaskRunStateCode:
    """The state of a task run that has not ended."""
    found = await app.state(run)
    assert isinstance(found, perennial.Found), found
    status = found.value.state
    assert isinstance(status, perennial.TaskRunOpen), f'{run.id} ended: {status}'
    return status.code


async def let_a_claim_pass_over_the_capped_queue(app: perennial.AsyncPerennial, prog: Program) -> None:
    """Send a run to the queue that is claimed after the capped one, and wait for its end: then a claim that began after this
    send has passed over the runs that wait on the capped queue."""
    control = await send_task(app, prog.after_capped, PlaceIn(key='control'))
    end = await app.wait(control, max_wait=STEP_BOUND)
    assert end == perennial.Completed(Placed(key='control')), end


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_que_01_a_run_claimed_ahead_of_a_busy_seat_keeps_a_place_of_its_queue(scenario: Scenario) -> None:
    prog = program()
    first = scenario.workers.start(f'{LOCATOR}:app_claims_ahead', name='w1')
    keys = ('a', 'b', 'c')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, first.pid)
        items = [perennial.SendItem(PlaceIn(key=key)) for key in keys]
        batch = await when_range_open(lambda: app.send_batch(prog.hold_place, items))
        assert isinstance(batch, perennial.BatchSent), batch
        runs = {key: answer.run for key, answer in zip(keys, batch.answers, strict=True)}

        async def one_begun_and_one_claimed() -> dict[str, perennial.TaskRunStateCode] | None:
            codes = {key: await open_code(app, run) for key, run in runs.items()}
            return codes if set(codes.values()) >= {RUNNING, CLAIMED} else None

        before = await wait_until(one_begun_and_one_claimed, bound=STEP_BOUND, what='one run begun and one claimed ahead')
        assert sorted(before.values(), key=str) == [CLAIMED, RUNNING, WAITING], before
        (claimed,) = [runs[key] for key, code in before.items() if code is CLAIMED]
        (attempt,) = await inv.attempts(app, claimed)
        assert isinstance(attempt, perennial.AttemptOpen) and attempt.began_at is None, attempt

        # One run holds a seat and one is only claimed. The second worker has free seats: the cap of two leaves no place.
        second = scenario.workers.start(f'{LOCATOR}:app_free_task_seats', name='w2')
        await live_worker_id(app, second.pid)
        await let_a_claim_pass_over_the_capped_queue(app, prog)
        (control_start,) = ledger.body_starts(scenario.url, 'after_capped')
        assert control_start.pid in pids_of(second), f'the second worker did not claim: {control_start}'
        after = {key: await open_code(app, run) for key, run in runs.items()}
        # guarantee: C5
        assert after == before, f'a claimed run gave no place of the cap of {CAP}: {before}, then {after}'
        assert len(ledger.body_starts(scenario.url, 'hold_place')) == 1, ledger.body_starts(scenario.url, 'hold_place')

        for key in keys:
            ledger.open_gate(scenario.url, hold_gate(key))
        for key, run in runs.items():
            assert await app.wait(run, max_wait=STEP_BOUND) == perennial.Completed(Placed(key=key)), key
        inv.check_effects_once(scenario.url, {'hold_place': set(keys), 'after_capped': {'control'}})


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_que_01_a_stopping_run_keeps_its_place_of_the_queue_until_it_ends(scenario: Scenario) -> None:
    prog = program()
    worker = scenario.workers.start(f'{LOCATOR}:app_free_task_seats', name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)
        stopping = await send_task(app, prog.hold_place, PlaceIn(key='stopping'))
        running = await send_task(app, prog.hold_place, PlaceIn(key='running'))
        for key in ('stopping', 'running'):
            await wait_body_starts(scenario.url, 'hold_place', key, 1)
        waiting = await send_task(app, prog.hold_place, PlaceIn(key='waiting'))
        cancelled = await app.cancel(stopping, scope=perennial.CancelScope.STOP_IF_RUNNING, reason='scenario')
        assert isinstance(cancelled, perennial.Applied), cancelled
        await let_a_claim_pass_over_the_capped_queue(app, prog)
        codes = [await open_code(app, run) for run in (stopping, running, waiting)]
        assert codes[:2] == [CANCELLING, RUNNING], codes
        # guarantee: C5
        assert codes[2] is WAITING, f'the stopping run gave back its place of the cap of {CAP} before its end: {codes}'

        ledger.open_gate(scenario.url, hold_gate('stopping'))
        await wait_body_starts(scenario.url, 'hold_place', 'waiting', 1)
        (stopped,) = await attempts_of_run(app, stopping)
        assert isinstance(stopped.end, perennial.AttemptCancelled), stopped
        for key, run in (('running', running), ('waiting', waiting)):
            ledger.open_gate(scenario.url, hold_gate(key))
            assert await app.wait(run, max_wait=STEP_BOUND) == perennial.Completed(Placed(key=key)), key
        (admitted,) = await attempts_of_run(app, waiting)
        # guarantee: C5
        assert admitted.claimed_at >= stopped.end.ended_at, f'claimed before the end of the stopping run: {admitted}, {stopped}'


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_que_01_an_open_wake_up_keeps_a_place_of_its_queue(scenario: Scenario) -> None:
    prog = program()
    worker = scenario.workers.start(f'{LOCATOR}:app_free_task_seats', name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)
        run = await start_run(app, prog.hold_a_place_awake, PlaceIn(key='awake'))
        await wait_body_starts(scenario.url, 'stay_awake', 'awake', 1)

        async def steps_begun() -> list[str]:
            return [start.key for start in ledger.body_starts(scenario.url, 'hold_place')]

        async def a_step_begun() -> bool | None:
            return True if await steps_begun() else None

        await wait_until(a_step_begun, bound=STEP_BOUND, what='a step on the place that the wake-up leaves')
        await let_a_claim_pass_over_the_capped_queue(app, prog)
        begun = await steps_begun()
        # guarantee: D62p
        assert len(begun) == CAP - 1, f'the open wake-up has no place of the cap of {CAP}: steps {begun} began beside it'

        # The wake-up ends its inline step, waits for its steps and suspends: its place goes to the second step.
        ledger.open_gate(scenario.url, STAY_AWAKE_GATE)
        for key in awake_step_keys('awake'):
            await wait_body_starts(scenario.url, 'hold_place', key, 1)
        suspended = inv.events_of(await inv.history(app, run), perennial.WakeUpEndedEvent)
        assert [wake_up.ended_how for wake_up in suspended] == [perennial.WakeUpEndCode.SUSPENDED], suspended
        second_start = ledger.body_starts(scenario.url, 'hold_place')[1]
        assert second_start.started_at >= suspended[0].ended_at, f'{second_start}, {suspended}'
        for key in awake_step_keys('awake'):
            ledger.open_gate(scenario.url, hold_gate(key))
        end = await app.wait(run, max_wait=STEP_BOUND)
        assert end == perennial.Completed(Placed(key='awake')), f'{end}: {await describe_run(app, run)}'
        await inv.check_workflow_end(app, run, perennial.RunEndKind.COMPLETED, end)
        await inv.check_no_stuck_run(app)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_que_01_a_wake_up_waits_on_the_queue_that_its_function_declares(scenario: Scenario) -> None:
    prog = program()
    worker = scenario.workers.start(f'{LOCATOR}:app_free_task_seats', name='w1')
    waiters = {EAST.name: prog.wait_on_east, WEST.name: prog.wait_on_west}
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)
        for paused, served in ((EAST.name, WEST.name), (WEST.name, EAST.name)):
            held = await start_run(app, waiters[paused], PlaceIn(key=paused))
            free = await start_run(app, waiters[served], PlaceIn(key=served))

            async def both_suspended(
                pair: tuple[perennial.AnyWorkflowRunRef, perennial.AnyWorkflowRunRef] = (held, free),
            ) -> bool | None:
                return True if all([await last_wake_up_suspended(app, run) for run in pair]) else None

            await wait_until(both_suspended, bound=STEP_BOUND, what='both runs suspended in their wait')
            pause = await app.queues.pause(paused, reason='scenario')
            assert isinstance(pause, perennial.Applied), pause
            for run in (held, free):
                signaled = await app.signal(run, Go(note='go'))
                assert isinstance(signaled, perennial.Signaled), signaled
            free_end = await app.wait(free, max_wait=STEP_BOUND)
            assert free_end == perennial.Completed(Placed(key=served)), f'{free_end}: {await describe_run(app, free)}'
            await pass_database_time(app, PAUSE_HELD_FOR, f'{paused} paused')
            wake_ups = inv.events_of(await inv.history(app, held), perennial.WakeUpEndedEvent)
            # guarantee: D62p
            assert len(wake_ups) == 1, f'a wake-up of the run on the paused queue {paused} ran: {wake_ups}'
            resume = await app.queues.resume(paused, reason='scenario')
            assert isinstance(resume, perennial.Applied), resume
            held_end = await app.wait(held, max_wait=STEP_BOUND)
            assert held_end == perennial.Completed(Placed(key=paused)), f'{held_end}: {await describe_run(app, held)}'
        await inv.check_no_stuck_run(app)
