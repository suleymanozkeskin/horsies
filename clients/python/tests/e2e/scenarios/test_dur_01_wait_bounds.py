"""Scenario DUR-01 (durable): a wait for an event outside its run returns at its `until` bound when nothing comes: on a
worker that other work wakes, on an idle one, and on one whose wake-ups linger for longer. There the deadline of the run
holds too."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import timedelta
from typing import Final

import pytest

import perennial
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import open_app, wait_for_workers, wait_until
from tests.e2e.scenarios.helpers_a import STEP_BOUND
from tests.e2e.scenarios.helpers_f import change_times, sent_ref, start_workflow, wait_end
from tests.e2e.scenarios.helpers_g import database_time
from tests.e2e.scenarios.programs.common import Mode
from tests.e2e.scenarios.programs.gated import Label
from tests.e2e.scenarios.programs.wait_bounds import (
    COURIER_GATE,
    POSITION,
    SHORT_BOUND,
    Awaited,
    Call,
    DeskIn,
    DeskOut,
    program,
    tick,
)

MODE_PARAMS: Final = [pytest.param(mode, id=mode.value) for mode in Mode]

BOUNDED_WAIT_STEP: Final = {Awaited.SIGNAL: 1, Awaited.END_REQUEST: 2, Awaited.PUBLISHED_VALUE: 2}
"""The step of the wait with the short bound: the end request desk opens `stand` before it, the published value desk
sends the courier before it."""
SECOND_ANSWER: Final = {
    Awaited.SIGNAL: 'CALL at last', Awaited.END_REQUEST: 'END_REQUESTED', Awaited.PUBLISHED_VALUE: 'CALL at last',
}
"""What each desk gets when its event comes: the answer of its second wait."""
CLAIM_AND_REPLAY: Final = timedelta(seconds=2)
"""The time allowed from a due time to its effect when something wakes the claim loop of the worker at that time: the claim
of the wake-up, its begin and the replay of the body. Measured from the bound to the end of the wait, with a task sent at
each read: at most 0.27 s in nine waits (three modes) on 16 cores at a load of about 40, three test processes at a time.
The limit is seven times that, for a slower machine, and below one claim poll."""
LATEST_RETURN: Final = SHORT_BOUND + CLAIM_AND_REPLAY
"""The latest end of a wait with the short bound, after its call."""
CLAIM_POLL_INTERVAL: Final = timedelta(seconds=5)
"""The longest time between two claim passes of a worker that nothing wakes (`CLAIM_POLL_INTERVAL` of
`core/worker/src/worker/config.rs`). A time that comes sends no notice."""
RUN_DEADLINE: Final = timedelta(seconds=6)
"""A run deadline after `LATEST_RETURN`: the desk is in its second wait by then, whose own bound is far away, so only the
deadline makes the run due. It is far below the long linger time (20 s)."""


async def bounded_wait(app: perennial.AsyncPerennial, desk: perennial.AnyWorkflowRunRef, awaited: Awaited) -> perennial.StepFacts | None:
    """The facts of the desk's wait with the short bound; `None` before the desk called it."""
    return next((step for step in await inv.steps(app, desk) if step.number == BOUNDED_WAIT_STEP[awaited]), None)


async def ring_until_the_waits_return(
    app: perennial.AsyncPerennial, desks: Mapping[Awaited, perennial.AnyWorkflowRunRef]
) -> dict[Awaited, perennial.StepFacts | None]:
    """The facts of the short wait of each desk, once each has ended or has not ended by `LATEST_RETURN`.

    Each read sends a task. Its notice starts a claim pass of the worker at once, so a wake-up that is due before its bound
    also runs before it, and one that is due at its bound runs right after it."""

    async def read() -> dict[Awaited, perennial.StepFacts | None] | None:
        sent = await app.send(tick, Label(label='tick'))
        assert isinstance(sent, perennial.Sent), sent
        now = await database_time(app)
        waits = {awaited: await bounded_wait(app, desk, awaited) for awaited, desk in desks.items()}
        settled = all(
            wait is not None and (isinstance(wait, perennial.StepEnded) or now > wait.recorded_at + LATEST_RETURN)
            for wait in waits.values()
        )
        return waits if settled else None

    return await wait_until(read, bound=STEP_BOUND, what='the short wait of every desk')


async def returned_wait(app: perennial.AsyncPerennial, desk: perennial.AnyWorkflowRunRef, awaited: Awaited) -> perennial.StepFacts | None:
    """The facts of the desk's wait with the short bound once it ended, or those that it has after `STEP_BOUND`."""

    async def read() -> perennial.StepEnded | None:
        wait = await bounded_wait(app, desk, awaited)
        return wait if isinstance(wait, perennial.StepEnded) else None

    try:
        return await wait_until(read, bound=STEP_BOUND, what=f'the bounded wait of the {awaited.value} desk ended')
    except AssertionError:
        return await bounded_wait(app, desk, awaited)


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODE_PARAMS)
async def test_dur_01_waits_for_events_outside_the_run_return_at_their_until_bound(scenario: Scenario, mode: Mode) -> None:
    prog = program(mode)
    scenario.workers.start(f'tests.e2e.scenarios.programs.wait_bounds:app_{mode.value}', name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await wait_for_workers(app, 1)
        desks = {awaited: await start_workflow(app, prog.desk, DeskIn(awaited=awaited)) for awaited in Awaited}

        waits = await ring_until_the_waits_return(app, desks)
        for awaited, wait in waits.items():
            # guarantee: P8-2
            assert isinstance(wait, perennial.StepEnded), f'the {awaited.value} wait did not return at its bound: {wait}'
            took = wait.ended_at - wait.recorded_at
            # guarantee: P8-2
            assert SHORT_BOUND <= took <= LATEST_RETURN, (
                f'the {awaited.value} wait with the bound {SHORT_BOUND} returned after {took}'
            )

        # Nothing came up to here, so only the bounds ended the waits: no signal, no end request, no position, and the open
        # step of the end request desk still stands at its gate.
        signal_events = await inv.history(app, desks[Awaited.SIGNAL])
        assert inv.events_of(signal_events, perennial.SignalAcceptedEvent) == [], signal_events
        end_request_events = await inv.history(app, desks[Awaited.END_REQUEST])
        assert inv.events_of(end_request_events, perennial.EndRequestedEvent) == [], end_request_events
        stand = await app.step(desks[Awaited.END_REQUEST], 1, prog.stand)
        assert isinstance(stand, perennial.Found) and isinstance(stand.value.facts, perennial.StepOpen), stand
        courier = await sent_ref(app, desks[Awaited.PUBLISHED_VALUE], 1, prog.courier)
        assert await app.published(courier, POSITION) == perennial.NotPublishedYet()

        # The second waits get their events; the courier goes on, so that no run stays open.
        for awaited in (Awaited.SIGNAL, Awaited.PUBLISHED_VALUE):
            called = await app.signal(desks[awaited], Call(note='at last'))
            assert isinstance(called, perennial.Signaled), called
        requested = await app.request_end(desks[Awaited.END_REQUEST], window=STEP_BOUND, reason='the desk closes')
        assert isinstance(requested, perennial.EndRequestRecorded), requested
        ledger.open_gate(scenario.url, COURIER_GATE)
        for awaited, desk in desks.items():
            end = await wait_end(app, desk)
            expected = DeskOut(awaited=awaited, first_wait='TIME_REACHED', second_wait=SECOND_ANSWER[awaited])
            # guarantee: P8-2
            assert end == perennial.Completed(expected), f'{awaited.value}: {end}'
        await wait_end(app, courier)
        await inv.check_no_stuck_run(app)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_dur_01_an_idle_worker_finds_a_due_wait_with_its_own_poll(scenario: Scenario) -> None:
    """One suspended desk and nothing else: no send and no end wakes the claim loop at the bound, only its poll does."""
    prog = program(Mode.SHARED_ASYNC)
    scenario.workers.start('tests.e2e.scenarios.programs.wait_bounds:app_shared_async', name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await wait_for_workers(app, 1)
        desk = await start_workflow(app, prog.desk, DeskIn(awaited=Awaited.SIGNAL))
        wait = await returned_wait(app, desk, Awaited.SIGNAL)
        assert isinstance(wait, perennial.StepEnded), f'the wait of the idle worker did not return: {wait}'
        took = wait.ended_at - wait.recorded_at
        # guarantee: P8-2
        assert SHORT_BOUND <= took <= LATEST_RETURN + CLAIM_POLL_INTERVAL, (
            f'the idle worker answered the wait with the bound {SHORT_BOUND} after {took}'
        )


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_dur_01_a_wait_with_an_open_step_returns_at_its_bound_on_a_worker_that_lingers_for_longer(
    scenario: Scenario,
) -> None:
    """The wake-up of the end request desk keeps its seat for the linger time, because the open step of its wait runs. It
    gives the seat back at the bound, and a free seat wakes the claim loop."""
    prog = program(Mode.SHARED_ASYNC)
    scenario.workers.start('tests.e2e.scenarios.programs.wait_bounds:app_long_linger_shared_async', name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await wait_for_workers(app, 1)
        desk = await start_workflow(app, prog.desk, DeskIn(awaited=Awaited.END_REQUEST))
        wait = await returned_wait(app, desk, Awaited.END_REQUEST)
        assert isinstance(wait, perennial.StepEnded), f'the wait did not return: {wait}'
        took = wait.ended_at - wait.recorded_at
        # guarantee: P8-2
        assert SHORT_BOUND <= took <= LATEST_RETURN, f'the wait with the bound {SHORT_BOUND} returned after {took}'


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_dur_01_a_run_ends_at_its_deadline_on_a_worker_that_lingers_for_longer(scenario: Scenario) -> None:
    """The deadline comes while the wake-up of the end request desk keeps its seat in the second wait."""
    prog = program(Mode.SHARED_ASYNC)
    scenario.workers.start('tests.e2e.scenarios.programs.wait_bounds:app_long_linger_shared_async', name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await wait_for_workers(app, 1)
        desk = await start_workflow(app, prog.desk, DeskIn(awaited=Awaited.END_REQUEST), deadline=RUN_DEADLINE)
        await wait_end(app, desk)
        await inv.check_workflow_not_completed(
            app, desk, perennial.RunEndKind.DEADLINE_PASSED, perennial.DeadlinePassed,
            perennial.DeadlineCause.WORKFLOW_RUN_DEADLINE_PASSED,
        )
        state = await app.state(desk)
        assert isinstance(state, perennial.Found), state
        deadline = state.value.due_at + RUN_DEADLINE
        # guarantee: R52p
        assert state.value.deadline == deadline, state
        [ending_at] = change_times(await inv.history(app, desk), perennial.StateChangeCause.ENDING_BY_DEADLINE)
        # guarantee: R52p
        assert deadline <= ending_at <= deadline + CLAIM_AND_REPLAY, (
            f'the run with its deadline at {deadline} began to end at {ending_at}'
        )
