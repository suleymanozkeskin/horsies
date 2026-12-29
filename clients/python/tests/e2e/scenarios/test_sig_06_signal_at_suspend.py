# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario SIG-06: a signal that meets the suspend of its run on a live worker is taken once, in both orders of the two writes."""

from __future__ import annotations

import asyncio
from datetime import timedelta
from typing import Final, Never

import psycopg
import pytest

import perennial
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import live_worker_id, open_app, wait_until
from tests.e2e.scenarios.held_wake_up_end import (
    ENTRY_CLAIMED,
    WAKE_UP_END,
    HeldRow,
    Hold,
    holding,
    statements_waiting,
    waiting_statement,
)
from tests.e2e.scenarios.helpers_a import STEP_BOUND, describe_run
from tests.e2e.scenarios.mix import start_run
from tests.e2e.scenarios.programs.common import Mode
from tests.e2e.scenarios.programs.linger_and_suspend import SHORT_LINGER
from tests.e2e.scenarios.programs.signal_at_suspend import Go, Taken, WaitIn, program
from tests.ss_support import uuid_of

LOCATOR: Final = 'tests.e2e.scenarios.programs.signal_at_suspend'
TEXT: Final = 'go on'
SUSPEND_BOUND: Final = SHORT_LINGER + STEP_BOUND
"""How long the suspend may take to begin after the run began to wait: the linger, and the time of a loaded machine."""
WAKE_BOUND: Final = timedelta(seconds=10)
"""From the later of the two writes to the next wake-up. A lost wake would leave the run to the end of its wait, one hour later."""
MODES: Final = [pytest.param(mode, id=mode.value) for mode in Mode]

type WaitingRun = perennial.DurableRunRef[WaitIn, Taken, Never]


async def until_it_lingers(url: str, run: WaitingRun) -> None:
    """Wait until the run has its open wait and its wake-up still has the queue entry: the next write of the wake-up is the
    suspend after the linger."""

    async def read() -> bool | None:
        async with await psycopg.AsyncConnection.connect(url, autocommit=True) as connection:
            cursor = await connection.execute(
                'SELECT 1 FROM perennial.perennial_workflow_run_open_waits w'
                ' JOIN perennial.perennial_wake_up_queue q ON q.workflow_run_id = w.workflow_run_id'
                ' WHERE w.workflow_run_id = %s AND q.state = %s',
                (uuid_of(run), ENTRY_CLAIMED),
            )
            return True if await cursor.fetchone() is not None else None

    await wait_until(read, bound=STEP_BOUND, what='a wake-up that lingers at the wait for the signal')


async def waiting_behind(url: str, behind: int) -> int:
    """Wait until one backend waits for a lock of the backend `behind` alone; gives it."""

    async def read() -> int | None:
        async with await psycopg.AsyncConnection.connect(url, autocommit=True) as connection:
            cursor = await connection.execute(
                "SELECT pid FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'"
                ' AND pg_blocking_pids(pid) = ARRAY[%s::integer]',
                (behind,),
            )
            rows = await cursor.fetchall()
        assert len(rows) <= 1, f'{len(rows)} backends wait for backend {behind}'
        return int(rows[0][0]) if rows else None

    return await wait_until(read, bound=STEP_BOUND, what=f'the signal that waits for the suspend of backend {behind}')


async def check_signal_taken_once(app: perennial.AsyncPerennial, run: WaitingRun, held: Hold) -> None:
    """The held end was the suspend, and one more wake-up took the signal and ended the run. The wait has a time, so its suspend
    leaves the queue entry due at that time (`RE_ARMED`): the signal must make it due at once."""
    end = await app.wait(run, max_wait=STEP_BOUND)
    # guarantee: D26p
    assert end == perennial.Completed(Taken(text=TEXT)), f'the signal woke no wake-up: {end}: {await describe_run(app, run)}'
    events = await inv.history(app, run)
    wake_ups = inv.check_wake_ups_serial(events)
    # guarantee: D26p
    assert [wake_up.ended_how for wake_up in wake_ups] == [
        perennial.WakeUpEndCode.RE_ARMED, perennial.WakeUpEndCode.WORKFLOW_RUN_ENDED
    ], wake_ups
    suspended, last = wake_ups
    assert suspended.generation == held.generation, f'the held end is not the suspend: {held}, {wake_ups}'
    assert last.began_at - suspended.ended_at < WAKE_BOUND, f'the next wake-up came late: {wake_ups}'
    # guarantee: D26p
    assert len(inv.events_of(events, perennial.SignalAcceptedEvent)) == 1, events
    # guarantee: D26p
    assert len(inv.events_of(events, perennial.SignalConsumedEvent)) == 1, events
    assert inv.events_of(events, perennial.SignalNotConsumedAtEndEvent) == [], events
    await inv.check_workflow_end(app, run, perennial.RunEndKind.COMPLETED, end)
    await inv.check_no_stuck_run(app)


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODES)
async def test_sig_06_a_signal_that_waits_for_the_suspend_of_its_run_starts_the_next_wake_up(scenario: Scenario, mode: Mode) -> None:
    """The suspend has the lock of the run and has written nothing yet; the signal waits for that lock. So the suspend commits
    without the signal, and the signal must put a wake-up in the queue."""
    prog = program(mode)
    worker = scenario.workers.start(f'{LOCATOR}:app_{mode.value}', name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)
        run = await start_run(app, prog.waits_for_go, WaitIn(run='r'))
        await until_it_lingers(scenario.url, run)
        async with holding(scenario.url, run, HeldRow.WAKE_UP_ENTRY) as held:
            suspend = await waiting_statement(scenario.url, WAKE_UP_END, behind=held.backend_pid, bound=SUSPEND_BOUND)
            sending = asyncio.create_task(app.signal(run, Go(text=TEXT)))
            await waiting_behind(scenario.url, suspend)
            assert not sending.done(), 'the signal did not wait for the suspend'
        assert isinstance(await sending, perennial.Signaled), sending.result()
        await check_signal_taken_once(app, run, held)


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODES)
async def test_sig_06_a_signal_that_commits_while_the_suspend_of_its_run_waits_starts_the_next_wake_up(
    scenario: Scenario, mode: Mode
) -> None:
    """The statement of the suspend has begun and waits for the row of the run; the signal commits meanwhile. So the suspend must
    see the signal and put the wake-up in the queue again."""
    prog = program(mode)
    worker = scenario.workers.start(f'{LOCATOR}:app_{mode.value}', name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)
        run = await start_run(app, prog.waits_for_go, WaitIn(run='r'))
        await until_it_lingers(scenario.url, run)
        async with holding(scenario.url, run, HeldRow.RUN) as held:
            suspend = await waiting_statement(scenario.url, WAKE_UP_END, behind=held.backend_pid, bound=SUSPEND_BOUND)
            sent = await asyncio.wait_for(app.signal(run, Go(text=TEXT)), STEP_BOUND.total_seconds())
            assert isinstance(sent, perennial.Signaled), sent
            still_waiting = await statements_waiting(scenario.url, WAKE_UP_END, behind=held.backend_pid)
            assert still_waiting == [suspend], f'the suspend went on before the signal committed: {still_waiting}'
        await check_signal_taken_once(app, run, held)
