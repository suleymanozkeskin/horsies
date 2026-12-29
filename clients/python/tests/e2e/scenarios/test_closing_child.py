# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""A shared child that closes while a neighbour still runs on it leaves seats for the wake-ups of other runs.

Each case has one shared child of its mode. The neighbour `hold` stands at its gate; a second body closes the child:
on async seats the cancel of a body that never looks at its stop request (after the cancel grace the child sends the
second cancel), on thread seats the end of `quick` at the task limit of the child (recycle after one occupant). No
occupant is stuck. The durable run `timer_flow` (two wake-ups, the second by its timer) starts after the close and
completes while `hold` still stands: its wake-ups need a seat of the same pool, and only the replacement that the
slot boots beside the closed child gives one. Then the gate opens, `hold` completes on the closed child, and the
closed child retires: no child stays DRAINING with occupants.

An isolated child holds one occupant, so it never closes beside a neighbour: the isolated mode has no case.
"""

from __future__ import annotations

from datetime import timedelta
from typing import Any, Final

import pytest

import perennial
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import open_app, wait_for_workers, wait_until, when_range_open
from tests.e2e.scenarios.programs import closing
from tests.e2e.scenarios.programs.common import Mode
from tests.e2e.scenarios.programs.gated import Done, Label, gate_name

STEP_BOUND: Final = timedelta(seconds=60)
"""How long a body start, a run end or a state change may take to show on a loaded machine."""

CASES: Final = [
    pytest.param(Mode.SHARED_ASYNC, id='shared_async-closed_by_a_second_cancel'),
    pytest.param(Mode.SHARED_THREAD, id='shared_thread-closed_at_its_task_limit'),
]


type GatedTask = perennial.Task[Label, Done, Any]
"""A gated body of the program, typed as the programs of the scenarios type it (`claims.Program`, `closing.Program`)."""


async def sent(app: perennial.AsyncPerennial, task: GatedTask, label: str) -> perennial.TaskRunRef[Label, Done, Any]:
    outcome = await when_range_open(lambda: app.send(task, Label(label=label)))
    assert isinstance(outcome, perennial.Sent), f'{label}: send {outcome}'
    return outcome.run


async def wait_body_start(url: str, body: str, label: str) -> None:
    async def standing() -> bool | None:
        return True if any(s.key == label for s in ledger.body_starts(url, body)) else None

    await wait_until(standing, bound=STEP_BOUND, what=f'{label}: the {body} body started')


async def close_the_child(app: perennial.AsyncPerennial, prog: closing.Program, url: str) -> None:
    """Close the one shared child of the worker while `hold` runs on it; no occupant is stuck."""
    match prog.mode:
        case Mode.SHARED_ASYNC:
            stubborn = await sent(app, prog.stubborn, 'S')
            await wait_body_start(url, 'stubborn', 'S')
            cancelled = await app.cancel(stubborn, scope=perennial.CancelScope.STOP_IF_RUNNING, reason='close the child')
            assert isinstance(cancelled, perennial.Applied), f'S: cancel {cancelled}'
            end = await app.wait(stubborn, max_wait=STEP_BOUND)
            assert isinstance(end, perennial.NotCompleted) and isinstance(end.reason, perennial.Cancelled), f'S: {end}'
        case Mode.SHARED_THREAD:
            ledger.open_gate(url, gate_name('quick', 'Q'))
            quick = await sent(app, prog.quick, 'Q')
            end = await app.wait(quick, max_wait=STEP_BOUND)
            assert end == perennial.Completed(Done(stage='quick', label='Q')), f'Q: {end}'
        case Mode.ISOLATED:
            raise AssertionError('an isolated child never closes beside a neighbour')


def effects_of(mode: Mode) -> dict[str, set[str]]:
    match mode:
        case Mode.SHARED_ASYNC:
            return {'hold': {'H'}}
        case Mode.SHARED_THREAD:
            return {'hold': {'H'}, 'quick': {'Q'}}
        case Mode.ISOLATED:
            raise AssertionError('an isolated child never closes beside a neighbour')


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', CASES)
async def test_a_closed_shared_child_leaves_seats_for_the_wake_ups_of_other_runs(scenario: Scenario, mode: Mode) -> None:
    prog = closing.program(mode)
    scenario.workers.start(f'tests.e2e.scenarios.programs.closing:app_{mode.value}', name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await wait_for_workers(app, 1)
        url = scenario.url
        hold = await sent(app, prog.hold, 'H')
        await wait_body_start(url, 'hold', 'H')
        await close_the_child(app, prog, url)

        started = await when_range_open(lambda: app.start(prog.timer_flow, Label(label='T')))
        assert isinstance(started, perennial.Started), started
        end = await app.wait(started.run, max_wait=STEP_BOUND)
        assert end == perennial.Completed(Done(stage='timer', label='T')), f'T: {end}'
        still = await app.state(hold)
        assert isinstance(still, perennial.Found) and isinstance(still.value.state, perennial.TaskRunOpen), still
        assert still.value.state.code is perennial.TaskRunStateCode.RUNNING, (
            f'H: the timer flow completed while the closed child still held the neighbour: {still}'
        )

        ledger.open_gate(url, gate_name('hold', 'H'))
        hold_end = await app.wait(hold, max_wait=STEP_BOUND)
        assert hold_end == perennial.Completed(Done(stage='hold', label='H')), f'H: {hold_end}'

        async def retired() -> bool | None:
            return True if await inv.draining_children(app) == [] else None

        await wait_until(retired, bound=STEP_BOUND, what='the closed child retired after its last occupant')
        inv.check_effects_once(url, effects_of(mode))
        await inv.check_no_stuck_run(app)
