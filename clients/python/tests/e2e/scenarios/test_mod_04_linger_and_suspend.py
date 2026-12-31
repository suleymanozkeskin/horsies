"""MOD-04, the linger and the suspend: a wake-up takes the quick ends of its steps, and past its linger it gives back its
claim. A step end that meets the suspend starts the next wake-up, in both orders of the two writes."""

from __future__ import annotations

import signal
from dataclasses import dataclass
from datetime import timedelta
from typing import Final, Never

import pytest

import perennial
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import live_worker_id, open_app, wait_until
from tests.e2e.scenarios.held_wake_up_end import (
    WAKE_UP_END,
    HeldRow,
    Hold,
    holding,
    statements_waiting,
    waiting_statement,
    waiting_step_end,
)
from tests.e2e.scenarios.helpers_a import check_attempts_match_ledger, describe_run, last_wake_up_suspended
from tests.e2e.scenarios.helpers_j import MODE_PARAMS, attempts_of_run
from tests.e2e.scenarios.mix import STEP_BOUND, start_run, task_step_run, wait_body_starts
from tests.e2e.scenarios.programs.common import Mode
from tests.e2e.scenarios.programs.linger_and_suspend import (
    HELD_STEPS,
    QUICK_STEPS,
    SHORT_LINGER,
    Program,
    Ran,
    RunIn,
    Stepped,
    held_gate,
    program,
    quick_key,
)

LOCATOR: Final = 'tests.e2e.scenarios.programs.linger_and_suspend'
RUN: Final = 'r'
SUSPEND_BOUND: Final = SHORT_LINGER + STEP_BOUND
"""How long the suspend may take to begin after its step began: the linger, and the time of a loaded machine."""
OTHER_WORKER_BOUND: Final = timedelta(seconds=60)
"""Below the death span of a worker with the default liveness (185 s, see the program): a claim that the first worker still
had would come free only after it."""

type HeldRun = perennial.DurableRunRef[RunIn, Ran, Never]


@dataclass(frozen=True)
class SuspendCase:
    """The seat mode of the run, and the deadline that its start gives; its definition has none. A run with no deadline has no queue entry after its suspend; a run with a
    deadline has an entry that is due at the deadline. A step end must start the next wake-up from both."""

    mode: Mode
    deadline: timedelta | None


SUSPEND_CASES: Final = [
    pytest.param(SuspendCase(Mode.ISOLATED, deadline=None), id='isolated-no_deadline'),
    pytest.param(SuspendCase(Mode.SHARED_ASYNC, deadline=timedelta(minutes=15)), id='shared_async-deadline'),
    pytest.param(SuspendCase(Mode.SHARED_THREAD, deadline=None), id='shared_thread-no_deadline'),
]


async def start_with_held_step(app: perennial.AsyncPerennial, url: str, prog: Program, case: SuspendCase) -> HeldRun:
    """Start a run whose one step stands at its gate: the next write of its wake-up is the suspend after the linger."""
    match case.deadline:
        case None:
            run = await start_run(app, prog.run_held_step, RunIn(run=RUN))
        case length:
            run = await start_run(app, prog.run_held_step, RunIn(run=RUN), deadline=length)
    await wait_body_starts(url, 'held_step', RUN, 1)
    return run


async def check_step_end_started_the_next_wake_up(
    app: perennial.AsyncPerennial, url: str, prog: Program, run: HeldRun, held: Hold
) -> None:
    """The held end was the suspend of the first wake-up, the two ends wrote in the order that the held row gives, and a second
    wake-up ended the run. Nothing but the step end can start the second wake-up: the wait has no time bound, and the run has no
    deadline or a far one."""
    end = await app.wait(run, max_wait=STEP_BOUND)
    # guarantee: D56p
    assert end == perennial.Completed(Ran(run=RUN, steps=1)), f'the step end woke no wake-up: {end}: {await describe_run(app, run)}'
    wake_ups = inv.check_wake_ups_serial(await inv.history(app, run))
    # guarantee: D56p
    assert [wake_up.ended_how for wake_up in wake_ups] == [
        perennial.WakeUpEndCode.SUSPENDED, perennial.WakeUpEndCode.WORKFLOW_RUN_ENDED
    ], wake_ups
    suspended, last = wake_ups
    assert suspended.generation == held.generation, f'the held end is not the suspend: {held}, {wake_ups}'
    step = await task_step_run(app, run, 1, prog.held_step)
    (attempt,) = await attempts_of_run(app, step)
    # Each of the two ends reads its time after it has the lock of the run, so the times give the order of the writes.
    match held.row:
        case HeldRow.WAKE_UP_ENTRY:
            in_order = [suspended.ended_at, attempt.end.ended_at, last.began_at]
        case HeldRow.RUN:
            in_order = [attempt.end.ended_at, suspended.ended_at, last.began_at]
    assert in_order == sorted(in_order), f'the two ends wrote in the other order: {held}, {wake_ups}, {attempt}'
    await inv.check_workflow_end(app, run, perennial.RunEndKind.COMPLETED, end)
    inv.check_effects_once(url, {'held_step': {RUN}})
    inv.check_body_starts(url, {('held_step', RUN): 1})
    await inv.check_no_stuck_run(app)


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('case', SUSPEND_CASES)
async def test_mod_04_a_step_end_that_waits_for_the_suspend_of_its_run_starts_the_next_wake_up(
    scenario: Scenario, case: SuspendCase
) -> None:
    """The suspend has the lock of the run and has written nothing yet; the step end waits for that lock. So the suspend commits
    without the step end, and the step end must put a wake-up in the queue again."""
    prog = program(case.mode)
    worker = scenario.workers.start(f'{LOCATOR}:app_short_linger_{case.mode.value}', name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)
        run = await start_with_held_step(app, scenario.url, prog, case)
        async with holding(scenario.url, run, HeldRow.WAKE_UP_ENTRY) as held:
            suspend = await waiting_statement(scenario.url, WAKE_UP_END, behind=held.backend_pid, bound=SUSPEND_BOUND)
            ledger.open_gate(scenario.url, held_gate(RUN))
            await waiting_step_end(scenario.url, behind=suspend, bound=STEP_BOUND)
        await check_step_end_started_the_next_wake_up(app, scenario.url, prog, run, held)


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('case', SUSPEND_CASES)
async def test_mod_04_a_step_end_that_commits_while_the_suspend_of_its_run_waits_starts_the_next_wake_up(
    scenario: Scenario, case: SuspendCase
) -> None:
    """The statement of the suspend has begun and waits for the row of the run; the step end commits meanwhile. The step end
    still finds a claimed wake-up, so the suspend must see the end and put the wake-up in the queue again."""
    prog = program(case.mode)
    worker = scenario.workers.start(f'{LOCATOR}:app_short_linger_{case.mode.value}', name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)
        run = await start_with_held_step(app, scenario.url, prog, case)
        step = await task_step_run(app, run, 1, prog.held_step)
        async with holding(scenario.url, run, HeldRow.RUN) as held:
            suspend = await waiting_statement(scenario.url, WAKE_UP_END, behind=held.backend_pid, bound=SUSPEND_BOUND)
            ledger.open_gate(scenario.url, held_gate(RUN))
            step_end = await app.wait(step, max_wait=STEP_BOUND)
            assert step_end == perennial.Completed(Stepped(key=RUN)), step_end
            still_waiting = await statements_waiting(scenario.url, WAKE_UP_END, behind=held.backend_pid)
            assert still_waiting == [suspend], f'the suspend went on before the step end committed: {still_waiting}'
        await check_step_end_started_the_next_wake_up(app, scenario.url, prog, run, held)


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODE_PARAMS)
async def test_mod_04_one_lingering_wake_up_takes_every_quick_step_end(scenario: Scenario, mode: Mode) -> None:
    prog = program(mode)
    worker = scenario.workers.start(f'{LOCATOR}:app_long_linger_{mode.value}', name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)
        run = await start_run(app, prog.run_quick_steps, RunIn(run=RUN))
        end = await app.wait(run, max_wait=STEP_BOUND)
        assert end == perennial.Completed(Ran(run=RUN, steps=QUICK_STEPS)), f'{end}: {await describe_run(app, run)}'
        wake_ups = inv.check_wake_ups_serial(await inv.history(app, run))
        # Each step works far longer than its wake-up needs to reach the wait, so each step ended while the wake-up waited.
        # guarantee: D54p
        assert [wake_up.ended_how for wake_up in wake_ups] == [perennial.WakeUpEndCode.WORKFLOW_RUN_ENDED], (
            f'a step end began a new wake-up: {wake_ups}'
        )
        (wake_up,) = wake_ups
        numbers = range(1, QUICK_STEPS + 1)
        steps = {number: await task_step_run(app, run, number, prog.quick_step) for number in numbers}
        for number, step in steps.items():
            (attempt,) = await attempts_of_run(app, step)
            assert attempt.began_at is not None, attempt
            assert wake_up.began_at <= attempt.began_at and attempt.end.ended_at <= wake_up.ended_at, (
                f'step {number} ran outside the wake-up: {attempt}, {wake_up}'
            )
        keys = {number: quick_key(RUN, number) for number in numbers}
        inv.check_effects_once(scenario.url, {'quick_step': set(keys.values())})
        inv.check_body_starts(scenario.url, {('quick_step', key): 1 for key in keys.values()})
        await check_attempts_match_ledger(
            app, scenario.url, {('quick_step', keys[number]): step for number, step in steps.items()}
        )
        await inv.check_workflow_end(app, run, perennial.RunEndKind.COMPLETED, end)
        await inv.check_no_stuck_run(app)


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODE_PARAMS)
async def test_mod_04_a_run_suspended_past_its_linger_wakes_on_another_worker_while_its_first_worker_is_frozen(
    scenario: Scenario, mode: Mode
) -> None:
    prog = program(mode)
    locator = f'{LOCATOR}:app_short_linger_{mode.value}'
    first = scenario.workers.start(locator, name='w1')
    ledger.open_gate(scenario.url, held_gate(RUN))
    async with open_app(prog.definitions, scenario.url) as app:
        first_id = await live_worker_id(app, first.pid)
        # The queue of the step is paused: the step waits, due, while the wake-up lingers and then suspends.
        paused = await app.queues.pause(HELD_STEPS.name, reason='scenario')
        assert isinstance(paused, perennial.Applied), paused
        run = await start_run(app, prog.run_held_step, RunIn(run=RUN))

        async def suspended() -> bool | None:
            return True if await last_wake_up_suspended(app, run) else None

        await wait_until(suspended, bound=SUSPEND_BOUND, what='the wake-up of the first worker suspended')
        (lingered,) = inv.events_of(await inv.history(app, run), perennial.WakeUpEndedEvent)
        assert lingered.worker == first_id and lingered.ended_at - lingered.began_at >= SHORT_LINGER, lingered

        second = scenario.workers.start(locator, name='w2')
        second_id = await live_worker_id(app, second.pid)
        first.stop_signal(signal.SIGSTOP)
        try:
            resumed = await app.queues.resume(HELD_STEPS.name, reason='scenario')
            assert isinstance(resumed, perennial.Applied), resumed
            step = await task_step_run(app, run, 1, prog.held_step)
            step_end = await app.wait(step, max_wait=STEP_BOUND)
            assert step_end == perennial.Completed(Stepped(key=RUN)), step_end
            end = await app.wait(run, max_wait=OTHER_WORKER_BOUND)
            # guarantee: D55p
            assert end == perennial.Completed(Ran(run=RUN, steps=1)), (
                f'the frozen worker kept the claim of its suspended wake-up: {end}: {await describe_run(app, run)}'
            )
            wake_ups = inv.check_wake_ups_serial(await inv.history(app, run))
            assert [(wake_up.worker, wake_up.ended_how) for wake_up in wake_ups] == [
                (first_id, perennial.WakeUpEndCode.SUSPENDED), (second_id, perennial.WakeUpEndCode.WORKFLOW_RUN_ENDED)
            ], wake_ups
        finally:
            first.stop_signal(signal.SIGCONT)
        inv.check_effects_once(scenario.url, {'held_step': {RUN}})
        await inv.check_workflow_end(app, run, perennial.RunEndKind.COMPLETED, end)
        await inv.check_no_stuck_run(app)
