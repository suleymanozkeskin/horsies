# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario DUR-06 (durable): every built-in end of a step body reaches the durable body typed, and none leaves a run
running.

The failing steps are one run of the durable (`test_dur_06_...`); the four that end with a type failure (a wrong return
type, an unencodable return value, a returned None, a result over the limit) are one run each, in a test beside it,
because a wrong return type also quarantines the run that reads it.
"""

from __future__ import annotations

from datetime import timedelta
from typing import Final

import pytest

import perennial

import perennial.sets
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import open_app, when_range_open
from tests.e2e.scenarios.helpers_a import STEP_BOUND, check_fresh_app_reads, describe_run, live_worker_id, wait_for_end
from tests.e2e.scenarios.helpers_g import task_run_refs
from tests.e2e.scenarios.programs.common import Mode
from tests.e2e.scenarios.programs.failures import (
    EXHAUST_ATTEMPTS,
    Catalogue,
    CatalogueIn,
    Program,
    describe,
    program,
)

MODE_PARAMS: Final = [pytest.param(mode, id=mode.value) for mode in Mode]

# The specification of DUR-06 (the catalog entry): the end of each step, by step name. A declared error that exhausts
# its attempts, or whose retry the deadline blocks, comes back as the declared error.
EXPECTED_ENDS: Final = {
    'raises': 'UNHANDLED_EXCEPTION',
    'wrong_type': 'RETURN_TYPE_MISMATCH',
    'unencodable': 'RETURN_TYPE_MISMATCH',
    'returns_none': 'RETURN_NOT_A_TASK_RESULT',
    'times_out': 'TASK_TIMEOUT',
    'too_large': 'RESULT_TOO_LARGE',
    'drops_refusal': 'UNHANDLED_FAILED_OUTCOME',
    'returns_refusal': 'FAILED_OUTCOME_RETURNED',
    'drops_maybe': 'UNHANDLED_MAYBE_OUTCOME',
    'exhausts': 'FLAKY',
    'blocked_by_deadline': 'LATE',
}
# The timeout and the too-large result are not in the retry list of their tasks, so each has one attempt; the retry of
# `blocked_by_deadline` is refused by its deadline.
EXPECTED_ATTEMPTS: Final = {
    'raises': 1, 'wrong_type': 1, 'unencodable': 1, 'returns_none': 1, 'times_out': 1, 'too_large': 1,
    'drops_refusal': 1, 'returns_refusal': 1, 'drops_maybe': 1, 'exhausts': EXHAUST_ATTEMPTS, 'blocked_by_deadline': 1,
}
WORKING_STEPS: Final = (
    'raises', 'times_out', 'drops_refusal', 'returns_refusal', 'exhausts', 'blocked_by_deadline',
)
TYPE_STEPS: Final = ('wrong_type', 'unencodable', 'returns_none', 'too_large')


def expected_end(name: str, mode: Mode) -> str:
    """The end of a step by the specification. A body that sleeps past its timeout is stopped and ends TASK_TIMEOUT; a
    thread seat cannot be stopped, so a `def` body ends TASK_STUCK (promise R16, the catalog sketch said TASK_TIMEOUT on
    every mode)."""
    if name == 'times_out' and mode is Mode.SHARED_THREAD:
        return 'TASK_STUCK'
    return EXPECTED_ENDS[name]


async def run_names(
    app: perennial.AsyncPerennial, prog: Program, names: tuple[str, ...], *, bound: timedelta
) -> tuple[perennial.AnyDurableRunRef, perennial.sets.DurableWaitOutcome[object, object]]:
    started = await when_range_open(lambda: app.start(prog.failure_catalogue, CatalogueIn(names=names)))
    # guarantee: B07
    assert isinstance(started, perennial.Started), started
    end = await wait_for_end(app, started.run, bound=bound)
    return started.run, end


async def check_steps(
    app: perennial.AsyncPerennial, prog: Program, run: perennial.AnyWorkflowRunRef, names: tuple[str, ...], mode: Mode
) -> dict[tuple[str, str], int]:
    """The attempts and the step reads of each step of `run`; gives the body starts that the steps make."""
    task_numbers = [s.number for s in await inv.steps(app, run) if s.kind is perennial.StepKind.TASK]
    # guarantee: RR2
    assert len(task_numbers) == len(names), task_numbers
    starts: dict[tuple[str, str], int] = {}
    for number, name in zip(task_numbers, names, strict=True):
        ref = (await task_run_refs(app, run, prog.tasks[name], [number]))[0]
        attempts = await inv.attempts(app, ref)
        # guarantee: E5
        assert len(attempts) == EXPECTED_ATTEMPTS[name], f'{name}: {len(attempts)} attempts: {attempts}'
        # guarantee: E6
        assert all(isinstance(a, perennial.AttemptEnded) for a in attempts), (name, attempts)
        end_code = expected_end(name, mode)
        for attempt in attempts:
            # guarantee: K1
            assert isinstance(attempt, perennial.AttemptEnded), (name, attempt)
            if name in ('exhausts', 'blocked_by_deadline'):
                # guarantee: T04p
                assert isinstance(attempt.end, perennial.AttemptFailed), (name, attempt)
                # guarantee: D35p
                assert attempt.end.error.code == f'DUR06_{end_code}', (name, attempt)
            else:
                # guarantee: C13
                assert isinstance(attempt.end, perennial.AttemptEndedByEngine), (name, attempt)
                # guarantee: R1
                # guarantee: R16
                assert attempt.end.code == end_code, (name, attempt)
        starts[(name, 'step')] = EXPECTED_ATTEMPTS[name]
        found = await app.step(run, number, prog.tasks[name])
        assert isinstance(found, perennial.Found) and isinstance(found.value.facts, perennial.StepEnded), (name, found)
        assert describe(found.value.outcome) == expected_end(name, mode), (name, found.value.outcome)
    return starts


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODE_PARAMS)
async def test_dur_06_every_built_in_end_of_a_step_body_reaches_the_durable_body_typed(
    scenario: Scenario, mode: Mode
) -> None:
    prog = program(mode)
    worker = scenario.workers.start(f'tests.e2e.scenarios.programs.failures:app_{mode.value}', name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)
        run, end = await run_names(app, prog, WORKING_STEPS, bound=STEP_BOUND * 2)
        expected = Catalogue(ends=tuple(expected_end(name, mode) for name in WORKING_STEPS))
        assert end == perennial.Completed(expected), f'{end}: {await describe_run(app, run)}'

        # outcome_everywhere: wait, state, history end event, a fresh app.
        await inv.check_workflow_end(app, run, perennial.RunEndKind.COMPLETED, end)
        await check_fresh_app_reads(prog.definitions, scenario.url, [(run, end)])

        # bodies_bounded and history_matches_effects: the attempts of each step run and its step read equal the
        # specification, and no body applied an effect.
        starts = await check_steps(app, prog, run, WORKING_STEPS, mode)
        inv.check_effects_once(scenario.url, {})
        inv.check_body_starts(scenario.url, starts)
        await inv.check_origin(app, run, perennial.SentByCaller())
        await inv.check_no_stuck_run(app)


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODE_PARAMS)
async def test_dur_06_type_failures_of_a_return_value_reach_the_durable_body_typed(
    scenario: Scenario, mode: Mode
) -> None:
    prog = program(mode)
    worker = scenario.workers.start(f'tests.e2e.scenarios.programs.failures:app_{mode.value}', name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)
        problems: list[str] = []
        too_large_run: perennial.AnyDurableRunRef | None = None
        for name in TYPE_STEPS:
            try:
                run, end = await run_names(app, prog, (name,), bound=STEP_BOUND)
            except AssertionError as failure:
                problems.append(f'{name}: {str(failure)[:400]}')
                continue
            if end != perennial.Completed(Catalogue(ends=(expected_end(name, mode),))):
                problems.append(f'{name}: {end}: {await describe_run(app, run)}')
            if name == 'too_large':
                too_large_run = run
        assert problems == [], problems
        assert too_large_run is not None
        # too_large has a retry policy, and no policy can name RESULT_TOO_LARGE, so the worker never retries it:
        # exactly one attempt ends AttemptEndedByEngine with RESULT_TOO_LARGE and one body start is recorded.
        too_large_starts = await check_steps(app, prog, too_large_run, ('too_large',), mode)
        # guarantee: T04p
        assert too_large_starts == {('too_large', 'step'): 1}, too_large_starts
        inv.check_body_starts(scenario.url, {('wrong_type', 'step'): 1, ('unencodable', 'step'): 1, ('returns_none', 'step'): 1, ('too_large', 'step'): 1})
        await inv.check_no_stuck_run(app)


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODE_PARAMS)
async def test_dur_06_an_unhandled_maybe_outcome_in_a_step_body_ends_the_step_and_the_run(
    scenario: Scenario, mode: Mode, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv('DATABASE_URL', scenario.url)
    prog = program(mode)
    created = await perennial.TestRuntime.create(prog.definitions, url=scenario.url)
    assert isinstance(created, perennial.Ok), created
    async with created.value as rt:
        app = rt.app
        started = await app.start(prog.failure_catalogue, CatalogueIn(names=('drops_maybe',)))
        assert isinstance(started, perennial.Started), started
        run = started.run
        rt.lose_reply_until_give_up(perennial.CallName.SEND)
        idle = await rt.run_until_idle(max_items=500)
        assert isinstance(idle, perennial.Ok), idle
        end = await app.wait(run, max_wait=timedelta(seconds=5))
        # guarantee: B07
        assert end == perennial.Completed(Catalogue(ends=('UNHANDLED_MAYBE_OUTCOME',))), end
        await check_steps(app, prog, run, ('drops_maybe',), mode)
        await inv.check_no_stuck_run(app)
