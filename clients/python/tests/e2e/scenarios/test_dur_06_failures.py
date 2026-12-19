# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario DUR-06 (durable): every built-in end of a step body reaches the durable body typed, and none leaves a run
running.

The failing steps that run today are one run of the durable (`test_dur_06_...`); the four that the Python client ends
with another code (a wrong return type, an unencodable return value, a returned None, a result over the limit) are one run each, in a strict
xfail test beside it, because a wrong return type also quarantines the run that reads it.
"""

from __future__ import annotations

from typing import Any, Final

import pytest

import horsies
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
    'exhausts': 'FLAKY',
    'blocked_by_deadline': 'LATE',
}
# The timeout and the too-large result are not in the retry list of their tasks, so each has one attempt; the retry of
# `blocked_by_deadline` is refused by its deadline.
EXPECTED_ATTEMPTS: Final = {
    'raises': 1, 'wrong_type': 1, 'unencodable': 1, 'returns_none': 1, 'times_out': 1, 'too_large': 1,
    'drops_refusal': 1, 'returns_refusal': 1, 'exhausts': EXHAUST_ATTEMPTS, 'blocked_by_deadline': 1,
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


BUG_TYPES: Final = (
    'BUG (known, tests/integration/test_task_fundamentals.py and test_dat_01): a return value of the wrong type is '
    'stored and the run completes, so the durable body that reads it raises CodecError and the run is quarantined; an '
    'unencodable return value and a returned None end the attempt UNHANDLED_EXCEPTION, not RETURN_TYPE_MISMATCH and '
    'RETURN_NOT_A_TASK_RESULT (clients/python/horsies/core: the encode of the task result and the check of its type); '
    'a result over the registered stored-value limit completes instead of RESULT_TOO_LARGE (core boot.rs end-batch '
    'options use the engine maximum).'
)


async def run_names(
    app: horsies.AsyncHorsies, prog: Program, names: tuple[str, ...], *, bound: Any
) -> tuple[Any, Any]:
    started = await when_range_open(lambda: app.start(prog.failure_catalogue, CatalogueIn(names=names)))
    assert isinstance(started, horsies.Started), started
    end = await wait_for_end(app, started.run, bound=bound)
    return started.run, end


async def check_steps(
    app: horsies.AsyncHorsies, prog: Program, run: Any, names: tuple[str, ...], mode: Mode
) -> dict[tuple[str, str], int]:
    """The attempts and the step reads of each step of `run`; gives the body starts that the steps make."""
    task_numbers = [s.number for s in await inv.steps(app, run) if s.kind is horsies.StepKind.TASK]
    assert len(task_numbers) == len(names), task_numbers
    starts: dict[tuple[str, str], int] = {}
    for number, name in zip(task_numbers, names, strict=True):
        ref = (await task_run_refs(app, run, prog.tasks[name], [number]))[0]
        attempts = await inv.attempts(app, ref)
        assert len(attempts) == EXPECTED_ATTEMPTS[name], f'{name}: {len(attempts)} attempts: {attempts}'
        assert all(isinstance(a, horsies.AttemptEnded) for a in attempts), (name, attempts)
        end_code = expected_end(name, mode)
        for attempt in attempts:
            assert isinstance(attempt, horsies.AttemptEnded), (name, attempt)
            if name in ('exhausts', 'blocked_by_deadline'):
                assert isinstance(attempt.end, horsies.AttemptFailed), (name, attempt)
                assert attempt.end.error.code == f'DUR06_{end_code}', (name, attempt)
            else:
                assert isinstance(attempt.end, horsies.AttemptEndedByHorsies), (name, attempt)
                assert attempt.end.code == end_code, (name, attempt)
        starts[(name, 'step')] = EXPECTED_ATTEMPTS[name]
        found = await app.step(run, number, prog.tasks[name])
        assert isinstance(found, horsies.Found) and isinstance(found.value.facts, horsies.StepEnded), (name, found)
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
        assert end == horsies.Completed(expected), f'{end}: {await describe_run(app, run)}'

        # outcome_everywhere: wait, state, history end event, a fresh app.
        await inv.check_workflow_end(app, run, horsies.RunEndKind.COMPLETED, end)
        await check_fresh_app_reads(prog.definitions, scenario.url, [(run, end)])

        # bodies_bounded and history_matches_effects: the attempts of each step run and its step read equal the
        # specification, and no body applied an effect.
        starts = await check_steps(app, prog, run, WORKING_STEPS, mode)
        inv.check_effects_once(scenario.url, {})
        inv.check_body_starts(scenario.url, starts)
        await inv.check_origin(app, run, horsies.SentByCaller())
        await inv.check_no_stuck_run(app)


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODE_PARAMS)
@pytest.mark.xfail(strict=True, reason=BUG_TYPES)
async def test_dur_06_type_failures_of_a_return_value_reach_the_durable_body_typed(
    scenario: Scenario, mode: Mode
) -> None:
    prog = program(mode)
    worker = scenario.workers.start(f'tests.e2e.scenarios.programs.failures:app_{mode.value}', name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)
        problems: list[str] = []
        for name in TYPE_STEPS:
            try:
                run, end = await run_names(app, prog, (name,), bound=STEP_BOUND)
            except AssertionError as failure:
                problems.append(f'{name}: {str(failure)[:400]}')
                continue
            if end != horsies.Completed(Catalogue(ends=(expected_end(name, mode),))):
                problems.append(f'{name}: {end}: {await describe_run(app, run)}')
        assert problems == [], problems
        await inv.check_no_stuck_run(app)
