# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario WRK-02: every worker entry under a worker kill and a SIGTERM drain."""

from __future__ import annotations

from typing import Any, Final

import pytest

import perennial
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.exit_watch import ExitWatch
from tests.e2e.scenarios.harness import Entry, live_worker_id, open_app, when_range_open
from tests.e2e.scenarios.helpers_a import (
    RECOVERY_BOUND,
    check_attempts_match_ledger,
    check_fresh_app_reads,
    wait_for_end,
)
from tests.e2e.scenarios.mix import task_step_run, wait_body_starts
from tests.e2e.scenarios.programs import worker_lifecycle
from tests.e2e.scenarios.programs.common import Mode

MODE_PARAMS: Final = [
    pytest.param(Mode.SHARED_ASYNC, id='shared_async'),
    pytest.param(Mode.ISOLATED, id='isolated'),
]
FAULTS: Final = ('kill_worker_step', 'sigterm_drain')
ENTRIES: Final = (Entry.CLI, Entry.SERVE_ASYNC, Entry.SERVE_BLOCKING)
"""The three worker entries and the two faults: six runs per mode."""


def locator_for(entry: Entry, mode: Mode) -> str:
    app_name = 'blocking_app' if entry is Entry.SERVE_BLOCKING else 'app'
    return f'tests.e2e.scenarios.programs.worker_lifecycle:{app_name}_{mode.value}'


def check_first_attempt_lost(attempt: perennial.AttemptFacts, *, code: perennial.BuiltInCode, worker: perennial.WorkerId, subject: str) -> None:
    """crash_traceable: the first attempt ended with `code` on the worker that was killed or drained."""
    # guarantee: L2
    assert isinstance(attempt, perennial.AttemptEnded), f'{subject}: {attempt}'
    # guarantee: L11
    assert attempt.worker == worker, f'{subject}: lost on {attempt.worker}, the worker is {worker}'
    # guarantee: L12
    assert isinstance(attempt.end, perennial.AttemptEndedByEngine), f'{subject}: {attempt}'
    # guarantee: RR4
    assert attempt.end.code is code, f'{subject}: {attempt.end.code}, expected {code}'


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODE_PARAMS)
async def test_wrk_02_every_entry_completes_after_a_kill_and_after_a_sigterm_drain(
    scenario: Scenario, mode: Mode
) -> None:
    prog = worker_lifecycle.program(mode)
    outcomes: list[tuple[Any, object]] = []
    step_runs: dict[tuple[str, str], Any] = {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
    keys: list[str] = []

    async with open_app(prog.definitions, scenario.url) as app:
        for entry in ENTRIES:
            locator = locator_for(entry, mode)
            for fault in FAULTS:
                key = f'{entry.value}-{fault}'
                keys.append(key)
                first = scenario.workers.start(locator, name=f'{key}-w1', entry=entry)
                old_id = await live_worker_id(app, first.pid)

                started = await when_range_open(lambda key=key: app.start(prog.run, worker_lifecycle.RunIn(key=key)))
                # guarantee: RR5
                assert isinstance(started, perennial.Started), started
                root = started.run
                await wait_body_starts(scenario.url, 'hold', key, 1)
                hold_run = await task_step_run(app, root, 1, prog.hold)

                children: ExitWatch | None = None
                if fault == 'kill_worker_step':
                    # The peer runs before the kill, so it can retry the held step as soon as the engine lets it.
                    second = scenario.workers.start(locator, name=f'{key}-w2', entry=entry)
                    new_id = await live_worker_id(app, second.pid)
                    with ExitWatch(scenario.url, {process.pid for process in first.descendants()}) as children:
                        first.kill_tree()
                        await wait_body_starts(scenario.url, 'hold', key, 2)
                        running = children.still_running()
                    # guarantee: RR5
                    assert running == [], f'{key}: children of the killed worker ran beside the retry: {running}'
                    assert first.leaked_children() == [], f'{key}: a child survived the kill'
                    first_attempt_code = perennial.BuiltInCode.ATTEMPT_LOST_WITH_WORKER
                else:
                    exit_code = first.terminate()
                    assert exit_code == 0, f'{key}: worker exit code {exit_code}: {first.log_tail()}'
                    assert first.leaked_children() == [], f'{key}: a child survived the stop'
                    first_attempt_code = perennial.BuiltInCode.ATTEMPT_LOST_AT_WORKER_SHUTDOWN
                    second = scenario.workers.start(locator, name=f'{key}-w2', entry=entry)
                    new_id = await live_worker_id(app, second.pid)

                ledger.open_gate(scenario.url, worker_lifecycle.hold_gate(key))
                end = await wait_for_end(app, root, bound=RECOVERY_BOUND)
                assert end == perennial.Completed(worker_lifecycle.Done(key=key)), (key, end)
                await inv.check_workflow_end(app, root, perennial.RunEndKind.COMPLETED, end)
                outcomes.append((root, end))

                # crash_traceable: the held step lost attempt 1 on the killed/drained worker, then completed on the next.
                hold_facts = await inv.attempts(app, hold_run)
                assert len(hold_facts) == 2, (key, hold_facts)
                check_first_attempt_lost(hold_facts[0], code=first_attempt_code, worker=old_id, subject=f'{key} hold')
                second_attempt = hold_facts[1]
                assert isinstance(second_attempt, perennial.AttemptEnded), (key, second_attempt)
                assert isinstance(second_attempt.end, perennial.AttemptCompleted), (key, second_attempt)
                assert second_attempt.worker == new_id, (key, second_attempt, new_id)
                if children is not None:
                    gone_by = children.all_gone_by()
                    # guarantee: RR5
                    assert second_attempt.claimed_at >= gone_by, (
                        f'{key}: the retry was claimed at {second_attempt.claimed_at}, the last child was gone at {gone_by}'
                    )

                step_id = await inv.step_run_id(app, root, 2, prog.step)
                assert step_id is not None, f'{key}: step made no run'
                step_run = prog.step.ref(step_id)
                step_runs[('step', key)] = step_run
                step_facts = await inv.attempts(app, step_run)
                assert len(step_facts) == 1, (key, step_facts)
                assert isinstance(step_facts[0], perennial.AttemptEnded), (key, step_facts[0])
                assert isinstance(step_facts[0].end, perennial.AttemptCompleted), (key, step_facts[0])
                assert step_facts[0].worker == new_id, (key, step_facts[0], new_id)

                exit_code = second.terminate()
                assert exit_code == 0, f'{key}: replacement worker exit code {exit_code}: {second.log_tail()}'
                assert second.leaked_children() == [], f'{key}: a child survived the replacement stop'

        await check_fresh_app_reads(prog.definitions, scenario.url, outcomes)
        inv.check_effects_once(scenario.url, {'step': set(keys)})
        expected_starts: dict[tuple[str, str], int] = {}
        for key in keys:
            expected_starts[('hold', key)] = 2
            expected_starts[('step', key)] = 1
        inv.check_body_starts(scenario.url, expected_starts)
        await check_attempts_match_ledger(app, scenario.url, step_runs)
        inv.check_tokens_grow(scenario.url, 'hold')
        inv.check_tokens_grow(scenario.url, 'step')
        await inv.check_no_stuck_run(app)
