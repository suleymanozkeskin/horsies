# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""MOD-04: durable runs on a worker with one seat of their mode."""

from __future__ import annotations

import time
from typing import Final

import pytest

import perennial
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import live_worker_id, open_app
from tests.e2e.scenarios.helpers_a import check_attempts_match_ledger, check_fresh_app_reads, wait_for_end
from tests.e2e.scenarios.helpers_j import MODE_PARAMS, attempts_of_run
from tests.e2e.scenarios.mix import start_run, task_step_run
from tests.e2e.scenarios.programs.common import Mode
from tests.e2e.scenarios.programs.one_seat import (
    LINGER,
    STEP_TIMEOUT,
    STEPS_PER_RUN,
    ChainIn,
    Chained,
    program,
    step_key,
)

RUNS: Final = ('a', 'b')
ENDINGS_THAT_ARE_NOT_LOSSES: Final = frozenset({
    perennial.WakeUpEndCode.SUSPENDED, perennial.WakeUpEndCode.RE_ARMED, perennial.WakeUpEndCode.YIELDED,
    perennial.WakeUpEndCode.WORKFLOW_RUN_ENDED,
})


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODE_PARAMS)
async def test_mod_04_a_lingering_wake_up_gives_its_only_seat_to_its_step_and_no_step_times_out_waiting(
    scenario: Scenario, mode: Mode
) -> None:
    prog = program(mode)
    worker = scenario.workers.start(f'tests.e2e.scenarios.programs.one_seat:app_{mode.value}', name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)
        began = time.monotonic()
        roots = {run: await start_run(app, prog.chain3, ChainIn(run=run)) for run in RUNS}
        ends = {run: await wait_for_end(app, root, bound=LINGER) for run, root in roots.items()}
        elapsed = time.monotonic() - began
        # Without preemption the first step of a run could start only after the wake-up's linger (30 s) ended.
        # guarantee: D54p
        assert elapsed < LINGER.total_seconds(), f'both runs took {elapsed:.1f} s, the linger is {LINGER}'
        for run, end in ends.items():
            # guarantee: D55p
            assert end == perennial.Completed(Chained(run=run, steps=STEPS_PER_RUN)), f'{run}: {end}'

        # outcome_everywhere
        for run, root in roots.items():
            await inv.check_workflow_end(app, root, perennial.RunEndKind.COMPLETED, ends[run])
        await check_fresh_app_reads(prog.definitions, scenario.url, [(roots[r], ends[r]) for r in RUNS])
        # effects_once
        keys = {step_key(run, number) for run in RUNS for number in range(1, STEPS_PER_RUN + 1)}
        inv.check_effects_once(scenario.url, {'step': keys})
        inv.check_body_starts(scenario.url, {('step', key): 1 for key in keys})
        # No step ended TASK_TIMEOUT (its wait for the seat is not part of its timeout): one completed attempt each.
        step_runs = {
            ('step', step_key(run, number)): await task_step_run(app, roots[run], number, prog.work)
            for run in RUNS for number in range(1, STEPS_PER_RUN + 1)
        }
        await check_attempts_match_ledger(app, scenario.url, step_runs)
        for key, run_ref in step_runs.items():
            (attempt,) = await attempts_of_run(app, run_ref)
            # guarantee: D56p
            assert isinstance(attempt.end, perennial.AttemptCompleted), f'{key}: {attempt}'
            assert attempt.began_at is not None
            worked = (attempt.end.ended_at - attempt.began_at).total_seconds()
            assert worked < STEP_TIMEOUT.total_seconds(), f'{key}: the step ran {worked:.2f} s from its own start'
            assert attempt.claimed_at <= attempt.began_at, f'{key}: the attempt began before its claim: {attempt}'
            assert attempt.began_at <= attempt.end.ended_at, f'{key}: the attempt ended before it began: {attempt}'
        # history_matches_effects: every wake-up of both runs ended as a suspend or a clean end, none as a loss; the
        # lingering wake-ups released their seat by suspending: each runs' suspended wake-up exists, has valid times
        # and ended at or before the run's end event.
        suspended = 0
        for run, root in roots.items():
            events = await inv.history(app, root)
            wake_ups = inv.events_of(events, perennial.WakeUpEndedEvent)
            assert wake_ups, f'{run}: no wake-up ended'
            assert all(w.began_at <= w.ended_at for w in wake_ups), f'{run}: a wake-up ended before it began: {wake_ups}'
            codes = [e.ended_how for e in wake_ups]
            assert all(code in ENDINGS_THAT_ARE_NOT_LOSSES for code in codes), f'{run}: {codes}'
            suspended_events = [e for e in wake_ups if e.ended_how is perennial.WakeUpEndCode.SUSPENDED]
            assert suspended_events, f'{run}: no wake-up ended SUSPENDED: no wake-up gave its seat to its step'
            ended_at = next(at for at, e in events if isinstance(e, perennial.WorkflowRunEndedEvent))
            assert all(e.ended_at <= ended_at for e in suspended_events), f'{run}: {suspended_events}'
            suspended += len(suspended_events)
        assert suspended >= 1, 'no wake-up ended SUSPENDED: no wake-up gave its seat to its step'
        await inv.check_no_stuck_run(app)
