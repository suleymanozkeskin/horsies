# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""MOD-05: worker topologies: isolated-only, shared-only and mixed, one after the other on one database."""

from __future__ import annotations

import asyncio
import subprocess
from collections import Counter
from datetime import timedelta
from typing import Any, Final

import pytest

import perennial
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import WORKER_BOOT_BOUND, live_worker_id, open_app
from tests.e2e.scenarios.helpers_a import check_fresh_app_reads, wait_for_end
from tests.e2e.scenarios.helpers_j import DEATH_BOUND, MODE_PARAMS, children_modes, run_states, stop_worker
from tests.e2e.scenarios.mix import send_task, start_run, wait_body_starts
from tests.e2e.scenarios.programs.common import Mode
from tests.e2e.scenarios.programs.topologies import HOLD_GATE, Done, Family, Job, Program, body_name, program

LOCATOR: Final = 'tests.e2e.scenarios.programs.topologies:app_'
UNSERVED_ISOLATED_ROUTE: Final = 'queue default ISOLATED'
"""The subject that `ops.check_live` gives a waiting route of the isolated class on the default queue."""
async def send_family(app: perennial.AsyncPerennial, family: Family, tag: str, *, hold: bool) -> dict[str, Any]:  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
    """Send the task of the family, start its durable function and its graph, each with a key of its own."""
    runs: dict[str, Any] = {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
    key = f'{family.mode.value}-{tag}-task'
    runs[key] = await send_task(app, family.task, Job(key=key, hold=hold))
    key = f'{family.mode.value}-{tag}-durable'
    runs[key] = await start_run(app, family.durable, Job(key=key, hold=hold))
    key = f'{family.mode.value}-{tag}-graph'
    runs[key] = await start_run(app, family.graph, Job(key=key, hold=hold))
    return runs


async def check_all_completed(app: perennial.AsyncPerennial, runs: dict[str, Any]) -> list[tuple[Any, object]]:  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
    """Every run ended Completed(Done(key)); gives `(run, outcome)` pairs for the fresh-app read."""
    read: list[tuple[Any, object]] = []
    for key, run in runs.items():
        end = await wait_for_end(app, run, bound=DEATH_BOUND)
        # guarantee: L14
        assert end == perennial.Completed(Done(key=key)), f'{key}: {end}'
        read.append((run, end))
    return read


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODE_PARAMS)
async def test_mod_05_each_topology_serves_the_routes_its_children_serve_and_a_mixed_worker_claims_by_mode(
    scenario: Scenario, mode: Mode
) -> None:
    prog = program()
    family = prog.families[mode]
    others = [prog.families[m] for m in Mode if m is not mode]
    expected_effects: dict[str, set[str]] = {body_name(m): set() for m in Mode}
    outcomes: list[tuple[Any, object]] = []
    async with open_app(prog.definitions, scenario.url) as app:
        # 1. Isolated-only worker: every family completes, the shared families on isolated seats.
        worker = scenario.workers.start(f'{LOCATOR}isolated_only', name='isolated-only')
        await live_worker_id(app, worker.pid)
        # guarantee: X2
        assert await children_modes(app, worker.pid) == {perennial.ExecutionKind.ISOLATED}
        runs = await send_family(app, family, 'a', hold=False)
        outcomes += await check_all_completed(app, runs)
        expected_effects[body_name(mode)] |= set(runs)
        await stop_worker(app, worker)

        # 2. Shared-only worker: the shared families complete; the isolated family waits on a route that no live worker serves.
        worker = scenario.workers.start(f'{LOCATOR}shared_only', name='shared-only')
        await live_worker_id(app, worker.pid)
        # guarantee: B10
        assert await children_modes(app, worker.pid) == {
            perennial.ExecutionKind.SHARED_ASYNC, perennial.ExecutionKind.SHARED_THREAD
        }
        runs = await send_family(app, family, 'b', hold=False)
        waiting: dict[str, Any] = {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
        match mode:
            case Mode.SHARED_ASYNC | Mode.SHARED_THREAD:
                outcomes += await check_all_completed(app, runs)
                expected_effects[body_name(mode)] |= set(runs)
                live = await app.ops.check_live()
                found = {p.code for p in (*live.problems, *live.findings)} if isinstance(live, perennial.LiveCheckReport) else set()
                # guarantee: C4
                assert perennial.CheckProblemCode.WAITING_WORK_ON_UNSERVED_ROUTE not in found, live
            case Mode.ISOLATED:
                # A shared job sent after the isolated ones completes: the worker has claimed again since, and it left them.
                control = prog.families[Mode.SHARED_ASYNC]
                control_runs = await send_family(app, control, 'ctl', hold=False)
                outcomes += await check_all_completed(app, control_runs)
                expected_effects[body_name(Mode.SHARED_ASYNC)] |= set(control_runs)
                for key, run in runs.items():
                    assert isinstance(await app.wait(run, max_wait=timedelta(0)), perennial.StillOpen), key
                started_in_b = [s.key for s in ledger.body_starts(scenario.url, body_name(Mode.ISOLATED)) if '-b-' in s.key]
                assert started_in_b == [], f'isolated bodies of the waiting family started: {started_in_b}'
                live = await app.ops.check_live()
                assert isinstance(live, perennial.LiveCheckReport), live
                subjects = {p.subject.text for p in (*live.problems, *live.findings) if p.code is perennial.CheckProblemCode.WAITING_WORK_ON_UNSERVED_ROUTE}
                assert UNSERVED_ISOLATED_ROUTE in subjects, live
                # The control runs show that the worker made claim passes while the isolated task waited.
                task_run = runs[f'{mode.value}-b-task']
                state = await app.state(task_run)
                # guarantee: L14
                assert (
                    isinstance(state, perennial.Found)
                    and isinstance(state.value.state, perennial.TaskRunOpen)
                    and state.value.state.code is perennial.TaskRunStateCode.WAITING
                    and await inv.attempts(app, task_run) == ()
                ), state
                waiting = runs
        await stop_worker(app, worker)

        # 3. Mixed worker with one seat per mode: the waiting isolated family completes; claims fill each mode's seat.
        worker = scenario.workers.start(f'{LOCATOR}mixed', name='mixed')
        await live_worker_id(app, worker.pid)
        assert await children_modes(app, worker.pid) == {
            perennial.ExecutionKind.ISOLATED, perennial.ExecutionKind.SHARED_ASYNC, perennial.ExecutionKind.SHARED_THREAD
        }
        outcomes += await check_all_completed(app, waiting)
        expected_effects[body_name(mode)] |= set(waiting)
        held: dict[str, Any] = {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
        for index in range(3):
            key = f'{mode.value}-held-{index}'
            held[key] = await send_task(app, family.task, Job(key=key, hold=True))
        for other in others:
            key = f'{other.mode.value}-held-0'
            held[key] = await send_task(app, other.task, Job(key=key, hold=True))
        await wait_body_starts(scenario.url, body_name(mode), next(iter(held)), 1)
        for other in others:
            await wait_body_starts(scenario.url, body_name(other.mode), f'{other.mode.value}-held-0', 1)
        # Three seats, one of each mode, and five runs: each seat runs one body, nothing is claimed ahead, and the two
        # extra runs of `mode` wait. A claim that counted the sum of the seats would hold more of one mode.
        assert await run_states(app, perennial.TaskRunStateCode.RUNNING) == sorted(family_names(prog, mode, others))
        assert await run_states(app, perennial.TaskRunStateCode.CLAIMED) == []
        assert await run_states(app, perennial.TaskRunStateCode.WAITING) == [family.task.name] * 2
        ledger.open_gate(scenario.url, HOLD_GATE)
        for key, run in held.items():
            end = await wait_for_end(app, run, bound=DEATH_BOUND)
            assert end == perennial.Completed(Done(key=key)), f'{key}: {end}'
            outcomes.append((run, end))
        for key in held:
            expected_effects[f"top_{key.split('-held-')[0]}"].add(key)

        # outcome_everywhere, effects_once, bodies_bounded, no_stuck_run
        await check_fresh_app_reads(prog.definitions, scenario.url, outcomes)
        inv.check_effects_once(scenario.url, expected_effects)
        counted = Counter((s.body, s.key) for s in ledger.body_starts(scenario.url))
        assert set(counted.values()) == {1}, f'a body started more than once: {counted}'
        await inv.check_no_stuck_run(app)


def family_names(prog: Program, mode: Mode, others: list[Family]) -> list[str]:
    """The task names of the three bodies that stand at the gate: one of `mode` and one of each other mode."""
    return [prog.families[mode].task.name, *[family.task.name for family in others]]


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_mod_05_a_worker_without_isolated_children_refuses_definitions_with_an_isolated_task(
    scenario: Scenario,
) -> None:
    worker = scenario.workers.start(f'{LOCATOR}shared_only_every_mode', name='no-isolated-seat')
    try:
        code = await asyncio.to_thread(worker.process.wait, WORKER_BOOT_BOUND.total_seconds())
    except subprocess.TimeoutExpired:
        raise AssertionError(f'the worker did not refuse its definitions: {worker.log_tail()}') from None
    log = worker.log_path.read_text(encoding='utf-8', errors='replace')
    # guarantee: L14
    assert code != 0 and 'WORKER_HAS_NO_SEAT_FOR_TASK_MODE' in log, (code, worker.log_tail())
