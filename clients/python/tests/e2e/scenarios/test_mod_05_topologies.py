# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""MOD-05: worker topologies: isolated-only, shared-only and mixed, one after the other on one database."""

from __future__ import annotations

from collections import Counter
from datetime import timedelta
from typing import Any, Final

import pytest

import horsies
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import WORKER_BOOT_BOUND, WorkerProcess, live_worker_id, open_app, wait_until
from tests.e2e.scenarios.helpers_a import check_fresh_app_reads, wait_for_end
from tests.e2e.scenarios.helpers_j import DEATH_BOUND, MODE_PARAMS
from tests.e2e.scenarios.mix import send_task, start_run, wait_body_starts
from tests.e2e.scenarios.programs.common import Mode
from tests.e2e.scenarios.programs.topologies import HOLD_GATE, Done, Family, Job, body_name, program

LOCATOR: Final = 'tests.e2e.scenarios.programs.topologies:app_'
UNSERVED_ISOLATED_ROUTE: Final = 'queue default ISOLATED'
"""The subject that `ops.check_live` gives a waiting route of the isolated class on the default queue."""
SNAPSHOT_BOUND: Final = WORKER_BOOT_BOUND * 2
"""How long a worker may take to write its first snapshot (children listed): the worker writes it at its boot and then
about every 30 s; twice the boot bound covers a loaded machine."""


async def children_modes(app: horsies.AsyncHorsies, pid: int) -> frozenset[horsies.ExecutionKind]:
    """The seat kinds of the child processes that the snapshot of the worker `pid` lists, once it lists any."""

    async def read() -> frozenset[horsies.ExecutionKind] | None:
        health = await app.ops.health()
        assert isinstance(health, horsies.Found), health
        for facts in health.value.workers:
            if isinstance(facts, horsies.WorkerFacts) and facts.pid == pid and facts.child_processes:
                return frozenset(child.mode for child in facts.child_processes)
        return None

    return await wait_until(read, bound=SNAPSHOT_BOUND, what=f'the snapshot of worker {pid} with its child processes')


async def stop_worker(app: horsies.AsyncHorsies, worker: WorkerProcess) -> None:
    """Stop the worker with a drain (SIGTERM) and wait until no worker is live: the next topology starts alone."""
    assert worker.terminate() == 0, f'{worker.name} did not stop cleanly: {worker.log_tail()}'

    async def none_live() -> bool | None:
        health = await app.ops.health()
        assert isinstance(health, horsies.Found), health
        return True if not any(getattr(w, 'state', None) is horsies.WorkerStateCode.LIVE for w in health.value.workers) else None

    await wait_until(none_live, bound=WORKER_BOOT_BOUND, what=f'{worker.name} no longer live')


async def send_family(app: horsies.AsyncHorsies, family: Family, tag: str, *, hold: bool) -> dict[str, Any]:
    """Send the task of the family, start its durable function and its graph, each with a key of its own."""
    runs: dict[str, Any] = {}
    key = f'{family.mode.value}-{tag}-task'
    runs[key] = await send_task(app, family.task, Job(key=key, hold=hold))
    key = f'{family.mode.value}-{tag}-durable'
    runs[key] = await start_run(app, family.durable, Job(key=key, hold=hold))
    key = f'{family.mode.value}-{tag}-graph'
    runs[key] = await start_run(app, family.graph, Job(key=key, hold=hold))
    return runs


async def check_all_completed(app: horsies.AsyncHorsies, runs: dict[str, Any]) -> list[tuple[Any, object]]:
    """Every run ended Completed(Done(key)); gives `(run, outcome)` pairs for the fresh-app read."""
    read: list[tuple[Any, object]] = []
    for key, run in runs.items():
        end = await wait_for_end(app, run, bound=DEATH_BOUND)
        assert end == horsies.Completed(Done(key=key)), f'{key}: {end}'
        read.append((run, end))
    return read


async def run_states(app: horsies.AsyncHorsies, state: horsies.TaskRunStateCode) -> list[str]:
    """The task names of the task runs that are in `state` now."""
    found = await app.ops.list_runs(horsies.RunFilter.task_runs(state=state), page_size=inv.PAGE_SIZE)
    assert isinstance(found, horsies.Found), found
    return sorted(item.name for item in found.value.items)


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
        assert await children_modes(app, worker.pid) == {horsies.ExecutionKind.ISOLATED}
        runs = await send_family(app, family, 'a', hold=False)
        outcomes += await check_all_completed(app, runs)
        expected_effects[body_name(mode)] |= set(runs)
        await stop_worker(app, worker)

        # 2. Shared-only worker: the shared families complete; the isolated family waits on a route that no live worker serves.
        worker = scenario.workers.start(f'{LOCATOR}shared_only', name='shared-only')
        await live_worker_id(app, worker.pid)
        assert await children_modes(app, worker.pid) == {
            horsies.ExecutionKind.SHARED_ASYNC, horsies.ExecutionKind.SHARED_THREAD
        }
        runs = await send_family(app, family, 'b', hold=False)
        waiting: dict[str, Any] = {}
        match mode:
            case Mode.SHARED_ASYNC | Mode.SHARED_THREAD:
                outcomes += await check_all_completed(app, runs)
                expected_effects[body_name(mode)] |= set(runs)
                live = await app.ops.check_live()
                found = {p.code for p in live.problems} if isinstance(live, horsies.LiveCheckFoundProblems) else set()
                assert horsies.CheckProblemCode.WAITING_WORK_ON_UNSERVED_ROUTE not in found, live
            case Mode.ISOLATED:
                # A shared job sent after the isolated ones completes: the worker has claimed again since, and it left them.
                control = prog.families[Mode.SHARED_ASYNC]
                control_runs = await send_family(app, control, 'ctl', hold=False)
                outcomes += await check_all_completed(app, control_runs)
                expected_effects[body_name(Mode.SHARED_ASYNC)] |= set(control_runs)
                for key, run in runs.items():
                    assert isinstance(await app.wait(run, max_wait=timedelta(0)), horsies.StillOpen), key
                started_in_b = [s.key for s in ledger.body_starts(scenario.url, body_name(Mode.ISOLATED)) if '-b-' in s.key]
                assert started_in_b == [], f'isolated bodies of the waiting family started: {started_in_b}'
                live = await app.ops.check_live()
                assert isinstance(live, horsies.LiveCheckFoundProblems), live
                subjects = {p.subject.text for p in live.problems if p.code is horsies.CheckProblemCode.WAITING_WORK_ON_UNSERVED_ROUTE}
                assert UNSERVED_ISOLATED_ROUTE in subjects, live
                waiting = runs
        await stop_worker(app, worker)

        # 3. Mixed worker with one seat per mode: the waiting isolated family completes; claims fill each mode's seat.
        worker = scenario.workers.start(f'{LOCATOR}mixed', name='mixed')
        await live_worker_id(app, worker.pid)
        assert await children_modes(app, worker.pid) == {
            horsies.ExecutionKind.ISOLATED, horsies.ExecutionKind.SHARED_ASYNC, horsies.ExecutionKind.SHARED_THREAD
        }
        outcomes += await check_all_completed(app, waiting)
        expected_effects[body_name(mode)] |= set(waiting)
        held: dict[str, Any] = {}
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
        assert await run_states(app, horsies.TaskRunStateCode.RUNNING) == sorted(family_names(prog, mode, others))
        assert await run_states(app, horsies.TaskRunStateCode.CLAIMED) == []
        assert await run_states(app, horsies.TaskRunStateCode.WAITING) == [family.task.name] * 2
        ledger.open_gate(scenario.url, HOLD_GATE)
        for key, run in held.items():
            end = await wait_for_end(app, run, bound=DEATH_BOUND)
            assert end == horsies.Completed(Done(key=key)), f'{key}: {end}'
            outcomes.append((run, end))
        for key in held:
            expected_effects[f"top_{key.split('-held-')[0]}"].add(key)

        # outcome_everywhere, effects_once, bodies_bounded, no_stuck_run
        await check_fresh_app_reads(prog.definitions, scenario.url, outcomes)
        inv.check_effects_once(scenario.url, expected_effects)
        counted = Counter((s.body, s.key) for s in ledger.body_starts(scenario.url))
        assert set(counted.values()) == {1}, f'a body started more than once: {counted}'
        await inv.check_no_stuck_run(app)


def family_names(prog: Any, mode: Mode, others: list[Family]) -> list[str]:
    """The task names of the three bodies that stand at the gate: one of `mode` and one of each other mode."""
    return [prog.families[mode].task.name, *[family.task.name for family in others]]
