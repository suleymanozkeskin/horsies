# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""MOD-06: boot faults of child processes while a durable run and a task wait for their first seat."""

from __future__ import annotations

import pathlib
import subprocess
import time
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final

import pytest

import horsies
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import WORKER_BOOT_BOUND, WorkerProcess, live_worker_id, open_app
from tests.e2e.scenarios.helpers_a import check_attempts_match_ledger, check_fresh_app_reads
from tests.e2e.scenarios.helpers_j import DEATH_BOUND, attempts_of_run, drain_worker, stop_worker
from tests.e2e.scenarios.mix import send_task, start_run
from tests.e2e.scenarios.programs.boot_faults import (
    BUDGET_VARIABLE,
    FAULT_VARIABLE,
    HANG_SECONDS,
    BootFault,
    Done,
    Job,
    Program,
    program,
)
from tests.e2e.scenarios.programs.common import Mode

MODES: Final = [pytest.param(Mode.ISOLATED, id='isolated'), pytest.param(Mode.SHARED_ASYNC, id='shared_async')]
CHILD_BOOT_ATTEMPTS: Final = 3
"""The counted failed boots after which a worker with no other slot that can serve stops: the constant
`CHILD_BOOT_ATTEMPTS` of core/src/worker/executor/supervisor/boot.rs."""
EVERY_BOOT_FAILS: Final = 100
"""A budget far above `CHILD_BOOT_ATTEMPTS`: every boot of the worker fails."""
WORKER_EXIT_BOUND: Final = WORKER_BOOT_BOUND
"""How long a worker whose boot fails may take to stop: the boots (a second or two each, with their waits) on a loaded
machine."""
DEPLOYMENT_PROBLEM_EXIT_CODE: Final = 3
"""The public worker exit code `DEPLOYMENT_PROBLEM` (core/src/worker/run_end.rs; executor design, exit code partition)."""


@dataclass(frozen=True)
class Pair:
    """The task run and the durable run that a phase sends before its worker starts."""

    tag: str
    task: Any
    durable: Any

    @property
    def keys(self) -> tuple[str, str]:
        return (f'{self.tag}-task', f'{self.tag}-durable')

    @property
    def runs(self) -> tuple[Any, Any]:
        return (self.task, self.durable)


def worker_env(budget: pathlib.Path, fault: BootFault, failures: int) -> dict[str, str]:
    budget.write_text(str(failures), encoding='ascii')
    return {FAULT_VARIABLE: fault.value, BUDGET_VARIABLE: str(budget)}


async def send_pair(app: horsies.AsyncHorsies, prog: Program, tag: str) -> Pair:
    task = await send_task(app, prog.boot_task, Job(key=f'{tag}-task'))
    durable = await start_run(app, prog.boot_durable, Job(key=f'{tag}-durable'))
    return Pair(tag=tag, task=task, durable=durable)


def worker_lines(worker: WorkerProcess) -> list[str]:
    """The lines of the worker log, less the traceback lines of a child."""
    text = worker.log_path.read_text(encoding='utf-8', errors='replace')
    return [line for line in text.splitlines() if not line.startswith(('  ', 'Traceback'))]


def wait_for_exit(worker: WorkerProcess) -> tuple[int, float]:
    """The exit code of a worker that must stop by itself, and the seconds that it took."""
    began = time.monotonic()
    try:
        code = worker.process.wait(timeout=WORKER_EXIT_BOUND.total_seconds())
    except subprocess.TimeoutExpired:
        raise AssertionError(f'{worker.name} did not stop within {WORKER_EXIT_BOUND}: {worker_lines(worker)}') from None
    return code, time.monotonic() - began


async def check_nothing_claimed(app: horsies.AsyncHorsies, url: str, pair: Pair) -> None:
    """The runs of a worker that never booted a child stay as sent: the task run waits with no attempt, the durable run has
    had no wake-up, and no body started."""
    state = await app.state(pair.task)
    assert isinstance(state, horsies.Found) and isinstance(state.value.state, horsies.TaskRunOpen), state
    assert state.value.state.code is horsies.TaskRunStateCode.WAITING, state
    assert await inv.attempts(app, pair.task) == (), f'{pair.tag}: the task run was claimed'
    wake_ups = inv.events_of(await inv.history(app, pair.durable), horsies.WakeUpEndedEvent)
    assert wake_ups == [], f'{pair.tag}: the durable run had a wake-up: {wake_ups}'
    assert isinstance(await app.wait(pair.durable, max_wait=timedelta(0)), horsies.StillOpen)
    assert [s for s in ledger.body_starts(url) if s.key in pair.keys] == [], f'{pair.tag}: a body started'


async def check_served_with_one_attempt(app: horsies.AsyncHorsies, pair: Pair) -> list[tuple[Any, object]]:
    """Both runs end Completed, and the task run has exactly one attempt: the failed boots charged none."""
    outcomes: list[tuple[Any, object]] = []
    for key, run in zip(pair.keys, pair.runs, strict=True):
        end = await app.wait(run, max_wait=DEATH_BOUND)
        assert end == horsies.Completed(Done(key=key)), f'{key}: {end}'
        outcomes.append((run, end))
    (attempt,) = await attempts_of_run(app, pair.task)
    assert attempt.number == 1 and attempt.claims == 1, f'{pair.tag}: {attempt}'
    assert isinstance(attempt.end, horsies.AttemptCompleted), f'{pair.tag}: {attempt}'
    return outcomes


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODES)
async def test_mod_06_boot_faults_cost_no_attempt_and_a_worker_whose_children_cannot_boot_stops_before_any_claim(
    scenario: Scenario, mode: Mode, tmp_path: pathlib.Path
) -> None:
    prog = program(mode)
    locator = f'tests.e2e.scenarios.programs.boot_faults:app_{mode.value}'
    budget = tmp_path / 'budget'
    pairs: dict[str, Pair] = {}
    outcomes: list[tuple[Any, object]] = []
    async with open_app(prog.definitions, scenario.url) as app:
        # A healthy worker opens the id range of the fresh database and stops: the next runs wait for no worker.
        primer = scenario.workers.start(locator, name='primer', env=worker_env(budget, BootFault.NONE, 0))
        await live_worker_id(app, primer.pid)
        await stop_worker(app, primer)

        # A start hook that raises, and one that runs past its bound: the worker refuses to serve and stops, at the
        # bound of the hook (not after its sleep), before it claims anything.
        for tag, fault in (('raise', BootFault.RAISE), ('hang', BootFault.HANG)):
            pairs[tag] = await send_pair(app, prog, tag)
            worker = scenario.workers.start(locator, name=tag, env=worker_env(budget, fault, 1))
            code, seconds = wait_for_exit(worker)
            assert code != 0, f'{tag}: the worker stopped with exit code 0'
            refusal = 'worker refused (CHILD_START_HOOK_FAILED)'
            assert any(line.startswith(refusal) for line in worker_lines(worker)), worker_lines(worker)
            assert budget.read_text(encoding='ascii') == '0', f'{tag}: the hook did not run'
            assert seconds < HANG_SECONDS / 2, f'{tag}: the worker waited {seconds:.1f} s: the hook was not cut at its bound'
            await check_nothing_claimed(app, scenario.url, pairs[tag])

        # A loop that fails once at the boot of a child: the boot is counted and repeated, the runs are served.
        pairs['loop1'] = await send_pair(app, prog, 'loop1')
        worker = scenario.workers.start(locator, name='loop1', env=worker_env(budget, BootFault.LOOP, 1))
        outcomes += await check_served_with_one_attempt(app, pairs['loop1'])
        assert worker.alive(), f'loop1: the worker stopped: {worker_lines(worker)}'
        assert budget.read_text(encoding='ascii') == '0', 'loop1: the loop did not fail'
        failed = [line for line in worker_lines(worker) if line.startswith('Child boot attempt')]
        assert len(failed) == 1 and failed[0].startswith(f'Child boot attempt 1/{CHILD_BOOT_ATTEMPTS} failed on slot 0'), failed
        drain_worker(worker)

        # A loop that fails at every boot: after CHILD_BOOT_ATTEMPTS counted boots the worker stops, before any claim.
        pairs['loopall'] = await send_pair(app, prog, 'loopall')
        worker = scenario.workers.start(locator, name='loopall', env=worker_env(budget, BootFault.LOOP, EVERY_BOOT_FAILS))
        code, _ = wait_for_exit(worker)
        assert code != 0, 'loopall: the worker stopped with exit code 0'
        lines = worker_lines(worker)
        refusal = f'worker refused (CHILD_BOOT_ATTEMPTS_EXHAUSTED): {CHILD_BOOT_ATTEMPTS} child boot attempts failed'
        assert any(line.startswith(refusal) for line in lines), lines
        boots = [line for line in lines if line.startswith('Child boot attempt')]
        assert [b.split(' failed')[0] for b in boots] == [
            f'Child boot attempt {n}/{CHILD_BOOT_ATTEMPTS}' for n in range(1, CHILD_BOOT_ATTEMPTS + 1)
        ], boots
        assert budget.read_text(encoding='ascii') == str(EVERY_BOOT_FAILS - CHILD_BOOT_ATTEMPTS), 'a boot that was not counted'
        await check_nothing_claimed(app, scenario.url, pairs['loopall'])

        # A healthy worker serves every run that waited: no attempt was charged to any of them.
        final = scenario.workers.start(locator, name='final', env=worker_env(budget, BootFault.NONE, 0))
        await live_worker_id(app, final.pid)
        for tag in ('raise', 'hang', 'loopall'):
            outcomes += await check_served_with_one_attempt(app, pairs[tag])

        # outcome_everywhere, effects_once, bodies_bounded, history_matches_effects, no_stuck_run
        await check_fresh_app_reads(prog.definitions, scenario.url, outcomes)
        every_key = {key for pair in pairs.values() for key in pair.keys}
        inv.check_effects_once(scenario.url, {'boot': every_key})
        inv.check_body_starts(scenario.url, {('boot', key): 1 for key in every_key})
        await check_attempts_match_ledger(
            app, scenario.url, {('boot', pair.keys[0]): pair.task for pair in pairs.values()}
        )
        for pair in pairs.values():
            codes = [e.ended_how for e in inv.events_of(await inv.history(app, pair.durable), horsies.WakeUpEndedEvent)]
            assert horsies.WakeUpEndCode.WORKER_LOST not in codes and horsies.WakeUpEndCode.SEAT_DEFECT not in codes, codes
        await inv.check_no_stuck_run(app)


@pytest.mark.xfail(
    strict=True,
    reason=(
        'a worker that cannot start a child exits DEPLOYMENT_PROBLEM (3), the public worker exit code (executor design, '
        'exit code partition: a child start hook failure and exhausted child boots); the Python CLI exits 2 '
        '(EXIT_REFUSED) for every refusal, with the message `worker refused (CHILD_START_HOOK_FAILED)` (suspected: '
        '_cmd_worker in clients/python/horsies/core/cli.py maps each Err to EXIT_REFUSED and does not use '
        'core/src/worker/run_end.rs; twins: the TypeScript and Rust worker commands)'
    ),
)
@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODES)
async def test_mod_06_bug_a_worker_whose_start_hook_fails_exits_deployment_problem(
    scenario: Scenario, mode: Mode, tmp_path: pathlib.Path
) -> None:
    locator = f'tests.e2e.scenarios.programs.boot_faults:app_{mode.value}'
    worker = scenario.workers.start(locator, name='raise', env=worker_env(tmp_path / 'budget', BootFault.RAISE, 1))
    code, _ = wait_for_exit(worker)
    assert code == DEPLOYMENT_PROBLEM_EXIT_CODE, f'exit code {code}: {worker_lines(worker)}'


@pytest.mark.xfail(
    strict=True,
    reason=(
        'a child that cannot create its event loop at boot (OSError EMFILE) reports its cause: the boot failure line '
        'names the resource shortage (EMFILE) or the task loop; the Python child lets the exception end the process '
        'and the worker reports "the child ended before it was ready: child died: exit code 1" (suspected: '
        'run_child_with_app in clients/python/horsies/core/worker/child_main.py creates the loop before the core can '
        'send a boot failure frame; the core knows the causes TaskLoopCreateFailed and ResourceShortage)'
    ),
)
@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODES)
async def test_mod_06_bug_a_child_that_cannot_create_its_loop_reports_the_loop_as_the_cause(
    scenario: Scenario, mode: Mode, tmp_path: pathlib.Path
) -> None:
    locator = f'tests.e2e.scenarios.programs.boot_faults:app_{mode.value}'
    worker = scenario.workers.start(locator, name='loop', env=worker_env(tmp_path / 'budget', BootFault.LOOP, EVERY_BOOT_FAILS))
    wait_for_exit(worker)
    boots = [line for line in worker_lines(worker) if line.startswith('Child boot attempt')]
    assert len(boots) == CHILD_BOOT_ATTEMPTS, boots
    causes = ('EMFILE', 'event loop for async tasks')
    assert all(any(cause in line for cause in causes) for line in boots), boots
