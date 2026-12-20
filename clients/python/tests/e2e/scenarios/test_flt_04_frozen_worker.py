# pyright: reportPrivateUsage=false, reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario FLT-04: a SIGSTOPped worker with durable steps in flight is declared dead, its steps retry on another
worker, and it writes nothing when it continues."""

from __future__ import annotations

import signal
import time
from collections import Counter
from datetime import timedelta
from typing import Any, Final

import psutil
import pytest

import horsies
from horsies._runs import WORKER_EXIT_CODE_NUMBERS, WorkerExitCode
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import (
    WORKER_STOP_BOUND,
    WorkerProcess,
    live_worker_id,
    open_app,
    wait_until,
    when_range_open,
)
from tests.e2e.scenarios.helpers_a import (
    check_attempts_match_ledger,
    check_fresh_app_reads,
    wait_for_end,
)
from tests.e2e.scenarios.mix import STEP_BOUND, task_step_run
from tests.e2e.scenarios.programs import batch_import
from tests.e2e.scenarios.programs.common import (
    BEAT_INTERVAL,
    LIVENESS_MARGIN,
    SELF_STOP_AFTER,
    Mode,
)

CHILD_KILL_WAIT: Final = timedelta(seconds=5)
"""`CHILD_KILL_WAIT_MICROS` of `core/src/core/defaults.rs` (5 s), the child-kill wait of the liveness timing."""
REAPER_PASS_INTERVAL: Final = timedelta(seconds=30)
"""The default `check_interval` of a worker's recovery pass (`core/src/core/config/recovery.rs`, 30 s)."""
DEATH_SPAN: Final = SELF_STOP_AFTER + BEAT_INTERVAL + CHILD_KILL_WAIT + LIVENESS_MARGIN
"""`WorkerLivenessTiming::death_span` of `core/src/worker/liveness.rs`: 3 + 1 + 5 + 1 = 10 s."""
RECOVERY_BOUND: Final = DEATH_SPAN + 3 * REAPER_PASS_INTERVAL + STEP_BOUND
"""From SIGSTOP to the recovered attempts: the 10 s death span, three recovery passes, and the boot of W2."""
MODE_PARAMS: Final = [
    pytest.param(Mode.SHARED_ASYNC, id='shared_async'),
    pytest.param(Mode.ISOLATED, id='isolated'),
]
KEYS: Final = tuple(batch_import.item_key(item) for item in batch_import.ITEMS)


def worker_tree_pids(worker: WorkerProcess) -> set[int]:
    return {worker.pid} | {process.pid for process in worker.descendants()}


async def read_worker_state(app: horsies.AsyncHorsies, worker_id: horsies.WorkerId) -> horsies.WorkerStateCode | None:
    health = await app.ops.health()
    if not isinstance(health, horsies.Found):
        return None
    for facts in health.value.workers:
        if isinstance(facts, horsies.WorkerFacts) and facts.id == worker_id:
            return facts.state
    return None


async def wait_worker_state(
    app: horsies.AsyncHorsies, worker_id: horsies.WorkerId, target: horsies.WorkerStateCode, *, bound: timedelta, what: str
) -> horsies.WorkerStateCode:
    async def read() -> horsies.WorkerStateCode | None:
        state = await read_worker_state(app, worker_id)
        return state if state is target else None

    return await wait_until(read, bound=bound, what=what)


async def wait_starts(url: str, *, prior: int, pids: set[int], what: str) -> list[ledger.BodyStart]:
    async def read() -> list[ledger.BodyStart] | None:
        starts = ledger.body_starts(url, 'import')
        new = starts[prior:]
        if len(new) >= len(KEYS) and all(start.pid in pids for start in new):
            return starts
        return None

    return await wait_until(read, bound=STEP_BOUND, what=what)


async def wait_process_exit(worker: WorkerProcess, *, bound: timedelta) -> int:
    async def read() -> int | None:
        return worker.process.poll()

    return await wait_until(read, bound=bound, what=f'the exit of worker {worker.name}')


async def check_step_attempts(app: horsies.AsyncHorsies, step_runs: dict[str, Any], *, w1: horsies.WorkerId, w2: horsies.WorkerId) -> None:  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
    for key, run in step_runs.items():
        facts = await inv.attempts(app, run)
        assert len(facts) == 2, (key, facts)
        first, second = facts
        assert isinstance(first, horsies.AttemptEnded) and first.worker == w1, (key, first)
        end = first.end
        assert isinstance(end, horsies.AttemptEndedByHorsies), (key, end)
        assert end.code is horsies.BuiltInCode.ATTEMPT_LOST_WITH_WORKER, (key, end)
        assert end.ended_by is horsies.EndedBy.RECOVERY, (key, end)
        assert isinstance(second, horsies.AttemptEnded) and second.worker == w2, (key, second)
        assert isinstance(second.end, horsies.AttemptCompleted), (key, second)


async def task_snapshot(app: horsies.AsyncHorsies, step_runs: dict[str, Any]) -> dict[str, tuple[Any, ...]]:  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
    return {key: await inv.attempts(app, run) for key, run in step_runs.items()}


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODE_PARAMS)
async def test_flt_04_frozen_worker_declared_dead_recovers_and_writes_nothing_on_resume(
    scenario: Scenario, mode: Mode
) -> None:
    prog = batch_import.program(mode)
    locator = f'tests.e2e.scenarios.programs.batch_import:app_{mode.value}'
    w1 = scenario.workers.start(locator, name='w1')

    async with open_app(prog.definitions, scenario.url) as app:
        w1_id = await live_worker_id(app, w1.pid)
        started = await when_range_open(lambda: app.start(prog.batch_import, batch_import.BatchIn(batch_import.BATCH_ID, batch_import.ITEMS)))
        assert isinstance(started, horsies.Started), started
        root = started.run
        w1_pids = worker_tree_pids(w1)
        starts_w1 = await wait_starts(scenario.url, prior=0, pids=w1_pids, what='six import bodies of W1 at the gate')
        assert len(starts_w1) == len(KEYS), starts_w1

        w2 = scenario.workers.start(locator, name='w2')
        w2_id = await live_worker_id(app, w2.pid)
        w2_pids = worker_tree_pids(w2)

        stopped_at = time.monotonic()
        w1.stop_signal(signal.SIGSTOP)
        starts_both = await wait_starts(
            scenario.url, prior=len(KEYS), pids=w2_pids, what='six retried import bodies of W2 at the gate'
        )
        assert time.monotonic() - stopped_at >= DEATH_SPAN.total_seconds(), 'W1 was declared dead before its death span'
        assert psutil.Process(w1.pid).status() == psutil.STATUS_STOPPED, 'W1 was not frozen at the recovery'
        assert Counter(start.key for start in starts_both[: len(KEYS)]) == Counter(KEYS), starts_both
        assert Counter(start.key for start in starts_both[len(KEYS) :]) == Counter(KEYS), starts_both

        ledger.open_gate(scenario.url, batch_import.IMPORT_GATE)
        end = await wait_for_end(app, root, bound=RECOVERY_BOUND)
        assert end == horsies.Completed(batch_import.Batched(count=len(KEYS))), end
        await inv.check_workflow_end(app, root, horsies.RunEndKind.COMPLETED, end)
        await check_fresh_app_reads(prog.definitions, scenario.url, [(root, end)])

        step_runs = {
            key: await task_step_run(app, root, number, prog.import_item)
            for number, key in enumerate(KEYS, start=1)
        }
        await check_step_attempts(app, step_runs, w1=w1_id, w2=w2_id)
        inv.check_effects_once(scenario.url, {'import': set(KEYS)})
        inv.check_body_starts(scenario.url, {('import', key): 2 for key in KEYS})
        inv.check_tokens_grow(scenario.url, 'import')
        await check_attempts_match_ledger(app, scenario.url, {('import', key): run for key, run in step_runs.items()})
        # The loss of W1 counts its six import attempts too: the root run may hold no wake-up when W1 freezes.
        attempts_before = await task_snapshot(app, step_runs)
        await inv.check_lost_wake_ups(app, root, w1_id, attempts=attempts_before.values())
        await inv.check_no_stuck_run(app)

        effects_before = ledger.effects(scenario.url)
        starts_before = ledger.body_starts(scenario.url, 'import')
        w1.stop_signal(signal.SIGCONT)
        exit_code = await wait_process_exit(w1, bound=WORKER_STOP_BOUND)
        expected_exit = WORKER_EXIT_CODE_NUMBERS[WorkerExitCode.SELF_STOPPED_BY_LIVENESS]
        assert exit_code == expected_exit, (exit_code, w1.log_tail())
        assert w1.leaked_children() == [], f'W1 left child processes: {w1.leaked_children()}'
        state = await read_worker_state(app, w1_id)
        assert state is None or state is horsies.WorkerStateCode.DECLARED_DEAD, state
        assert await task_snapshot(app, step_runs) == attempts_before, 'W1 changed an attempt after it resumed'
        assert ledger.effects(scenario.url) == effects_before, 'W1 applied an effect after it resumed'
        assert ledger.body_starts(scenario.url, 'import') == starts_before, 'W1 started a body after it resumed'
        inv.check_effects_once(scenario.url, {'import': set(KEYS)})
        await inv.check_no_stuck_run(app)

        w2_exit = w2.terminate()
        assert w2_exit == WORKER_EXIT_CODE_NUMBERS[WorkerExitCode.STOPPED], (w2_exit, w2.log_tail())
        assert w2.leaked_children() == [], f'W2 left child processes: {w2.leaked_children()}'
        await wait_worker_state(
            app, w2_id, horsies.WorkerStateCode.STOPPED, bound=STEP_BOUND, what='W2 STOPPED after a clean stop'
        )


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_flt_04_health_reads_the_frozen_worker_declared_dead(scenario: Scenario) -> None:
    """The catalog cell `observe_where:health_after_kill_and_stop` asked of the frozen worker."""
    prog = batch_import.program(Mode.SHARED_ASYNC)
    locator = 'tests.e2e.scenarios.programs.batch_import:app_shared_async'
    w1 = scenario.workers.start(locator, name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        w1_id = await live_worker_id(app, w1.pid)
        scenario.workers.start(locator, name='w2')
        w1.stop_signal(signal.SIGSTOP)
        try:
            async def read() -> tuple[str, object] | None:
                health = await app.ops.health()
                if not isinstance(health, horsies.Found):
                    return None
                found = [w for w in health.value.workers if isinstance(w, horsies.WorkerFacts) and w.id == w1_id]
                if not found:
                    return ('absent', None)
                if found[0].state is not horsies.WorkerStateCode.LIVE:
                    return ('state', found[0].state)
                return None

            seen = await wait_until(read, bound=RECOVERY_BOUND, what='the health read of frozen W1 after its declaration')
        finally:
            if w1.alive():
                w1.stop_signal(signal.SIGCONT)
            await wait_process_exit(w1, bound=WORKER_STOP_BOUND)
        assert seen == ('state', horsies.WorkerStateCode.DECLARED_DEAD), (
            f'ops.health read {seen} of frozen W1 after its declaration, expected DECLARED_DEAD'
        )
