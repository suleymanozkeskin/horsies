# pyright: reportPrivateUsage=false, reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario FLT-04: a SIGSTOPped worker with durable steps in flight is declared dead, its steps retry on another
worker, and it writes nothing when it continues."""

from __future__ import annotations

import asyncio
import os
import signal
import time
import uuid
from collections import Counter
from datetime import timedelta
from typing import Any, Final

import psutil
import psycopg
import pytest

import horsies
from horsies._runs import WORKER_EXIT_CODE_NUMBERS, WorkerExitCode
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import (
    IDLE_IN_TRANSACTION_SESSION_TIMEOUT_SECONDS,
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
from tests.e2e.scenarios.mix import task_step_run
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
IDLE_IN_TRANSACTION_TIMEOUT: Final = timedelta(seconds=IDLE_IN_TRANSACTION_SESSION_TIMEOUT_SECONDS)
"""The `idle_in_transaction_session_timeout` of the scenario database (`harness.py`), 2 s."""
RECOVERY_BOOT_ALLOWANCE: Final = timedelta(seconds=30)
"""The boot allowance of `helpers_a.RECOVERY_BOUND`: 30 s for the replacement worker to start."""
RECOVERY_BOUND: Final = IDLE_IN_TRANSACTION_TIMEOUT + DEATH_SPAN + 3 * REAPER_PASS_INTERVAL + RECOVERY_BOOT_ALLOWANCE
"""From SIGSTOP to the recovered attempts: the server idle-transaction timeout, the death span, three recovery
passes, and the boot allowance of W2."""
LOCK_NS_WORKFLOW_RUN: Final = 1_213_354_823
"""`LOCK_NS_WORKFLOW_RUN` of `core/src/core/defaults.rs`: the advisory lock namespace of workflow run serialization."""
RELEASE_WAKE_UP_QUERY: Final = "SELECT a.pid, a.state FROM pg_locks l JOIN pg_stat_activity a ON a.pid = l.pid \
WHERE l.locktype = 'advisory' AND l.objsubid = 2 AND l.classid::bigint = %s AND l.granted \
  AND a.datname = current_database() AND a.pid <> pg_backend_pid() \
  AND a.query LIKE '%%horsies_release_wake_up%%' ORDER BY a.pid LIMIT 1"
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


async def wait_starts(
    url: str, *, prior: int, worker: WorkerProcess, what: str, bound: timedelta = RECOVERY_BOUND
) -> list[ledger.BodyStart]:
    async def read() -> list[ledger.BodyStart] | None:
        starts = ledger.body_starts(url, 'import')
        new = starts[prior:]
        live = worker_tree_pids(worker)
        if len(new) >= len(KEYS) and all(start.pid in live for start in new):
            return starts
        return None

    return await wait_until(read, bound=bound, what=what)


async def wait_process_exit(worker: WorkerProcess, *, bound: timedelta) -> int:
    async def read() -> int | None:
        return worker.process.poll()

    return await wait_until(read, bound=bound, what=f'the exit of worker {worker.name}')


async def wait_release_wake_up_transaction(url: str, *, bound: timedelta) -> tuple[int, str]:
    """Wait until a backend holds the workflow-run advisory lock inside `horsies_release_wake_up`.

    Gives `(backend_pid, state)` as `pg_stat_activity` reports them."""
    deadline = time.monotonic() + bound.total_seconds()
    async with await psycopg.AsyncConnection.connect(url, autocommit=True) as conn:
        while True:
            cursor = await conn.execute(RELEASE_WAKE_UP_QUERY, (LOCK_NS_WORKFLOW_RUN,))
            row = await cursor.fetchone()
            await cursor.close()
            if row is not None:
                return int(row[0]), str(row[1])
            if time.monotonic() >= deadline:
                raise AssertionError(f'the release wake-up transaction did not open within {bound.total_seconds()} s')
            await asyncio.sleep(0.005)


async def wait_worker_starts(
    url: str, *, worker: WorkerProcess, what: str, bound: timedelta = RECOVERY_BOUND
) -> list[ledger.BodyStart]:
    """Wait until `worker` has started one import body for each key; gives all starts of the ledger."""

    async def read() -> list[ledger.BodyStart] | None:
        starts = ledger.body_starts(url, 'import')
        live = worker_tree_pids(worker)
        mine = [start for start in starts if start.pid in live]
        return starts if Counter(start.key for start in mine) == Counter(KEYS) else None

    return await wait_until(read, bound=bound, what=what)


async def lock_begun_wake_up_row(
    url: str, workflow_run_id: uuid.UUID, *, bound: timedelta
) -> psycopg.AsyncConnection:
    """Hold the queue row of `workflow_run_id` after `horsies_begin_wake_up` commits.

    The hold blocks `horsies_release_wake_up` at its queue-row lock, after it took X(R). It must start only after
    the begin committed: the begin takes the same queue-row lock first."""
    deadline = time.monotonic() + bound.total_seconds()
    conn = await psycopg.AsyncConnection.connect(url)
    try:
        await conn.execute("SET LOCAL idle_in_transaction_session_timeout = '0'")
        while True:
            cursor = await conn.execute(
                'SELECT wake_up_state FROM horsies.horsies_workflow_runs WHERE id = %s',
                (workflow_run_id,),
            )
            run = await cursor.fetchone()
            await cursor.close()
            if run is not None and int(run[0]) == 2:
                cursor = await conn.execute(
                    'SELECT 1 FROM horsies.horsies_wake_up_queue '
                    'WHERE workflow_run_id = %s AND state = 2 FOR UPDATE SKIP LOCKED',
                    (workflow_run_id,),
                )
                row = await cursor.fetchone()
                await cursor.close()
                if row is not None:
                    return conn
            if time.monotonic() >= deadline:
                raise AssertionError(f'the wake-up of {workflow_run_id} did not begin within {bound.total_seconds()} s')
            await asyncio.sleep(0.001)
    except BaseException:
        await conn.close()
        raise


async def wait_backend_gone(url: str, backend_pid: int, *, bound: timedelta, what: str) -> None:
    """Wait until no `pg_stat_activity` row has `backend_pid`."""
    deadline = time.monotonic() + bound.total_seconds()
    last: tuple[object, ...] | None = None
    while True:
        async with await psycopg.AsyncConnection.connect(url, autocommit=True) as conn:
            cursor = await conn.execute(
                'SELECT state, wait_event_type, wait_event, left(query, 100) FROM pg_stat_activity WHERE pid = %s',
                (backend_pid,),
            )
            last = await cursor.fetchone()
            await cursor.close()
        if last is None:
            return
        if time.monotonic() >= deadline:
            raise AssertionError(f'{what}: not reached within {bound.total_seconds()} s; backend {backend_pid}: {last}')
        await asyncio.sleep(0.05)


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


async def replay_late_writes_of_frozen_attempts(starts: list[ledger.BodyStart], url: str) -> None:
    """Make the late write of each frozen attempt with the exact attempt facts it recorded. The retry on W2 holds
    the fence of the operation key already; the effect ledger refuses each stale write and keeps it as a refusal."""
    for start in starts:
        await ledger.apply_effect_at(
            url, 'import', start.key, ledger.AttemptFacts(start.operation_key, start.attempt, start.fencing_token)
        )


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
        starts_w1 = await wait_starts(scenario.url, prior=0, worker=w1, what='six import bodies of W1 at the gate')
        assert len(starts_w1) == len(KEYS), starts_w1

        w2 = scenario.workers.start(locator, name='w2')
        w2_id = await live_worker_id(app, w2.pid)

        stopped_at = time.monotonic()
        w1.stop_signal(signal.SIGSTOP)
        starts_both = await wait_starts(
            scenario.url, prior=len(KEYS), worker=w2, what='six retried import bodies of W2 at the gate'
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
        await replay_late_writes_of_frozen_attempts(starts_w1, scenario.url)
        inv.check_refusals(scenario.url, {('import', key, 1) for key in KEYS})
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
            app, w2_id, horsies.WorkerStateCode.STOPPED, bound=WORKER_STOP_BOUND, what='W2 STOPPED after a clean stop'
        )


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_flt_04_frozen_worker_inside_release_wake_up_recovers_after_server_ends_idle_transaction(
    scenario: Scenario,
) -> None:
    """Freeze W1 while it holds X(R) inside `horsies_release_wake_up`, then prove recovery within the derived bound."""
    mode = Mode.SHARED_ASYNC
    prog = batch_import.program(mode)
    locator = 'tests.e2e.scenarios.programs.batch_import:app_shared_async'
    w1 = scenario.workers.start(locator, name='w1')

    async with open_app(prog.definitions, scenario.url) as app:
        w1_id = await live_worker_id(app, w1.pid)
        started = await when_range_open(
            lambda: app.start(prog.batch_import, batch_import.BatchIn(batch_import.BATCH_ID, batch_import.ITEMS))
        )
        assert isinstance(started, horsies.Started), started
        root = started.run

        blocker = await lock_begun_wake_up_row(scenario.url, root.id._uuid, bound=RECOVERY_BOUND)
        try:
            backend_pid, state = await wait_release_wake_up_transaction(scenario.url, bound=RECOVERY_BOUND)
            assert state == 'active', state

            stopped_at = time.monotonic()
            w1.stop_signal(signal.SIGSTOP)
            w2 = scenario.workers.start(locator, name='w2')
        finally:
            await blocker.rollback()
            await blocker.close()

        await wait_backend_gone(
            scenario.url, backend_pid, bound=DEATH_SPAN,
            what='the server ends the frozen W1 session before W1 is declared dead',
        )
        remaining = timedelta(seconds=max(0.0, RECOVERY_BOUND.total_seconds() - (time.monotonic() - stopped_at)))
        all_starts = await wait_worker_starts(
            scenario.url, worker=w2, what='six retried import bodies of W2 at the gate', bound=remaining
        )
        elapsed = time.monotonic() - stopped_at
        assert elapsed >= DEATH_SPAN.total_seconds(), f'W1 was declared dead before its death span: {elapsed:.1f} s'
        assert elapsed <= RECOVERY_BOUND.total_seconds(), f'recovery took {elapsed:.1f} s, bound {RECOVERY_BOUND.total_seconds():.1f} s'
        assert psutil.Process(w1.pid).status() == psutil.STATUS_STOPPED, 'W1 was not frozen at the recovery'
        w2_pids = worker_tree_pids(w2)
        w2_starts = [start for start in all_starts if start.pid in w2_pids]
        assert Counter(start.key for start in w2_starts) == Counter(KEYS), all_starts
        w2_id = await live_worker_id(app, w2.pid)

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
        await replay_late_writes_of_frozen_attempts(all_starts[: len(KEYS)], scenario.url)
        inv.check_refusals(scenario.url, {('import', key, 1) for key in KEYS})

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
            app, w2_id, horsies.WorkerStateCode.STOPPED, bound=WORKER_STOP_BOUND, what='W2 STOPPED after a clean stop'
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
