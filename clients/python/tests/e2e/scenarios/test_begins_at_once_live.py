"""Live tests of concurrent wake-up begins in a single claim turn.

- Three runs due together on a paused queue, one locked by another session: the
  two free runs must complete while the locked run's begin still waits for the
  lock (before the lock is released and before the locked entry's due_at moves).
- A proxy cuts one of three begins before PostgreSQL receives it: the fault
  fires once, all three runs complete once, and no wake-up is reconciled.
- A proxy drops one committed begin answer: the fault fires once, the lost
  begin is reconciled as NOT_HELD_BY_WORKER with 0 steps, the run completes
  once, and its step runs once.
"""

from __future__ import annotations

import asyncio
import time
import uuid
from datetime import datetime
from typing import Final

import psycopg
import pytest

import perennial
from perennial._runs import WORKER_EXIT_CODE_NUMBERS, WorkerExitCode
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios.begin_proxy import BeginProxy
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import live_worker_id, open_app, wait_until, when_range_open
from tests.e2e.scenarios.helpers_a import STEP_BOUND, describe_run, wait_for_end
from tests.e2e.scenarios.helpers_run_lock import HOLDS_THE_LOCK, STAND_IDLE, TAKE_THE_LOCK
from tests.e2e.scenarios.programs.begins_at_once import QUEUE, STEP_BODY, Done, RunIn, program
from tests.ss_support import uuid_of

LOCATOR: Final = 'tests.e2e.scenarios.programs.begins_at_once:app_many_seats'
COMPLETED_STATE: Final = 7
"""`WorkflowRunState::Completed` in `perennial.perennial_workflow_runs`."""
WAITING_QUEUE_STATE: Final = 1
"""State of a waiting entry in `perennial.perennial_wake_up_queue`."""
POLL_SECONDS: Final = 0.005
LOCK_OBSERVE_BOUND_S: Final = 15.0
PROXY_WORKER_ENV_KEY: Final = 'PERENNIAL_TEST_DATABASE_URL_TRANSACTION'
"""Cleared in proxy tests so worker main_pool does not bypass BeginProxy via PgBouncer."""

SNAPSHOT_SQL: Final = """
SELECT
    EXISTS (
        SELECT 1 FROM pg_locks
        WHERE pid = %s AND locktype = 'advisory' AND granted
    ) AS holder_holds,
    b.pid AS blocked_pid,
    b.query_start AS blocked_start,
    (SELECT due_at::text FROM perennial.perennial_wake_up_queue WHERE workflow_run_id = %s::uuid) AS locked_due_at,
    (SELECT state::int FROM perennial.perennial_workflow_runs WHERE id = %s::uuid) AS locked_state,
    (SELECT state::int FROM perennial.perennial_workflow_runs WHERE id = %s::uuid) AS free1_state,
    (SELECT state::int FROM perennial.perennial_workflow_runs WHERE id = %s::uuid) AS free2_state
FROM (SELECT 1) AS _
LEFT JOIN LATERAL (
    SELECT a.pid, a.query_start
    FROM pg_stat_activity a
    WHERE a.wait_event_type = 'Lock'
      AND a.wait_event = 'advisory'
      AND %s = ANY(pg_blocking_pids(a.pid))
    ORDER BY a.query_start, a.pid
    LIMIT 1
) AS b ON true
"""


def _proxy_worker_env(proxy: BeginProxy) -> dict[str, str]:
    return {'DATABASE_URL': proxy.url, PROXY_WORKER_ENV_KEY: ''}


async def _start_batch_runs(
    app: perennial.AsyncPerennial,
    workflow: perennial.DurableFunction[RunIn, Done, None],
    keys: tuple[str, ...],
) -> list[perennial.DurableRunRef[RunIn, Done, None]]:
    items = [perennial.StartItem(RunIn(key=key)) for key in keys]
    started = await when_range_open(lambda: app.start_batch(workflow, items))
    assert isinstance(started, perennial.BatchStarted), started
    return [answer.run for answer in started.answers]


async def _wait_completed(
    app: perennial.AsyncPerennial,
    run: perennial.DurableRunRef[RunIn, Done, None],
    key: str,
) -> None:
    end = await wait_for_end(app, run, bound=STEP_BOUND)
    assert end == perennial.Completed(Done(key=key)), f'{key}: {end}: {await describe_run(app, run)}'


async def _warm_three_runs(
    app: perennial.AsyncPerennial,
    workflow: perennial.DurableFunction[RunIn, Done, None],
) -> None:
    keys = ('warmup1', 'warmup2', 'warmup3')
    runs = await _start_batch_runs(app, workflow, keys)
    for key, run in zip(keys, runs, strict=True):
        await _wait_completed(app, run, key)


async def _wait_all_queued(probe: psycopg.AsyncConnection[tuple[object, ...]], run_ids: tuple[uuid.UUID, ...]) -> None:
    async def queued() -> bool | None:
        row = await (
            await probe.execute(
                'SELECT count(*)::int FROM perennial.perennial_wake_up_queue '
                'WHERE workflow_run_id = ANY(%s::uuid[]) AND state = %s',
                (list(run_ids), WAITING_QUEUE_STATE),
            )
        ).fetchone()
        assert row is not None
        return True if row[0] == len(run_ids) else None

    await wait_until(queued, bound=STEP_BOUND, what='all three wake-ups waiting on the paused queue')


async def _read_due_at(probe: psycopg.AsyncConnection[tuple[object, ...]], run_id: uuid.UUID) -> str:
    row = await (
        await probe.execute(
            'SELECT due_at::text FROM perennial.perennial_wake_up_queue WHERE workflow_run_id = %s::uuid',
            (run_id,),
        )
    ).fetchone()
    assert row is not None and isinstance(row[0], str), f'missing due_at for locked run {run_id}: {row}'
    return row[0]


async def _await_free_runs_while_locked(
    probe: psycopg.AsyncConnection[tuple[object, ...]],
    holder_pid: int,
    initial_due_at: str,
    run_ids: tuple[uuid.UUID, uuid.UUID, uuid.UUID],
) -> None:
    """Require both free runs to complete during the locked run's first lock wait before its due_at moves."""
    locked_id, free1_id, free2_id = run_ids
    deadline = time.monotonic() + LOCK_OBSERVE_BOUND_S
    first_blocked: tuple[int, datetime] | None = None
    last_states: tuple[object, object, object] = (None, None, None)

    while time.monotonic() < deadline:
        row = await (
            await probe.execute(SNAPSHOT_SQL, (holder_pid, locked_id, locked_id, free1_id, free2_id, holder_pid))
        ).fetchone()
        assert row is not None
        holder_holds, blocked_pid, blocked_start, locked_due_at, locked_state, free1_state, free2_state = row
        assert holder_holds is True, f'the test lost the advisory lock on pid {holder_pid}'
        last_states = (locked_state, free1_state, free2_state)
        assert locked_due_at == initial_due_at, (
            f'locked run was already given back and re-scheduled '
            f'({initial_due_at!r} -> {locked_due_at!r}); states (locked, free1, free2) = {last_states}'
        )
        if isinstance(blocked_pid, int) and isinstance(blocked_start, datetime):
            current = (blocked_pid, blocked_start)
            if first_blocked is None:
                first_blocked = current
            if free1_state == COMPLETED_STATE and free2_state == COMPLETED_STATE:
                assert locked_state != COMPLETED_STATE, 'locked run completed while lock was held'
                assert current == first_blocked, (
                    f'first blocked begin {first_blocked} ended before both free runs completed; now {current}'
                )
                return
            if current != first_blocked:
                raise AssertionError(
                    f'locked begin {first_blocked} ended before both free runs completed; states = {last_states}'
                )
        elif first_blocked is not None:
            raise AssertionError(
                f'locked begin {first_blocked} left pg_stat_activity before both free runs completed; '
                f'states (locked, free1, free2) = {last_states}'
            )
        await asyncio.sleep(POLL_SECONDS)

    raise AssertionError(
        f'did not observe both free runs complete while the locked begin waited; '
        f'first_blocked={first_blocked}, states (locked, free1, free2) = {last_states}'
    )


async def _take_run_lock(url: str, locked_id: uuid.UUID) -> tuple[psycopg.AsyncConnection[tuple[object, ...]], int]:
    holder = await psycopg.AsyncConnection.connect(url)
    await holder.execute(STAND_IDLE)
    await holder.execute(TAKE_THE_LOCK, (locked_id,))
    holder_pid = holder.info.backend_pid
    held = await (await holder.execute(HOLDS_THE_LOCK, (holder_pid,))).fetchone()
    assert held == (True,), f'holder {holder_pid} did not take the lock'
    return holder, holder_pid


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_two_free_runs_complete_while_a_locked_run_waits_in_its_begin(scenario: Scenario) -> None:
    prog = program()
    worker = scenario.workers.start(LOCATOR, name='w1')
    holder: psycopg.AsyncConnection[tuple[object, ...]] | None = None
    probe: psycopg.AsyncConnection[tuple[object, ...]] | None = None
    try:
        async with open_app(prog.definitions, scenario.url) as app:
            await live_worker_id(app, worker.pid)
            await _warm_three_runs(app, prog.quick)
            probe = await psycopg.AsyncConnection.connect(scenario.url, autocommit=True)
            assert isinstance(await app.queues.pause(QUEUE.name, reason='hold three runs together'), perennial.Applied)
            locked_run, free1_run, free2_run = await _start_batch_runs(app, prog.quick, ('locked', 'free1', 'free2'))
            run_ids = (uuid_of(locked_run.id), uuid_of(free1_run.id), uuid_of(free2_run.id))
            await _wait_all_queued(probe, run_ids)
            initial_due_at = await _read_due_at(probe, run_ids[0])
            holder, holder_pid = await _take_run_lock(scenario.url, run_ids[0])
            assert isinstance(await app.queues.resume(QUEUE.name, reason='release three runs together'), perennial.Applied)
            await _await_free_runs_while_locked(probe, holder_pid, initial_due_at, run_ids)
            await holder.close()
            holder = None
            await _wait_completed(app, locked_run, 'locked')

        worker_exit = worker.terminate()
        assert worker_exit == WORKER_EXIT_CODE_NUMBERS[WorkerExitCode.STOPPED], (worker_exit, worker.log_tail())
    finally:
        if holder is not None:
            await holder.close()
        if probe is not None:
            await probe.close()


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_cut_begin_of_three_lets_each_run_complete_once(scenario: Scenario) -> None:
    prog = program()
    proxy = BeginProxy(scenario.url)
    probe: psycopg.AsyncConnection[tuple[object, ...]] | None = None
    try:
        worker = scenario.workers.start(LOCATOR, name='w1', env=_proxy_worker_env(proxy))
        async with open_app(prog.definitions, scenario.url) as app:
            await live_worker_id(app, worker.pid)
            warmup = await when_range_open(lambda: app.start(prog.one_step, RunIn(key='warmup')))
            assert isinstance(warmup, perennial.Started), warmup
            await _wait_completed(app, warmup.run, 'warmup')
            probe = await psycopg.AsyncConnection.connect(scenario.url, autocommit=True)
            assert isinstance(await app.queues.pause(QUEUE.name, reason='hold three runs for cut begin'), perennial.Applied)
            runs = await _start_batch_runs(app, prog.one_step, ('a', 'b', 'c'))
            await _wait_all_queued(probe, tuple(uuid_of(run.id) for run in runs))
            proxy.arm_cut_before_begin(1)
            assert isinstance(await app.queues.resume(QUEUE.name, reason='release three runs for cut begin'), perennial.Applied)
            for key, run in zip(('a', 'b', 'c'), runs, strict=True):
                await _wait_completed(app, run, key)
                wake_ups = inv.check_wake_ups_serial(await inv.history(app, run))
                assert wake_ups[-1].ended_how is perennial.WakeUpEndCode.WORKFLOW_RUN_ENDED, (key, wake_ups)
                assert all(w.ended_how is perennial.WakeUpEndCode.SUSPENDED for w in wake_ups[:-1]), (key, wake_ups)

        worker_exit = worker.terminate()
        assert worker_exit == WORKER_EXIT_CODE_NUMBERS[WorkerExitCode.STOPPED], (worker_exit, worker.log_tail())
        assert proxy.cuts_fired == 1, f'expected 1 cut begin, got {proxy.cuts_fired}'
        inv.check_body_starts(scenario.url, {(STEP_BODY, k): 1 for k in ('warmup', 'a', 'b', 'c')})
        inv.check_effects_once(scenario.url, {STEP_BODY: {'warmup', 'a', 'b', 'c'}})
    finally:
        if probe is not None:
            await probe.close()
        proxy.close()


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_lost_begin_answer_after_commit_completes_once_with_no_step_repeated(scenario: Scenario) -> None:
    prog = program()
    proxy = BeginProxy(scenario.url)
    try:
        worker = scenario.workers.start(LOCATOR, name='w1', env=_proxy_worker_env(proxy))
        async with open_app(prog.definitions, scenario.url) as app:
            await live_worker_id(app, worker.pid)
            warmup = await when_range_open(lambda: app.start(prog.one_step, RunIn(key='warmup')))
            assert isinstance(warmup, perennial.Started), warmup
            await _wait_completed(app, warmup.run, 'warmup')
            proxy.arm_lose_begin_answer(1)
            lost = await when_range_open(lambda: app.start(prog.one_step, RunIn(key='lost')))
            assert isinstance(lost, perennial.Started), lost
            await _wait_completed(app, lost.run, 'lost')
            wake_ups = inv.check_wake_ups_serial(await inv.history(app, lost.run))
            not_held = [w for w in wake_ups if w.ended_how is perennial.WakeUpEndCode.NOT_HELD_BY_WORKER]
            assert len(not_held) == 1, f'expected 1 NOT_HELD_BY_WORKER wake-up, got {wake_ups}'
            assert not_held[0].steps_recorded == 0, not_held
            assert wake_ups[-1].ended_how is perennial.WakeUpEndCode.WORKFLOW_RUN_ENDED, wake_ups
            assert all(
                w.ended_how in (perennial.WakeUpEndCode.NOT_HELD_BY_WORKER, perennial.WakeUpEndCode.SUSPENDED)
                for w in wake_ups[:-1]
            ), wake_ups

        worker_exit = worker.terminate()
        assert worker_exit == WORKER_EXIT_CODE_NUMBERS[WorkerExitCode.STOPPED], (worker_exit, worker.log_tail())
        assert proxy.lost_answers_fired == 1, f'expected 1 lost begin answer, got {proxy.lost_answers_fired}'
        inv.check_body_starts(scenario.url, {(STEP_BODY, k): 1 for k in ('warmup', 'lost')})
        inv.check_effects_once(scenario.url, {STEP_BODY: {'warmup', 'lost'}})
    finally:
        proxy.close()
