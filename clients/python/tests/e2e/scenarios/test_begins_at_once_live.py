"""Live tests of concurrent wake-up begins in a single claim turn.

- Three runs due together on a paused queue, one locked by another session: the
  two free runs must complete while the locked run's begin still waits for the
  lock (before the lock is released and before the begin's 1 s lock wait ends).
- A proxy cuts one of three begins before PostgreSQL receives it: the fault
  fires once and all three runs complete once.
- A proxy drops one committed begin answer: the fault fires once, the run
  completes once, and its step runs once.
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

SNAPSHOT_SQL: Final = """
SELECT
    EXISTS (
        SELECT 1 FROM pg_locks
        WHERE pid = %s AND locktype = 'advisory' AND granted
    ) AS holder_holds,
    (
        SELECT a.pid FROM pg_stat_activity a
        WHERE a.wait_event_type = 'Lock'
          AND a.wait_event = 'advisory'
          AND %s = ANY(pg_blocking_pids(a.pid))
        ORDER BY a.query_start, a.pid
        LIMIT 1
    ) AS blocked_pid,
    (
        SELECT a.query_start FROM pg_stat_activity a
        WHERE a.wait_event_type = 'Lock'
          AND a.wait_event = 'advisory'
          AND %s = ANY(pg_blocking_pids(a.pid))
        ORDER BY a.query_start, a.pid
        LIMIT 1
    ) AS blocked_start,
    (SELECT state::int FROM perennial.perennial_workflow_runs WHERE id = %s::uuid) AS locked_state,
    (SELECT state::int FROM perennial.perennial_workflow_runs WHERE id = %s::uuid) AS free1_state,
    (SELECT state::int FROM perennial.perennial_workflow_runs WHERE id = %s::uuid) AS free2_state
"""


async def _start_batch_runs(
    app: perennial.AsyncPerennial,
    workflow: perennial.DurableFunction[RunIn, Done, None],
    keys: tuple[str, ...],
) -> list[perennial.DurableRunRef[RunIn, Done, None]]:
    items = [perennial.StartItem(RunIn(key=key)) for key in keys]
    started = await when_range_open(lambda: app.start_batch(workflow, items))
    assert isinstance(started, perennial.BatchStarted), started
    return [answer.run for answer in started.answers]


async def _wait_all_queued(url: str, run_ids: tuple[uuid.UUID, ...]) -> None:
    async with await psycopg.AsyncConnection.connect(url, autocommit=True) as conn:

        async def queued() -> bool | None:
            row = await (
                await conn.execute(
                    'SELECT count(*)::int FROM perennial.perennial_wake_up_queue '
                    'WHERE workflow_run_id = ANY(%s::uuid[]) AND state = %s',
                    (list(run_ids), WAITING_QUEUE_STATE),
                )
            ).fetchone()
            assert row is not None
            return True if row[0] == len(run_ids) else None

        await wait_until(queued, bound=STEP_BOUND, what='all three wake-ups waiting on the paused queue')


async def _await_free_runs_while_locked(
    url: str,
    holder_pid: int,
    locked_id: uuid.UUID,
    free1_id: uuid.UUID,
    free2_id: uuid.UUID,
) -> None:
    """Wait until the locked run blocks a begin, and require both free runs to complete before that wait ends."""
    deadline = time.monotonic() + LOCK_OBSERVE_BOUND_S
    first_blocked: tuple[int, datetime] | None = None
    last_states: tuple[int | None, int | None, int | None] = (None, None, None)

    async with await psycopg.AsyncConnection.connect(url, autocommit=True) as probe:
        while time.monotonic() < deadline:
            row = await (
                await probe.execute(
                    SNAPSHOT_SQL,
                    (holder_pid, holder_pid, holder_pid, locked_id, free1_id, free2_id),
                )
            ).fetchone()
            assert row is not None
            holder_holds, blocked_pid, blocked_start, locked_state, free1_state, free2_state = row
            assert holder_holds is True, f'the test lost the advisory lock on pid {holder_pid}'
            last_states = (locked_state, free1_state, free2_state)

            if blocked_pid is not None and blocked_start is not None:
                current = (int(blocked_pid), blocked_start)
                if first_blocked is None:
                    first_blocked = current
                if free1_state == COMPLETED_STATE and free2_state == COMPLETED_STATE:
                    assert locked_state != COMPLETED_STATE, 'locked run completed while lock was held'
                    assert current == first_blocked, (
                        f'the first blocked begin {first_blocked} ended before both free runs completed; '
                        f'now waiting is {current}'
                    )
                    return
                if current != first_blocked:
                    raise AssertionError(
                        f'the locked begin {first_blocked} ended before both free runs completed; '
                        f'states (locked, free1, free2) = {last_states}'
                    )
            elif first_blocked is not None:
                raise AssertionError(
                    f'the locked begin {first_blocked} left pg_stat_activity before both free runs completed; '
                    f'states (locked, free1, free2) = {last_states}'
                )
            await asyncio.sleep(POLL_SECONDS)

    raise AssertionError(
        f'did not observe both free runs complete while the locked begin waited; '
        f'first_blocked={first_blocked}, states (locked, free1, free2) = {last_states}'
    )


async def _wait_completed(
    app: perennial.AsyncPerennial,
    run: perennial.DurableRunRef[RunIn, Done, None],
    key: str,
) -> None:
    end = await wait_for_end(app, run, bound=STEP_BOUND)
    assert end == perennial.Completed(Done(key=key)), f'{key}: {end}: {await describe_run(app, run)}'


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_two_free_runs_complete_while_a_locked_run_waits_in_its_begin(scenario: Scenario) -> None:
    prog = program()
    worker = scenario.workers.start(LOCATOR, name='w1')
    holder: psycopg.AsyncConnection[tuple[object, ...]] | None = None
    try:
        async with open_app(prog.definitions, scenario.url) as app:
            await live_worker_id(app, worker.pid)
            warmup = await when_range_open(lambda: app.start(prog.quick, RunIn(key='warmup')))
            assert isinstance(warmup, perennial.Started), warmup
            await _wait_completed(app, warmup.run, 'warmup')

            pause = await app.queues.pause(QUEUE.name, reason='hold three runs together')
            assert isinstance(pause, perennial.Applied), pause

            locked_run, free1_run, free2_run = await _start_batch_runs(
                app, prog.quick, ('locked', 'free1', 'free2')
            )
            locked_id, free1_id, free2_id = (uuid_of(locked_run.id), uuid_of(free1_run.id), uuid_of(free2_run.id))
            await _wait_all_queued(scenario.url, (locked_id, free1_id, free2_id))

            holder = await psycopg.AsyncConnection.connect(scenario.url)
            await holder.execute(STAND_IDLE)
            await holder.execute(TAKE_THE_LOCK, (locked_id,))
            holder_pid = holder.info.backend_pid
            held = await (await holder.execute(HOLDS_THE_LOCK, (holder_pid,))).fetchone()
            assert held == (True,), f'holder {holder_pid} did not take the lock'

            resume = await app.queues.resume(QUEUE.name, reason='release three runs together')
            assert isinstance(resume, perennial.Applied), resume

            await _await_free_runs_while_locked(scenario.url, holder_pid, locked_id, free1_id, free2_id)

            await holder.close()
            holder = None
            await _wait_completed(app, locked_run, 'locked')

        worker_exit = worker.terminate()
        assert worker_exit == WORKER_EXIT_CODE_NUMBERS[WorkerExitCode.STOPPED], (worker_exit, worker.log_tail())
    finally:
        if holder is not None:
            await holder.close()


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_cut_begin_of_three_lets_each_run_complete_once(scenario: Scenario) -> None:
    prog = program()
    proxy = BeginProxy(scenario.url)
    try:
        worker = scenario.workers.start(LOCATOR, name='w1', env={'DATABASE_URL': proxy.url})
        async with open_app(prog.definitions, scenario.url) as app:
            await live_worker_id(app, worker.pid)
            warmup = await when_range_open(lambda: app.start(prog.one_step, RunIn(key='warmup')))
            assert isinstance(warmup, perennial.Started), warmup
            await _wait_completed(app, warmup.run, 'warmup')

            pause = await app.queues.pause(QUEUE.name, reason='hold three runs for cut begin')
            assert isinstance(pause, perennial.Applied), pause

            runs = await _start_batch_runs(app, prog.one_step, ('a', 'b', 'c'))
            await _wait_all_queued(scenario.url, tuple(uuid_of(run.id) for run in runs))

            proxy.arm_cut_before_begin(1)
            resume = await app.queues.resume(QUEUE.name, reason='release three runs for cut begin')
            assert isinstance(resume, perennial.Applied), resume

            for key, run in zip(('a', 'b', 'c'), runs, strict=True):
                await _wait_completed(app, run, key)

        worker_exit = worker.terminate()
        assert worker_exit == WORKER_EXIT_CODE_NUMBERS[WorkerExitCode.STOPPED], (worker_exit, worker.log_tail())
        assert proxy.cuts_fired == 1, f'expected 1 cut begin, got {proxy.cuts_fired}'
        inv.check_body_starts(scenario.url, {(STEP_BODY, k): 1 for k in ('warmup', 'a', 'b', 'c')})
        inv.check_effects_once(scenario.url, {STEP_BODY: {'warmup', 'a', 'b', 'c'}})
    finally:
        proxy.close()


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_lost_begin_answer_after_commit_completes_once_with_no_step_repeated(scenario: Scenario) -> None:
    prog = program()
    proxy = BeginProxy(scenario.url)
    try:
        worker = scenario.workers.start(LOCATOR, name='w1', env={'DATABASE_URL': proxy.url})
        async with open_app(prog.definitions, scenario.url) as app:
            await live_worker_id(app, worker.pid)
            warmup = await when_range_open(lambda: app.start(prog.one_step, RunIn(key='warmup')))
            assert isinstance(warmup, perennial.Started), warmup
            await _wait_completed(app, warmup.run, 'warmup')

            proxy.arm_lose_begin_answer(1)
            lost = await when_range_open(lambda: app.start(prog.one_step, RunIn(key='lost')))
            assert isinstance(lost, perennial.Started), lost
            await _wait_completed(app, lost.run, 'lost')
            # The lost begin committed and is reconciled as not held (with 0 steps); the next wake-up runs record_step once.
            wake_ups = inv.check_wake_ups_serial(await inv.history(app, lost.run))
            assert wake_ups[-1].ended_how is perennial.WakeUpEndCode.WORKFLOW_RUN_ENDED, wake_ups
            assert all(
                wake_up.ended_how in (
                    perennial.WakeUpEndCode.NOT_HELD_BY_WORKER,
                    perennial.WakeUpEndCode.SUSPENDED,
                )
                for wake_up in wake_ups[:-1]
            ), wake_ups
            assert sum(
                wake_up.steps_recorded
                for wake_up in wake_ups
                if wake_up.ended_how is perennial.WakeUpEndCode.NOT_HELD_BY_WORKER
            ) == 0, wake_ups

        worker_exit = worker.terminate()
        assert worker_exit == WORKER_EXIT_CODE_NUMBERS[WorkerExitCode.STOPPED], (worker_exit, worker.log_tail())
        assert proxy.lost_answers_fired == 1, f'expected 1 lost begin answer, got {proxy.lost_answers_fired}'
        inv.check_body_starts(scenario.url, {(STEP_BODY, k): 1 for k in ('warmup', 'lost')})
        inv.check_effects_once(scenario.url, {STEP_BODY: {'warmup', 'lost'}})
        async with await psycopg.AsyncConnection.connect(scenario.url, autocommit=True) as conn:
            row = await (
                await conn.execute(
                    'SELECT count(*)::int FROM perennial.perennial_workflow_run_wake_ups '
                    'WHERE workflow_run_id = %s::uuid',
                    (uuid_of(lost.run.id),),
                )
            ).fetchone()
            assert row == (len(wake_ups),), f'expected {len(wake_ups)} wake-up records for lost begin, got {row}'
    finally:
        proxy.close()
