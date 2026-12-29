"""Scenario SCH-02 (schedules): fire transaction atomicity across a worker kill, and due-fire detection by the
database clock."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Final

import psycopg
import pytest

import perennial
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import open_app, wait_until
from tests.e2e.scenarios.helpers_a import STEP_BOUND, live_worker_id
from tests.e2e.scenarios.helpers_g import fires_of, wait_fires
from tests.e2e.scenarios.programs.sch_fire_atomicity import DAILY_EVERY, Done, program

ATOMIC_LOCATOR: Final = 'tests.e2e.scenarios.programs.sch_fire_atomicity:app_atomic'
DAILY_LOCATOR: Final = 'tests.e2e.scenarios.programs.sch_fire_atomicity:app_daily'
FIRE_LOCK_BOUND: Final = timedelta(seconds=30)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_sch_02_a_worker_killed_mid_fire_leaves_no_partial_fire_write(scenario: Scenario) -> None:
    prog = program()
    url = scenario.url
    first = scenario.workers.start(ATOMIC_LOCATOR, name='w1')
    async with open_app(prog.atomic_definitions, url) as app:
        await live_worker_id(app, first.pid)
        await wait_fires(app, 'atomic_tick', 1)

        # A SHARE lock on the schedule state table stops the last write of the next fire: its run is written and not
        # committed. The row lock that the fire takes first is not in conflict with this lock.
        blocker = psycopg.connect(url, autocommit=False)
        try:
            blocker.execute('BEGIN')
            # The holder waits for the next fire for longer than a scenario database lets a transaction stand idle.
            blocker.execute("SET LOCAL idle_in_transaction_session_timeout = '0'")
            blocker.execute('LOCK TABLE perennial.perennial_schedule_state IN SHARE MODE')
            blocker_pid_row = blocker.execute('SELECT pg_backend_pid()').fetchone()
            assert blocker_pid_row is not None
            blocker_pid = int(blocker_pid_row[0])

            async def fire_blocked_mid_tx() -> int | None:
                with psycopg.connect(url, autocommit=True) as probe:
                    row = probe.execute(
                        """
                        SELECT l.pid
                        FROM pg_locks l
                        JOIN pg_class c ON c.oid = l.relation
                        JOIN pg_namespace n ON n.oid = c.relnamespace
                        WHERE n.nspname = 'perennial'
                          AND c.relname = 'perennial_schedule_state'
                          AND NOT l.granted
                          AND l.mode = 'RowExclusiveLock'
                          AND l.pid <> %s
                        LIMIT 1
                        """,
                        (blocker_pid,),
                    ).fetchone()
                    return int(row[0]) if row else None

            blocked_pid = await wait_until(
                fire_blocked_mid_tx, bound=FIRE_LOCK_BOUND, what='scheduler fire blocked mid-transaction'
            )
            assert blocked_pid > 0
            with psycopg.connect(url, autocommit=True) as probe:
                seen = probe.execute(
                    'SELECT (SELECT count(*) FROM perennial.perennial_task_runs), '
                    '(SELECT sum(fire_count) FROM perennial.perennial_schedule_state)'
                ).fetchone()
            # guarantee: SC1
            assert seen is not None and int(seen[0]) == int(seen[1]), f'a part of the blocked fire is visible: {seen}'
            first.kill_tree()
        finally:
            blocker.rollback()
            blocker.close()

        second = scenario.workers.start(ATOMIC_LOCATOR, name='w2')
        await live_worker_id(app, second.pid)
        before_count = len(await fires_of(app, 'atomic_tick'))
        await wait_fires(app, 'atomic_tick', before_count + 2)
        sched_state = await app.schedules.state('atomic_tick')
        assert isinstance(sched_state, perennial.Found), sched_state
        next_fire_before_pause = sched_state.value.next_fire_at
        paused = await app.schedules.pause('atomic_tick', reason='sch02_fire: end')
        assert isinstance(paused, perennial.Applied), paused

        fires = await fires_of(app, 'atomic_tick')
        # guarantee: SC1
        assert len({f.fire_time for f in fires}) == len(fires), f'duplicate fire time: {fires}'
        for fire in fires:
            assert isinstance(fire.run_id, perennial.TaskRunId), fire
            ref = prog.atomic_task.ref(fire.run_id)
            state = await app.state(ref)
            # guarantee: SC1
            assert isinstance(state, perennial.Found), (fire, state)
            assert await app.wait(ref, max_wait=STEP_BOUND) == perennial.Completed(Done(label='atomic'))
        not_completed = await app.ops.list_runs(
            perennial.RunFilter.ended_task_runs(ends=perennial.NOT_COMPLETED_ENDS, task=prog.atomic_task),
            page_size=inv.PAGE_SIZE,
        )
        assert isinstance(not_completed, perennial.Found), not_completed
        # guarantee: SC1
        assert not_completed.value.items == (), not_completed.value.items
        with psycopg.connect(url, autocommit=True) as connection:
            task_rows = connection.execute('SELECT count(*) FROM perennial.perennial_task_runs').fetchone()
        # guarantee: SC1
        assert task_rows is not None and int(task_rows[0]) == len(fires), (task_rows, len(fires))
        assert next_fire_before_pause is not None
        assert next_fire_before_pause >= max(f.fire_time for f in fires), (next_fire_before_pause, fires)
        assert ledger.repeats(url) == [], ledger.repeats(url)
        await inv.check_no_stuck_run(app)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_sch_02_the_scheduler_fires_due_slots_by_the_database_clock(scenario: Scenario) -> None:
    prog = program()
    url = scenario.url
    created = await perennial.TestRuntime.create(prog.daily_definitions, url=url)
    assert isinstance(created, perennial.Ok), created
    async with created.value as rt:
        app = rt.app
        worker = scenario.workers.start(DAILY_LOCATOR, name='w1')
        await live_worker_id(app, worker.pid)

        async def next_fire_ready() -> datetime | None:
            state = await app.schedules.state('daily_tick')
            if isinstance(state, perennial.Found) and state.value.next_fire_at is not None:
                return state.value.next_fire_at
            return None

        due_at = await wait_until(next_fire_ready, bound=STEP_BOUND, what='daily_tick next_fire_at registered')
        assert await fires_of(app, 'daily_tick') == []
        client_before = datetime.now(timezone.utc)
        assert client_before < due_at - timedelta(hours=12), (client_before, due_at)

        advanced = await rt.clock.advance(DAILY_EVERY + timedelta(minutes=1))
        assert isinstance(advanced, perennial.Ok), advanced

        async def fired_due() -> perennial.FiredRun | None:
            for fire in await fires_of(app, 'daily_tick'):
                if fire.fire_time == due_at:
                    return fire
            return None

        # guarantee: SC6
        assert (fire := await wait_until(fired_due, bound=timedelta(seconds=30), what='daily_tick fired on database clock'))
        client_after = datetime.now(timezone.utc)
        assert client_after < due_at - timedelta(hours=12), (client_after, due_at)
        assert isinstance(fire.run_id, perennial.TaskRunId), fire
        assert await app.wait(prog.daily_task.ref(fire.run_id), max_wait=STEP_BOUND) == perennial.Completed(
            Done(label='daily')
        )
        await inv.check_no_stuck_run(app)
