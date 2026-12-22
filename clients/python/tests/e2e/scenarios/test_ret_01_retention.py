"""Scenario RET-01: retention under a running live worker with the test clock moved past the class periods.

A short task and workflow class drop their fact leaves and replay their key inside the keep window; a forever class
keeps its rows and has no range row; an open child keeps its workflow family range pinned and health reports it; a
reader transaction leaves the detach pending at its bound while the worker still completes a task.
"""

from __future__ import annotations

import uuid
from datetime import timedelta
from typing import Final

import psycopg
import pytest

import horsies
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import wait_until, when_range_open
from tests.e2e.scenarios.helpers_a import STEP_BOUND, live_worker_id, wait_for_end
from tests.e2e.scenarios.programs import retention as ret
from tests.ss_support import uuid_of

LOCATOR: Final = 'tests.e2e.scenarios.programs.retention:app_shared_async'
RETENTION_CHECK_BOUND: Final = timedelta(seconds=90)


def class_of(url: str, table: str, run: horsies.AnyRunRef | horsies.TaskRunId | horsies.WorkflowRunId) -> int:
    run_uuid = uuid_of(run)
    with psycopg.connect(url, autocommit=True) as connection:
        row = connection.execute(
            f'SELECT retention_class_id FROM horsies.{table} WHERE id = %s', (run_uuid,)
        ).fetchone()
    assert row is not None, (table, run_uuid)
    return int(row[0])


def range_of(
    url: str, table: str, run: horsies.AnyRunRef | horsies.TaskRunId | horsies.WorkflowRunId
) -> tuple[int, int]:
    run_uuid = uuid_of(run)
    class_id = class_of(url, table, run)
    with psycopg.connect(url, autocommit=True) as connection:
        range_row = connection.execute(
            'SELECT range_id FROM horsies.horsies_partition_ranges '
            'WHERE retention_class_id = %s AND lower_id <= %s::uuid AND %s::uuid < upper_id',
            (class_id, run_uuid, run_uuid),
        ).fetchone()
    assert range_row is not None, (table, run_uuid, class_id)
    return class_id, int(range_row[0])


def range_state(url: str, range_id: int) -> tuple[int, bool | None]:
    with psycopg.connect(url, autocommit=True) as connection:
        row = connection.execute(
            'SELECT state, purged_at IS NOT NULL FROM horsies.horsies_partition_ranges WHERE range_id = %s',
            (range_id,),
        ).fetchone()
    assert row is not None, range_id
    return int(row[0]), row[1]


def rows_of(url: str, table: str, run_uuid: uuid.UUID) -> int:
    with psycopg.connect(url, autocommit=True) as connection:
        row = connection.execute(f'SELECT count(*) FROM horsies.{table} WHERE id = %s', (run_uuid,)).fetchone()
    assert row is not None
    return int(row[0])


def leaf_names(url: str, pattern: str) -> set[str]:
    with psycopg.connect(url, autocommit=True) as connection:
        rows = connection.execute(
            'SELECT c.relname FROM pg_inherits i '
            'JOIN pg_class c ON c.oid = i.inhrelid '
            'JOIN pg_namespace n ON n.oid = c.relnamespace '
            "WHERE n.nspname = 'horsies' AND c.relname LIKE %s",
            (pattern,),
        ).fetchall()
    return {str(row[0]) for row in rows}


def leaf_of_row(url: str, table: str, run_uuid: uuid.UUID) -> str:
    with psycopg.connect(url, autocommit=True) as connection:
        row = connection.execute(
            f'SELECT tableoid::regclass::text FROM horsies.{table} WHERE id = %s', (run_uuid,)
        ).fetchone()
    assert row is not None
    return str(row[0]).split('.', 1)[-1]


def detach_pending(url: str, leaf_name: str) -> bool:
    with psycopg.connect(url, autocommit=True) as connection:
        row = connection.execute(
            'SELECT coalesce(bool_or(i.inhdetachpending), false) FROM pg_inherits i '
            'JOIN pg_class c ON c.oid = i.inhrelid '
            'JOIN pg_namespace n ON n.oid = c.relnamespace '
            "WHERE n.nspname = 'horsies' AND c.relname = %s",
            (leaf_name,),
        ).fetchone()
    assert row is not None
    return bool(row[0])


def retention_rows(url: str, class_id: int) -> tuple[int, int | None]:
    with psycopg.connect(url, autocommit=True) as connection:
        row = connection.execute(
            'SELECT kind, period_days FROM horsies.horsies_retention_classes WHERE retention_class_id = %s',
            (class_id,),
        ).fetchone()
    assert row is not None
    return int(row[0]), None if row[1] is None else int(row[1])


class ReaderHold:
    """A reader transaction that holds a share lock on a parent table until commit."""

    def __init__(self, url: str, table: str) -> None:
        self._connection = psycopg.connect(url, autocommit=True)
        self._connection.execute("SET idle_in_transaction_session_timeout = '0'")
        self._connection.execute('BEGIN')
        self._connection.execute(f'SELECT count(*) FROM horsies.{table}').fetchone()

    def release(self) -> None:
        self._connection.execute('COMMIT')
        self._connection.close()


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_ret_01_short_classes_drop_keyed_replay_pinned_projects_and_a_forever_class_survive_under_a_live_worker(
    scenario: Scenario,
) -> None:
    prog = ret.program()
    url = scenario.url
    created = await horsies.TestRuntime.create(prog.definitions, url=url)
    assert isinstance(created, horsies.Ok), created
    async with created.value as rt:
        app = rt.app
        # The keyed workflow of the two-day class and the short task and workflow family all end except the held child.
        when = horsies.Once('ret01-key', keep=ret.KEY_KEEP)
        keyed = await when_range_open(lambda: app.start_keyed(prog.keyed_flow, ret.RetIn(label='keyed'), key=when))
        assert isinstance(keyed, horsies.Started), keyed
        keyed_run = keyed.run

        short_sent = await when_range_open(lambda: app.send(prog.short_task, ret.RetIn(label='short')))
        assert isinstance(short_sent, horsies.Sent), short_sent
        short_run = short_sent.run

        forever_sent = await when_range_open(lambda: app.send(prog.forever_task, ret.RetIn(label='forever')))
        assert isinstance(forever_sent, horsies.Sent), forever_sent
        forever_run = forever_sent.run

        parent_started = await when_range_open(lambda: app.start(prog.parent, ret.RetIn(label='family')))
        assert isinstance(parent_started, horsies.Started), parent_started
        parent_run = parent_started.run
        idle = await rt.run_until_idle(max_steps=1_000)
        assert isinstance(idle, horsies.Ok), idle
        assert await wait_for_end(app, keyed_run, bound=STEP_BOUND) == horsies.Completed(ret.RetOut(label='keyed'))
        assert await wait_for_end(app, short_run, bound=STEP_BOUND) == horsies.Completed(ret.RetOut(label='short'))
        assert await wait_for_end(app, forever_run, bound=STEP_BOUND) == horsies.Completed(ret.RetOut(label='forever'))
        assert await wait_for_end(app, parent_run, bound=STEP_BOUND) == horsies.Completed(ret.RetOut(label='family'))

        worker = scenario.workers.start(LOCATOR, name='w1')
        await live_worker_id(app, worker.pid)
        probe_sent = await when_range_open(lambda: app.send(prog.probe_task, ret.RetIn(label='during-detach')))
        assert isinstance(probe_sent, horsies.Sent), probe_sent
        await wait_until(
            lambda: body_started(url, 'ret01_probe', 'during-detach'), bound=STEP_BOUND,
            what='the probe task body standing at its gate',
        )

        async def held_child() -> horsies.AnyDurableRunRef | None:
            listed = await app.ops.list_runs(
                horsies.RunFilter.workflow_runs(workflow=prog.hold), page_size=10
            )
            if not isinstance(listed, horsies.Found) or not listed.value.items:
                return None
            child_id = listed.value.items[0].run
            assert isinstance(child_id, horsies.WorkflowRunId), child_id
            return prog.hold.ref(child_id)

        child_run = await wait_until(held_child, bound=STEP_BOUND, what='the held child run')
        async def child_open() -> bool | None:
            state = await app.state(child_run)
            return True if isinstance(state, horsies.Found) and isinstance(state.value.state, horsies.WorkflowRunOpen) else None

        await wait_until(child_open, bound=STEP_BOUND, what='the held child open')

        # Remember the ranges and leaves of the classes before the clock moves.
        task_leaf = leaf_of_row(url, 'horsies_task_runs', uuid_of(short_run))
        task_class, task_range = range_of(url, 'horsies_task_runs', short_run)
        keyed_class, keyed_range = range_of(url, 'horsies_workflow_runs', keyed_run)
        family_class, family_range = range_of(url, 'horsies_workflow_runs', parent_run)
        child_class, child_range = range_of(url, 'horsies_workflow_runs', child_run)
        forever_class = class_of(url, 'horsies_task_runs', forever_run)
        # guarantee: H9
        assert child_class == family_class and child_range == family_range, (family_range, child_range)
        assert retention_rows(url, family_class) == (1, 1)
        assert retention_rows(url, keyed_class) == (1, 2)
        assert retention_rows(url, forever_class) == (2, None)
        assert leaf_names(url, f'horsies_task_runs_c{task_class}_%') >= {task_leaf}

        # Two days: the short task range closes; the pinned workflow range stays open and health names it.
        advanced = await rt.clock.advance(timedelta(days=2))
        assert isinstance(advanced, horsies.Ok), advanced
        await wait_until(
            lambda: state_is(url, task_range, 2), bound=RETENTION_CHECK_BOUND,
            what='the short task range closed',
        )
        await wait_until(
            lambda: state_is(url, keyed_range, 2), bound=RETENTION_CHECK_BOUND,
            what='the keyed two-day class range closed',
        )
        assert range_state(url, family_range)[0] in (1, 5), range_state(url, family_range)
        health = await app.ops.health()
        assert isinstance(health, horsies.Found), health
        pinned = next(check for check in health.value.checks if check.name is horsies.HealthCheckName.PINNED_RANGES)
        # guarantee: H3
        assert pinned.status is horsies.HealthCheckStatus.PASSING and 'ranges are pinned (limit 64)' in pinned.detail, pinned
        # guarantee: H3
        assert 'the oldest open run that pins one is' in pinned.detail, pinned

        # Fifteen more days with a reader holding the task parent: the detach times out, stays pending, and the
        # worker still completes a task while the detach waits.
        reader = ReaderHold(url, 'horsies_task_runs')
        try:
            advanced = await rt.clock.advance(timedelta(days=15))
            assert isinstance(advanced, horsies.Ok), advanced
            await wait_until(
                lambda: state_is(url, task_range, 3), bound=RETENTION_CHECK_BOUND,
                what='the task range marked detaching',
            )
            # guarantee: H2
            assert detach_pending(url, task_leaf), 'the timed-out detach is pending'
            ledger.open_gate(url, 'ret01_probe')
            probe_end = await wait_for_end(app, probe_sent.run, bound=STEP_BOUND)
            assert probe_end == horsies.Completed(ret.RetOut(label='during-detach')), probe_end
        finally:
            reader.release()

        # The child still holds the workflow range. Let it end, then the next pass drops the task and keyed ranges.
        sent_go = await app.signal(child_run, ret.Go(label='family'), match_key='family')
        assert isinstance(sent_go, horsies.Signaled), sent_go
        assert await wait_for_end(app, child_run, bound=STEP_BOUND) == horsies.Completed(ret.RetOut(label='family'))

        await wait_until(
            lambda: state_is(url, task_range, 4), bound=RETENTION_CHECK_BOUND,
            what='the short task range dropped',
        )
        await wait_until(
            lambda: state_is(url, keyed_range, 4), bound=RETENTION_CHECK_BOUND,
            what='the keyed workflow range dropped',
        )
        await wait_until(
            lambda: family_closed(url, family_range), bound=RETENTION_CHECK_BOUND,
            what='the workflow family range closed after the child ended',
        )
        assert range_state(url, family_range)[0] == 2, range_state(url, family_range)

        # H1: the task fact leaf is gone and its run row with it; the forever class keeps its row and has no range row.
        assert rows_of(url, 'horsies_task_runs', uuid_of(short_run)) == 0
        # guarantee: H1
        assert not leaf_names(url, f'horsies_task_runs_c{task_class}_%') & {task_leaf}, task_leaf
        assert rows_of(url, 'horsies_task_runs', uuid_of(forever_run)) == 1
        with psycopg.connect(url, autocommit=True) as connection:
            forever_ranges = connection.execute(
                'SELECT count(*) FROM horsies.horsies_partition_ranges WHERE retention_class_id = %s',
                (forever_class,),
            ).fetchone()
        assert forever_ranges == (0,), forever_ranges
        # guarantee: H14
        assert rows_of(url, 'horsies_task_runs', uuid_of(forever_run)) == 1

        # S9: the keyed workflow run's fact leaf dropped, and the key still replays the same run inside its keep window.
        assert rows_of(url, 'horsies_workflow_runs', uuid_of(keyed_run)) == 0
        replay = await when_range_open(
            lambda: app.start_keyed(prog.keyed_flow, ret.RetIn(label='keyed'), key=when)
        )
        # guarantee: S9
        assert isinstance(replay, horsies.Started) and replay.already_started and replay.run == keyed_run, replay

        exit_code = worker.terminate()
        assert exit_code == 0, (exit_code, worker.log_tail())
        assert worker.leaked_children() == [], f'w1 left child processes: {worker.leaked_children()}'


async def body_started(url: str, body: str, key: str) -> bool | None:
    return True if any(start.key == key for start in ledger.body_starts(url, body)) else None


async def state_is(url: str, range_id: int, wanted: int) -> bool | None:
    return True if range_state(url, range_id)[0] == wanted else None


async def family_closed(url: str, range_id: int) -> bool | None:
    return True if range_state(url, range_id)[0] in (2, 4) else None
