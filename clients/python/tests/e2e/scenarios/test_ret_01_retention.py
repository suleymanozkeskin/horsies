"""Scenario RET-01: retention under a running live worker with the test clock moved past the class periods.

A short task and workflow class drop their fact leaves and replay their keys inside the keep window; a forever class
keeps its rows and has no range row; an open child keeps its workflow family range pinned, health reports it and the
purge of the pinned leaf keeps the whole tree of the child; a reader transaction leaves the detach pending at its
bound while the worker sends, claims and ends tasks and a new reader reads. A second test reads each record inside and
past its class period: the default period, a longer period, forever.
"""

from __future__ import annotations

import asyncio
import re
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Final, Never

import psycopg
import pytest
from psycopg import sql

import perennial
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import wait_until, when_range_open
from tests.e2e.scenarios.helpers_a import STEP_BOUND, live_worker_id, wait_for_end
from tests.e2e.scenarios.programs import retention as ret
from tests.e2e.scenarios.programs import retention_periods as periods
from tests.ss_support import uuid_of

LOCATOR: Final = 'tests.e2e.scenarios.programs.retention:app_shared_async'
PERIODS_LOCATOR: Final = 'tests.e2e.scenarios.programs.retention_periods:app_shared_async'
# The default retention of the public promise (spec/model/definitions.toml, `default_retention`).
DEFAULT_PERIOD_DAYS: Final = 7
# `perennial_retention_classes.kind` of a class with a period (forever is 2).
PERIOD_CLASS_KIND: Final = 1
# The ranges of one pass detach and drop one after the other; this is far above the time of the few ranges of the test.
DROP_PASS_SETTLE: Final = timedelta(seconds=2)
RETENTION_CHECK_BOUND: Final = timedelta(seconds=90)
# The lock timeout of a partition detach (`DETACH_STATEMENT_TIMEOUT_MICROS` of the core).
DETACH_LOCK_TIMEOUT: Final = timedelta(seconds=5)
# The time from the end of a lock wait until a poll reads it, on a loaded host.
DETACH_END_MARGIN: Final = timedelta(seconds=2)
# A send, or an end write, that waits behind the detach waits for up to the 5 s lock timeout. This bound is well below
# that, and well above a send-to-end time of a task with an empty body (below 1 s).
NOT_DELAYED_BOUND: Final = timedelta(seconds=2)
# The send times after the first read of the waiting detach: all three are inside its 5 s lock timeout.
SEND_OFFSETS: Final = (timedelta(0), timedelta(seconds=1), timedelta(seconds=2))
READER_LOCK_TIMEOUT: Final = '500ms'
# A purge pass runs at most once in 60 s, at the end of a maintenance pass that runs every 30 s.
PURGE_BOUND: Final = timedelta(seconds=150)


def class_of(url: str, table: str, run: perennial.AnyRunRef | perennial.TaskRunId | perennial.WorkflowRunId) -> int:
    run_uuid = uuid_of(run)
    with psycopg.connect(url, autocommit=True) as connection:
        row = connection.execute(
            sql.SQL('SELECT retention_class_id FROM perennial.{} WHERE id = %s').format(sql.Identifier(table)), (run_uuid,)
        ).fetchone()
    assert row is not None, (table, run_uuid)
    return int(row[0])


def range_of(
    url: str, table: str, run: perennial.AnyRunRef | perennial.TaskRunId | perennial.WorkflowRunId
) -> tuple[int, int]:
    run_uuid = uuid_of(run)
    class_id = class_of(url, table, run)
    with psycopg.connect(url, autocommit=True) as connection:
        range_row = connection.execute(
            'SELECT range_id FROM perennial.perennial_partition_ranges '
            'WHERE retention_class_id = %s AND lower_id <= %s::uuid AND %s::uuid < upper_id',
            (class_id, run_uuid, run_uuid),
        ).fetchone()
    assert range_row is not None, (table, run_uuid, class_id)
    return class_id, int(range_row[0])


def range_state(url: str, range_id: int) -> tuple[int, bool | None]:
    with psycopg.connect(url, autocommit=True) as connection:
        row = connection.execute(
            'SELECT state, purged_at IS NOT NULL FROM perennial.perennial_partition_ranges WHERE range_id = %s',
            (range_id,),
        ).fetchone()
    assert row is not None, range_id
    return int(row[0]), row[1]


def range_facts(url: str, range_id: int) -> str:
    """The class, the period, the state and the times of a range beside the database time: what decides its drop."""
    with psycopg.connect(url, autocommit=True) as connection:
        row = connection.execute(
            'SELECT r.retention_class_id, c.period_days, r.state, perennial.perennial_uuid_time(r.lower_id),'
            ' perennial.perennial_uuid_time(r.upper_id), r.closed_at, r.purged_at, r.dropped_at, perennial.perennial_now()'
            ' FROM perennial.perennial_partition_ranges r JOIN perennial.perennial_retention_classes c USING (retention_class_id)'
            ' WHERE r.range_id = %s',
            (range_id,),
        ).fetchone()
    assert row is not None, range_id
    class_id, period_days, state, lower, upper, closed_at, purged_at, dropped_at, now = row
    return (
        f'range {range_id} of class {class_id} ({period_days} days) in state {state}, ids from {lower} to {upper},'
        f' closed {closed_at}, purged {purged_at}, dropped {dropped_at}, database time {now}'
    )


def rows_of(url: str, table: str, run_uuid: uuid.UUID) -> int:
    with psycopg.connect(url, autocommit=True) as connection:
        row = connection.execute(
            sql.SQL('SELECT count(*) FROM perennial.{} WHERE id = %s').format(sql.Identifier(table)), (run_uuid,)
        ).fetchone()
    assert row is not None
    return int(row[0])


def leaf_names(url: str, pattern: str) -> set[str]:
    with psycopg.connect(url, autocommit=True) as connection:
        rows = connection.execute(
            'SELECT c.relname FROM pg_inherits i '
            'JOIN pg_class c ON c.oid = i.inhrelid '
            'JOIN pg_namespace n ON n.oid = c.relnamespace '
            "WHERE n.nspname = 'perennial' AND c.relname LIKE %s",
            (pattern,),
        ).fetchall()
    return {str(row[0]) for row in rows}


def leaf_of_row(url: str, table: str, run_uuid: uuid.UUID) -> str:
    with psycopg.connect(url, autocommit=True) as connection:
        row = connection.execute(
            sql.SQL('SELECT tableoid::regclass::text FROM perennial.{} WHERE id = %s').format(sql.Identifier(table)),
            (run_uuid,),
        ).fetchone()
    assert row is not None
    return str(row[0]).split('.', 1)[-1]


def detach_pending(url: str, leaf_name: str) -> bool:
    with psycopg.connect(url, autocommit=True) as connection:
        row = connection.execute(
            'SELECT coalesce(bool_or(i.inhdetachpending), false) FROM pg_inherits i '
            'JOIN pg_class c ON c.oid = i.inhrelid '
            'JOIN pg_namespace n ON n.oid = c.relnamespace '
            "WHERE n.nspname = 'perennial' AND c.relname = %s",
            (leaf_name,),
        ).fetchone()
    assert row is not None
    return bool(row[0])


@dataclass(frozen=True)
class DetachRequest:
    """One detach statement of a task run leaf that waits for a lock, as the server shows it."""

    pid: int
    query_start: datetime
    class_id: int


def waiting_detaches(url: str) -> list[DetachRequest]:
    """The detach statements of task run leaves that have a lock request in `pg_locks` that is not granted."""
    with psycopg.connect(url, autocommit=True) as connection:
        rows = connection.execute(
            'SELECT a.pid, a.query_start, a.query FROM pg_stat_activity a '
            "WHERE a.datname = current_database() AND a.query LIKE '%perennial_task_runs_c%DETACH PARTITION%' "
            'AND EXISTS (SELECT 1 FROM pg_locks l WHERE l.pid = a.pid AND NOT l.granted)'
        ).fetchall()
    found: list[DetachRequest] = []
    for row in rows:
        parent = re.search(r'perennial_task_runs_c(\d+) DETACH PARTITION', str(row[2]))
        if parent is not None:
            found.append(DetachRequest(pid=int(row[0]), query_start=row[1], class_id=int(parent.group(1))))
    return found


def read_task_runs_under_a_lock_timeout(url: str) -> int | str:
    """The count of task run rows as a new session reads it, or the lock refusal of the server."""
    with psycopg.connect(url, autocommit=True) as connection:
        connection.execute(f"SET lock_timeout = '{READER_LOCK_TIMEOUT}'")
        try:
            row = connection.execute('SELECT count(*) FROM perennial.perennial_task_runs').fetchone()
        except psycopg.errors.LockNotAvailable as refused:
            return str(refused)
    assert row is not None
    return int(row[0])


async def send_to_end(
    app: perennial.AsyncPerennial, prog: ret.Program, label: str, retention: perennial.Retention, after: timedelta
) -> timedelta:
    """Send the quick task `after` this call, and give the time from the send to the end of its run."""
    await asyncio.sleep(after.total_seconds())
    began = time.monotonic()
    sent = await app.send(prog.quick_task, ret.RetIn(label=label), retention=retention)
    assert isinstance(sent, perennial.Sent), sent
    end = await wait_for_end(app, sent.run, bound=STEP_BOUND)
    assert end == perennial.Completed(ret.RetOut(label=label)), end
    return timedelta(seconds=time.monotonic() - began)


async def open_probe_to_end(app: perennial.AsyncPerennial, url: str, probe_run: perennial.AnyRunRef) -> timedelta:
    """Open the gate of the probe body, and give the time from the gate to the end of its run."""
    began = time.monotonic()
    ledger.open_gate(url, 'ret01_probe')
    end = await wait_for_end(app, probe_run, bound=STEP_BOUND)
    assert end == perennial.Completed(ret.RetOut(label='during-detach')), end
    return timedelta(seconds=time.monotonic() - began)


def retention_rows(url: str, class_id: int) -> tuple[int, int | None]:
    with psycopg.connect(url, autocommit=True) as connection:
        row = connection.execute(
            'SELECT kind, period_days FROM perennial.perennial_retention_classes WHERE retention_class_id = %s',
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
        self._connection.execute(
            sql.SQL('SELECT count(*) FROM perennial.{}').format(sql.Identifier(table))
        ).fetchone()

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
    created = await perennial.TestRuntime.create(prog.definitions, url=url)
    assert isinstance(created, perennial.Ok), created
    async with created.value as rt:
        app = rt.app
        # The keyed workflow of the two-day class and the short task and workflow family all end except the held child.
        when = perennial.Once('ret01-key', keep=ret.KEY_KEEP)
        keyed = await when_range_open(lambda: app.start_keyed(prog.keyed_flow, ret.RetIn(label='keyed'), key=when))
        assert isinstance(keyed, perennial.Started), keyed
        keyed_run = keyed.run

        short_sent = await when_range_open(lambda: app.send(prog.short_task, ret.RetIn(label='short')))
        assert isinstance(short_sent, perennial.Sent), short_sent
        short_run = short_sent.run

        forever_sent = await when_range_open(lambda: app.send(prog.forever_task, ret.RetIn(label='forever')))
        assert isinstance(forever_sent, perennial.Sent), forever_sent
        forever_run = forever_sent.run

        parent_started = await when_range_open(lambda: app.start(prog.parent, ret.RetIn(label='family')))
        assert isinstance(parent_started, perennial.Started), parent_started
        parent_run = parent_started.run
        lone_started = await when_range_open(lambda: app.start(prog.lone_flow, ret.RetIn(label='lone')))
        assert isinstance(lone_started, perennial.Started), lone_started
        lone_run = lone_started.run
        idle = await rt.run_until_idle(max_items=1_000)
        assert isinstance(idle, perennial.Ok), idle
        assert await wait_for_end(app, lone_run, bound=STEP_BOUND) == perennial.Completed(ret.RetOut(label='lone'))
        assert await wait_for_end(app, keyed_run, bound=STEP_BOUND) == perennial.Completed(ret.RetOut(label='keyed'))
        assert await wait_for_end(app, short_run, bound=STEP_BOUND) == perennial.Completed(ret.RetOut(label='short'))
        assert await wait_for_end(app, forever_run, bound=STEP_BOUND) == perennial.Completed(ret.RetOut(label='forever'))
        assert await wait_for_end(app, parent_run, bound=STEP_BOUND) == perennial.Completed(ret.RetOut(label='family'))

        worker = scenario.workers.start(LOCATOR, name='w1')
        await live_worker_id(app, worker.pid)
        probe_sent = await when_range_open(lambda: app.send(prog.probe_task, ret.RetIn(label='during-detach')))
        assert isinstance(probe_sent, perennial.Sent), probe_sent
        await wait_until(
            lambda: body_started(url, 'ret01_probe', 'during-detach'), bound=STEP_BOUND,
            what='the probe task body standing at its gate',
        )

        task_when = perennial.Once('ret01-task-key', keep=ret.KEY_KEEP)
        keyed_task_sent = await when_range_open(
            lambda: app.send_keyed(prog.keyed_task, ret.RetIn(label='keyed-task'), key=task_when)
        )
        assert isinstance(keyed_task_sent, perennial.Sent), keyed_task_sent
        keyed_task_run = keyed_task_sent.run
        keyed_task_end = await wait_for_end(app, keyed_task_run, bound=STEP_BOUND)
        assert keyed_task_end == perennial.Completed(ret.RetOut(label='keyed-task')), keyed_task_end

        async def held_child() -> perennial.AnyDurableRunRef | None:
            listed = await app.ops.list_runs(
                perennial.RunFilter.open_workflow_runs(workflow=prog.hold), page_size=10
            )
            if not isinstance(listed, perennial.Found) or not listed.value.items:
                return None
            child_id = listed.value.items[0].run_id
            assert isinstance(child_id, perennial.WorkflowRunId), child_id
            return prog.hold.ref(child_id)

        child_run = await wait_until(held_child, bound=STEP_BOUND, what='the held child run')
        async def child_open() -> bool | None:
            state = await app.state(child_run)
            return True if isinstance(state, perennial.Found) and isinstance(state.value.state, perennial.WorkflowRunOpen) else None

        await wait_until(child_open, bound=STEP_BOUND, what='the held child open')

        # Remember the ranges and leaves of the classes before the clock moves.
        task_leaf = leaf_of_row(url, 'perennial_task_runs', uuid_of(short_run))
        task_class, task_range = range_of(url, 'perennial_task_runs', short_run)
        keyed_class, keyed_range = range_of(url, 'perennial_workflow_runs', keyed_run)
        family_class, family_range = range_of(url, 'perennial_workflow_runs', parent_run)
        child_class, child_range = range_of(url, 'perennial_workflow_runs', child_run)
        forever_class = class_of(url, 'perennial_task_runs', forever_run)
        assert range_of(url, 'perennial_task_runs', keyed_task_run) == (task_class, task_range)
        assert range_of(url, 'perennial_workflow_runs', lone_run) == (family_class, family_range)
        # guarantee: H9
        assert child_class == family_class and child_range == family_range, (family_range, child_range)
        assert retention_rows(url, family_class) == (1, 1)
        assert retention_rows(url, keyed_class) == (1, 2)
        assert retention_rows(url, forever_class) == (2, None)
        assert leaf_names(url, f'perennial_task_runs_c{task_class}_%') >= {task_leaf}

        # Two days: the short task range closes; the pinned workflow range stays open and health names it.
        advanced = await rt.clock.advance(timedelta(days=2))
        assert isinstance(advanced, perennial.Ok), advanced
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
        assert isinstance(health, perennial.Found), health
        pinned = next(check for check in health.value.checks if check.name is perennial.HealthCheckName.PINNED_RANGES)
        # guarantee: H3
        assert pinned.status is perennial.HealthCheckStatus.PASSING and 'ranges are pinned (limit 64)' in pinned.detail, pinned
        # guarantee: H3
        assert 'the oldest open run that pins one is' in pinned.detail, pinned

        # Fifteen more days with a reader holding the task parent: the detach times out, stays pending, and the
        # worker still completes a task while the detach waits.
        reader = ReaderHold(url, 'perennial_task_runs')
        try:
            advanced = await rt.clock.advance(timedelta(days=15))
            assert isinstance(advanced, perennial.Ok), advanced

            async def detach_waits() -> DetachRequest | None:
                found = waiting_detaches(url)
                return found[0] if found else None

            request = await wait_until(
                detach_waits, bound=RETENTION_CHECK_BOUND, what='a detach of a task run leaf that waits for a lock'
            )
            seen = time.monotonic()
            read = read_task_runs_under_a_lock_timeout(url)
            # guarantee: H2
            assert isinstance(read, int), f'a new reader was blocked beside the waiting detach: {read}'
            listed = await asyncio.wait_for(
                app.ops.list_runs(perennial.RunFilter.open_task_runs(), page_size=10), NOT_DELAYED_BOUND.total_seconds()
            )
            assert isinstance(listed, perennial.Found), listed

            # The sends go into the class whose leaf the detach takes out, while its lock request is in the queue.
            _, period_days = retention_rows(url, request.class_id)
            assert period_days is not None, request
            detached_class = perennial.Retention.days(period_days)
            assert request in waiting_detaches(url), 'the detach request left the queue before the sends'
            sends = [
                send_to_end(app, prog, f'quick-{number}', detached_class, after)
                for number, after in enumerate(SEND_OFFSETS)
            ]
            probe_time, *send_times = await asyncio.gather(open_probe_to_end(app, url, probe_sent.run), *sends)
            # guarantee: H2
            assert max(send_times) < NOT_DELAYED_BOUND, f'a send, claim or end waited on the detach: {send_times}'
            assert probe_time < NOT_DELAYED_BOUND, f'the end write of the probe waited on the detach: {probe_time}'

            async def request_gone() -> bool | None:
                return True if request not in waiting_detaches(url) else None

            left = DETACH_LOCK_TIMEOUT + DETACH_END_MARGIN - timedelta(seconds=time.monotonic() - seen)
            await wait_until(request_gone, bound=left, what='the end of the detach wait at its lock timeout')
            # guarantee: H2
            assert await request_gone(), 'the detach still waits after its lock timeout'

            await wait_until(
                lambda: state_is(url, task_range, 3), bound=RETENTION_CHECK_BOUND,
                what='the task range marked detaching',
            )
            # guarantee: H2
            assert detach_pending(url, task_leaf), 'the timed-out detach is pending'
            # The range waits for its detach, and its leaf still holds the row: nothing deletes rows one by one.
            # guarantee: H1
            assert rows_of(url, task_leaf, uuid_of(short_run)) == 1, 'the row left its leaf before the detach'
        finally:
            reader.release()

        # The purge of the pinned workflow leaf removes the ended tree without a child, row by row. The tree of the
        # parent has an open child, so its ended root stays past its period.
        await wait_until(
            lambda: row_gone(url, 'perennial_workflow_runs', uuid_of(lone_run)), bound=PURGE_BOUND,
            what='the ended lone run purged from the pinned leaf',
        )
        # guarantee: H1
        assert rows_of(url, 'perennial_workflow_runs', uuid_of(lone_run)) == 0, 'the ended lone run is in the pinned leaf'
        # guarantee: H9
        assert rows_of(url, 'perennial_workflow_runs', uuid_of(parent_run)) == 1, 'the parent of an open child was purged'
        parent_state = await app.state(parent_run)
        assert isinstance(parent_state, perennial.Found), parent_state
        assert parent_state.value.state == perennial.RunEnded(end=perennial.RunEndKind.COMPLETED), parent_state
        await wait_until(child_open, bound=STEP_BOUND, what='the child of the kept parent still open')

        # The child still holds the workflow range. Let it end, then the next pass drops the task and keyed ranges.
        sent_go = await app.signal(child_run, ret.Go(label='family'), match_key='family')
        assert isinstance(sent_go, perennial.Signaled), sent_go
        assert await wait_for_end(app, child_run, bound=STEP_BOUND) == perennial.Completed(ret.RetOut(label='family'))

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
        assert rows_of(url, 'perennial_task_runs', uuid_of(short_run)) == 0
        # guarantee: H1
        assert not leaf_names(url, f'perennial_task_runs_c{task_class}_%') & {task_leaf}, task_leaf
        assert rows_of(url, 'perennial_task_runs', uuid_of(forever_run)) == 1
        with psycopg.connect(url, autocommit=True) as connection:
            forever_ranges = connection.execute(
                'SELECT count(*) FROM perennial.perennial_partition_ranges WHERE retention_class_id = %s',
                (forever_class,),
            ).fetchone()
        assert forever_ranges == (0,), forever_ranges
        # guarantee: H14
        assert rows_of(url, 'perennial_task_runs', uuid_of(forever_run)) == 1

        # S9: the keyed workflow run's fact leaf dropped, and the key still replays the same run inside its keep window.
        assert rows_of(url, 'perennial_workflow_runs', uuid_of(keyed_run)) == 0
        replay = await when_range_open(
            lambda: app.start_keyed(prog.keyed_flow, ret.RetIn(label='keyed'), key=when)
        )
        # guarantee: S9
        assert isinstance(replay, perennial.AlreadyStarted) and replay.run == keyed_run, replay

        # The same for a keyed task send: the task record left history with its leaf.
        assert rows_of(url, 'perennial_task_runs', uuid_of(keyed_task_run)) == 0
        task_replay = await when_range_open(
            lambda: app.send_keyed(prog.keyed_task, ret.RetIn(label='keyed-task'), key=task_when)
        )
        replayed = isinstance(task_replay, perennial.AlreadySent) and task_replay.run == keyed_task_run
        # guarantee: S9
        assert replayed, f'the keyed task send did not replay: {task_replay}'
        assert [start.key for start in ledger.body_starts(url, 'ret01_keyed_task')] == ['keyed-task']

        exit_code = worker.terminate()
        assert exit_code == 0, (exit_code, worker.log_tail())
        assert worker.leaked_children() == [], f'w1 left child processes: {worker.leaked_children()}'


async def body_started(url: str, body: str, key: str) -> bool | None:
    return True if any(start.key == key for start in ledger.body_starts(url, body)) else None


async def state_is(url: str, range_id: int, wanted: int) -> bool | None:
    return True if range_state(url, range_id)[0] == wanted else None


async def row_gone(url: str, table: str, run_uuid: uuid.UUID) -> bool | None:
    return True if rows_of(url, table, run_uuid) == 0 else None


async def family_closed(url: str, range_id: int) -> bool | None:
    return True if range_state(url, range_id)[0] in (2, 4) else None


async def drop_pass_dropped(url: str, range_id: int, *, what: str) -> None:
    """Wait until the range is dropped, then let the pass that dropped it reach its other ranges."""
    await wait_until(lambda: state_is(url, range_id, 4), bound=RETENTION_CHECK_BOUND, what=what)
    await asyncio.sleep(DROP_PASS_SETTLE.total_seconds())


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_ret_01_each_record_lives_its_class_period_after_its_range_closes_and_a_forever_record_stays(
    scenario: Scenario,
) -> None:
    prog = periods.program()
    url = scenario.url
    created = await perennial.TestRuntime.create(prog.definitions, url=url)
    assert isinstance(created, perennial.Ok), created
    async with created.value as rt:
        app = rt.app
        tasks = (
            prog.default_task,
            prog.two_day_task,
            prog.month_task,
            prog.twenty_five_day_task,
            prog.forever_task,
        )
        sent_runs: list[perennial.TaskRunRef[periods.PeriodIn, periods.PeriodOut, Never]] = []
        for task in tasks:
            sent = await when_range_open(lambda: app.send(task, periods.PeriodIn(label=task.name)))
            assert isinstance(sent, perennial.Sent), sent
            sent_runs.append(sent.run)
        default_run, two_day_run, month_run, twenty_five_day_run, forever_run = sent_runs
        started = await when_range_open(lambda: app.start(prog.month_flow, periods.PeriodIn(label='flow')))
        assert isinstance(started, perennial.Started), started
        flow_run = started.run
        idle = await rt.run_until_idle(max_items=1_000)
        assert isinstance(idle, perennial.Ok), idle
        for task, run in zip(tasks, sent_runs, strict=True):
            end = await wait_for_end(app, run, bound=STEP_BOUND)
            assert end == perennial.Completed(periods.PeriodOut(label=task.name)), end
        flow_end = await wait_for_end(app, flow_run, bound=STEP_BOUND)
        assert flow_end == perennial.Completed(periods.PeriodOut(label='flow')), flow_end

        # An unset retention (the definition names none) takes a class with a period, not forever.
        default_class = class_of(url, 'perennial_task_runs', default_run)
        # guarantee: H14
        assert retention_rows(url, default_class)[0] == PERIOD_CLASS_KIND, 'an unset retention is not a period class'
        _, default_range = range_of(url, 'perennial_task_runs', default_run)
        _, two_day_range = range_of(url, 'perennial_task_runs', two_day_run)
        _, month_range = range_of(url, 'perennial_task_runs', month_run)
        _, twenty_five_day_range = range_of(url, 'perennial_task_runs', twenty_five_day_run)
        _, flow_range = range_of(url, 'perennial_workflow_runs', flow_run)

        worker = scenario.workers.start(PERIODS_LOCATOR, name='w1')
        await live_worker_id(app, worker.pid)

        # Three days: every range with a period is past its upper id and closes, and each record is 3 days old. A range is
        # dropped a period after that close. A purge may delete the rows of a closed range a period after their end, so
        # each read of a record that stays comes at an age inside its period.
        advanced = await rt.clock.advance(timedelta(days=3))
        assert isinstance(advanced, perennial.Ok), advanced
        for range_id in (default_range, two_day_range, month_range, twenty_five_day_range, flow_range):
            await wait_until(
                lambda: state_is(url, range_id, 2), bound=RETENTION_CHECK_BOUND, what=f'range {range_id} closed'
            )

        # Age 6, 3 days after the close: the 2-day range drops. The default record is inside its 7 days.
        advanced = await rt.clock.advance(timedelta(days=3))
        assert isinstance(advanced, perennial.Ok), advanced
        await drop_pass_dropped(url, two_day_range, what='the 2-day range dropped')
        # guarantee: H1
        assert rows_of(url, 'perennial_task_runs', uuid_of(default_run)) == 1, (
            f'the default record left inside 7 days: {range_facts(url, default_range)}'
        )

        # Age 11, 8 days after the close: past the default period.
        advanced = await rt.clock.advance(timedelta(days=5))
        assert isinstance(advanced, perennial.Ok), advanced
        await wait_until(
            lambda: state_is(url, default_range, 4), bound=RETENTION_CHECK_BOUND,
            what='the range of the default record dropped after 7 days',
        )
        # guarantee: H1
        assert rows_of(url, 'perennial_task_runs', uuid_of(default_run)) == 0, (
            f'the default record is there after 7 days: {range_facts(url, default_range)}'
        )
        # guarantee: H14
        assert rows_of(url, 'perennial_task_runs', uuid_of(forever_run)) == 1, 'the forever record left'

        # Age 29, 26 days after the close: the 25-day range drops. The 30-day task and workflow records are inside theirs.
        advanced = await rt.clock.advance(timedelta(days=18))
        assert isinstance(advanced, perennial.Ok), advanced
        await drop_pass_dropped(url, twenty_five_day_range, what='the 25-day range dropped')
        # guarantee: H1
        assert rows_of(url, 'perennial_task_runs', uuid_of(month_run)) == 1, (
            f'a 30-day task record left inside 30 days: {range_facts(url, month_range)}'
        )
        assert range_state(url, month_range)[0] == 2, range_facts(url, month_range)
        # guarantee: H9
        assert rows_of(url, 'perennial_workflow_runs', uuid_of(flow_run)) == 1, (
            f'a 30-day workflow run left inside 30 days: {range_facts(url, flow_range)}'
        )
        assert range_state(url, flow_range)[0] == 2, range_facts(url, flow_range)
        # guarantee: H14
        assert rows_of(url, 'perennial_task_runs', uuid_of(forever_run)) == 1, 'the forever record left'

        # The record of the unset retention had the default class of 7 days.
        assert retention_rows(url, default_class) == (PERIOD_CLASS_KIND, DEFAULT_PERIOD_DAYS)

        exit_code = worker.terminate()
        assert exit_code == 0, (exit_code, worker.log_tail())
        assert worker.leaked_children() == [], f'w1 left child processes: {worker.leaked_children()}'
