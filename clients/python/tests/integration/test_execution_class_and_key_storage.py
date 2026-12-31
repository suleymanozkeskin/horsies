# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""The execution class that a task name and a graph version store, and the replay and expiry of a task key."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Never

import psycopg
import pytest

import perennial
from tests.task_support import WEEK, isolated_task, shared_task, thread_task

ISOLATED_MODE, SHARED_ASYNC_MODE, SHARED_THREAD_MODE = 1, 2, 3


@dataclass(frozen=True)
class Num:
    n: int


@isolated_task('ecs_isolated', retention=WEEK)
async def _isolated(attempt: perennial.AsyncAttempt, value: Num) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(value.n)


@shared_task('ecs_async', cancel_grace=timedelta(seconds=2), retention=WEEK)
async def _shared_async(attempt: perennial.AsyncAttempt, value: Num) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(value.n)


@thread_task('ecs_thread', retention=WEEK)
def _shared_thread(attempt: perennial.Attempt, value: Num) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(value.n)


def _graph_of(name: str, execution: perennial.Execution, task: perennial.Task[Num, int, Never]) -> perennial.Graph[Num, int]:
    @perennial.graph(
        name,
        version=1,
        execution=execution,
        deadline=perennial.RunDeadline.after(timedelta(minutes=30)),
        retention=perennial.Retention.days(7),
        check_inputs=(Num(n=1),),
    )
    def build(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
        only = g.task('only', task, data)
        return g.end(output=only, completes_when=perennial.AllOf(only))

    return build


_graph_shared = _graph_of('ecs_graph_shared', perennial.Execution.SHARED, _shared_thread)
_graph_isolated = _graph_of('ecs_graph_isolated', perennial.Execution.ISOLATED, _isolated)


@perennial.graph(
    'ecs_parent_of_child',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=30)),
    retention=perennial.Retention.days(7),
    check_inputs=(Num(n=1),),
)
def _parent(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    child = g.child('child', _graph_isolated, data)
    return g.end(output=child, completes_when=perennial.AllOf(child))


DEFS = perennial.Definitions(
    tasks=(_isolated, _shared_async, _shared_thread), workflows=(_graph_shared, _graph_isolated, _parent)
)


async def _open(db_url: str) -> perennial.TestRuntime:
    created = await perennial.TestRuntime.create(DEFS, url=db_url)
    assert isinstance(created, perennial.Ok), created
    return created.value


def _query(db_url: str, query: str) -> list[tuple[Any, ...]]:
    with psycopg.connect(db_url) as connection:
        return connection.execute(query).fetchall()  # pyright: ignore[reportArgumentType, reportCallIssue]  # SAFETY: psycopg types the query as a literal string; the query here is built by the test (a constant or a formatted text)


def _mode_of_task(db_url: str, name: str) -> int:
    ((mode,),) = _query(db_url, f"SELECT execution_mode FROM perennial.perennial_task_names WHERE name = '{name}'")
    return int(mode)


def _mode_of_graph(db_url: str, name: str) -> int:
    ((mode,),) = _query(
        db_url,
        'SELECT v.execution_mode FROM perennial.perennial_workflow_versions v '
        f"JOIN perennial.perennial_workflows w USING (workflow_id) WHERE w.name = '{name}'",
    )
    return int(mode)


# --- the class of a task


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_send_of_each_task_class_stores_that_class_and_the_task_grace(db_url: str) -> None:
    async with await _open(db_url) as rt:
        runs = [await rt.app.send(task, Num(1)) for task in (_isolated, _shared_async, _shared_thread)]
        assert all(isinstance(run, perennial.Sent) for run in runs), runs
        _ = await rt.run_until_idle(max_items=500)
        grace = _query(
            db_url,
            'SELECT n.name, convert_from(o.options, \'UTF8\')::jsonb->>\'cancel_grace_micros\' '
            'FROM perennial.perennial_task_names n JOIN perennial.perennial_task_options o USING (options_id) ORDER BY n.name',
        )
        modes = [_mode_of_task(db_url, name) for name in ('ecs_isolated', 'ecs_async', 'ecs_thread')]
    assert modes == [ISOLATED_MODE, SHARED_ASYNC_MODE, SHARED_THREAD_MODE]
    assert grace == [('ecs_async', '2000000'), ('ecs_isolated', '1000000'), ('ecs_thread', None)]


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_delayed_send_and_a_send_with_a_deadline_leave_the_class_of_the_task_as_it_is_and_the_runs_complete(
    db_url: str,
) -> None:
    async with await _open(db_url) as rt:
        delayed = await rt.app.send(_shared_thread, Num(1), delay=timedelta(minutes=10))
        with_deadline = await rt.app.send(
            _shared_async, Num(2), start_by=perennial.FirstAttempt(timedelta(minutes=5))
        )
        assert isinstance(delayed, perennial.Sent) and isinstance(with_deadline, perennial.Sent)
        advanced = await rt.clock.advance(timedelta(minutes=11))
        assert isinstance(advanced, perennial.Ok), advanced
        _ = await rt.run_until_idle(max_items=500)
        ends = [
            await rt.app.wait(run.run, max_wait=timedelta(seconds=5)) for run in (delayed, with_deadline)
        ]
        modes = (_mode_of_task(db_url, 'ecs_thread'), _mode_of_task(db_url, 'ecs_async'))
    assert modes == (SHARED_THREAD_MODE, SHARED_ASYNC_MODE)
    assert ends[0] == perennial.Completed(1)
    assert isinstance(ends[1], perennial.NotCompleted), 'the 5-minute deadline passed while the clock moved 11 minutes'


@pytest.mark.integration
@pytest.mark.asyncio
async def test_the_database_refuses_an_execution_mode_outside_the_known_modes(db_url: str) -> None:
    async with await _open(db_url):
        with psycopg.connect(db_url, autocommit=True) as connection:
            with pytest.raises(psycopg.errors.CheckViolation, match='perennial_task_names_mode_known'):
                connection.execute("UPDATE perennial.perennial_task_names SET execution_mode = 4 WHERE name = 'ecs_async'")  # pyright: ignore[reportArgumentType]  # SAFETY: psycopg types the query as a literal string; the query here is built by the test (a constant or a formatted text)
            with pytest.raises(psycopg.errors.CheckViolation, match='perennial_workflow_versions_mode_known'):
                connection.execute('UPDATE perennial.perennial_workflow_versions SET execution_mode = 0')  # pyright: ignore[reportArgumentType]  # SAFETY: psycopg types the query as a literal string; the query here is built by the test (a constant or a formatted text)
        assert _mode_of_task(db_url, 'ecs_async') == SHARED_ASYNC_MODE


# --- the class of a graph and of the child graph under it


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_graph_and_a_child_graph_store_their_wake_up_classes_and_their_node_tasks_keep_their_own(
    db_url: str,
) -> None:
    async with await _open(db_url) as rt:
        started = await rt.app.start(_parent, Num(5))
        assert isinstance(started, perennial.Started), started
        plain = await rt.app.start(_graph_shared, Num(6))
        assert isinstance(plain, perennial.Started), plain
        _ = await rt.run_until_idle(max_items=2_000)
        ends = [await rt.app.wait(run.run, max_wait=timedelta(seconds=5)) for run in (started, plain)]
        graph_modes = [
            _mode_of_graph(db_url, name) for name in ('ecs_graph_shared', 'ecs_parent_of_child', 'ecs_graph_isolated')
        ]
        task_modes = [_mode_of_task(db_url, name) for name in ('ecs_thread', 'ecs_isolated')]
    assert ends == [perennial.Completed(5), perennial.Completed(6)], ends
    # SHARED on a graph is the async seat; the child graph keeps its own class.
    assert graph_modes == [SHARED_ASYNC_MODE, SHARED_ASYNC_MODE, ISOLATED_MODE]
    assert task_modes == [SHARED_THREAD_MODE, ISOLATED_MODE]


# --- a task key after the run ended


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_forever_key_still_gives_the_first_run_after_its_record_was_dropped_by_retention(db_url: str) -> None:
    async with await _open(db_url) as rt:
        key = perennial.Once.forever('ecs-forever')
        first = await rt.app.send_keyed(_isolated, Num(4), key=key)
        assert isinstance(first, perennial.Sent), first
        _ = await rt.run_until_idle(max_items=500)
        assert await rt.app.wait(first.run, max_wait=timedelta(seconds=5)) == perennial.Completed(4)
        assert isinstance(await rt.clock.advance(timedelta(days=60)), perennial.Ok)
        _ = await rt.run_until_idle(max_items=500)
        record = await rt.app.state(first.run)
        again = await rt.app.send_keyed(_isolated, Num(4), key=key)
        runs_after = _query(db_url, 'SELECT count(*) FROM perennial.perennial_task_runs')
    assert isinstance(record, perennial.NotRead) and isinstance(record.reason, perennial.RunDroppedByRetention), record
    assert isinstance(again, perennial.AlreadySent) and again.run.id == first.run.id, again
    assert runs_after == [(0,)], 'the replay wrote no new run'


@pytest.mark.integration
@pytest.mark.asyncio
async def test_an_expired_key_starts_a_new_run_and_the_first_run_stays_readable(db_url: str) -> None:
    async with await _open(db_url) as rt:
        key = perennial.Once('ecs-timed', keep=timedelta(minutes=5))
        first = await rt.app.send_keyed(_isolated, Num(1), key=key)
        assert isinstance(first, perennial.Sent), first
        _ = await rt.run_until_idle(max_items=500)
        assert isinstance(await rt.clock.advance(timedelta(minutes=10)), perennial.Ok)
        _ = await rt.run_until_idle(max_items=500)
        second = await rt.app.send_keyed(_isolated, Num(2), key=key)
        assert isinstance(second, perennial.Sent) and second.run.id != first.run.id, second
        _ = await rt.run_until_idle(max_items=500)
        first_end = await rt.app.wait(first.run, max_wait=timedelta(seconds=5))
        second_end = await rt.app.wait(second.run, max_wait=timedelta(seconds=5))
        first_state = await rt.app.state(first.run)
        holder = await rt.app.run_for_key(_isolated, 'ecs-timed')
    assert (first_end, second_end) == (perennial.Completed(1), perennial.Completed(2))
    assert isinstance(first_state, perennial.Found), first_state
    assert isinstance(holder, perennial.Found) and holder.value.run.id == second.run.id, holder


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_key_replays_inside_its_keep_after_the_run_ended_and_a_keep_of_zero_frees_the_key_at_the_end(
    db_url: str,
) -> None:
    async with await _open(db_url) as rt:
        kept = perennial.Once('ecs-keep', keep=timedelta(minutes=5))
        first = await rt.app.send_keyed(_isolated, Num(1), key=kept)
        assert isinstance(first, perennial.Sent), first
        _ = await rt.run_until_idle(max_items=500)
        assert await rt.app.wait(first.run, max_wait=timedelta(seconds=5)) == perennial.Completed(1)
        assert isinstance(await rt.clock.advance(timedelta(minutes=3)), perennial.Ok)
        inside = await rt.app.send_keyed(_isolated, Num(1), key=kept)
        assert isinstance(inside, perennial.AlreadySent) and inside.run.id == first.run.id, inside
        different = await rt.app.send_keyed(_isolated, Num(2), key=kept)
        assert isinstance(different, perennial.KeyConflict), different

        freed = perennial.Once('ecs-zero', keep=timedelta(0))
        zero_first = await rt.app.send_keyed(_isolated, Num(3), key=freed)
        assert isinstance(zero_first, perennial.Sent), zero_first
        _ = await rt.run_until_idle(max_items=500)
        zero_second = await rt.app.send_keyed(_isolated, Num(3), key=freed)
    assert isinstance(zero_second, perennial.Sent), zero_second
    assert zero_second.run.id != zero_first.run.id


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_key_keep_longer_than_the_retention_of_the_run_is_accepted_because_the_key_outlives_the_record(
    db_url: str,
) -> None:
    async with await _open(db_url) as rt:
        sent = await rt.app.send_keyed(_isolated, Num(1), key=perennial.Once('ecs-long', keep=timedelta(days=400)))
    assert isinstance(sent, perennial.Sent), sent
