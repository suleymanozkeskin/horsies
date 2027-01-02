# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""What `ops.health()` reads from stored worker snapshots, and the live check of the connections of a worker profile."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any

import psycopg
import pytest

import perennial


@perennial.task(
    'wsr_one',
    execution=perennial.Execution.SHARED,
    timeout=timedelta(seconds=10),
    cancel_grace=timedelta(seconds=1),
    retention=perennial.Retention.days(7),
)
async def _one(attempt: perennial.AsyncAttempt, value: int) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(value)


@perennial.graph(
    'wsr_graph',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=30)),
    retention=perennial.Retention.days(7),
    check_inputs=(1,),
)
def _graph(g: perennial.GraphBuilder, data: int) -> perennial.GraphEnd[int]:
    only = g.task('only', _one, data)
    return g.end(output=only, completes_when=perennial.AllOf(only))


DEFS = perennial.Definitions(tasks=(_one,), workflows=(_graph,))
"""The connection need of a worker depends on the workload: a graph makes the children hold connections."""

SNAPSHOT = (
    'INSERT INTO perennial.perennial_worker_states (worker_id, snapshot_at, worker_started_at, pid, attempts_running, '
    'attempts_claimed, wake_ups_running, seats_isolated, seats_shared_async, seats_shared_thread, seats_down, '
    'child_process_count, tasks_without_body_count, telemetry_state, handler_child_state, queue_ids, child_pids, '
    "child_modes, child_states, child_occupants, child_stuck, child_drain_started_at, child_drain_deadline, "
    "tasks_without_body, hostname, profile_name, app_databases_without_listen, app_databases_without_listen_since) VALUES "
    "(%s, now() - %s::interval, now() - interval '2 days', %s, %s, 0, 0, 2, 8, 0, %s, 0, 0, %s, 1, '{}', '{}', '{}', "
    "'{}', '{}', '{}', '{}', '{}', '{}', 'seed-host', 'seed', '{}', '{}')"
)


async def _open(db_url: str) -> perennial.TestRuntime:
    created = await perennial.TestRuntime.create(DEFS, url=db_url)
    assert isinstance(created, perennial.Ok), created
    return created.value


def _seed(db_url: str) -> None:
    """Worker 1 (the test runtime's own) gets an old and a new snapshot; worker 2 is a copy of it with one old snapshot."""
    with psycopg.connect(db_url, autocommit=True) as connection:
        connection.execute(
            "INSERT INTO perennial.perennial_workers SELECT (jsonb_populate_record(NULL::perennial.perennial_workers, "
            "to_jsonb(w) || '{\"worker_id\": 2}')).* FROM perennial.perennial_workers w WHERE worker_id = 1"
        )
        connection.execute(SNAPSHOT, (1, '1 hour', 111, 0, 0, 1))  # pyright: ignore[reportArgumentType]  # SAFETY: psycopg types the query as a literal string; the query here is built by the test (a constant or a formatted text)
        connection.execute(SNAPSHOT, (1, '1 minute', 111, 3, 1, 3))  # pyright: ignore[reportArgumentType]  # SAFETY: psycopg types the query as a literal string; the query here is built by the test (a constant or a formatted text)
        connection.execute(SNAPSHOT, (2, '1 day', 222, 5, 0, 1))  # pyright: ignore[reportArgumentType]  # SAFETY: psycopg types the query as a literal string; the query here is built by the test (a constant or a formatted text)


async def _workers(rt: perennial.TestRuntime) -> dict[int, Any]:  # SAFETY: the workers by id: facts of different worker states
    health = await rt.app.ops.health()
    assert isinstance(health, perennial.Found), health
    return {w.pid: w for w in health.value.workers if isinstance(w, perennial.WorkerFacts)}


@pytest.mark.integration
@pytest.mark.asyncio
async def test_the_health_report_lists_each_worker_once_with_its_newest_snapshot_also_when_that_snapshot_is_a_day_old(
    db_url: str,
) -> None:
    async with await _open(db_url) as rt:
        _seed(db_url)
        workers = await _workers(rt)
        health = await rt.app.ops.health()
        assert isinstance(health, perennial.Found), health
        total = len(health.value.workers)
    assert sorted(workers) == [111, 222] and total == 2, (workers, total)
    assert workers[111].attempts_running == 3, 'the new snapshot, not the old one'
    assert workers[222].attempts_running == 5, 'a worker whose only snapshot is a day old is listed with it'
    assert workers[111].queues == () and workers[111].tasks_without_body == (), 'unset lists are empty'


@pytest.mark.integration
@pytest.mark.asyncio
async def test_the_health_report_reads_the_seats_by_mode_the_seats_down_the_busy_seats_and_the_telemetry_state(
    db_url: str,
) -> None:
    async with await _open(db_url) as rt:
        _seed(db_url)
        workers = await _workers(rt)
    newest = workers[111]
    assert (newest.seats_isolated, newest.seats_shared_async, newest.seats_shared_thread) == (2, 8, 0)
    assert (newest.seats_total, newest.seats_busy, newest.seats_down) == (10, 3, 1), newest
    assert newest.telemetry_state == 'SERVING' and workers[222].telemetry_state == 'OFF', (newest, workers[222])


@pytest.mark.integration
@pytest.mark.asyncio
async def test_the_database_refuses_a_stored_telemetry_state_or_negative_count_that_a_reader_could_not_read(
    db_url: str,
) -> None:
    async with await _open(db_url):
        with psycopg.connect(db_url, autocommit=True) as connection:
            with pytest.raises(psycopg.errors.CheckViolation, match='perennial_worker_states_telemetry_known'):
                connection.execute(SNAPSHOT, (1, '1 minute', 111, 0, 0, 9))  # pyright: ignore[reportArgumentType]  # SAFETY: psycopg types the query as a literal string; the query here is built by the test (a constant or a formatted text)
            with pytest.raises(psycopg.errors.CheckViolation, match='perennial_worker_states_counts'):
                connection.execute(SNAPSHOT, (1, '1 minute', 111, -1, 0, 1))  # pyright: ignore[reportArgumentType]  # SAFETY: psycopg types the query as a literal string; the query here is built by the test (a constant or a formatted text)


_SNAPSHOT_WITH_TWO_CHILDREN = (
    'INSERT INTO perennial.perennial_worker_states (worker_id, snapshot_at, worker_started_at, pid, attempts_running, '
    'attempts_claimed, wake_ups_running, seats_isolated, seats_shared_async, seats_shared_thread, seats_down, '
    'child_process_count, tasks_without_body_count, telemetry_state, handler_child_state, queue_ids, child_pids, '
    'child_modes, child_states, child_occupants, child_stuck, child_drain_started_at, child_drain_deadline, '
    "tasks_without_body, hostname, profile_name, app_databases_without_listen, app_databases_without_listen_since) VALUES "
    "(1, now(), now() - interval '2 days', 111, 0, 0, 0, 2, 8, 0, 0, 2, 0, 1, 1, '{}', '{4001,4002}', '{2,2}', "
    "'{1,2}', '{1,2}', '{0,1}', ARRAY[%s]::timestamptz[], ARRAY[%s]::timestamptz[], '{}', 'seed-host', 'seed', '{}', '{}')"
)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_the_health_report_gives_a_draining_child_its_running_drain_clock_and_a_serving_child_none(
    db_url: str,
) -> None:
    started = datetime(2026, 12, 20, 12, 0, tzinfo=timezone.utc)
    deadline = datetime(2026, 12, 20, 12, 5, tzinfo=timezone.utc)
    async with await _open(db_url) as rt:
        with psycopg.connect(db_url, autocommit=True) as connection:
            # SAFETY: the test writes a raw snapshot row with the SQL text and parameters of the core table
            connection.execute(_SNAPSHOT_WITH_TWO_CHILDREN, (started, deadline))  # pyright: ignore[reportArgumentType]
        workers = await _workers(rt)
    serving, draining = workers[111].child_processes
    assert (serving.state, serving.drain) == ('SERVING', perennial.NoDrainClock()), serving
    assert (draining.state, draining.drain) == (
        'DRAINING',
        perennial.DrainClockRunning(started_at=started, deadline=deadline),
    ), draining


@pytest.mark.integration
@pytest.mark.asyncio
async def test_the_database_refuses_a_draining_child_without_a_drain_clock(db_url: str) -> None:
    async with await _open(db_url):
        with psycopg.connect(db_url, autocommit=True) as connection:
            with pytest.raises(psycopg.errors.CheckViolation, match='perennial_worker_states_child_drain_clocks'):
                # SAFETY: the test writes a raw snapshot row with the SQL text of the core table
                connection.execute(  # pyright: ignore[reportArgumentType]
                    _SNAPSHOT_WITH_TWO_CHILDREN.replace('ARRAY[%s]::timestamptz[], ARRAY[%s]::timestamptz[]', "'{}', '{}'")
                )


# --- the live check of the connections of a worker profile


def _shared_async_worker(*, children: int, step_connections: int) -> perennial.Worker:
    return perennial.Worker(
        'wsr-profile',
        shared_async=perennial.SharedAsyncProcesses(
            count=children,
            seats_per_process=4,
            max_drain_time=timedelta(seconds=5),
            database_step_connections=step_connections,
        ),
        workflows=perennial.WorkflowPolicy(wake_up_crash_limit=2),
    )


async def _connection_problems(db_url: str, worker: perennial.Worker, *, pool_size: int = 5) -> list[perennial.ConfigProblem]:
    created = perennial.AsyncPerennial.create(DEFS, database=perennial.Database(url=db_url, pool_size=pool_size), worker=worker)
    assert isinstance(created, perennial.Ok), created
    async with created.value as app:
        outcome = await app.ops.check_live()
    assert isinstance(outcome, perennial.LiveCheckReport), outcome
    return [p for p in (*outcome.problems, *outcome.findings) if p.code is perennial.CheckProblemCode.CONNECTIONS_ABOVE_SERVER_LIMIT]


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_profile_whose_children_need_more_connections_than_the_server_allows_is_a_problem_that_names_the_profile_and_the_sum(
    db_url: str,
) -> None:
    async with await _open(db_url):
        problems = await _connection_problems(db_url, _shared_async_worker(children=200, step_connections=2))
    (problem,) = problems
    assert problem.severity == 'PROBLEM' and 'wsr-profile' in problem.subject.text, problem
    assert 'needs 1622 connections' in problem.detail and 'shared async children' in problem.detail, problem.detail
    assert 'database_step_connections 2' in problem.detail and 'parent pool max_size' in problem.detail, problem.detail


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_small_profile_is_no_connection_problem_and_the_pool_size_of_the_handle_is_not_counted_for_the_worker(
    db_url: str,
) -> None:
    with psycopg.connect(db_url) as conn:
        row = conn.execute('SHOW max_connections').fetchone()
    assert row is not None
    # A pool that the server could not hold: it would be a problem if it counted for the worker.
    above_the_server = int(row[0]) + 1
    async with await _open(db_url):
        small = await _connection_problems(db_url, _shared_async_worker(children=1, step_connections=0))
        big_pool = await _connection_problems(
            db_url, _shared_async_worker(children=1, step_connections=0), pool_size=above_the_server,
        )
    assert small == [] and big_pool == []
