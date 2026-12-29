# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""What `ops.check_live()` says about waiting work and the routes that live workers serve, and a worker that has no snapshot. The worker snapshots are
written with SQL into the test database, as a worker writes them: the newest snapshot of a worker counts."""

from __future__ import annotations

from datetime import timedelta
from typing import Any

import psycopg
import pytest

import perennial
from tests.flow_support import FlowError, Num, open_runtime

QUEUE_ID_OF_DEFAULT = 1


@perennial.task(
    'ss7_isolated',
    execution=perennial.Execution.ISOLATED,
    timeout=timedelta(seconds=10),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(7),
)
def _isolated(attempt: perennial.Attempt, value: Num) -> perennial.TaskResult[int, FlowError]:
    _ = attempt
    return perennial.Ok(value.n)


@perennial.task(
    'ss7_shared',
    execution=perennial.Execution.SHARED,
    timeout=timedelta(seconds=10),
    cancel_grace=timedelta(seconds=1),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(7),
)
async def _shared(attempt: perennial.AsyncAttempt, value: Num) -> perennial.TaskResult[int, FlowError]:
    _ = attempt
    return perennial.Ok(value.n)


DEFINITIONS = perennial.Definitions(tasks=(_isolated, _shared))

_SNAPSHOT = (
    'INSERT INTO perennial.perennial_worker_states (worker_id, snapshot_at, worker_started_at, pid, attempts_running, '
    'attempts_claimed, wake_ups_running, seats_isolated, seats_shared_async, seats_shared_thread, seats_down, '
    'child_process_count, tasks_without_body_count, telemetry_state, handler_child_state, queue_ids, child_pids, '
    "child_modes, child_states, child_occupants, child_stuck, child_drain_started_at, child_drain_deadline, "
    "tasks_without_body, hostname, profile_name, app_databases_without_listen, app_databases_without_listen_since) VALUES "
    "(1, now() - %s::interval, now() - interval '2 days', 111, 0, 0, 0, %s, %s, 0, %s, 0, 0, 1, 1, %s, '{}', '{}', "
    "'{}', '{}', '{}', '{}', '{}', '{}', 'seed-host', 'seed', '{}', '{}')"
)


async def _open(db_url: str) -> perennial.TestRuntime:
    return await open_runtime(DEFINITIONS, db_url)


def _write_snapshot(
    db_url: str, *, age: str, seats_isolated: int, seats_shared_async: int, seats_down: int = 0
) -> None:
    with psycopg.connect(db_url, autocommit=True) as connection:
        connection.execute(
            _SNAPSHOT,  # pyright: ignore[reportArgumentType]  # SAFETY: psycopg types the query as a literal string; the query here is a constant of this test
            (age, seats_isolated, seats_shared_async, seats_down, [QUEUE_ID_OF_DEFAULT]),
        )


async def _route_problems(runtime: perennial.TestRuntime) -> dict[str, str]:
    """The detail of each `WAITING_WORK_ON_UNSERVED_ROUTE` problem, by route (`queue default ISOLATED`)."""
    checked = await runtime.app.ops.check_live()
    if isinstance(checked, perennial.LiveCheckPassed):
        return {}
    assert isinstance(checked, perennial.LiveCheckReport), checked
    return {
        problem.subject.text: problem.detail
        for problem in (*checked.problems, *checked.findings)
        if problem.code is perennial.CheckProblemCode.WAITING_WORK_ON_UNSERVED_ROUTE
    }


async def _send_one_of_each(runtime: perennial.TestRuntime) -> None:
    first: Any = await runtime.app.send(_isolated, Num(n=1))
    second: Any = await runtime.app.send(_shared, Num(n=2))
    assert isinstance(first, perennial.Sent) and isinstance(second, perennial.Sent), (first, second)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_waiting_work_of_both_modes_is_unserved_when_no_worker_is_live_and_only_the_isolated_route_stays_unserved_when_the_live_worker_has_shared_children_only(
    db_url: str,
) -> None:
    runtime = await _open(db_url)
    async with runtime:
        await _send_one_of_each(runtime)
        with_no_worker = await _route_problems(runtime)
        _write_snapshot(db_url, age='1 second', seats_isolated=0, seats_shared_async=4)
        with_shared_worker = await _route_problems(runtime)
    assert set(with_no_worker) == {'queue default ISOLATED', 'queue default SHARED_ASYNC'}
    assert set(with_shared_worker) == {'queue default ISOLATED'}
    assert 'no live worker serves the route' in with_shared_worker['queue default ISOLATED']


@pytest.mark.integration
@pytest.mark.asyncio
async def test_only_the_newest_snapshot_of_a_worker_counts_so_seats_that_were_served_before_are_not_served_now(
    db_url: str,
) -> None:
    runtime = await _open(db_url)
    async with runtime:
        await _send_one_of_each(runtime)
        _write_snapshot(db_url, age='5 seconds', seats_isolated=2, seats_shared_async=0)
        with_isolated_seats = await _route_problems(runtime)
        _write_snapshot(db_url, age='1 second', seats_isolated=0, seats_shared_async=4)
        with_newer_snapshot = await _route_problems(runtime)
    assert set(with_isolated_seats) == set()  # an isolated child runs shared work too, when the worker has no shared seats
    assert set(with_newer_snapshot) == {'queue default ISOLATED'}


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_route_whose_seats_are_all_down_in_the_newest_snapshot_is_reported_as_having_no_serving_capacity(
    db_url: str,
) -> None:
    runtime = await _open(db_url)
    async with runtime:
        await _send_one_of_each(runtime)
        _write_snapshot(db_url, age='5 seconds', seats_isolated=0, seats_shared_async=4)
        served = await _route_problems(runtime)
        _write_snapshot(db_url, age='1 second', seats_isolated=0, seats_shared_async=4, seats_down=4)
        newest_down = await _route_problems(runtime)
    assert set(served) == {'queue default ISOLATED'}
    assert set(newest_down) == {'queue default ISOLATED', 'queue default SHARED_ASYNC'}
    assert 'no live worker serves the route' in newest_down['queue default ISOLATED']
    assert 'none has serving capacity' in newest_down['queue default SHARED_ASYNC']
    assert '1 live worker(s) serve the route' in newest_down['queue default SHARED_ASYNC']


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_registered_worker_that_wrote_no_snapshot_is_listed_as_without_a_snapshot_and_with_its_facts_after_its_first_snapshot(
    db_url: str,
) -> None:
    runtime = await _open(db_url)
    async with runtime:
        before = await runtime.app.ops.health()
        _write_snapshot(db_url, age='1 second', seats_isolated=2, seats_shared_async=8)
        after = await runtime.app.ops.health()
    assert isinstance(before, perennial.Found) and isinstance(after, perennial.Found), (before, after)
    assert len(before.value.workers) == 1 and isinstance(before.value.workers[0], perennial.WorkerWithoutSnapshot)
    assert len(after.value.workers) == 1 and isinstance(after.value.workers[0], perennial.WorkerFacts)
    assert after.value.workers[0].id == before.value.workers[0].id
    assert (after.value.workers[0].seats_isolated, after.value.workers[0].seats_shared_async) == (2, 8)
