"""E2E: one child's failure stays with that child, through a real worker.

Each test enters through ``horsies worker`` and asserts on task rows. Worker
pids come from the rows, because the helper process may be ``uv``.
"""

from __future__ import annotations

import asyncio
import os
import signal
import sys
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from uuid import UUID

import psutil
import pytest
from sqlalchemy import text

from horsies.core.brokers.postgres import PostgresBroker
from horsies.core.task_decorator import TaskHandle
from horsies.core.types.result import is_err
from horsies.core.worker.config import ChildPreload

from tests.broker_resources_support import current_resources
from tests.e2e.helpers.assertions import read_succeeded, succeeded_value, unwrap_send
from tests.e2e.helpers.db import wait_for_status
from tests.e2e.helpers.worker import run_worker
from tests.e2e.tasks import instance_child_isolation as isolation
from tests.e2e.tasks import instance_child_isolation_prefetch as prefetch
from tests.e2e.tasks.profiles import drain_profile_name, preload_profile_name
from tests.integration.history_seeding import read_attempts

INSTANCE = 'tests.e2e.tasks.instance_child_isolation:app'
PREFETCH_INSTANCE = 'tests.e2e.tasks.instance_child_isolation_prefetch:app'
SLOW_START_S = 60.0
FINISH_TIMEOUT_S = 90.0
# Past running_stale_threshold_ms of the isolation instance (34 s).
GIL_HOLD_S = 40
# How long the body marker is watched after the crash is recorded: a second
# start would show in this window.
NO_MORE_STARTS_WINDOW_S = 6.0
NO_MORE_STARTS_POLL_S = 0.25


@dataclass(slots=True)
class _StartPath:
    mode: ChildPreload = ChildPreload.NO_PRELOAD


_start_path = _StartPath()


@pytest.fixture(
    autouse=True,
    params=[ChildPreload.NO_PRELOAD, ChildPreload.LIBRARY, ChildPreload.APP],
    ids=['exec', 'library', 'app'],
)
def start_path(request: pytest.FixtureRequest) -> Iterator[None]:
    """Run every test here on each way a child can start. Preload needs Linux."""
    if request.param is not ChildPreload.NO_PRELOAD and sys.platform != 'linux':
        pytest.skip('preload is Linux only')
    _start_path.mode = request.param
    yield
    _start_path.mode = ChildPreload.NO_PRELOAD


def _worker(instance_path: str, *, children: int, **options: Any) -> Any:
    """Start a worker with ``children`` isolated children that start the way
    the ``start_path`` parameter names."""
    return run_worker(
        instance_path,
        profile=preload_profile_name(children, _start_path.mode),
        **options,
    )


def _drain_worker(instance_path: str, **options: Any) -> Any:
    """Start a worker with one child and a drain timeout of 1 second."""
    return run_worker(
        instance_path,
        profile=drain_profile_name(_start_path.mode),
        **options,
    )


def _ready_check(task: Any) -> Callable[[], bool]:
    handle: TaskHandle[str] | None = None

    def _check() -> bool:
        nonlocal handle
        if handle is None:
            sent = task.send()
            if is_err(sent):
                return False
            handle = sent.ok_value
        assert handle is not None
        return read_succeeded(handle.get(wait_ms=2000))

    return _check


def _alive(pid: int) -> bool:
    try:
        return psutil.Process(pid).status() != psutil.STATUS_ZOMBIE
    except psutil.NoSuchProcess:
        return False


async def _until(predicate: Callable[[], bool], timeout_s: float) -> None:
    deadline = time.monotonic() + timeout_s
    while not predicate():
        assert time.monotonic() < deadline, 'condition not reached in time'
        await asyncio.sleep(0.05)


async def _row(broker: PostgresBroker, task_id: UUID) -> Any:
    async with current_resources(broker).session_factory() as session:
        result = await session.execute(
            text("""
                SELECT status, error_code, worker_pid
                FROM itest_task_rows
                WHERE id = CAST(:id AS uuid)
            """),
            {'id': str(task_id)},
        )
        return result.fetchone()


async def _running_child(broker: PostgresBroker, task_id: UUID) -> int:
    session_factory = current_resources(broker).session_factory
    await wait_for_status(session_factory, task_id, 'RUNNING', timeout_s=SLOW_START_S)
    row = await _row(broker, task_id)
    assert row.worker_pid is not None
    return int(row.worker_pid)


async def _assert_error(broker: PostgresBroker, task_id: UUID, code: str) -> None:
    row = await _row(broker, task_id)
    assert (row.status, row.error_code) == ('FAILED', code)


_TASK_TIMES_SQL = text("""
    SELECT id::text AS id, status, error_code, claimed_at, started_at,
           NULL::timestamptz AS terminal_at
    FROM horsies_tasks WHERE id = ANY(CAST(:ids AS uuid[]))
    UNION ALL
    SELECT task_id::text, status, error_code, claimed_at, started_at, terminal_at
    FROM horsies_task_history WHERE task_id = ANY(CAST(:ids AS uuid[]))
""")


def _seconds(start: Any, end: Any) -> str:
    if start is None or end is None:
        return '-'
    return f'{(end - start).total_seconds():.3f}s'


async def _task_times(broker: PostgresBroker, task_ids: list[UUID]) -> str:
    """One line per task: status, code, claim to RUNNING, RUNNING to terminal."""
    async with current_resources(broker).session_factory() as session:
        rows = (
            await session.execute(
                _TASK_TIMES_SQL, {'ids': [str(task_id) for task_id in task_ids]},
            )
        ).all()
    order = {str(task_id): index for index, task_id in enumerate(task_ids)}
    lines = [
        f'task {order.get(row.id, -1) + 1} {row.id[:8]} {row.status} {row.error_code} '
        f'claim->running={_seconds(row.claimed_at, row.started_at)} '
        f'running->terminal={_seconds(row.started_at, row.terminal_at)}'
        for row in sorted(rows, key=lambda row: order.get(row.id, -1))
    ]
    return '\n'.join(lines)


async def _wait_all(broker: PostgresBroker, task_ids: list[UUID], status: str) -> None:
    session_factory = current_resources(broker).session_factory
    for task_id in task_ids:
        await wait_for_status(session_factory, task_id, status, timeout_s=FINISH_TIMEOUT_S)


@pytest.mark.e2e
@pytest.mark.asyncio(loop_scope='function')
async def test_timeout_leaves_healthy_siblings_running(
    isolation_broker: PostgresBroker,
) -> None:
    """#375: one timeout does not touch the other children."""
    with _worker(
        INSTANCE,
        children=4,
        ready_check=_ready_check(isolation.healthcheck),
        timeout=SLOW_START_S,
    ):
        healthy = [
            unwrap_send(await isolation.sleep_task.send_async(seconds=4.0))
            for _ in range(3)
        ]
        children = [
            await _running_child(isolation_broker, handle.task_id) for handle in healthy
        ]
        hung = unwrap_send(await isolation.timeout_task.send_async(seconds=60.0))

        await wait_for_status(
            current_resources(isolation_broker).session_factory,
            hung.task_id,
            'FAILED',
            timeout_s=FINISH_TIMEOUT_S,
        )
        await _assert_error(isolation_broker, hung.task_id, 'TASK_TIMEOUT')
        await _wait_all(isolation_broker, [h.task_id for h in healthy], 'COMPLETED')
        assert all(_alive(pid) for pid in children)


@pytest.mark.e2e
@pytest.mark.asyncio(loop_scope='function')
async def test_crash_leaves_healthy_siblings_running(
    isolation_broker: PostgresBroker,
) -> None:
    """#375: one crash fails that task only, at once and without the reaper."""
    with _worker(
        INSTANCE,
        children=3,
        ready_check=_ready_check(isolation.healthcheck),
        timeout=SLOW_START_S,
    ):
        healthy = [
            unwrap_send(await isolation.sleep_task.send_async(seconds=4.0))
            for _ in range(2)
        ]
        victim = unwrap_send(await isolation.sleep_task.send_async(seconds=60.0))
        await _wait_all(
            isolation_broker,
            [handle.task_id for handle in [*healthy, victim]],
            'RUNNING',
        )
        os.kill(await _running_child(isolation_broker, victim.task_id), signal.SIGKILL)

        await wait_for_status(
            current_resources(isolation_broker).session_factory,
            victim.task_id,
            'FAILED',
            timeout_s=3.0,
        )
        await _assert_error(isolation_broker, victim.task_id, 'WORKER_CRASHED')
        await _wait_all(isolation_broker, [h.task_id for h in healthy], 'COMPLETED')


def _body_starts(marker: Path) -> int:
    """The lines of the body marker: one for each start of the body."""
    if not marker.exists():
        return 0
    return len([line for line in marker.read_text(encoding='ascii').splitlines() if line])


@pytest.mark.e2e
@pytest.mark.asyncio(loop_scope='function')
async def test_a_crash_in_the_middle_of_a_body_gives_one_attempt_and_one_start(
    isolation_broker: PostgresBroker,
    tmp_path: Path,
) -> None:
    """Fault-matrix cell crash-at-most-once/one-start. A body that writes its
    start line and then kills its child: the task ends FAILED with
    WORKER_CRASHED, retry_count 0, one attempt row, and the marker holds one
    start line, also after the time in which a second start would show."""
    marker = tmp_path / 'body-starts'
    with _worker(
        INSTANCE,
        children=1,
        ready_check=_ready_check(isolation.healthcheck),
        timeout=SLOW_START_S,
    ):
        handle = unwrap_send(
            await isolation.crash_mid_body.send_async(marker_path=str(marker)),
        )
        session_factory = current_resources(isolation_broker).session_factory
        await wait_for_status(
            session_factory, handle.task_id, 'FAILED', timeout_s=FINISH_TIMEOUT_S,
        )
        deadline = time.monotonic() + NO_MORE_STARTS_WINDOW_S
        while time.monotonic() < deadline:
            assert _body_starts(marker) == 1, 'the body started once'
            await asyncio.sleep(NO_MORE_STARTS_POLL_S)

    await _assert_error(isolation_broker, handle.task_id, 'WORKER_CRASHED')
    read = await isolation_broker.get_task_info_async(handle.task_id)
    assert not is_err(read), f'the task info could not be read: {read}'
    info = read.ok_value
    assert info is not None
    assert (info.status.value, info.retry_count) == ('FAILED', 0)
    attempts = await read_attempts(isolation_broker, str(handle.task_id))
    assert [(attempt.attempt, attempt.error_code) for attempt in attempts] == [
        (1, 'WORKER_CRASHED'),
    ]
    assert _body_starts(marker) == 1


@pytest.mark.e2e
@pytest.mark.asyncio(loop_scope='function')
async def test_a_child_refuses_a_result_wait_on_every_start_path() -> None:
    """Each start path marks the child, so a task cannot wait for another task."""
    with _worker(
        INSTANCE,
        children=1,
        ready_check=_ready_check(isolation.healthcheck),
        timeout=SLOW_START_S,
    ):
        handle = unwrap_send(await isolation.wait_refused_in_child.send_async())
        result = await handle.get_async(wait_ms=int(FINISH_TIMEOUT_S * 1000))

        assert succeeded_value(result) is True


@pytest.mark.e2e
@pytest.mark.asyncio(loop_scope='function')
async def test_child_stops_when_the_parent_dies(
    isolation_broker: PostgresBroker,
) -> None:
    """#410: no orphan keeps running, heartbeating, or stamping the row."""
    with _worker(
        INSTANCE,
        children=1,
        ready_check=_ready_check(isolation.healthcheck),
        timeout=SLOW_START_S,
    ):
        handle = unwrap_send(await isolation.sleep_task.send_async(seconds=60.0))
        child = await _running_child(isolation_broker, handle.task_id)
        parent = psutil.Process(child).ppid()
        os.kill(parent, signal.SIGKILL)

        await _until(lambda: not _alive(child), timeout_s=5.0)


async def _beats_from_the_worker_process(broker: PostgresBroker, task_id: UUID) -> int:
    """Runner beats of the task. The worker process writes every one: the
    start of the child writes none."""
    async with current_resources(broker).session_factory() as session:
        count = await session.scalar(
            text("""
                SELECT COUNT(*) FROM horsies_heartbeats
                WHERE task_id = CAST(:id AS uuid)
                  AND role = 'runner'
            """),
            {'id': str(task_id)},
        )
    assert isinstance(count, int)
    return count


@pytest.mark.e2e
@pytest.mark.asyncio(loop_scope='function')
async def test_a_task_that_holds_the_gil_is_not_failed_as_stale(
    isolation_broker: PostgresBroker,
) -> None:
    """The worker process writes runner heartbeats, so C code that holds the
    child's GIL past running_stale_threshold_ms (34 s here) cannot stop them."""
    with _worker(
        INSTANCE,
        children=1,
        ready_check=_ready_check(isolation.healthcheck),
        timeout=SLOW_START_S,
    ):
        handle = unwrap_send(await isolation.gil_hold.send_async(seconds=GIL_HOLD_S))
        await wait_for_status(
            current_resources(isolation_broker).session_factory,
            handle.task_id,
            'COMPLETED',
            timeout_s=FINISH_TIMEOUT_S,
        )

        assert await _beats_from_the_worker_process(
            isolation_broker,
            handle.task_id,
        ) >= GIL_HOLD_S // 2


@pytest.mark.e2e
@pytest.mark.asyncio(loop_scope='function')
async def test_sigterm_to_every_process_still_drains(
    isolation_broker: PostgresBroker,
) -> None:
    """#411: systemd and Heroku signal every process, and tasks must finish."""
    with _worker(
        INSTANCE,
        children=1,
        ready_check=_ready_check(isolation.healthcheck),
        timeout=SLOW_START_S,
    ):
        handle = unwrap_send(await isolation.sleep_task.send_async(seconds=3.0))
        child = await _running_child(isolation_broker, handle.task_id)
        parent = psutil.Process(child)
        parent = psutil.Process(parent.ppid())
        tree = [parent, *parent.children(recursive=True)]
        for process in tree:
            process.send_signal(signal.SIGTERM)

        await wait_for_status(
            current_resources(isolation_broker).session_factory,
            handle.task_id,
            'COMPLETED',
            timeout_s=FINISH_TIMEOUT_S,
        )


@pytest.mark.e2e
@pytest.mark.asyncio(loop_scope='function')
async def test_timeout_does_not_count_the_wait_for_a_slot(
    isolation_prefetch_broker: PostgresBroker,
) -> None:
    """#412: each task runs 1.5 s of its 2 s limit, wherever it waited."""
    with _worker(
        PREFETCH_INSTANCE,
        children=1,
        ready_check=_ready_check(prefetch.healthcheck),
        timeout=SLOW_START_S,
    ):
        handles = [
            unwrap_send(await prefetch.timeout_2s.send_async(seconds=1.5))
            for _ in range(3)
        ]
        task_ids = [handle.task_id for handle in handles]
        try:
            await _wait_all(isolation_prefetch_broker, task_ids, 'COMPLETED')
        except TimeoutError as error:
            times = await _task_times(isolation_prefetch_broker, task_ids)
            raise AssertionError(f'{error}\n{times}') from error


@pytest.mark.e2e
@pytest.mark.asyncio(loop_scope='function')
async def test_timeout_kill_spares_the_next_task(
    isolation_prefetch_broker: PostgresBroker,
) -> None:
    """#413: a task ending near its deadline cannot cost the next task its run.

    The first task of each round ends close to its deadline. Whether it
    finishes or times out, the next task has no timeout and must complete.
    """
    session_factory = current_resources(isolation_prefetch_broker).session_factory
    with _worker(
        PREFETCH_INSTANCE,
        children=1,
        ready_check=_ready_check(prefetch.healthcheck),
        timeout=SLOW_START_S,
    ):
        for round_index in range(20):
            body = 0.90 + 0.095 * (round_index % 20) / 19
            edge = unwrap_send(await prefetch.timeout_1s.send_async(seconds=body))
            following = unwrap_send(await prefetch.sleep_task.send_async(seconds=1.5))
            await wait_for_status(
                session_factory,
                following.task_id,
                'COMPLETED',
                timeout_s=FINISH_TIMEOUT_S,
            )
            assert edge.task_id


@pytest.mark.e2e
@pytest.mark.asyncio(loop_scope='function')
async def test_timeout_kill_reaches_task_subprocesses(
    isolation_broker: PostgresBroker,
    tmp_path: Path,
) -> None:
    """#414: a timed-out task leaves no subprocess behind."""
    marker = tmp_path / 'subprocess_pid'
    with _worker(
        INSTANCE,
        children=1,
        ready_check=_ready_check(isolation.healthcheck),
        timeout=SLOW_START_S,
    ):
        handle = unwrap_send(await isolation.spawn_then_hang.send_async(marker=str(marker)))
        await wait_for_status(
            current_resources(isolation_broker).session_factory,
            handle.task_id,
            'FAILED',
            timeout_s=FINISH_TIMEOUT_S,
        )
        await _assert_error(isolation_broker, handle.task_id, 'TASK_TIMEOUT')
        sub_pid = int(marker.read_text())
        try:
            await _until(lambda: not _alive(sub_pid), timeout_s=3.0)
        finally:
            if _alive(sub_pid):
                os.kill(sub_pid, signal.SIGKILL)


@pytest.mark.e2e
@pytest.mark.asyncio(loop_scope='function')
async def test_forked_helper_does_not_hide_a_dead_child(
    isolation_broker: PostgresBroker,
) -> None:
    """#415: the worker sees the death while the helper still lives."""
    with _worker(
        INSTANCE,
        children=1,
        ready_check=_ready_check(isolation.healthcheck),
        timeout=SLOW_START_S,
    ):
        handle = unwrap_send(
            await isolation.fork_helper_then_hang.send_async(helper_seconds=20.0),
        )
        child = await _running_child(isolation_broker, handle.task_id)
        await asyncio.sleep(0.5)
        os.kill(child, signal.SIGKILL)

        await wait_for_status(
            current_resources(isolation_broker).session_factory,
            handle.task_id,
            'FAILED',
            timeout_s=4.0,
        )
        await _assert_error(isolation_broker, handle.task_id, 'WORKER_CRASHED')


@pytest.mark.e2e
@pytest.mark.asyncio(loop_scope='function')
@pytest.mark.parametrize('start_method', ['spawn', 'forkserver'])
async def test_multiprocessing_works_inside_a_task(
    isolation_broker: PostgresBroker,
    start_method: str,
) -> None:
    """A task may start its own processes from the child program."""
    with _worker(
        INSTANCE,
        children=1,
        ready_check=_ready_check(isolation.healthcheck),
        timeout=SLOW_START_S,
    ):
        handle = unwrap_send(
            await isolation.run_multiprocessing.send_async(start_method=start_method),
        )
        result = await handle.get_async(wait_ms=int(FINISH_TIMEOUT_S * 1000))
        assert succeeded_value(result) == '3'


@pytest.mark.e2e
@pytest.mark.asyncio(loop_scope='function')
async def test_a_send_from_a_fork_pool_in_a_task_raises_forked_after_core_start() -> None:
    """#1785: a worker of a fork-start ``multiprocessing.Pool`` that a task
    body opens is a fork after the child's core started. Its send raises
    ``ForkedAfterCoreStart`` with the child's pid, its own pid and the advice;
    the task completes with that report."""
    with _worker(
        INSTANCE,
        children=1,
        ready_check=_ready_check(isolation.healthcheck),
        timeout=SLOW_START_S,
    ):
        handle = unwrap_send(await isolation.send_from_fork_pool.send_async())
        result = await handle.get_async(wait_ms=int(FINISH_TIMEOUT_S * 1000))

    report = succeeded_value(result)
    assert report['ended'] == 'raised', report
    assert report['class'] == 'ForkedAfterCoreStart', report
    assert report['core_pid'] == report['child_pid'], report
    assert report['this_pid'] == report['pool_worker_pid'], report
    assert report['this_pid'] != report['child_pid'], report
    assert 'spawn' in report['advice'] and 'forkserver' in report['advice'], report


@pytest.mark.e2e
@pytest.mark.asyncio(loop_scope='function')
async def test_drain_deadline_records_the_crash_at_once(
    isolation_broker: PostgresBroker,
) -> None:
    """A task past the drain timeout fails now, with no wait for the reaper."""
    with _drain_worker(
        INSTANCE,
        ready_check=_ready_check(isolation.healthcheck),
        timeout=SLOW_START_S,
    ):
        handle = unwrap_send(await isolation.sleep_task.send_async(seconds=60.0))
        child = await _running_child(isolation_broker, handle.task_id)
        psutil.Process(psutil.Process(child).ppid()).send_signal(signal.SIGTERM)

        await wait_for_status(
            current_resources(isolation_broker).session_factory,
            handle.task_id,
            'FAILED',
            timeout_s=4.0,
        )
        await _assert_error(isolation_broker, handle.task_id, 'WORKER_CRASHED')
