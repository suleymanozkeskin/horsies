# pyright: reportPrivateUsage=false, reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportUnknownLambdaType=false
"""Live tests of the cancel of a task run whose body is running."""

from __future__ import annotations

import pathlib
import threading

import psycopg
import pytest

import perennial
from tests.e2e import integration_behaviour_apps as apps
from tests.e2e.test_cluster_live import _locator, _sent, _wait_for_workers
from tests.e2e.test_six_programs_live_worker import _producer, _running_worker
from tests.e2e.test_task_processes_live import _end, _until


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_cancel_that_refuses_a_running_body_leaves_it_running_and_a_cancel_that_stops_it_ends_the_run_cancelled(
    db_url: str, tmp_path: pathlib.Path
) -> None:
    path = tmp_path / 'tokens'
    async with _running_worker(_locator('ig_one_child_app'), db_url):
        async with _producer(apps.IG_DEFS, db_url) as app:
            await _wait_for_workers(app, 1)
            run = await _sent(app, apps.hold_killable, apps.Token(path=str(path), token='held', seconds=100))
            await _until(lambda: path.exists(), seconds=20, what='the body runs')
            refused = await app.cancel(run, scope=perennial.CancelScope.ONLY_IF_NOT_RUNNING, reason='not while it runs')
            still = await app.state(run)
            stopped = await app.cancel(run, scope=perennial.CancelScope.STOP_IF_RUNNING, reason='stop it')
            end = await _end(app, run, seconds=30)
    # guarantee: C16
    assert isinstance(refused, perennial.NotApplied) and isinstance(refused.reason, perennial.CancelRefusedTaskRunning), refused
    # guarantee: X12
    assert isinstance(still, perennial.Found) and isinstance(still.value.state, perennial.TaskRunOpen), still
    assert still.value.state.code is perennial.TaskRunStateCode.RUNNING, still
    assert isinstance(stopped, perennial.Applied), stopped
    assert isinstance(end, perennial.NotCompleted) and isinstance(end.reason, perennial.Cancelled), end


class _ListenerKiller:
    """Terminates the listener connection of the worker again and again, from a thread of its own, once it is armed.

    A listener connection is a backend whose statement is `LISTEN` at the time that the thread reads it: the worker runs
    other statements on that connection later, so the thread remembers the backends that it saw at a `LISTEN` (by process
    id and start time) and terminates them while they run. The thread reads every 50 ms, so it sees each new listener
    connection that the worker opens after a kill."""

    _READ = (
        'SELECT pid, backend_start, left(query, 6) = \'LISTEN\' FROM pg_stat_activity '
        'WHERE datname = current_database() AND pid <> pg_backend_pid()'
    )
    _TERMINATE = (
        'SELECT pg_terminate_backend(pid) FROM pg_stat_activity '
        'WHERE datname = current_database() AND pid = %s AND backend_start = %s'
    )

    def __init__(self, db_url: str) -> None:
        self._db_url = db_url
        self._stop = threading.Event()
        self._armed = threading.Event()
        self._thread = threading.Thread(target=self._run, name='listener-killer', daemon=True)
        self._listeners: set[tuple[int, object]] = set()
        self.terminated = 0
        self.failure: Exception | None = None

    def arm(self) -> None:
        self._armed.set()

    def _run(self) -> None:
        try:
            with psycopg.connect(self._db_url, autocommit=True) as connection:
                while not self._stop.is_set():
                    # SAFETY: the test runs a query with bind parameters; the SQL text is a plain string
                    for pid, started, listening in connection.execute(self._READ).fetchall():  # pyright: ignore[reportArgumentType]
                        if listening:
                            self._listeners.add((pid, started))
                    if self._armed.is_set():
                        for pid, started in sorted(self._listeners, key=lambda found: found[0]):
                            # SAFETY: the test runs a query with bind parameters; the SQL text is a plain string
                            killed = connection.execute(self._TERMINATE, (pid, started)).fetchall()  # pyright: ignore[reportArgumentType]
                            self.terminated += len(killed)
                            self._listeners.discard((pid, started))
                    self._stop.wait(0.05)
        except Exception as failed:  # kein-slop: ignore[no-swallowed-failure] -- kept in `failure`, which the test asserts to be None
            self.failure = failed

    def __enter__(self) -> _ListenerKiller:
        self._thread.start()
        return self

    def __exit__(self, *_exc: object) -> None:
        self._stop.set()
        self._thread.join(timeout=10)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_cancel_of_a_running_body_still_stops_it_while_the_listener_connection_of_the_worker_is_killed_again_and_again(
    db_url: str, tmp_path: pathlib.Path
) -> None:
    path = tmp_path / 'tokens'
    with _ListenerKiller(db_url) as killer:
        async with _running_worker(_locator('ig_one_child_app'), db_url):
            async with _producer(apps.IG_DEFS, db_url) as app:
                await _wait_for_workers(app, 1)
                run = await _sent(app, apps.hold_killable, apps.Token(path=str(path), token='held', seconds=100))
                await _until(lambda: path.exists(), seconds=20, what='the body runs')
                killer.arm()
                await _until(lambda: killer.terminated > 0, seconds=20, what='the listener connection of the worker is killed')
                stopped = await app.cancel(run, scope=perennial.CancelScope.STOP_IF_RUNNING, reason='stop it')
                end = await _end(app, run, seconds=60)
                terminated = killer.terminated
    assert killer.failure is None, killer.failure
    assert isinstance(stopped, perennial.Applied), stopped
    assert isinstance(end, perennial.NotCompleted) and isinstance(end.reason, perennial.Cancelled), end
    assert terminated > 0, 'no listener connection was killed'
