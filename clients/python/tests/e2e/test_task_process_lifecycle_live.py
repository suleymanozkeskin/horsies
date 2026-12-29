# pyright: reportPrivateUsage=false, reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Live-worker tests of the life of task processes: death of the parent, signals, drain, GIL holds, claims."""

from __future__ import annotations

import asyncio
import pathlib
import signal
import subprocess
import time
from collections.abc import Sequence
from datetime import timedelta
from typing import Any

import psutil
import pytest

import perennial
from tests.e2e import task_behaviour_apps as apps
from tests.e2e.test_python_fixes_live import _wait_for_id_ranges_ahead
from tests.e2e.test_six_programs_live_worker import (
    _producer,
    _running_worker,
    _wait_for_live_worker,
)
from tests.e2e.test_task_processes_live import _alive, _attempt_count, _end, _failure_code, _locator, _pids, _sent, _until

CHILD_EXIT_BOUND_S = 3.0
"""The bound of the old tests: a child stops within 3 s of the death of its parent."""


def _descendants(worker: subprocess.Popen[str]) -> list[psutil.Process]:
    return psutil.Process(worker.pid).children(recursive=True)


async def _state_code(app: perennial.AsyncPerennial, run: perennial.AnyTaskRunRef) -> perennial.TaskRunState:
    found = await app.state(run)
    # guarantee: L10
    assert isinstance(found, perennial.Found), found
    return found.value.state


async def _until_running(app: perennial.AsyncPerennial, run: perennial.AnyTaskRunRef, *, seconds: float = 15) -> None:
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        state = await _state_code(app, run)
        if isinstance(state, perennial.TaskRunOpen) and state.code is perennial.TaskRunStateCode.RUNNING:
            return
        await asyncio.sleep(0.05)
    raise AssertionError('the task did not reach RUNNING')


def _kill_parent(worker: subprocess.Popen[str]) -> float:
    """SIGKILL the worker parent; the instant after it is dead."""
    worker.kill()
    worker.wait(timeout=5)
    return time.monotonic()


async def _seconds_until_gone(child_pid: int, since: float) -> float:
    """The seconds from `since` until `child_pid` is gone (at most 30 s of waiting)."""
    while _alive(child_pid) and time.monotonic() - since < 30:
        await asyncio.sleep(0.05)
    return time.monotonic() - since


async def _kill_parent_and_time_the_exit_of(child_pid: int, worker: subprocess.Popen[str]) -> float:
    """SIGKILL the worker parent; the seconds until `child_pid` is gone."""
    return await _seconds_until_gone(child_pid, _kill_parent(worker))


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_an_idle_child_stops_when_the_worker_parent_dies(db_url: str) -> None:
    async with _running_worker(_locator('live_one_child_app'), db_url) as worker:
        async with _producer(apps.LIVE_DEFS, db_url) as app:
            await _wait_for_live_worker(app)
            await app.wait((await _sent(app, apps.double, 1)), max_wait=timedelta(seconds=20))
            children = [child.pid for child in _descendants(worker)]
            # guarantee: L11
            assert children, 'the worker has no child process'
            killed_at = _kill_parent(worker)
            waited = [await _seconds_until_gone(pid, killed_at) for pid in children]
            leftovers = [pid for pid in children if _alive(pid)]
    # guarantee: L12
    assert leftovers == [] and all(seconds <= CHILD_EXIT_BOUND_S for seconds in waited), (leftovers, waited)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_child_exits_at_once_when_its_parent_is_killed_while_the_task_runs(
    db_url: str, tmp_path: pathlib.Path
) -> None:
    pid_file = tmp_path / 'pids'
    async with _running_worker(_locator('live_one_child_app'), db_url) as worker:
        async with _producer(apps.LIVE_DEFS, db_url) as app:
            await _wait_for_live_worker(app)
            run = await _sent(app, apps.hold_long, apps.Hold(seconds=300, path=str(pid_file)))
            await _until(lambda: bool(_pids(pid_file)), seconds=15, what='the task runs')
            (child_pid,) = _pids(pid_file)
            waited = await _kill_parent_and_time_the_exit_of(child_pid, worker)
            _ = run
    # guarantee: R13
    assert waited <= CHILD_EXIT_BOUND_S, f'the child lived {waited:.1f}s after its parent died'


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_child_exits_when_its_parent_is_killed_while_c_code_holds_the_gil(
    db_url: str, tmp_path: pathlib.Path
) -> None:
    pid_file = tmp_path / 'pids'
    async with _running_worker(_locator('live_one_child_app'), db_url) as worker:
        async with _producer(apps.LIVE_DEFS, db_url) as app:
            await _wait_for_live_worker(app)
            await _sent(app, apps.hold_gil_forever, apps.PathOnly(path=str(pid_file)))
            await _until(lambda: bool(_pids(pid_file)), seconds=15, what='the task runs')
            (child_pid,) = _pids(pid_file)
            waited = await _kill_parent_and_time_the_exit_of(child_pid, worker)
    # guarantee: L15
    assert waited <= CHILD_EXIT_BOUND_S, f'the child lived {waited:.1f}s after its parent died'


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_task_that_holds_the_gil_past_the_claim_lease_is_not_failed_as_stale(db_url: str) -> None:
    async with _running_worker(_locator('live_slow_beat_app'), db_url):
        async with _producer(apps.LIVE_DEFS, db_url) as app:
            await _wait_for_live_worker(app)
            run = await _sent(app, apps.hold_gil_seconds, apps.Hold(seconds=8, path=''))  # 8 s > 3 s lease
            out = await _end(app, run, seconds=40)
            attempts = await _attempt_count(app, run)
    assert isinstance(out, perennial.Completed), out
    assert attempts == 1


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_sigterm_to_every_process_of_the_worker_still_lets_the_running_task_finish(db_url: str) -> None:
    async with _running_worker(_locator('live_one_child_app'), db_url) as worker:
        async with _producer(apps.LIVE_DEFS, db_url) as app:
            await _wait_for_live_worker(app)
            run = await _sent(app, apps.ok_after, 3.0)
            await _until_running(app, run)
            tree = [psutil.Process(worker.pid), *_descendants(worker)]
            for process in tree:
                process.send_signal(signal.SIGTERM)
            out = await _end(app, run, seconds=30)
    assert isinstance(out, perennial.Completed), out


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_task_still_running_at_the_drain_deadline_fails_as_a_crash_that_the_worker_records_at_once(
    db_url: str, tmp_path: pathlib.Path
) -> None:
    pid_file = tmp_path / 'pids'
    async with _running_worker(_locator('live_drain_app'), db_url) as worker:  # drain limit 2 s
        async with _producer(apps.LIVE_DEFS, db_url) as app:
            await _wait_for_live_worker(app)
            run = await _sent(app, apps.hold_long, apps.Hold(seconds=300, path=str(pid_file)))
            await _until(lambda: bool(_pids(pid_file)), seconds=15, what='the task runs')
            worker.send_signal(signal.SIGTERM)
            stopped_at = time.monotonic()
            # No worker is left to recover the run: the end must come from the draining worker.
            out = await app.wait(run, max_wait=timedelta(seconds=10))
            waited = time.monotonic() - stopped_at
            worker.wait(timeout=20)
    assert _failure_code(out) in {
        perennial.BuiltInCode.ATTEMPT_LOST_AT_WORKER_SHUTDOWN,
        perennial.BuiltInCode.ATTEMPT_CRASHED_ITS_CHILD_PROCESS,
    }, out
    assert waited <= 8.0, f'the crash was recorded {waited:.1f}s after the stop'


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_worker_without_a_claim_ahead_never_holds_more_claimed_tasks_than_it_has_free_children(
    db_url: str,
) -> None:
    async with _running_worker(_locator('live_only_one_isolated_app'), db_url):
        async with _producer(apps.LIVE_DEFS, db_url) as app:
            await _wait_for_live_worker(app)
            runs = [await _sent(app, apps.short_isolated, 0.4) for _ in range(6)]
            most_claimed_not_running = 0
            pending = list(runs)
            deadline = time.monotonic() + 60
            while pending and time.monotonic() < deadline:
                claimed = 0
                still_open: list[Any] = []
                for run in pending:
                    state = await _state_code(app, run)
                    if isinstance(state, perennial.TaskRunOpen):
                        still_open.append(run)
                        claimed += 1 if state.code is perennial.TaskRunStateCode.CLAIMED else 0
                most_claimed_not_running = max(most_claimed_not_running, claimed)
                pending = still_open
                await asyncio.sleep(0.02)
            outs = [await _end(app, run, seconds=5) for run in runs]
    assert pending == [], 'not every task ended'
    assert all(isinstance(out, perennial.Completed) for out in outs), outs
    assert most_claimed_not_running <= 1, most_claimed_not_running


async def _until_concurrent(
    app: perennial.AsyncPerennial,
    runs: Sequence[perennial.AnyTaskRunRef],
    *,
    at_least: int,
    seconds: float = 40,
) -> None:
    """Wait until at least `at_least` runs in `runs` are in `RUNNING` state at the same time."""
    deadline = time.monotonic() + seconds
    best = 0
    while time.monotonic() < deadline:
        running = 0
        for run in runs:
            state = await _state_code(app, run)
            if isinstance(state, perennial.TaskRunOpen) and state.code is perennial.TaskRunStateCode.RUNNING:
                running += 1
        best = max(best, running)
        if running >= at_least:
            return
        await asyncio.sleep(0.05)
    raise AssertionError(f'at most {best} of {len(runs)} runs were RUNNING at once within {seconds}s')


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_two_worker_processes_run_tasks_at_the_same_time_and_every_task_succeeds(db_url: str) -> None:
    async with _running_worker(_locator('live_one_child_app'), db_url):
        async with _running_worker(_locator('live_main_app'), db_url):
            async with _producer(apps.LIVE_DEFS, db_url) as app:
                await _wait_for_live_worker(app)
                await _wait_for_id_ranges_ahead(app)
                runs = [await _sent(app, apps.short_isolated, 1.5) for _ in range(6)]
                await _until_concurrent(app, runs, at_least=2, seconds=40)
                outs = [await _end(app, run, seconds=40) for run in runs]
    assert all(isinstance(out, perennial.Completed) for out in outs), outs
    pids = {out.value for out in outs if isinstance(out, perennial.Completed)}
    assert len(pids) >= 2, f'every task ran in one child process: {pids}'


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_lower_priority_queue_runs_while_the_high_queue_is_at_its_cap_and_still_has_waiting_tasks(
    db_url: str,
) -> None:
    async with _running_worker(_locator('live_four_children_app'), db_url):  # the high queue holds at most 2 runs
        async with _producer(apps.LIVE_DEFS, db_url) as app:
            await _wait_for_live_worker(app)
            high = [await _sent(app, apps.slow_on_high_queue, 4.0) for _ in range(8)]
            await _until_running(app, high[0])
            normal = await _sent(app, apps.slow_on_normal_queue, 0.5)
            normal_out = await _end(app, normal, seconds=20)
            last_high_state = await _state_code(app, high[-1])
            high_outs = [await _end(app, run, seconds=60) for run in high]
    assert isinstance(normal_out, perennial.Completed), normal_out
    assert isinstance(last_high_state, perennial.TaskRunOpen), 'the normal task ran only after the high queue drained'
    assert all(isinstance(out, perennial.Completed) for out in high_outs), high_outs

