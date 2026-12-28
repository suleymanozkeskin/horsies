"""Live tests of how a worker and its children end: the last log records (the liveness self-stop, a start hook that
raises) reach the log handlers, the worker names the error of a child that cannot load the app, the output of a body
reaches the streams of the worker, and a `serve()` that is cancelled."""

from __future__ import annotations

import asyncio
import pathlib
import signal
import subprocess
import time
from typing import Never

import psycopg
import pytest

import perennial
from perennial._runs import WORKER_EXIT_CODE_NUMBERS, WorkerExitCode
from tests.e2e import body_stop_apps
from tests.e2e import task_behaviour_apps as apps
from tests.e2e.serve_programs import serve_tasks
from tests.e2e.test_serve_from_user_program_live import program_worker
from tests.e2e.test_six_programs_live_worker import producer, running_worker, wait_for_live_worker
from tests.e2e.test_task_processes_live import end, locator, sent, until

FROZEN_SECONDS = 6.0
"""Above `self_stop_after` (3 s) plus the beat interval (1 s) of `live_slow_beat_app`."""
_PROGRAMS = pathlib.Path(__file__).resolve().parent / 'serve_programs'


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_worker_that_stops_itself_by_liveness_writes_the_reason_to_stderr_before_it_exits(db_url: str) -> None:
    async with running_worker(locator('live_slow_beat_app'), db_url, own_process_group=True) as worker:
        async with producer(apps.LIVE_DEFS, db_url) as app:
            await wait_for_live_worker(app)
        # A beat that commits directly after the wake keeps the worker alive, which is right. The lock on the row of the
        # worker lets no beat commit, so the worker has to stop itself.
        async with await psycopg.AsyncConnection.connect(db_url) as holder:
            await holder.execute('SET LOCAL idle_in_transaction_session_timeout = 0')
            await holder.execute('SELECT worker_id FROM perennial.perennial_workers FOR UPDATE')
            worker.send_signal(signal.SIGSTOP)
            try:
                await asyncio.sleep(FROZEN_SECONDS)
            finally:
                worker.send_signal(signal.SIGCONT)
            try:
                code = await asyncio.to_thread(worker.wait, 30)
            except subprocess.TimeoutExpired:
                worker.kill()
                _, stderr = await asyncio.to_thread(worker.communicate, timeout=10)
                pytest.fail(f'the worker did not end; its stderr: {stderr}')
        _, stderr = await asyncio.to_thread(worker.communicate, timeout=10)
    assert code == WORKER_EXIT_CODE_NUMBERS[WorkerExitCode.SELF_STOPPED_BY_LIVENESS], (code, stderr)
    assert 'self-stopping' in stderr, stderr


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_the_worker_names_the_error_of_an_app_that_a_child_cannot_load(db_url: str) -> None:
    async with running_worker('tests.e2e.body_stop_apps:app_that_fails_to_load_in_a_child', db_url) as worker:
        _, stderr = await asyncio.to_thread(worker.communicate, timeout=90)
    boots = [line for line in stderr.splitlines() if 'Child boot attempt' in line]
    named = f'could not be imported: ImportError: {body_stop_apps.CHILD_LOAD_FAILURE_TEXT}'
    # guarantee: X13
    assert boots and all(named in line for line in boots), stderr


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_start_hook_that_raises_stops_the_worker_at_once_and_its_cause_reaches_a_slow_log_handler_of_the_child(
    db_url: str,
) -> None:
    async with running_worker('tests.e2e.body_stop_apps:raising_hook_app', db_url) as worker:
        _, stderr = await asyncio.to_thread(worker.communicate, timeout=60)
    # guarantee: X13
    assert body_stop_apps.HOOK_FAILURE_TEXT in stderr, stderr
    # The worker read the exit code of the child, so it boots no other child for the same hook.
    assert 'CHILD_START_HOOK_FAILED' in stderr and 'Child boot attempt' not in stderr, stderr


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize(
    'task',
    [
        body_stop_apps.leaves_last_words,
        body_stop_apps.thread_leaves_last_words,
        body_stop_apps.isolated_leaves_last_words,
    ],
    ids=['shared_async', 'shared_thread', 'isolated'],
)
async def test_the_output_and_the_atexit_handler_that_a_body_leaves_are_not_lost_when_its_child_stops(
    db_url: str, tmp_path: pathlib.Path, task: perennial.Task[body_stop_apps.Trace, None, Never]
) -> None:
    path = tmp_path / 'lines'
    async with running_worker('tests.e2e.body_stop_apps:stops_app', db_url) as worker:
        async with producer(body_stop_apps.STOP_DEFS, db_url) as app:
            await wait_for_live_worker(app)
            out = await end(app, await sent(app, task, body_stop_apps.Trace(path=str(path))), seconds=40)
        assert out == perennial.Completed(None), out
        worker.send_signal(signal.SIGTERM)
        stdout, _ = await asyncio.to_thread(worker.communicate, timeout=60)
    assert body_stop_apps.PRINTED_BY_A_BODY in stdout, stdout
    assert path.read_text(encoding='utf-8').splitlines() == ['the atexit handler ran']


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_cancelled_serve_ends_only_after_the_running_attempt_ended_and_the_worker_stopped(
    db_url: str, tmp_path: pathlib.Path
) -> None:
    stop_file = tmp_path / 'stop'
    script = str(_PROGRAMS / 'serve_cancelled_script.py')
    async with program_worker([script, str(stop_file)], db_url, tmp_path) as worker:
        async with producer(serve_tasks.DEFINITIONS, db_url) as app:
            await wait_for_live_worker(app, timeout_s=60)
            run = await sent(app, serve_tasks.shared_async_wait, 3.0)

            async def running() -> bool:
                state = await app.state(run)
                return (
                    isinstance(state, perennial.Found)
                    and isinstance(state.value.state, perennial.TaskRunOpen)
                    and state.value.state.code is perennial.TaskRunStateCode.RUNNING
                )

            deadline = time.monotonic() + 30
            while not await running():
                assert time.monotonic() < deadline, 'the attempt did not begin'
                await asyncio.sleep(0.05)
            stop_file.write_text(str(worker.pid), encoding='utf-8')
            await until(lambda: worker.poll() is not None, seconds=40, what='the program ended')
            out = await end(app, run, seconds=5)
    printed = (tmp_path / 'out.log').read_text(encoding='utf-8')
    assert 'serve was cancelled' in printed, printed
    assert out == perennial.Completed(3.0), (out, printed, (tmp_path / 'err.log').read_text(encoding='utf-8'))
