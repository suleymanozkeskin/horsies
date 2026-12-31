"""Live tests of the preload process of a Linux worker: the children fork from it and share its memory, a worker whose
preload process died starts its children with `exec`, and no child outlives its worker."""

from __future__ import annotations

import asyncio
import os
import pathlib
import signal
import subprocess
import sys
from datetime import timedelta
from typing import Final

import psutil
import pytest

import perennial
from perennial.core.worker.preload_main import PRELOAD_PROCESS_NAME
from tests.e2e import preload_apps
from tests.e2e.test_six_programs_live_worker import producer, running_worker, wait_for_live_worker
from tests.e2e.test_task_processes_live import alive, sent, until

pytestmark = [pytest.mark.e2e, pytest.mark.skipif(sys.platform != 'linux', reason='the preload process is for Linux')]

APP: Final = 'tests.e2e.preload_apps:app'
SHARED_APP: Final = 'tests.e2e.preload_apps:shared_app'
SHARED_APP_OF_A_FUNCTION: Final = 'tests.e2e.preload_apps:build_shared_app'
APP_WITH_A_THREAD: Final = 'tests.e2e.preload_apps:app_with_a_thread'
APP_OF_NEW_PROCESSES: Final = 'tests.e2e.preload_apps:app_of_new_processes'
DEPLOYMENT_PROBLEM_EXIT_CODE: Final = 3
PYTHON_ROOT: Final = pathlib.Path(__file__).resolve().parents[2]
"""The folder that holds `tests`, so that a worker can import the app whatever the folder of pytest is."""
WAIT: Final = timedelta(seconds=60)
CHILD_EXIT_SECONDS: Final = 3.0
"""The longest time from the death of the worker to the end of its child, as for 0.8.2."""
MODULES_OF_THE_PRELOAD_PROCESS: Final = """
import importlib, sys
from perennial.core.worker import preload_main
for module in preload_main.LIBRARY_MODULES:
    importlib.import_module(module)
print(*sorted(name for name in sys.modules if name.split('.')[0] == 'perennial'))
"""


async def _report(app: perennial.AsyncPerennial) -> preload_apps.ChildReport:
    ended = await app.wait(await sent(app, preload_apps.report, 'x'), max_wait=WAIT)
    assert isinstance(ended, perennial.Completed), ended
    return ended.value


async def _report_after_the_kill(app: perennial.AsyncPerennial) -> preload_apps.ChildReport:
    """The report of the next child after the test killed the one before. The worker can hand the first run to the dead
    child before it sees the death: that run is lost with a code of its own, and the worker knows the death from then on."""
    ended = await app.wait(await sent(app, preload_apps.report, 'x'), max_wait=WAIT)
    match ended:
        case perennial.Completed():
            return ended.value
        case perennial.NotCompleted(
            reason=perennial.BuiltInFailure(code=perennial.BuiltInCode.ATTEMPT_LOST_WHEN_REUSED_CHILD_PROCESS_DIED)
        ):
            return await _report(app)
        case _:
            raise AssertionError(ended)


def _preload_pid(worker_pid: int) -> int:
    (pid,) = [child.pid for child in psutil.Process(worker_pid).children() if child.name() == PRELOAD_PROCESS_NAME]
    return pid


@pytest.mark.asyncio
async def test_a_child_forks_from_the_preload_process_with_the_whole_library_and_belongs_to_the_worker(db_url: str) -> None:
    async with running_worker(APP, db_url) as worker, producer(preload_apps.DEFINITIONS, db_url) as app:
        await wait_for_live_worker(app)
        seen = await _report(app)
        assert _preload_pid(worker.pid) != seen.pid
    assert seen.frozen_objects > 0, 'the child was started with exec'
    assert seen.parent_pid == worker.pid
    assert seen.app_imported_by == seen.pid, 'each child imports the app itself'
    shared = await asyncio.to_thread(
        subprocess.check_output, [sys.executable, '-c', MODULES_OF_THE_PRELOAD_PROCESS], text=True, timeout=60
    )
    loaded_after_the_fork = set(seen.library_modules) - set(shared.split())
    assert loaded_after_the_fork == set(), 'each child has its own copy of these modules: add them to LIBRARY_MODULES'


@pytest.mark.asyncio
async def test_with_the_app_in_the_preload_process_the_children_share_its_import(db_url: str) -> None:
    async with running_worker(SHARED_APP, db_url) as worker, producer(preload_apps.DEFINITIONS, db_url) as app:
        await wait_for_live_worker(app)
        seen = await _report(app)
        preload_pid = _preload_pid(worker.pid)
    assert seen.frozen_objects > 0, 'the child was started with exec'
    assert (seen.app_imported_by, seen.parent_pid) == (preload_pid, worker.pid)


@pytest.mark.asyncio
async def test_the_children_share_the_app_that_the_function_of_the_locator_created_in_the_preload_process(db_url: str) -> None:
    async with running_worker(SHARED_APP_OF_A_FUNCTION, db_url) as worker, producer(preload_apps.DEFINITIONS, db_url) as app:
        await wait_for_live_worker(app)
        seen = await _report(app)
        preload_pid = _preload_pid(worker.pid)
    assert (seen.app_built_by, seen.parent_pid) == ([preload_pid], worker.pid)


@pytest.mark.asyncio
async def test_with_no_preload_each_child_is_a_new_process_and_there_is_no_preload_process(db_url: str) -> None:
    async with running_worker(APP_OF_NEW_PROCESSES, db_url) as worker, producer(preload_apps.DEFINITIONS, db_url) as app:
        await wait_for_live_worker(app)
        seen = await _report(app)
        names = [child.name() for child in psutil.Process(worker.pid).children()]
    assert (seen.frozen_objects, seen.app_imported_by) == (0, seen.pid)
    assert PRELOAD_PROCESS_NAME not in names


def test_an_app_that_leaves_a_thread_at_its_import_is_refused_at_the_start_with_its_cause(db_url: str) -> None:
    ended = subprocess.run(
        [sys.executable, '-m', 'perennial.core.cli', 'worker', APP_WITH_A_THREAD],
        cwd=PYTHON_ROOT,
        env={**os.environ, 'DATABASE_URL': db_url, 'PYTHONPATH': str(PYTHON_ROOT)},
        capture_output=True,
        text=True,
        timeout=WAIT.total_seconds(),
        check=False,
    )
    output = ended.stdout + ended.stderr
    assert ended.returncode == DEPLOYMENT_PROBLEM_EXIT_CODE, output
    assert 'worker refused (APP_PRELOAD_REFUSED)' in output, output
    assert 'thread' in output, output


@pytest.mark.asyncio
async def test_after_the_death_of_the_preload_process_its_child_runs_on_and_a_new_child_starts_with_exec(
    db_url: str, capsys: pytest.CaptureFixture[str]
) -> None:
    async with running_worker(APP, db_url) as worker, producer(preload_apps.DEFINITIONS, db_url) as app:
        await wait_for_live_worker(app)
        forked = await _report(app)
        os.kill(_preload_pid(worker.pid), signal.SIGKILL)
        assert (await _report(app)).pid == forked.pid
        os.kill(forked.pid, signal.SIGKILL)
        started = await _report_after_the_kill(app)
    assert started.pid != forked.pid and started.parent_pid == worker.pid
    assert (forked.frozen_objects > 0, started.frozen_objects) == (True, 0)
    with capsys.disabled():
        sys.stdout.write(f'\nown memory of a child: forked {forked.own_kib} KiB, exec {started.own_kib} KiB\n')
    assert forked.own_kib < started.own_kib, 'a forked child shares the memory of the library'


@pytest.mark.asyncio
async def test_a_forked_child_ends_with_its_worker_also_while_c_code_holds_the_interpreter_lock(
    db_url: str, tmp_path: pathlib.Path
) -> None:
    pid_file = tmp_path / 'child.pid'
    async with running_worker(APP, db_url) as worker, producer(preload_apps.DEFINITIONS, db_url) as app:
        await wait_for_live_worker(app)
        assert (await _report(app)).frozen_objects > 0, 'the child was started with exec'
        _ = await sent(app, preload_apps.hold_the_gil, str(pid_file))
        await until(lambda: pid_file.exists() and pid_file.read_text() != '', seconds=30, what='the task runs')
        child = int(pid_file.read_text(encoding='ascii'))
        worker.kill()
        _ = await asyncio.to_thread(worker.wait, 10)
        await until(lambda: not alive(child), seconds=CHILD_EXIT_SECONDS, what='the end of the child')
