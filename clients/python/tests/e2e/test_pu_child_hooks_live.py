# pyright: reportPrivateUsage=false, reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Live-worker tests of the child process start hook: it runs once in each child before any task, an async hook sees
the running loop of the shared child, and a hook that fails or runs past its bound fails the start of the worker."""

from __future__ import annotations

import os
import pathlib
import subprocess
import sys
from datetime import timedelta

import pytest

import perennial
from tests.e2e import pu_apps as apps
from tests.e2e.test_six_programs_live_worker import _running_worker, _wait_for_live_worker
from tests.flow_support import Num

_PY_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


def _locator(name: str) -> str:
    return f'tests.e2e.pu_apps:{name}'


async def _run_probes(db_url: str, hook_file: pathlib.Path, app_name: str) -> tuple[str, str, str]:
    producer = perennial.AsyncPerennial.create(apps.DEFINITIONS, database=perennial.Database(url=db_url))
    # guarantee: L13
    assert isinstance(producer, perennial.Ok), producer
    async with _running_worker(_locator(app_name), db_url, extra_env={'PERENNIAL_HOOK_FILE': str(hook_file)}):
        async with producer.value as app:
            await _wait_for_live_worker(app)
            shared = await app.send(apps.shared_probe, Num(n=1))
            isolated = await app.send(apps.isolated_probe, Num(n=2))
            second_shared = await app.send(apps.shared_probe, Num(n=3))
            assert isinstance(shared, perennial.Sent) and isinstance(isolated, perennial.Sent), (shared, isolated)
            assert isinstance(second_shared, perennial.Sent), second_shared
            ends = [
                await app.wait(run.run, max_wait=timedelta(seconds=30)) for run in (shared, isolated, second_shared)
            ]
    assert all(isinstance(end, perennial.Completed) for end in ends), ends
    first, second, third = (end.value for end in ends if isinstance(end, perennial.Completed))
    return first, second, third


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_an_async_start_hook_runs_once_in_each_child_before_its_tasks_on_the_running_loop_of_the_shared_child(
    db_url: str, tmp_path: pathlib.Path
) -> None:
    hook_file = tmp_path / 'hook.log'
    shared_one, isolated, shared_two = await _run_probes(db_url, hook_file, 'async_hook_app')
    hook_lines = [line.split('|') for line in hook_file.read_text().splitlines()]
    hook_pids = [line[0] for line in hook_lines]
    shared_pid, shared_loop, _ = shared_one.split('|')
    isolated_pid = isolated.split('|')[0]
    assert len(hook_pids) == len(set(hook_pids)), f'one run of the hook in each child: {hook_lines}'
    assert {shared_pid, isolated_pid} <= set(hook_pids)
    assert all(line[2] == 'True' for line in hook_lines), 'the hook sees a running loop'
    shared_hook = next(line for line in hook_lines if line[0] == shared_pid)
    assert shared_hook[1] == shared_loop, 'the hook ran on the loop that runs the tasks of the shared child'
    assert shared_two.split('|')[:2] == [shared_pid, shared_loop]


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_sync_start_hook_runs_once_in_each_child_that_ran_a_task(db_url: str, tmp_path: pathlib.Path) -> None:
    hook_file = tmp_path / 'hook.log'
    shared_one, isolated, _ = await _run_probes(db_url, hook_file, 'sync_hook_app')
    hook_pids = [line.split('|')[0] for line in hook_file.read_text().splitlines()]
    assert len(hook_pids) == len(set(hook_pids))
    assert {shared_one.split('|')[0], isolated.split('|')[0]} <= set(hook_pids)


@pytest.mark.e2e
@pytest.mark.parametrize(
    ('app_name', 'phrase'),
    [
        pytest.param('blocking_hook_app', None, id='hook-past-its-bound'),
        pytest.param('raising_hook_app', None, id='hook-that-raises'),
    ],
)
def test_a_start_hook_that_runs_past_its_bound_or_raises_does_not_let_the_worker_serve_and_the_worker_stops_with_an_error(
    db_url: str, app_name: str, phrase: str | None
) -> None:
    env = dict(os.environ)
    env['DATABASE_URL'] = db_url
    env['PERENNIAL_APP_LOCATOR'] = _locator(app_name)
    env['PYTHONPATH'] = _PY_ROOT
    env['PYTHONDONTWRITEBYTECODE'] = '1'
    try:
        result = subprocess.run(
            [sys.executable, '-m', 'perennial.core.cli', 'worker', _locator(app_name)],
            cwd=_PY_ROOT, env=env, capture_output=True, text=True, timeout=60, check=False,
        )
    except subprocess.TimeoutExpired as expired:
        pytest.fail(f'the worker kept running: {expired.stdout!r} {expired.stderr!r}')
    output = result.stdout + result.stderr
    assert result.returncode != 0, output
    assert phrase is None or phrase in output
