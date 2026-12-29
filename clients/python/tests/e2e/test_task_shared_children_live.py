# pyright: reportPrivateUsage=false, reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Live-worker tests of shared children: async seats, thread seats, timeouts beside neighbours, stored options."""

from __future__ import annotations

import asyncio
import pathlib
from typing import Never

import psycopg
import pytest

import perennial
from tests.e2e import task_behaviour_apps as apps
from tests.e2e.test_six_programs_live_worker import _producer, _running_worker, _wait_for_live_worker
from tests.e2e.test_task_processes_live import _end, _failure_code, _locator, _pids, _sent, _until


def _hold(tmp_path: pathlib.Path, name: str, seconds: float) -> apps.Hold:
    return apps.Hold(seconds=seconds, path=str(tmp_path / name))


async def _attempt_facts(app: perennial.AsyncPerennial, run: perennial.AnyTaskRunRef) -> tuple[perennial.AttemptEnded, ...]:
    found = await app.attempts(run)
    # guarantee: X5
    assert isinstance(found, perennial.Found), found
    # guarantee: X6
    assert all(isinstance(a, perennial.AttemptEnded) for a in found.value), found.value
    return tuple(a for a in found.value if isinstance(a, perennial.AttemptEnded))


async def _isolated_child_pid(app: perennial.AsyncPerennial) -> int:
    out = await _end(app, await _sent(app, apps.report_pid, 0))
    # guarantee: X7
    assert isinstance(out, perennial.Completed), out
    return out.value


# --- shared async


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_shared_async_tasks_run_at_once_in_a_shared_child_and_a_timeout_leaves_the_neighbours_finished(
    db_url: str, tmp_path: pathlib.Path
) -> None:
    async with _running_worker(_locator('live_main_app'), db_url):
        async with _producer(apps.LIVE_DEFS, db_url) as app:
            await _wait_for_live_worker(app)
            isolated_pid = await _isolated_child_pid(app)
            culprit = await _sent(app, apps.shared_timeout_2s, _hold(tmp_path, 'culprit', 30))
            neighbours = [await _sent(app, apps.shared_sleep, _hold(tmp_path, f'n{i}', 1.0)) for i in range(2)]
            neighbour_outs = [await _end(app, run) for run in neighbours]
            culprit_out = await _end(app, culprit)
    (shared_pid,) = set(_pids(tmp_path / 'culprit'))
    assert _failure_code(culprit_out) is perennial.BuiltInCode.TASK_TIMEOUT
    assert neighbour_outs == [perennial.Completed(shared_pid)] * 2
    assert shared_pid != isolated_pid


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_the_start_hook_of_a_shared_child_runs_on_the_loop_of_its_tasks(db_url: str, tmp_path: pathlib.Path) -> None:
    marker = tmp_path / 'hook'
    async with _running_worker(_locator('live_hook_app'), db_url, extra_env={'PERENNIAL_HOOK_MARKER_FILE': str(marker)}):
        async with _producer(apps.LIVE_DEFS, db_url) as app:
            await _wait_for_live_worker(app)
            out = await _end(app, await _sent(app, apps.loop_report, 0.1))
    assert isinstance(out, perennial.Completed), out
    hook_lines = [line.split(':') for line in marker.read_text(encoding='utf-8').split() if line]
    shared_hook = [line for line in hook_lines if int(line[0]) == out.value.pid]
    assert shared_hook, f'the hook did not run in the shared child {out.value.pid}: {hook_lines}'
    assert int(shared_hook[0][1]) == out.value.loop_id


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_stuck_shared_task_waits_for_its_neighbour_then_its_retry_runs_isolated(
    db_url: str, tmp_path: pathlib.Path
) -> None:
    neighbour_seconds = 5.0
    async with _running_worker(_locator('live_one_child_app'), db_url):
        async with _producer(apps.LIVE_DEFS, db_url) as app:
            await _wait_for_live_worker(app)
            isolated_pid = await _isolated_child_pid(app)
            neighbour = await _sent(app, apps.shared_sleep, _hold(tmp_path, 'neighbour', neighbour_seconds))
            await _until(lambda: bool(_pids(tmp_path / 'neighbour')), seconds=15, what='the neighbour runs')
            stuck = await _sent(app, apps.stuck_once, _hold(tmp_path, 'stuck', 0))
            stuck_out = await _end(app, stuck, seconds=60)
            neighbour_out = await _end(app, neighbour)
            attempts = await _attempt_facts(app, stuck)
    (neighbour_pid,) = set(_pids(tmp_path / 'neighbour'))
    assert neighbour_out == perennial.Completed(neighbour_pid)
    assert isinstance(stuck_out, perennial.Completed) and stuck_out.value not in {neighbour_pid, isolated_pid}
    # (an isolated child serves one attempt and is replaced: the retry ran in a child that is not the shared one)
    first_pid = int(next(line for line in (tmp_path / 'stuck').read_text().split() if line.startswith('1:')).split(':')[1])
    assert first_pid == neighbour_pid
    assert len(attempts) == 2 and attempts[0].began_at is not None
    assert isinstance(attempts[0].end, perennial.AttemptEndedByEngine)
    # guarantee: R16
    assert attempts[0].end.code is perennial.BuiltInCode.TASK_STUCK
    # The stuck body runs on until the child is killed, and the kill waits for the neighbour (it completed above): the
    # attempt ends then, and its retry begins after it.
    assert attempts[1].began_at is not None and attempts[1].began_at >= attempts[0].end.ended_at

@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_blocked_loop_kills_the_shared_child_and_names_the_culprit(db_url: str, tmp_path: pathlib.Path) -> None:
    async with _running_worker(_locator('live_one_child_app'), db_url):
        async with _producer(apps.LIVE_DEFS, db_url) as app:
            await _wait_for_live_worker(app)
            isolated_pid = await _isolated_child_pid(app)
            neighbour = await _sent(app, apps.shared_sleep, _hold(tmp_path, 'neighbour', 25))
            await _until(lambda: bool(_pids(tmp_path / 'neighbour')), seconds=15, what='the neighbour runs')
            culprit = await _sent(app, apps.blocks_loop, _hold(tmp_path, 'culprit', 30))
            culprit_out = await _end(app, culprit, seconds=90)
            neighbour_out = await _end(app, neighbour, seconds=60)
            attempts = await _attempt_facts(app, culprit)
            neighbour_attempts = await _attempt_facts(app, neighbour)
    # (an isolated child serves one attempt and is replaced: the retry ran in a fresh isolated child, not in the shared child
    # and not in the isolated child that served the pid probe)
    first_pid = int(next(line for line in (tmp_path / 'culprit').read_text().split() if line.startswith('1:')).split(':')[1])
    assert isinstance(culprit_out, perennial.Completed) and culprit_out.value not in {first_pid, isolated_pid}
    assert len(attempts) == 2
    assert isinstance(attempts[0].end, perennial.AttemptEndedByEngine)
    assert attempts[0].end.code is perennial.BuiltInCode.TASK_BLOCKED_EVENT_LOOP
    assert _failure_code(neighbour_out) is perennial.BuiltInCode.NEIGHBOUR_BLOCKED_LOOP
    assert len(neighbour_attempts) == 1


async def _send_while_paused_and_tamper[In, T, E](
    app: perennial.AsyncPerennial, db_url: str, task: perennial.Task[In, T, E], value: In, task_name: str
) -> perennial.TaskRunRef[In, T, E]:
    paused = await app.queues.pause('default', reason='store options before the claim')
    assert isinstance(paused, perennial.Applied), paused
    run = await _sent(app, task, value)
    async with await psycopg.AsyncConnection.connect(db_url, autocommit=True) as conn:
        await conn.execute(
            "UPDATE perennial.perennial_task_options o SET options = convert_to("
            "replace(convert_from(o.options, 'UTF8'), '\"timeout_micros\":30000000', '\"timeout_micros\":null'), 'UTF8') "
            'FROM perennial.perennial_task_names n WHERE n.options_id = o.options_id AND n.name = %s',
            (task_name,),
        )
    resumed = await app.queues.resume('default', reason='options stored')
    assert isinstance(resumed, perennial.Applied), resumed
    return run


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('task_name', 'task', 'value'),
    [
        ('lv_shared_sleep', apps.shared_sleep, apps.Hold(seconds=0, path='')),
        ('lv_thread_sleep', apps.thread_sleep, apps.Hold(seconds=0, path='')),
    ],
    ids=['lv_shared_sleep-shared_sleep-value0', 'lv_thread_sleep-thread_sleep-value1'],
)
async def test_a_shared_row_whose_stored_options_have_no_timeout_fails_once_and_is_not_retried(
    db_url: str, task_name: str, task: perennial.Task[apps.Hold, int, Never], value: apps.Hold, tmp_path: pathlib.Path
) -> None:
    hold = apps.Hold(seconds=0, path=str(tmp_path / 'ran'))
    async with _running_worker(_locator('live_main_app'), db_url):
        async with _producer(apps.LIVE_DEFS, db_url) as app:
            await _wait_for_live_worker(app)
            run = await _send_while_paused_and_tamper(app, db_url, task, hold, task_name)
            out = await _end(app, run, seconds=30)
            attempts = await app.attempts(run)
    _ = value
    assert isinstance(out, perennial.NotCompleted) and isinstance(out.reason, perennial.BuiltInFailure), out
    assert out.reason.detail is not None and 'timeout' in out.reason.detail, out.reason.detail
    assert isinstance(attempts, perennial.Found) and len(attempts.value) == 1
    assert _pids(tmp_path / 'ran') == [], 'the body ran'


# --- shared thread


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_thread_tasks_run_at_once_on_the_seats_of_one_child_and_a_timeout_leaves_the_neighbour_finished(
    db_url: str, tmp_path: pathlib.Path
) -> None:
    async with _running_worker(_locator('live_main_app'), db_url):
        async with _producer(apps.LIVE_DEFS, db_url) as app:
            await _wait_for_live_worker(app)
            isolated_pid = await _isolated_child_pid(app)
            culprit = await _sent(app, apps.thread_timeout_2s, _hold(tmp_path, 'culprit', 2.5))
            neighbour = await _sent(app, apps.thread_sleep, _hold(tmp_path, 'neighbour', 1.0))
            neighbour_out = await _end(app, neighbour)
            culprit_out = await _end(app, culprit)
    (thread_pid,) = set(_pids(tmp_path / 'culprit'))
    assert neighbour_out == perennial.Completed(thread_pid)
    # A thread cannot be stopped: the run fails at its deadline as a timeout, or as stuck when the child is killed for it.
    assert _failure_code(culprit_out) in {perennial.BuiltInCode.TASK_TIMEOUT, perennial.BuiltInCode.TASK_STUCK}
    assert thread_pid != isolated_pid


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_timed_out_thread_task_ends_when_its_body_returns_its_neighbour_is_not_lost_and_the_next_task_runs_on_a_new_child(
    db_url: str, tmp_path: pathlib.Path
) -> None:
    async with _running_worker(_locator('live_main_app'), db_url):
        async with _producer(apps.LIVE_DEFS, db_url) as app:
            await _wait_for_live_worker(app)
            culprit = await _sent(app, apps.thread_timeout_2s, _hold(tmp_path, 'culprit', 3))
            await _until(lambda: bool(_pids(tmp_path / 'culprit')), seconds=15, what='the culprit runs')
            neighbour = await _sent(app, apps.thread_sleep, _hold(tmp_path, 'neighbour', 6.0))
            culprit_out = await _end(app, culprit, seconds=40)
            neighbour_out = await _end(app, neighbour, seconds=40)
            culprit_attempts = await _attempt_facts(app, culprit)
            neighbour_attempts = await _attempt_facts(app, neighbour)
            await asyncio.sleep(0.5)
            later = await _end(app, await _sent(app, apps.thread_sleep, _hold(tmp_path, 'later', 0.0)))
    (old_pid,) = set(_pids(tmp_path / 'culprit'))
    assert _failure_code(culprit_out) is perennial.BuiltInCode.TASK_TIMEOUT
    assert neighbour_out == perennial.Completed(old_pid)
    # The run ends when its body returns (the value is dropped); the child retires after the neighbour.
    assert culprit_attempts[0].end.ended_at <= neighbour_attempts[0].end.ended_at
    assert isinstance(neighbour_attempts[0].end, perennial.AttemptCompleted)
    assert isinstance(later, perennial.Completed) and later.value != old_pid
