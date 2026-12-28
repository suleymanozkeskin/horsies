# pyright: reportPrivateUsage=false, reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Live-worker tests of graphs and of the scheduler: parallel branches, one process, schedules that fire on the real clock."""

from __future__ import annotations

import asyncio
import os
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone

import pytest

import perennial
from tests.e2e import flow_behaviour_apps as apps
from tests.e2e.test_six_programs_live_worker import (
    _producer,
    _running_worker,
    _start_ready,
    _wait_for_live_worker,
)
from tests.flow_support import Num

_PY_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
_OVERLAP_TOLERANCE_S = 0.02


def _locator(name: str) -> str:
    return f'tests.e2e.flow_behaviour_apps:{name}'


async def _fires_of(app: perennial.AsyncPerennial, name: str) -> tuple[perennial.Fire, ...]:
    found = await app.schedules.fires(name, page_size=100)
    # guarantee: SC1
    assert isinstance(found, perennial.Found), found
    return tuple(found.value.items)


async def _fired_runs_of(app: perennial.AsyncPerennial, name: str) -> list[perennial.FiredRun]:
    return [fire for fire in await _fires_of(app, name) if isinstance(fire, perennial.FiredRun)]


async def _until_fired(app: perennial.AsyncPerennial, name: str, count: int, *, seconds: float) -> list[perennial.FiredRun]:
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        fired = await _fired_runs_of(app, name)
        if len(fired) >= count:
            return fired
        await asyncio.sleep(0.25)
    raise AssertionError(f'schedule {name} fired {len(await _fired_runs_of(app, name))} times in {seconds}s, wanted {count}')


async def _until_stored(app: perennial.AsyncPerennial, name: str, *, seconds: float = 15) -> perennial.ScheduleState:
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        found = await app.schedules.state(name)
        if isinstance(found, perennial.Found):
            return found.value
        await asyncio.sleep(0.2)
    raise AssertionError(f'schedule {name} was not stored in {seconds}s')


async def _timeline_of(db_url: str, app_name: str, graph: perennial.Graph[Num, apps.Timeline]) -> apps.Timeline:
    async with _running_worker(_locator(app_name), db_url):
        async with _producer(apps.LIVE_DEFS, db_url) as app:
            await _wait_for_live_worker(app)
            started = await _start_ready(app, graph, Num(n=100))
            # guarantee: SC6
            assert isinstance(started, perennial.Started), started
            end = await app.wait(started.run, max_wait=timedelta(seconds=60))
    # guarantee: SC7
    assert isinstance(end, perennial.Completed), end
    return end.value


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_branches_of_a_fan_out_run_at_the_same_time_and_each_starts_after_the_root_has_ended(db_url: str) -> None:
    timeline = await _timeline_of(db_url, 'flow_parallel_app', apps.fan_out_shared)
    # guarantee: SC11
    assert len(timeline.branches) == 3
    for branch in timeline.branches:
        # guarantee: SC12
        assert branch.start >= timeline.root.end, (timeline.root, branch)
    assert max(b.start for b in timeline.branches) < min(b.end for b in timeline.branches), timeline.branches


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_fan_out_on_a_worker_with_one_child_process_completes_every_task_one_after_the_other(db_url: str) -> None:
    timeline = await _timeline_of(db_url, 'flow_one_process_app', apps.fan_out_isolated)
    ordered = sorted(timeline.branches, key=lambda span: span.start)
    assert len(ordered) == 3
    assert ordered[0].start >= timeline.root.end
    for before, after in zip(ordered, ordered[1:], strict=False):
        assert after.start >= before.end - _OVERLAP_TOLERANCE_S, (before, after)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_schedule_is_stored_with_a_next_fire_in_the_future_and_no_fire_yet_when_the_scheduler_starts(db_url: str) -> None:
    async with _running_worker(_locator('flow_scheduler_app'), db_url):
        async with _producer(apps.LIVE_DEFS, db_url) as app:
            await _wait_for_live_worker(app)
            state = await _until_stored(app, 'live_slow')
            now = datetime.now(timezone.utc)
            fires = await _fires_of(app, 'live_slow')
    assert state.state is perennial.ScheduleStateCode.FIRING
    assert state.owner is perennial.ScheduleOwner.CODE
    assert state.next_fire_at is not None and state.next_fire_at > now
    assert fires == ()


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_schedule_whose_next_fire_is_ahead_makes_no_run_while_another_schedule_of_the_same_scheduler_fires(db_url: str) -> None:
    async with _running_worker(_locator('flow_scheduler_app'), db_url):
        async with _producer(apps.LIVE_DEFS, db_url) as app:
            await _wait_for_live_worker(app)
            await _until_fired(app, 'live_args', 1, seconds=30)
            slow_fires = await _fires_of(app, 'live_slow')
            listed = await app.ops.list_runs(perennial.RunFilter.open_task_runs(task=apps.slow_target), page_size=10)
            ended = await app.ops.list_runs(perennial.RunFilter.ended_task_runs(task=apps.slow_target), page_size=10)
    assert slow_fires == ()
    assert isinstance(listed, perennial.Found) and listed.value.items == (), listed
    assert isinstance(ended, perennial.Found) and ended.value.items == (), ended


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_repeating_schedule_fires_more_than_once_and_each_later_run_is_made_after_the_one_before(db_url: str) -> None:
    async with _running_worker(_locator('flow_scheduler_app'), db_url):
        async with _producer(apps.LIVE_DEFS, db_url) as app:
            await _wait_for_live_worker(app)
            fired = await _until_fired(app, 'live_args', 2, seconds=40)
            runs = []
            for fire in sorted(fired, key=lambda item: item.fire_time):
                assert isinstance(fire.run_id, perennial.TaskRunId)
                state = await app.state(perennial.TaskRunRef.of_id(fire.run_id))
                assert isinstance(state, perennial.Found), state
                runs.append((fire.fire_time, state.value.sent_at))
    assert len({run for run, _ in runs}) == len(runs)
    for (earlier_fire, earlier_sent), (later_fire, later_sent) in zip(runs, runs[1:], strict=False):
        assert later_fire > earlier_fire
        assert later_sent > earlier_sent


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_scheduled_task_receives_the_input_of_its_schedule_and_returns_the_value_that_input_produces(db_url: str) -> None:
    async with _running_worker(_locator('flow_scheduler_app'), db_url):
        async with _producer(apps.LIVE_DEFS, db_url) as app:
            await _wait_for_live_worker(app)
            fired = await _until_fired(app, 'live_args', 1, seconds=30)
            run = fired[0].run_id
            assert isinstance(run, perennial.TaskRunId)
            end = await app.wait(apps.sum_task.ref(run), max_wait=timedelta(seconds=20))
    assert end == perennial.Completed(6)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_paused_schedule_makes_no_run_while_a_running_schedule_of_the_same_scheduler_does(db_url: str) -> None:
    async with _running_worker(_locator('flow_scheduler_app'), db_url):
        async with _producer(apps.LIVE_DEFS, db_url) as app:
            await _wait_for_live_worker(app)
            await _until_stored(app, 'live_paused')
            paused = await app.schedules.pause('live_paused', reason='test')
            assert isinstance(paused, perennial.Applied), paused
            await _until_fired(app, 'live_args', 2, seconds=40)
            paused_state = await app.schedules.state('live_paused')
            paused_fires = await _fires_of(app, 'live_paused')
            running_state = await app.schedules.state('live_args')
    assert isinstance(paused_state, perennial.Found) and paused_state.value.state is perennial.ScheduleStateCode.PAUSED
    assert isinstance(running_state, perennial.Found) and running_state.value.state is perennial.ScheduleStateCode.FIRING
    assert paused_fires == ()


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_scheduler_that_starts_again_keeps_the_fires_it_made_and_fires_on_with_later_times(db_url: str) -> None:
    async with _running_worker(_locator('flow_scheduler_app'), db_url):
        async with _producer(apps.LIVE_DEFS, db_url) as app:
            await _wait_for_live_worker(app)
            first_fires = await _until_fired(app, 'live_args', 1, seconds=30)
    async with _running_worker(_locator('flow_scheduler_app'), db_url):
        async with _producer(apps.LIVE_DEFS, db_url) as app:
            await _wait_for_live_worker(app)
            deadline = time.monotonic() + 40
            after: list[perennial.FiredRun] = []
            while time.monotonic() < deadline:
                after = await _fired_runs_of(app, 'live_args')
                if len(after) > len(first_fires):
                    break
                await asyncio.sleep(0.25)
            state = await app.schedules.state('live_args')
    assert len(after) > len(first_fires)
    before_keys = {(fire.fire_time, fire.run_id) for fire in first_fires}
    assert before_keys <= {(fire.fire_time, fire.run_id) for fire in after}
    assert len({fire.fire_time for fire in after}) == len(after)
    assert isinstance(state, perennial.Found) and state.value.next_fire_at is not None
    assert state.value.next_fire_at > max(fire.fire_time for fire in after)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_cron_schedule_fires_when_its_minute_is_due_makes_a_run_and_moves_its_next_fire_forward(db_url: str) -> None:
    async with _running_worker(_locator('flow_scheduler_app'), db_url):
        async with _producer(apps.LIVE_DEFS, db_url) as app:
            await _wait_for_live_worker(app)
            before = await _until_stored(app, 'live_cron')
            fired = await _until_fired(app, 'live_cron', 1, seconds=90)
            run = fired[0].run_id
            assert isinstance(run, perennial.TaskRunId)
            found = await app.state(perennial.TaskRunRef.of_id(run))
            after = await app.schedules.state('live_cron')
    assert before.next_fire_at is not None
    assert isinstance(found, perennial.Found), found
    assert isinstance(after, perennial.Found) and after.value.next_fire_at is not None
    assert fired[0].fire_time >= before.next_fire_at
    assert after.value.next_fire_at > fired[0].fire_time


@pytest.mark.e2e
def test_definitions_with_a_schedule_whose_task_no_definition_registers_are_refused_and_name_the_task() -> None:
    created = perennial.AsyncPerennial.create(apps.UNREGISTERED_TARGET_DEFS, database=perennial.Database(url='postgresql://unused'))
    assert isinstance(created, perennial.Err), created
    assert isinstance(created.error, perennial.InvalidConfig), created
    text = ' '.join(f'{problem.code} {problem.subject.text} {problem.detail}' for problem in created.error.problems)
    assert 'flow_ok' in text or 'live_unregistered' in text, text


@pytest.mark.e2e
def test_a_worker_whose_schedule_names_a_task_that_is_not_registered_does_not_start_and_its_output_names_the_task(db_url: str) -> None:
    env = dict(os.environ)
    env['DATABASE_URL'] = db_url
    env['PERENNIAL_APP_LOCATOR'] = _locator('flow_unregistered_target_app')
    env['PYTHONPATH'] = _PY_ROOT
    env['PYTHONDONTWRITEBYTECODE'] = '1'
    result = subprocess.run(
        [sys.executable, '-m', 'perennial.core.cli', 'worker', _locator('flow_unregistered_target_app')],
        cwd=_PY_ROOT, env=env, capture_output=True, text=True, timeout=60, check=False,
    )
    output = result.stdout + result.stderr
    assert result.returncode != 0, output
    assert 'flow_ok' in output or 'live_unregistered' in output, output
