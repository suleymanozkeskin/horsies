# pyright: reportPrivateUsage=false, reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportUnknownLambdaType=false
"""Live tests of the cancel of a task run whose body is running."""

from __future__ import annotations

import pathlib

import pytest

import horsies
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
            refused = await app.cancel(run, scope=horsies.CancelScope.ONLY_IF_NOT_RUNNING, reason='not while it runs')
            still = await app.state(run)
            stopped = await app.cancel(run, scope=horsies.CancelScope.STOP_IF_RUNNING, reason='stop it')
            end = await _end(app, run, seconds=30)
    assert isinstance(refused, horsies.NotApplied) and isinstance(refused.reason, horsies.CancelRefusedTaskRunning), refused
    assert isinstance(still, horsies.Found) and isinstance(still.value.state, horsies.TaskRunOpen), still
    assert still.value.state.code is horsies.TaskRunStateCode.RUNNING, still
    assert isinstance(stopped, horsies.Applied), stopped
    assert isinstance(end, horsies.NotCompleted) and isinstance(end.reason, horsies.Cancelled), end
