# pyright: reportPrivateUsage=false, reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""The worker that an attempt names: a live worker gives its `WorkerId`, the test runtime gives `RanOnTestRuntime`."""

from __future__ import annotations

from datetime import timedelta

import pytest

import perennial
from tests.e2e import integration_behaviour_apps as apps
from tests.e2e.test_cluster_live import _locator, _sent, _wait_for_workers
from tests.e2e.test_six_programs_live_worker import _producer, _running_worker


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_task_on_a_live_worker_sees_the_id_of_its_worker(db_url: str) -> None:
    async with _running_worker(_locator('ig_one_child_app'), db_url):
        async with _producer(apps.IG_DEFS, db_url) as app:
            await _wait_for_workers(app, 1)
            run = await _sent(app, apps.attempt_worker_text, 1)
            out = await app.wait(run, max_wait=timedelta(seconds=30))
            attempts = await app.attempts(run)
    assert isinstance(attempts, perennial.Found) and len(attempts.value) == 1, attempts
    assert out == perennial.Completed(attempts.value[0].worker.to_text())


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_task_on_the_test_runtime_sees_that_it_ran_on_the_test_runtime(db_url: str) -> None:
    created = await perennial.TestRuntime.create(apps.IG_DEFS, url=db_url)
    assert isinstance(created, perennial.Ok), created
    async with created.value as runtime:
        sent = await runtime.app.send(apps.attempt_worker_text, 2)
        assert isinstance(sent, perennial.Sent), sent
        idle = await runtime.run_until_idle(max_items=50)
        assert isinstance(idle, perennial.Ok), idle
        out = await runtime.app.wait(sent.run, max_wait=timedelta(seconds=5))
    assert out == perennial.Completed('RanOnTestRuntime:2')
