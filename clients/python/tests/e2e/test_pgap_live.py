# pyright: reportPrivateUsage=false, reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Live-worker test of a graph whose nodes mix async bodies, thread bodies and isolated child-process bodies: a value
flows between the kinds, and each kind runs in its own process."""

from __future__ import annotations

from datetime import timedelta

import pytest

import perennial
from tests.e2e import pgap_apps as apps
from tests.e2e.test_six_programs_live_worker import _producer, _running_worker, _start_ready, _wait_for_live_worker

LOCATOR = 'tests.e2e.pgap_apps:pgap_app'


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_graph_passes_values_between_async_thread_and_isolated_nodes_and_each_kind_runs_in_its_own_process(
    db_url: str,
) -> None:
    async with _running_worker(LOCATOR, db_url):
        async with _producer(apps.DEFINITIONS, db_url) as app:
            await _wait_for_live_worker(app)
            started = await _start_ready(app, apps.mix_graph, apps.Seed(n=5))
            # guarantee: X11
            assert isinstance(started, perennial.Started), started
            end = await app.wait(started.run, max_wait=timedelta(seconds=60))
            added = await app.step(started.run, 'added', apps.isolated_add)
    # start 5 -> doubled by the thread node 10 -> plus 100 by the isolated node 110 -> the async join: 10 * 1000 + 110
    assert end == perennial.Completed(10_110)
    assert isinstance(added, perennial.Found), added
    outcome = added.value.outcome
    assert isinstance(outcome, perennial.Completed), outcome
    assert outcome.value.value == 110
    async_pid, thread_pid, isolated_pid = outcome.value.process_ids
    assert len({async_pid, thread_pid, isolated_pid}) == 3, 'each kind runs in its own process'
