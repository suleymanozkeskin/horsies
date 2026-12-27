"""The runtime of a shared child whose bodies run on the event loop does not get one thread for each seat."""

from __future__ import annotations

import sys
from datetime import timedelta
from pathlib import Path
from typing import Final

import pytest

import perennial
from tests.e2e.scenarios.conftest import Scenario, scenario
from tests.e2e.scenarios.harness import open_app, serving_worker_id, when_range_open
from tests.e2e.scenarios.helpers_k import direct_child_pids
from tests.e2e.statement_costs import programs, wide_child_app

__all__ = ['scenario']

RUNTIME_THREAD_NAME: Final = 'perennial-child-r'
"""`perennial-child-runtime`, as Linux cuts the name of a thread to 15 bytes. The two threads that run the tasks of the
runtime have it, and the threads of its blocking pool, which live for a short time (a lookup of a host name)."""


def _runtime_threads(pid: int) -> int:
    names = [(thread / 'comm').read_text().strip() for thread in Path(f'/proc/{pid}/task').iterdir()]
    return names.count(RUNTIME_THREAD_NAME)


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.skipif(sys.platform != 'linux', reason='the names of the threads of another process are read in /proc')
async def test_the_runtime_of_a_shared_child_does_not_grow_with_its_seats(scenario: Scenario) -> None:
    worker = scenario.workers.start('tests.e2e.statement_costs.wide_child_app:app', name='worker')
    async with open_app(wide_child_app.DEFINITIONS, scenario.url) as app:
        await serving_worker_id(app, worker.pid)
        sent = await when_range_open(lambda: app.send(programs.echo, 1))
        assert isinstance(sent, perennial.Sent), sent
        assert isinstance(await app.wait(sent.run, max_wait=timedelta(seconds=30)), perennial.Completed)
        (child,) = direct_child_pids(worker.pid)
        assert 0 < _runtime_threads(child) < wide_child_app.SEATS
