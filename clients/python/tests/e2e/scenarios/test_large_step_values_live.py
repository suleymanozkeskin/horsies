"""A live worker that declares a stored value limit above the default: each kind of step of a durable function takes and
gives a value up to the declared limit."""

from __future__ import annotations

from datetime import timedelta
from typing import Final

import pytest

import perennial
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import open_app, when_range_open
from tests.e2e.scenarios.helpers_a import live_worker_id, wait_for_end
from tests.e2e.scenarios.programs.large_step_values import TEXT_BYTES, program

LOCATOR: Final = 'tests.e2e.scenarios.programs.large_step_values:app'
END_BOUND: Final = timedelta(seconds=60)


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('how', ['queued', 'inline', 'database'])
async def test_a_step_of_a_durable_function_takes_a_value_up_to_the_declared_limit(scenario: Scenario, how: str) -> None:
    prog = program()
    async with open_app(prog.definitions, scenario.url) as app:
        worker = scenario.workers.start(LOCATOR, name='w1')
        await live_worker_id(app, worker.pid)
        started = await when_range_open(lambda: app.start(prog.large_steps, how))
        assert isinstance(started, perennial.Started), started
        ended = await wait_for_end(app, started.run, bound=END_BOUND)
    assert ended == perennial.Completed(TEXT_BYTES)
