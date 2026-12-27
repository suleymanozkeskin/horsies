"""Live workers: a durable run whose wake-ups run in different processes, and durable waits on runs whose values a value
codec encodes or has erased."""

from __future__ import annotations

from datetime import timedelta
from typing import Final

import pytest

import perennial
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import open_app, when_range_open
from tests.e2e.scenarios.helpers_a import live_worker_id, wait_for_end
from tests.e2e.scenarios.helpers_h import wait_suspended_in
from tests.e2e.scenarios.programs.replayed_calls import TAGS, GoOn, MaskCodec, program

PROGRAM: Final = 'tests.e2e.scenarios.programs.replayed_calls'
END_BOUND: Final = timedelta(seconds=60)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_step_input_with_a_set_replays_in_a_process_that_iterates_the_set_in_another_order(
    scenario: Scenario,
) -> None:
    prog = program()
    async with open_app(prog.definitions, scenario.url) as app:
        first = scenario.workers.start(f'{PROGRAM}:app_plain', name='seed1', env={'PYTHONHASHSEED': '1'})
        await live_worker_id(app, first.pid)
        started = await when_range_open(lambda: app.start(prog.tagged_flow, 'tags'))
        assert isinstance(started, perennial.Started), started
        await wait_suspended_in(app, started.run, perennial.StepKind.WAIT_FOR_FIRST, what='the run waiting for its signal')
        first.terminate()
        second = scenario.workers.start(f'{PROGRAM}:app_plain', name='seed2', env={'PYTHONHASHSEED': '2'})
        await live_worker_id(app, second.pid)
        sent = await app.signal(started.run, GoOn(reason='replay the step'))
        assert isinstance(sent, perennial.Signaled), sent
        ended = await wait_for_end(app, started.run, bound=END_BOUND)
    assert ended == perennial.Completed(len(TAGS))


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize(('how', 'read'), [('declined', 'declined: no funds, 7'), ('erased', 'erased')])
async def test_a_durable_wait_on_an_end_reads_the_values_of_the_value_codec(
    scenario: Scenario, how: str, read: str
) -> None:
    prog = program()
    created = perennial.AsyncPerennial.create(
        prog.definitions, database=perennial.Database(url=scenario.url), value_codec=MaskCodec()
    )
    assert isinstance(created, perennial.Ok), created
    async with created.value as app:
        worker = scenario.workers.start(f'{PROGRAM}:app_codec', name='codec')
        await live_worker_id(app, worker.pid)
        started = await when_range_open(lambda: app.start(prog.watcher, how))
        assert isinstance(started, perennial.Started), started
        ended = await wait_for_end(app, started.run, bound=END_BOUND)
    assert ended == perennial.Completed(read)
