# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""The blocking app on a graph: start, state, pause, resume and a wait that ends at its bound, called from a thread
that runs no event loop while the test runtime serves the database."""

from __future__ import annotations

import asyncio
import time
from datetime import timedelta
from typing import Any

import pytest

import horsies
from tests.flow_support import Num, ok_task, open_runtime, run_idle


@horsies.graph(
    'pv_blocking_graph',
    version=1,
    execution=horsies.Execution.SHARED,
    deadline=timedelta(hours=3),
    retention=horsies.Retention.days(7),
    check_inputs=(Num(n=1),),
)
def _sleeping_graph(g: horsies.GraphBuilder, data: Num) -> horsies.GraphEnd[int]:
    pause = g.sleep('pause', timedelta(hours=1))
    only = g.task('only', ok_task, data, waits_for=horsies.AllOf(pause))
    return g.end(output=only, completes_when=horsies.AllOf(only))


DEFINITIONS = horsies.Definitions(tasks=(ok_task,), workflows=(_sleeping_graph,))


def _blocking_calls(db_url: str) -> dict[str, Any]:  # SAFETY: the answers of the blocking calls, by call name: outcomes of different classes
    created = horsies.Horsies.create(DEFINITIONS, database=horsies.Database(url=db_url))
    assert isinstance(created, horsies.Ok), created
    with created.value as app:
        started = app.start(_sleeping_graph, Num(n=3))
        assert isinstance(started, horsies.Started), started
        paused = app.pause(started.run, reason='hold')
        paused_state = app.state(started.run)
        resumed = app.resume(started.run, reason='go')
        resumed_state = app.state(started.run)
        begun = time.monotonic()
        waited = app.wait(started.run, max_wait=timedelta(milliseconds=500))
        lasted = time.monotonic() - begun
        return {
            'started': started,
            'paused': paused,
            'paused_state': paused_state,
            'resumed': resumed,
            'resumed_state': resumed_state,
            'waited': waited,
            'lasted': lasted,
        }


@pytest.mark.integration
@pytest.mark.asyncio
async def test_the_blocking_app_starts_pauses_and_resumes_a_graph_and_a_wait_of_an_open_run_ends_at_its_bound(
    db_url: str,
) -> None:
    runtime = await open_runtime(DEFINITIONS, db_url)
    async with runtime:
        calls = await asyncio.to_thread(_blocking_calls, db_url)
        await run_idle(runtime)
    assert isinstance(calls['paused'], horsies.Applied), calls['paused']
    assert isinstance(calls['paused_state'], horsies.Found)
    assert isinstance(calls['paused_state'].value.state, horsies.WorkflowRunPaused)
    assert isinstance(calls['resumed'], horsies.Applied), calls['resumed']
    assert isinstance(calls['resumed_state'], horsies.Found)
    assert isinstance(calls['resumed_state'].value.state, horsies.WorkflowRunOpen)
    assert calls['waited'] == horsies.StillOpen(horsies.WorkflowRunStateCode.ACTIVE)
    assert 0.4 <= calls['lasted'] < 10
