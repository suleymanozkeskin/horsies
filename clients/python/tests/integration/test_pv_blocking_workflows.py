# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""The blocking app on a graph: start, state, pause, resume and a wait that ends at its bound, called from a thread
that runs no event loop while the test runtime serves the database."""

from __future__ import annotations

import asyncio
import time
from datetime import timedelta
from typing import Any

import pytest

import perennial
from tests.flow_support import Num, ok_task, open_runtime, run_idle


@perennial.graph(
    'pv_blocking_graph',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(hours=3)),
    retention=perennial.Retention.days(7),
    check_inputs=(Num(n=1),),
)
def _sleeping_graph(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    pause = g.sleep('pause', timedelta(hours=1))
    only = g.task('only', ok_task, data, waits_for=perennial.AllOf(pause))
    return g.end(output=only, completes_when=perennial.AllOf(only))


DEFINITIONS = perennial.Definitions(tasks=(ok_task,), workflows=(_sleeping_graph,))


def _blocking_calls(db_url: str) -> dict[str, Any]:  # SAFETY: the answers of the blocking calls, by call name: outcomes of different classes
    created = perennial.Perennial.create(DEFINITIONS, database=perennial.Database(url=db_url))
    assert isinstance(created, perennial.Ok), created
    with created.value as app:
        started = app.start(_sleeping_graph, Num(n=3))
        assert isinstance(started, perennial.Started), started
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
    assert isinstance(calls['paused'], perennial.Applied), calls['paused']
    assert isinstance(calls['paused_state'], perennial.Found)
    assert isinstance(calls['paused_state'].value.state, perennial.WorkflowRunPaused)
    assert isinstance(calls['resumed'], perennial.Applied), calls['resumed']
    assert isinstance(calls['resumed_state'], perennial.Found)
    assert isinstance(calls['resumed_state'].value.state, perennial.WorkflowRunOpen)
    assert calls['waited'] == perennial.StillOpen(perennial.WorkflowRunStateCode.ACTIVE)
    assert 0.4 <= calls['lasted'] < 10
