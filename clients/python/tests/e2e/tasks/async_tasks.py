"""`async def` task definitions for e2e tests.

Graphs come from module-level graph workflow builders, so that the worker
process registers the same builders as the test process.
"""

from __future__ import annotations

import asyncio
import os
import tempfile
from typing import Any

from pydantic import BaseModel

from horsies.core.brokers.result_types import DatabaseWaitInsideTask
from horsies.core.models.outcome import (
    Failed,
    ReadResult,
    ReadWaitInsideTask,
    Succeeded,
    TaskOutcome,
)
from horsies.core.models.tasks import TaskError
from horsies.core.models.workflow import GraphWorkflowSpec, TaskNode
from horsies.core.types.result import Err, Ok, Result, is_err, is_ok
from horsies.core.utils.loop_runner import in_running_event_loop

from tests.e2e.tasks.basic import simple_task
from tests.e2e.tasks.instance import app
from tests.e2e.tasks.workflows import (
    builder_single_node,
    double_task,
    produce_int_task,
)

# Strong references, so that a freed loop cannot pass its id to a new one.
_SEEN_LOOPS: list[asyncio.AbstractEventLoop] = []


@app.task(name='e2e_async_loop_report')
async def async_loop_report() -> Result[str, TaskError]:
    """Report the child pid and the count of distinct loops that ran here."""
    loop = asyncio.get_running_loop()
    if not any(seen is loop for seen in _SEEN_LOOPS):
        _SEEN_LOOPS.append(loop)
    await asyncio.sleep(0)
    return Ok(f'{os.getpid()}:{len(_SEEN_LOOPS)}')


@app.task(name='e2e_sync_loop_report')
def sync_loop_report() -> Result[str, TaskError]:
    """Report the child pid and a running loop, then run a loop of its own."""
    ran = asyncio.run(asyncio.sleep(0, 'ran'))
    return Ok(f'{os.getpid()}:{in_running_event_loop()}:{ran}')


@app.task(name='e2e_async_sends')
async def async_sends(*, x: int) -> Result[str, TaskError]:
    """Send a task with `send_async` from an async task. Return its id."""
    match await simple_task.send_async(x=x):
        case Ok(handle):
            return Ok(str(handle.task_id))
        case Err(send_err):
            return Err(
                TaskError(code='SEND_FAILED', message=send_err.message),
            )


@app.task(name='e2e_async_add_one')
async def async_add_one(
    *,
    upstream: TaskOutcome[int, TaskError],
) -> Result[int, TaskError]:
    """Add one to the upstream value, after an await."""
    await asyncio.sleep(0)
    match upstream:
        case Succeeded(value):
            return Ok(value + 1)
        case Failed(error):
            return Err(error)


WAIT_PROBE_TIMEOUT_MS = 1_000
"""Timeout of each probed wait. A refused wait returns at once."""


class AsyncWaitProbe(BaseModel):
    """What an async task body got from each result wait it tried."""

    sent_task_id: str
    get_async_refused: bool
    app_get_result_async_refused: bool
    raw_async_refused: bool
    workflow_started: bool
    workflow_get_async_refused: bool


def _refused(read: ReadResult[Any, TaskError]) -> bool:
    match read:
        case Err(err_value=ReadWaitInsideTask()):
            return True
        case _:
            return False


@app.task(name='e2e_async_wait_inside_task')
async def async_wait_inside_task() -> Result[AsyncWaitProbe, TaskError]:
    """Send a task and start a workflow, then try the async result waits.

    The test waits for the sent task from outside the worker, so a send that
    did not enqueue fails the test.
    """
    match await simple_task.send_async(x=1):
        case Ok(handle):
            pass
        case Err(send_err):
            return Err(
                TaskError(code='E2E_SEND_FAILED', message=send_err.message),
            )
    read = await app.get_result_async(handle.task_id, WAIT_PROBE_TIMEOUT_MS)
    raw = await app.get_raw_result_async(handle.task_id, WAIT_PROBE_TIMEOUT_MS)
    started = await builder_single_node.build().start_async()
    return Ok(
        AsyncWaitProbe(
            sent_task_id=str(handle.task_id),
            get_async_refused=_refused(
                await handle.get_async(wait_ms=WAIT_PROBE_TIMEOUT_MS),
            ),
            app_get_result_async_refused=_refused(read),
            raw_async_refused=is_err(raw)
            and isinstance(raw.err_value, DatabaseWaitInsideTask),
            workflow_started=is_ok(started),
            workflow_get_async_refused=is_ok(started)
            and _refused(
                await started.ok_value.get_async(wait_ms=WAIT_PROBE_TIMEOUT_MS),
            ),
        ),
    )


@app.task(name='e2e_async_timeout_sleeper', timeout_ms=2_000)
async def async_timeout_sleeper(*, duration_ms: int) -> Result[str, TaskError]:
    """Await past the 2 s timeout_ms, so the parent kills the child."""
    await asyncio.sleep(duration_ms / 1000)
    return Ok(f'slept_{duration_ms}')


# =============================================================================
# A def node feeds an async def node, which feeds a def node: 5 -> 6 -> 12.
# =============================================================================

@app.graph_workflow_builder('e2e_async_mixed_chain')
def mixed_chain_builder() -> GraphWorkflowSpec[int]:
    """Sync source, async middle, sync sink."""
    source = TaskNode(function=produce_int_task, kwargs={'value': 5})
    middle = TaskNode(
        function=async_add_one,
        waits_for=[source],
        args_from={'upstream': source},
    )
    sink = TaskNode(
        function=double_task,
        waits_for=[middle],
        args_from={'input_result': middle},
    )
    return app.graph_workflow(nodes=[source, middle, sink], output=sink)


# =============================================================================
# An isolated async task that starts work and returns without awaiting it.
# =============================================================================

LEFT_WORK_SECONDS = 0.5
"""How long the left work runs: less than the 1 s that the child waits."""

LEFT_WORK_MARKER = os.path.join(
    tempfile.gettempdir(),
    'horsies-e2e-isolated-left-work.marker',
)
"""The left work writes ``ended`` here when it ends. The test removes the
file before it starts the task."""

# The loop holds only weak references to its tasks.
_LEFT_WORK: list[asyncio.Task[None]] = []


async def _write_marker_later(path: str) -> None:
    await asyncio.sleep(LEFT_WORK_SECONDS)
    with open(path, 'w', encoding='ascii') as marker:
        marker.write('ended')


@app.task(name='e2e_async_leaves_work')
async def async_leaves_work(*, marker_path: str) -> Result[str, TaskError]:
    """Start work that writes the marker later, and return the pid without
    awaiting it."""
    _LEFT_WORK.append(
        asyncio.get_running_loop().create_task(_write_marker_later(marker_path)),
    )
    return Ok(str(os.getpid()))


@app.task(name='e2e_read_marker')
def read_marker(
    *,
    marker_path: str,
    upstream: TaskOutcome[str, TaskError],
) -> Result[str, TaskError]:
    """Return what the marker holds when this task runs, or ``absent``."""
    match upstream:
        case Failed(error):
            return Err(error)
        case Succeeded():
            pass
    try:
        with open(marker_path, encoding='ascii') as marker:
            return Ok(marker.read())
    except FileNotFoundError:
        return Ok('absent')


@app.graph_workflow_builder('e2e_async_left_work')
def left_work_builder() -> GraphWorkflowSpec[str]:
    """The task that leaves work, then a task that reads the marker."""
    left_work = TaskNode(
        function=async_leaves_work,
        kwargs={'marker_path': LEFT_WORK_MARKER},
    )
    after_left_work = TaskNode(
        function=read_marker,
        waits_for=[left_work],
        args_from={'upstream': left_work},
        kwargs={'marker_path': LEFT_WORK_MARKER},
    )
    return app.graph_workflow(
        nodes=[left_work, after_left_work],
        output=after_left_work,
    )
