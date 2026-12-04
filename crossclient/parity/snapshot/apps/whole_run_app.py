"""The app of the whole-run worker pairs (`crossclient/parity/snapshot/worker_run.py`).

Both sides of a pair run this module, each with its own database: the runner
sets `DUALRUN_WORKER_DATABASE_URL` in the environment of each worker. The
tasks behave the same on every run: no task reads the clock, a random
source, or the state of another task, so two runs of the same sends end in
the same rows.

Profiles, one per child kind, each with one child, so the tasks of a
scenario start in send order:
- `isolated-1`: one isolated child.
- `shared-async-1x4`: one shared async child with 4 seats.
- `shared-thread-1x4`: one shared thread child with 4 seats.
- `split-1-1x4`: one isolated child and one shared async child with 4 seats,
  for the rows that move to the isolated class.
- `isolated-1-recycle-2`: one isolated child, replaced after 2 tasks.

A task that waits for another step reads and writes marker files in the
directory that the runner sets in `DUALRUN_WORKER_MARKER_DIR`, a new one
for each side. The waits on markers make the order of a scenario fixed,
not its timing.
"""

from __future__ import annotations

import asyncio
import os
import time
from datetime import timedelta
from enum import Enum
from typing import Final

from pydantic import SecretStr

from horsies.core.models.outage_tolerance import OutageTolerance
from horsies.core.app import Horsies
from horsies.core.models.app import AppConfig
from horsies.core.models.broker import PostgresConfig
from horsies.core.models.outcome import Succeeded, TaskOutcome
from horsies.core.models.queues import QueueMode
from horsies.core.models.recovery import RecoveryConfig
from horsies.core.models.tasks import (
    Execution,
    OperationalCode,
    RetryPolicy,
    TaskError,
)
from horsies.core.models.workflow import (
    OnError,
    TaskNode,
    GraphWorkflowSpec,
)
from horsies.core.task_decorator import from_node
from horsies.core.models.worker_profile import (
    IsolatedChildren,
    IsolatedRecycle,
    NoIsolatedChildren,
    SharedAsyncChildren,
    SharedThreadChildren,
    TaskLimit,
    WorkerProfile,
)
from horsies.core.types.result import Err, Ok, Result
from horsies.core.worker.config import ChildPreload

DATABASE_URL_ENV: Final = 'DUALRUN_WORKER_DATABASE_URL'
"""The database of this side of the pair."""

MARKER_DIR_ENV: Final = 'DUALRUN_WORKER_MARKER_DIR'
"""The marker directory of this side of the pair."""

NEIGHBOUR_RUNNING: Final = 'neighbour-running'
"""Written by the neighbour of the blocked loop when its body runs."""

LOOP_BLOCKED: Final = 'loop-blocked'
"""Written by the first attempt that blocks the loop."""

LEFT_WORK_ENDED: Final = 'left-work-ended'
"""Written by the left work of an isolated async task."""

FIRST_NODE_RUNNING: Final = 'first-node-running'
"""Written by the first node of the pause chain when its body runs."""

FIRST_NODE_RELEASED: Final = 'first-node-released'
"""Written by the runner after the pause; the first node then returns."""

MARKER_WAIT_S: Final = 60.0
"""The longest wait of a task for a marker of another step."""

MARKER_POLL_S: Final = 0.05

LEFT_WORK_S: Final = 0.5
"""How long the left work runs: less than the 1 s that the child waits."""

DRAIN_TASK_S: Final = 2.0
"""How long a task of the drain scenario sleeps: longer than the runner's
poll, shorter than the drain timeout (5 s)."""

ISOLATED: Final = 'isolated-1'
SHARED_ASYNC: Final = 'shared-async-1x4'
SHARED_THREAD: Final = 'shared-thread-1x4'
SPLIT: Final = 'split-1-1x4'
ISOLATED_RECYCLED: Final = 'isolated-1-recycle-2'

SHORT_TIMEOUT_MS: Final = 1_000
"""The deadline of the tasks that run past it."""

PAST_THE_DEADLINE_S: Final = 30.0
"""How long a task that must time out sleeps: far past `SHORT_TIMEOUT_MS`."""

SHARED_TIMEOUT_MS: Final = 30_000
"""The deadline of a shared task that ends in time."""


class WholeRunCode(str, Enum):
    """The code that `RETRY_POLICY` retries on."""

    TRANSIENT = 'TRANSIENT'


RETRY_POLICY: Final = RetryPolicy.fixed([1, 1], retry_for=[WholeRunCode.TRANSIENT])
"""Two retries one second apart for the code `TRANSIENT`. A task with this
policy declares `error_codes=WholeRunCode`."""


def _marker(name: str) -> str:
    """The path of marker `name` in the marker directory of this side.

    Raises `KeyError` when the runner set no marker directory: only a worker
    of the runner runs these tasks.
    """
    return os.path.join(os.environ[MARKER_DIR_ENV], name)


def _write_marker(name: str) -> None:
    with open(_marker(name), 'w', encoding='ascii') as marker:
        marker.write('written')


def _first_call(name: str) -> bool:
    """True on the first call with `name` on this side: the call creates the
    marker."""
    try:
        with open(_marker(name), 'x', encoding='ascii') as created:
            created.write('written')
    except FileExistsError:
        return False
    return True


async def _wait_for_marker(name: str) -> bool:
    """Wait on the loop until marker `name` exists, at most
    `MARKER_WAIT_S`. False when the bound passed."""
    deadline = time.monotonic() + MARKER_WAIT_S
    while not os.path.exists(_marker(name)):
        if time.monotonic() > deadline:
            return False
        await asyncio.sleep(MARKER_POLL_S)
    return True


def _database_url() -> str:
    """The URL that the runner set. Fails closed when unset or blank."""
    value = os.environ.get(DATABASE_URL_ENV, '').strip()
    if not value:
        raise RuntimeError(
            f'{DATABASE_URL_ENV} is not set: the dual-run harness sets '
            f'{DATABASE_URL_ENV} for each worker process; there is no default URL'
        )
    return value


config = AppConfig(
    database_outage_tolerance=OutageTolerance.none(),
    idempotency_key_horizon=timedelta(days=1),
    queue_mode=QueueMode.DEFAULT,
    database=PostgresConfig(
        database_url=SecretStr(_database_url()), pool_size=5, max_overflow=5
    ),
    recovery=RecoveryConfig(
        runner_heartbeat_interval_ms=1_000,
        claimer_heartbeat_interval_ms=1_000,
        running_stale_threshold_ms=6_000,
        finalizing_stale_threshold_ms=5_000,
        check_interval_ms=1_000,
    ),
    worker_profiles={
        ISOLATED: WorkerProfile(
            isolated=IsolatedChildren(count=1),
            preload=ChildPreload.NO_PRELOAD,
            drain_timeout=timedelta(seconds=5),
        ),
        SHARED_ASYNC: WorkerProfile(
            isolated=NoIsolatedChildren(),
            shared_async=SharedAsyncChildren(count=1, seats=4),
            preload=ChildPreload.NO_PRELOAD,
            drain_timeout=timedelta(seconds=5),
        ),
        SHARED_THREAD: WorkerProfile(
            isolated=NoIsolatedChildren(),
            shared_thread=SharedThreadChildren(count=1, seats=4),
            preload=ChildPreload.NO_PRELOAD,
            drain_timeout=timedelta(seconds=5),
        ),
        SPLIT: WorkerProfile(
            isolated=IsolatedChildren(count=1),
            shared_async=SharedAsyncChildren(count=1, seats=4),
            preload=ChildPreload.NO_PRELOAD,
            drain_timeout=timedelta(seconds=5),
        ),
        ISOLATED_RECYCLED: WorkerProfile(
            isolated=IsolatedChildren(
                count=1,
                recycle=IsolatedRecycle(after=TaskLimit(tasks=2)),
            ),
            preload=ChildPreload.NO_PRELOAD,
            drain_timeout=timedelta(seconds=5),
        ),
    },
)

app = Horsies(config)


@app.task(name='whole_run.double')
def double(*, value: int) -> Result[int, TaskError]:
    """A plain success."""
    return Ok(value * 2)


@app.task(name='whole_run.refuse')
def refuse(*, value: int) -> Result[int, TaskError]:
    """A task error with no retry."""
    return Err(TaskError(code='REFUSED', message=f'refused {value}'))


@app.task(name='whole_run.transient', error_codes=WholeRunCode, retry_policy=RETRY_POLICY)
def transient(*, value: int) -> Result[int, TaskError]:
    """A task error that the policy retries until the retries run out."""
    return Err(
        TaskError(code='TRANSIENT', message=f'transient {value}')
    )


@app.task(name='whole_run.sleep_past_deadline', timeout_ms=SHORT_TIMEOUT_MS)
def sleep_past_deadline() -> Result[str, TaskError]:
    """An isolated task that the parent kills at its deadline."""
    time.sleep(PAST_THE_DEADLINE_S)
    return Ok('late')


@app.task(name='whole_run.crash')
def crash() -> Result[str, TaskError]:
    """A child that exits in the middle of its task."""
    os._exit(9)


@app.task(
    name='whole_run.double_async',
    execution=Execution.SHARED_ASYNC,
    timeout_ms=SHARED_TIMEOUT_MS,
)
async def double_async(*, value: int) -> Result[int, TaskError]:
    """A plain success on an async seat."""
    await asyncio.sleep(0)
    return Ok(value * 2)


@app.task(
    name='whole_run.async_past_deadline',
    execution=Execution.SHARED_ASYNC,
    timeout_ms=SHORT_TIMEOUT_MS,
)
async def async_past_deadline() -> Result[str, TaskError]:
    """An async seat whose task the child cancels at its deadline."""
    await asyncio.sleep(PAST_THE_DEADLINE_S)
    return Ok('late')


@app.task(
    name='whole_run.double_thread',
    execution=Execution.SHARED_THREAD,
    timeout_ms=SHARED_TIMEOUT_MS,
)
def double_thread(*, value: int) -> Result[int, TaskError]:
    """A plain success on a thread seat."""
    return Ok(value * 2)


@app.task(
    name='whole_run.async_neighbour',
    execution=Execution.SHARED_ASYNC,
    timeout_ms=SHARED_TIMEOUT_MS,
)
async def async_neighbour() -> Result[str, TaskError]:
    """A seat that runs while its neighbour blocks the loop. Its policy does
    not retry `NEIGHBOUR_BLOCKED_LOOP`."""
    _write_marker(NEIGHBOUR_RUNNING)
    await asyncio.sleep(PAST_THE_DEADLINE_S)
    return Ok('late')


@app.task(
    name='whole_run.blocks_loop_once',
    execution=Execution.SHARED_ASYNC,
    timeout_ms=SHARED_TIMEOUT_MS,
    retry_policy=RetryPolicy.fixed([1], retry_for=[OperationalCode.TASK_BLOCKED_LOOP]),
)
async def blocks_loop_once() -> Result[str, TaskError]:
    """The first attempt waits until its neighbour runs, then blocks the
    loop past the block limit. The retry, in the isolated child, returns."""
    if not _first_call(LOOP_BLOCKED):
        return Ok('unblocked')
    if not await _wait_for_marker(NEIGHBOUR_RUNNING):
        return Err(
            TaskError(code='NO_NEIGHBOUR', message='the neighbour never ran'),
        )
    time.sleep(PAST_THE_DEADLINE_S)
    return Ok('late')


# The loop holds only weak references to its tasks.
_LEFT_WORK: list[asyncio.Task[None]] = []


async def _left_work() -> None:
    await asyncio.sleep(LEFT_WORK_S)
    _write_marker(LEFT_WORK_ENDED)


@app.task(name='whole_run.leaves_work')
async def leaves_work(*, value: int) -> Result[int, TaskError]:
    """An isolated async task that starts work and returns without awaiting
    it: `body_returned`, then `left_work_ended`."""
    _LEFT_WORK.append(asyncio.get_running_loop().create_task(_left_work()))
    return Ok(value * 2)


@app.task(
    name='whole_run.sleep_then_double',
    execution=Execution.SHARED_ASYNC,
    timeout_ms=SHARED_TIMEOUT_MS,
)
async def sleep_then_double(*, value: int) -> Result[int, TaskError]:
    """A seat that is still running when the stop arrives; the drain lets it
    end."""
    await asyncio.sleep(DRAIN_TASK_S)
    return Ok(value * 2)


@app.task(
    name='whole_run.thread_past_deadline',
    execution=Execution.SHARED_THREAD,
    timeout_ms=SHORT_TIMEOUT_MS,
)
def thread_past_deadline() -> Result[str, TaskError]:
    """A thread seat that cannot stop at its deadline: the child is killed
    when no run of it has time left."""
    time.sleep(PAST_THE_DEADLINE_S)
    return Ok('late')


@app.task(name='whole_run.waits_for_release')
def waits_for_release() -> Result[str, TaskError]:
    """The first node of the pause chain: it runs until the runner paused
    the workflow and wrote the release marker."""
    _write_marker(FIRST_NODE_RUNNING)
    deadline = time.monotonic() + MARKER_WAIT_S
    while not os.path.exists(_marker(FIRST_NODE_RELEASED)):
        if time.monotonic() > deadline:
            return Err(
                TaskError(code='NOT_RELEASED', message='no release marker'),
            )
        time.sleep(MARKER_POLL_S)
    return Ok('released')


CHILD_CHAIN_NAME: Final = 'crossclient.parity.snapshot.whole_run.child_chain.v1'
"""The registered name of the child graph of the chain."""


@app.graph_workflow_builder(CHILD_CHAIN_NAME)
def child_chain(*, value: int) -> GraphWorkflowSpec[int]:
    """The child graph of the chain: one task, built in the worker when its
    node is ready. A kwarg of a child graph node binds only to a named,
    typed parameter of the builder, so the builder names `value`."""
    child = TaskNode(function=double, kwargs={'value': value})
    return app.graph_workflow(nodes=[child], output=child, on_error=OnError.FAIL)


child_chain.add_check_case(value=1)


@app.graph_workflow_builder('crossclient.parity.snapshot.whole_run.chain.v1')
def chain_with_subworkflow_builder() -> GraphWorkflowSpec[int]:
    """A task, a child graph that the worker builds, then a task."""
    chain_first = TaskNode(function=double, kwargs={'value': 1}, node_id='first')
    chain_sub = child_chain.node(node_id='sub', waits_for=[chain_first])(value=2)
    chain_last = TaskNode(
        function=double,
        kwargs={'value': 3},
        waits_for=[chain_sub],
        node_id='last',
    )
    return app.graph_workflow(
        nodes=[chain_first, chain_sub, chain_last],
        output=chain_last,
        on_error=OnError.FAIL,
    )


chain_with_subworkflow = chain_with_subworkflow_builder.build()
"""The graph of `chain_with_subworkflow_builder`."""


@app.graph_workflow_builder(
    'crossclient.parity.snapshot.whole_run.child_from_result.v1',
)
def child_from_result(
    *,
    doubled: TaskOutcome[int, TaskError],
) -> GraphWorkflowSpec[int]:
    """A child graph built from the result of the node before it
    (`args_from`). Its one node is a child graph root, `child_chain` with
    that value: the start of this child builds the grandchild."""
    match doubled:
        case Succeeded(value):
            pass
        case _:
            raise ValueError(f'child_from_result takes a completed result, not {doubled!r}')
    grandchild = child_chain.node(node_id='grandchild')(value=value)
    return app.graph_workflow(
        nodes=[grandchild],
        output=grandchild,
        on_error=OnError.FAIL,
    )


child_from_result.add_check_case(doubled=Succeeded(1))


@app.graph_workflow_builder('crossclient.parity.snapshot.whole_run.refused_child.v1')
def refused_child(*, value: int) -> GraphWorkflowSpec[int]:
    """A child graph whose build raises for a positive `value`: its node
    fails with `RUN_ENQUEUE_FAILED`. The check case `value=0` builds a
    one-node graph, so the check of the app passes."""
    if value > 0:
        raise ValueError(f'refused_child refuses value {value}')
    child = TaskNode(function=double, kwargs={'value': value})
    return app.graph_workflow(nodes=[child], output=child, on_error=OnError.FAIL)


refused_child.add_check_case(value=0)


@app.graph_workflow_builder(
    'crossclient.parity.snapshot.whole_run.chain_from_result.v1',
)
def chain_from_result_builder() -> GraphWorkflowSpec[int]:
    """A task, then a child graph that the worker builds from the task's
    result; the child's start builds a grandchild."""
    from_first = TaskNode(function=double, kwargs={'value': 5}, node_id='first')
    from_sub = child_from_result.node(node_id='sub')(doubled=from_node(from_first))
    return app.graph_workflow(
        nodes=[from_first, from_sub],
        output=from_sub,
        on_error=OnError.FAIL,
    )


chain_from_result = chain_from_result_builder.build()
"""The graph of `chain_from_result_builder`."""


@app.graph_workflow_builder(
    'crossclient.parity.snapshot.whole_run.refused_chain.v1',
)
def chain_with_refused_child_builder() -> GraphWorkflowSpec[int]:
    """A task, then a child graph whose build in the worker raises: the
    node and the workflow fail."""
    refused_first = TaskNode(function=double, kwargs={'value': 6}, node_id='first')
    refused_sub = refused_child.node(node_id='sub', waits_for=[refused_first])(value=7)
    return app.graph_workflow(
        nodes=[refused_first, refused_sub],
        output=refused_sub,
        on_error=OnError.FAIL,
    )


chain_with_refused_child = chain_with_refused_child_builder.build()
"""The graph of `chain_with_refused_child_builder`."""


@app.graph_workflow_builder('crossclient.parity.snapshot.whole_run.pause_chain.v1')
def pause_chain_builder() -> GraphWorkflowSpec[int]:
    """A node that runs until the runner paused the workflow, then a node
    that the pause holds."""
    pause_first = TaskNode(function=waits_for_release, node_id='first')
    pause_second = TaskNode(
        function=double,
        kwargs={'value': 4},
        waits_for=[pause_first],
        node_id='second',
    )
    return app.graph_workflow(
        nodes=[pause_first, pause_second],
        output=pause_second,
        on_error=OnError.FAIL,
    )


pause_chain = pause_chain_builder.build()
"""The graph of `pause_chain_builder`."""
