"""The Python app of the parity runs (`crossclient/parity/runner.py`).

The Rust app of `clients/rust/tests/parity` has the same task names, input field
names, codes, messages, options, profiles and workflows, so the same
scenario stores the same rows on each client. The runner sets
`HORSIES_PARITY_DATABASE_URL` for each process of a side: the worker, its
children and the send process.

Profiles, one child each, so the tasks of a scenario start in send order:
- `isolated-1`: one isolated child.
- `shared-async-1x4`: one shared async child with 4 seats.
- `shared-thread-1x4`: one shared thread child with 4 seats.

The schedule `parity_slots` sends `parity.add` (2 + 3) every hour and
catches up missed runs, at most two slots per fire. Only the scheduler
process of the `schedule_slots` scenario runs it.

Every send retains its input (`retain_rerun_input_default`), so a failed
task can be rerun.

Each task ends the same way on every run: no task reads the clock, a
random source, or the state of another task.
"""

from __future__ import annotations
from datetime import timedelta

import asyncio
import os
import time
from typing import Final

from pydantic import SecretStr

from horsies.core.models.outage_tolerance import OutageTolerance
from horsies.core.app import Horsies
from horsies.core.models.app import AppConfig
from horsies.core.models.app_database import SameAsHorsiesDatabase
from horsies.core.models.broker import PostgresConfig
from horsies.core.models.outcome import Succeeded, TaskOutcome
from horsies.core.models.queues import QueueMode
from horsies.core.models.schedule import IntervalSchedule, ScheduleConfig, TaskSchedule
from horsies.core.models.tasks import Execution, TaskError
from horsies.core.models.workflow import (
    GraphWorkflowSpec,
    OnError,
    TaskNode,
)
from horsies.core.types.result import Err, Ok, Result
from crossclient.parity.spec import (
    CHAIN_DEFINITION_KEY as CHAIN_DEFINITION_KEY,
    CHAIN_NAME as CHAIN_NAME,
    CHILD_DEFINITION_KEY as CHILD_DEFINITION_KEY,
    CHILD_NAME as CHILD_NAME,
    DATABASE_URL_ENV as DATABASE_URL_ENV,
    DRAIN_TIMEOUT as DRAIN_TIMEOUT,
    ISOLATED as ISOLATED,
    PARENT_DEFINITION_KEY as PARENT_DEFINITION_KEY,
    PARENT_NAME as PARENT_NAME,
    PAST_THE_DEADLINE_S as PAST_THE_DEADLINE_S,
    RETRY_POLICY as RETRY_POLICY,
    SCHEDULE_CHECK_INTERVAL_S as SCHEDULE_CHECK_INTERVAL_S,
    SCHEDULE_INTERVAL as SCHEDULE_INTERVAL,
    SCHEDULE_MAX_CATCH_UP_RUNS as SCHEDULE_MAX_CATCH_UP_RUNS,
    SCHEDULE_NAME as SCHEDULE_NAME,
    SHARED_ASYNC as SHARED_ASYNC,
    SHARED_THREAD as SHARED_THREAD,
    SHARED_TIMEOUT_MS as SHARED_TIMEOUT_MS,
    SHORT_TIMEOUT_MS as SHORT_TIMEOUT_MS,
    SLOT_TASK_NAME as SLOT_TASK_NAME,
    TASK_KEY_HORIZON as TASK_KEY_HORIZON,
    WORKER_PROFILES as WORKER_PROFILES,
    ParityCode as ParityCode,
)


def _database_url() -> str:
    """The URL that the runner set. Fails closed when unset or blank."""
    value = os.environ.get(DATABASE_URL_ENV, '').strip()
    if not value:
        raise RuntimeError(
            f'{DATABASE_URL_ENV} is not set: the parity runner sets '
            f'{DATABASE_URL_ENV} for each side process; there is no default URL'
        )
    return value


APP_DATABASE: Final = 'core'
"""The app database of the rerun in the caller's transaction: the parity
database itself."""

config = AppConfig(
    database_outage_tolerance=OutageTolerance.none(),
    idempotency_key_horizon=timedelta(days=1),
    queue_mode=QueueMode.DEFAULT,
    database=PostgresConfig(
        database_url=SecretStr(_database_url()),
        pool_size=5,
        max_overflow=5,
        retain_rerun_input_default=True,
    ),
    schedule=ScheduleConfig(
        schedules=[
            TaskSchedule(
                name=SCHEDULE_NAME,
                task_name=SLOT_TASK_NAME,
                pattern=IntervalSchedule(every=SCHEDULE_INTERVAL),
                kwargs={'a': 2, 'b': 3},
                timezone='UTC',
                catch_up_missed=True,
                max_catch_up_runs=SCHEDULE_MAX_CATCH_UP_RUNS,
            ),
        ],
        check_interval_seconds=SCHEDULE_CHECK_INTERVAL_S,
    ),
    worker_profiles=WORKER_PROFILES,
    app_databases={APP_DATABASE: SameAsHorsiesDatabase()},
)

app = Horsies(config)


# ---- Isolated ----


@app.task(name='parity.add')
def add(*, a: int, b: int) -> Result[int, TaskError]:
    """A plain success."""
    return Ok(a + b)


@app.task(
    name='parity.add_task_horizon',
    idempotency_key_horizon=TASK_KEY_HORIZON,
)
def add_task_horizon(*, a: int, b: int) -> Result[int, TaskError]:
    """A plain success whose keyed sends take the task's key horizon."""
    return Ok(a + b)


@app.task(name='parity.refuse')
def refuse(*, value: int) -> Result[int, TaskError]:
    """A task error with no retry."""
    return Err(TaskError(code='REFUSED', message=f'refused {value}'))


@app.task(name='parity.transient', error_codes=ParityCode, retry_policy=RETRY_POLICY)
def transient(*, value: int) -> Result[int, TaskError]:
    """A task error that the policy retries until the retries run out."""
    return Err(TaskError(code='TRANSIENT', message=f'transient {value}'))


@app.task(name='parity.sleep_past_deadline', timeout_ms=SHORT_TIMEOUT_MS)
def sleep_past_deadline() -> Result[str, TaskError]:
    """An isolated task that the parent kills at its deadline."""
    time.sleep(PAST_THE_DEADLINE_S)
    return Ok('late')


@app.task(name='parity.double')
def double(*, upstream: TaskOutcome[int, TaskError]) -> Result[int, TaskError]:
    """Twice the value of its upstream node."""
    match upstream:
        case Succeeded(value):
            return Ok(value * 2)
        case _:
            return Err(
                TaskError(code='UPSTREAM_FAILED', message='the upstream failed'),
            )


# ---- Shared async ----


@app.task(
    name='parity.add_async',
    execution=Execution.SHARED_ASYNC,
    timeout_ms=SHARED_TIMEOUT_MS,
)
async def add_async(*, a: int, b: int) -> Result[int, TaskError]:
    """A plain success on an async seat."""
    await asyncio.sleep(0)
    return Ok(a + b)


@app.task(
    name='parity.refuse_async',
    execution=Execution.SHARED_ASYNC,
    timeout_ms=SHARED_TIMEOUT_MS,
)
async def refuse_async(*, value: int) -> Result[int, TaskError]:
    await asyncio.sleep(0)
    return Err(TaskError(code='REFUSED', message=f'refused {value}'))


@app.task(
    name='parity.transient_async',
    execution=Execution.SHARED_ASYNC,
    timeout_ms=SHARED_TIMEOUT_MS,
    error_codes=ParityCode,
    retry_policy=RETRY_POLICY,
)
async def transient_async(*, value: int) -> Result[int, TaskError]:
    await asyncio.sleep(0)
    return Err(TaskError(code='TRANSIENT', message=f'transient {value}'))


@app.task(
    name='parity.async_past_deadline',
    execution=Execution.SHARED_ASYNC,
    timeout_ms=SHORT_TIMEOUT_MS,
)
async def async_past_deadline() -> Result[str, TaskError]:
    """The cancel at the deadline ends the sleep within the grace:
    `cancel_end` is `RETURNED_AFTER_SIGNAL`."""
    await asyncio.sleep(PAST_THE_DEADLINE_S)
    return Ok('late')


# ---- Shared thread ----


@app.task(
    name='parity.add_thread',
    execution=Execution.SHARED_THREAD,
    timeout_ms=SHARED_TIMEOUT_MS,
)
def add_thread(*, a: int, b: int) -> Result[int, TaskError]:
    return Ok(a + b)


@app.task(
    name='parity.refuse_thread',
    execution=Execution.SHARED_THREAD,
    timeout_ms=SHARED_TIMEOUT_MS,
)
def refuse_thread(*, value: int) -> Result[int, TaskError]:
    return Err(TaskError(code='REFUSED', message=f'refused {value}'))


@app.task(
    name='parity.transient_thread',
    execution=Execution.SHARED_THREAD,
    timeout_ms=SHARED_TIMEOUT_MS,
    error_codes=ParityCode,
    retry_policy=RETRY_POLICY,
)
def transient_thread(*, value: int) -> Result[int, TaskError]:
    return Err(TaskError(code='TRANSIENT', message=f'transient {value}'))


@app.task(
    name='parity.thread_past_deadline',
    execution=Execution.SHARED_THREAD,
    timeout_ms=SHORT_TIMEOUT_MS,
)
def thread_past_deadline() -> Result[str, TaskError]:
    """A thread seat that cannot stop at its deadline: the child is killed
    when no run of it has time left."""
    time.sleep(PAST_THE_DEADLINE_S)
    return Ok('late')


# ---- Workflow ----

@app.graph_workflow_builder(CHAIN_DEFINITION_KEY)
def chain_builder() -> GraphWorkflowSpec[int]:
    """Two nodes: the second takes the result of the first."""
    chain_add = TaskNode(function=add, kwargs={'a': 2, 'b': 3}, node_id='add')
    chain_double = TaskNode(
        function=double,
        waits_for=[chain_add],
        args_from={'upstream': chain_add},
        node_id='double',
    )
    return app.graph_workflow(
        nodes=[chain_add, chain_double],
        output=chain_double,
        on_error=OnError.FAIL,
    )


@app.graph_workflow_builder(CHILD_DEFINITION_KEY)
def child_builder() -> GraphWorkflowSpec[int]:
    """The child of `parity_parent`: one node, its output."""
    child_add = TaskNode(function=add, kwargs={'a': 2, 'b': 3}, node_id='add')
    return app.graph_workflow(
        nodes=[child_add],
        output=child_add,
        on_error=OnError.FAIL,
    )


@app.graph_workflow_builder(PARENT_DEFINITION_KEY)
def parent_builder() -> GraphWorkflowSpec[int]:
    """A child graph node of `child_builder`, then a node that takes the
    child's output."""
    parent_child = child_builder.node(node_id='child')()
    parent_double = TaskNode(
        function=double,
        waits_for=[parent_child],
        args_from={'upstream': parent_child},
        node_id='double',
    )
    return app.graph_workflow(
        nodes=[parent_child, parent_double],
        output=parent_double,
        on_error=OnError.FAIL,
    )


parity_chain = chain_builder.build()
"""The graph of `chain_builder`, for the send process."""

parity_parent = parent_builder.build()
"""The graph of `parent_builder`, for the send process."""
