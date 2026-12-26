"""Horsies workload definitions and worker/client builders for failover measurements.

Defines:
- ``failover_step_128``: in-process 128-byte step with no I/O; retries on process loss
  and inline database failure.
- ``failover_seq_10``: durable function running 10 sequential inline steps.
- ``failover_sub_3`` and ``failover_par_8x3``: durable function running 8 parallel
  child sub-workflows of 3 sequential inline steps each.
- ``failover_plain_task``: plain task run on its own 20/s stream.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from datetime import timedelta
from typing import Final

import horsies

from failover_bench.types import (
    PARALLEL_BRANCH_STEP_COUNT,
    SEQUENTIAL_STEP_COUNT,
    make_step_payload,
)

# Product defaults are kept on Database and Worker; only explicit required fields
# (workflow crash limit, child process counts, and task timeouts) are named here.
WORKFLOW_DEADLINE: Final[timedelta] = timedelta(minutes=30)
STEP_TIMEOUT: Final[timedelta] = timedelta(seconds=30)
TASK_TIMEOUT: Final[timedelta] = timedelta(seconds=30)
WAKE_UP_CRASH_LIMIT: Final[int] = 5
# Engine tuning: 2 shared async child processes x 16 seats = 32 seats per worker
# (128 seats across 4 workers) to match a 2-CPU worker without exhausting PG connections.
WORKER_SHARED_CHILDREN: Final[int] = 2
WORKER_SEATS_PER_CHILD: Final[int] = 16
WORKER_MAX_DRAIN_TIME: Final[timedelta] = timedelta(seconds=30)
# Engine tuning: generator pool holds 32 connections so open-loop requests do not queue
# on client pool checkout during normal steady load.
CLIENT_POOL_SIZE: Final[int] = 32
DEFAULT_STEP_RETRY_ATTEMPTS: Final[int] = 5
DEFAULT_STEP_RETRY_DELAY: Final[timedelta] = timedelta(seconds=1)


@dataclass(frozen=True, slots=True)
class StepInput:
    """Input to ``failover_step_128``."""

    req_id: str
    branch: int
    step: int


@dataclass(frozen=True, slots=True)
class WorkflowInput:
    """Input to ``failover_seq_10`` and ``failover_par_8x3``."""

    req_id: str


@dataclass(frozen=True, slots=True)
class SubWorkflowInput:
    """Input to one branch of ``failover_par_8x3``."""

    req_id: str
    branch: int


@dataclass(frozen=True, slots=True)
class PlainTaskInput:
    """Input to ``failover_plain_task``."""

    req_id: str


INLINE_STEP_RETRY: Final[horsies.Retry] = horsies.Retry.fixed(
    max_attempts=DEFAULT_STEP_RETRY_ATTEMPTS,
    delay=DEFAULT_STEP_RETRY_DELAY,
    on=(
        *horsies.PROCESS_LOSS_CODES,
        horsies.BuiltInCode.INLINE_STEP_STOPPED_BY_DATABASE_FAILURE,
        horsies.BuiltInCode.INLINE_STEP_STOPPED_BY_WAKE_UP_TIME_LIMIT,
    ),
)

PLAIN_TASK_RETRY: Final[horsies.Retry] = horsies.Retry.fixed(
    max_attempts=DEFAULT_STEP_RETRY_ATTEMPTS,
    delay=DEFAULT_STEP_RETRY_DELAY,
    on=horsies.PROCESS_LOSS_CODES,
)


@horsies.task(
    'failover_step_128',
    execution=horsies.Execution.SHARED,
    timeout=STEP_TIMEOUT,
    retry=INLINE_STEP_RETRY,
)
async def failover_step_128(attempt: horsies.AsyncAttempt, value: StepInput) -> horsies.TaskResult[str]:
    """Return a 128-byte payload with no I/O."""
    _ = attempt
    return horsies.Ok(make_step_payload(value.req_id, value.branch, value.step))


@horsies.task(
    'failover_plain_task',
    execution=horsies.Execution.SHARED,
    timeout=TASK_TIMEOUT,
    retry=PLAIN_TASK_RETRY,
)
async def failover_plain_task(attempt: horsies.AsyncAttempt, value: PlainTaskInput) -> horsies.TaskResult[str]:
    """Plain task stream workload returning 128 bytes with no I/O."""
    _ = attempt
    return horsies.Ok(make_step_payload(value.req_id, 0, 0))


@horsies.durable_function(
    'failover_seq_10',
    version=1,
    execution=horsies.Execution.SHARED,
    deadline=WORKFLOW_DEADLINE,
)
async def failover_seq_10(ctx: horsies.AsyncWorkflowContext, value: WorkflowInput) -> horsies.WorkflowResult[str]:
    """Run 10 sequential inline steps, each returning 128 bytes."""
    last = ''
    for step_idx in range(SEQUENTIAL_STEP_COUNT):
        match await ctx.run_inline_step(
            failover_step_128,
            StepInput(req_id=value.req_id, branch=0, step=step_idx),
        ):
            case horsies.Completed(payload):
                last = payload
            case horsies.NotCompleted() as failure:
                return failure
    return horsies.Ok(last)


@horsies.durable_function(
    'failover_sub_3',
    version=1,
    execution=horsies.Execution.SHARED,
    deadline=WORKFLOW_DEADLINE,
)
async def failover_sub_3(ctx: horsies.AsyncWorkflowContext, value: SubWorkflowInput) -> horsies.WorkflowResult[str]:
    """Run 3 sequential inline steps inside one parallel sub-workflow branch."""
    last = ''
    for step_idx in range(PARALLEL_BRANCH_STEP_COUNT):
        match await ctx.run_inline_step(
            failover_step_128,
            StepInput(req_id=value.req_id, branch=value.branch, step=step_idx),
        ):
            case horsies.Completed(payload):
                last = payload
            case horsies.NotCompleted() as failure:
                return failure
    return horsies.Ok(last)


@horsies.durable_function(
    'failover_par_8x3',
    version=1,
    execution=horsies.Execution.SHARED,
    deadline=WORKFLOW_DEADLINE,
)
async def failover_par_8x3(ctx: horsies.AsyncWorkflowContext, value: WorkflowInput) -> horsies.WorkflowResult[str]:
    """Run 8 parallel child sub-workflows of 3 sequential inline steps each."""
    c0 = await ctx.start_child(
        failover_sub_3,
        SubWorkflowInput(req_id=value.req_id, branch=0),
        when_parent_ends=horsies.ChildAtParentEnd.CANCEL,
    )
    c1 = await ctx.start_child(
        failover_sub_3,
        SubWorkflowInput(req_id=value.req_id, branch=1),
        when_parent_ends=horsies.ChildAtParentEnd.CANCEL,
    )
    c2 = await ctx.start_child(
        failover_sub_3,
        SubWorkflowInput(req_id=value.req_id, branch=2),
        when_parent_ends=horsies.ChildAtParentEnd.CANCEL,
    )
    c3 = await ctx.start_child(
        failover_sub_3,
        SubWorkflowInput(req_id=value.req_id, branch=3),
        when_parent_ends=horsies.ChildAtParentEnd.CANCEL,
    )
    c4 = await ctx.start_child(
        failover_sub_3,
        SubWorkflowInput(req_id=value.req_id, branch=4),
        when_parent_ends=horsies.ChildAtParentEnd.CANCEL,
    )
    c5 = await ctx.start_child(
        failover_sub_3,
        SubWorkflowInput(req_id=value.req_id, branch=5),
        when_parent_ends=horsies.ChildAtParentEnd.CANCEL,
    )
    c6 = await ctx.start_child(
        failover_sub_3,
        SubWorkflowInput(req_id=value.req_id, branch=6),
        when_parent_ends=horsies.ChildAtParentEnd.CANCEL,
    )
    c7 = await ctx.start_child(
        failover_sub_3,
        SubWorkflowInput(req_id=value.req_id, branch=7),
        when_parent_ends=horsies.ChildAtParentEnd.CANCEL,
    )
    outcomes = await ctx.wait_all(c0, c1, c2, c3, c4, c5, c6, c7)
    last = ''
    for idx, outcome in enumerate(outcomes):
        match outcome:
            case horsies.Completed(payload):
                last = payload
            case horsies.NotCompleted() as failure:
                for rest in outcomes[idx + 1 :]:
                    horsies.ignore(rest)
                return failure
    return horsies.Ok(last)


def build_definitions() -> horsies.Definitions:
    """Return the closed set of tasks and durable functions for all failover runs."""
    return horsies.Definitions(
        tasks=(failover_step_128, failover_plain_task),
        workflows=(failover_seq_10, failover_sub_3, failover_par_8x3),
    )


def build_worker_app(
    *,
    db_url: str,
    worker_name: str = 'failover-worker',
    tcp_user_timeout_s: float | None = None,
) -> horsies.AsyncHorsies:
    """Build one worker ``AsyncHorsies`` app using direct multi-host connections and product defaults."""
    database = (
        horsies.Database(url=db_url, tcp_user_timeout=timedelta(seconds=tcp_user_timeout_s))
        if tcp_user_timeout_s is not None
        else horsies.Database(url=db_url)
    )
    worker = horsies.Worker(
        worker_name,
        shared_async=horsies.SharedAsyncProcesses(
            count=WORKER_SHARED_CHILDREN,
            seats_per_process=WORKER_SEATS_PER_CHILD,
            max_drain_time=WORKER_MAX_DRAIN_TIME,
            database_step_connections=0,
        ),
        workflows=horsies.WorkflowPolicy(wake_up_crash_limit=WAKE_UP_CRASH_LIMIT),
    )
    created = horsies.AsyncHorsies.create(
        build_definitions(),
        database=database,
        worker=worker,
    )
    if not isinstance(created, horsies.Ok):
        raise RuntimeError(f'worker app create refused: {created.error}')
    return created.value


def build_client_app(
    *,
    db_url: str,
    pool_size: int = CLIENT_POOL_SIZE,
    tcp_user_timeout_s: float | None = None,
) -> horsies.AsyncHorsies:
    """Build a producer-only ``AsyncHorsies`` app for the open-loop generator or invariant reads."""
    database = (
        horsies.Database(
            url=db_url,
            pool_size=pool_size,
            tcp_user_timeout=timedelta(seconds=tcp_user_timeout_s),
        )
        if tcp_user_timeout_s is not None
        else horsies.Database(url=db_url, pool_size=pool_size)
    )
    created = horsies.AsyncHorsies.create(
        build_definitions(),
        database=database,
    )
    if not isinstance(created, horsies.Ok):
        raise RuntimeError(f'client app create refused: {created.error}')
    return created.value


def _worker_app_from_env() -> horsies.AsyncHorsies | None:
    db_url = os.environ.get('FAILOVER_DB_URL', '').strip()
    if not db_url:
        return None
    worker_name = os.environ.get('FAILOVER_WORKER_NAME', 'failover-worker').strip() or 'failover-worker'
    raw_timeout = os.environ.get('FAILOVER_TCP_USER_TIMEOUT_S', '').strip()
    tcp_user_timeout_s = float(raw_timeout) if raw_timeout else None
    return build_worker_app(
        db_url=db_url,
        worker_name=worker_name,
        tcp_user_timeout_s=tcp_user_timeout_s,
    )


worker_app: horsies.AsyncHorsies | None = _worker_app_from_env()
