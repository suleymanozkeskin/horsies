# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Tasks and worker apps of the live cluster, fencing, health and telemetry tests (`HORSIES_APP_LOCATOR` entry points)."""

from __future__ import annotations

import asyncio
import os
import pathlib
import time
from dataclasses import dataclass
from datetime import timedelta
from typing import Any

import horsies
from tests import environment
from tests.task_support import WEEK, isolated_task

Q_CAP_ONE = horsies.Queue('ig_cap_one', priority=10, cap=horsies.Cap.at_most(1))
Q_CAP_TWO = horsies.Queue('ig_cap_two', priority=10, cap=horsies.Cap.at_most(2))


class Boom(horsies.Error, code='IG_BOOM'):
    text: str


@dataclass(frozen=True)
class Slow:
    """A task that writes `start:<unix time>` and `end:<unix time>` lines to `path`, with `seconds` between them."""

    path: str
    seconds: float


@dataclass(frozen=True)
class Token:
    """A task that appends `token` and the pid of its process to `path`, then waits `seconds`."""

    path: str
    token: str
    seconds: float


def append_line(path: str, text: str) -> None:
    with pathlib.Path(path).open('a', encoding='utf-8') as handle:
        handle.write(text + '\n')


def _isolated(
    name: str, timeout_s: float, queue: horsies.Queue = horsies.Queue.DEFAULT, retry: horsies.Retry | None = None
) -> horsies.TaskDecorator:
    return isolated_task(
        name,
        timeout=timedelta(seconds=timeout_s),
        cancel_grace=timedelta(milliseconds=500),
        retention=WEEK,
        queue=queue,
        retry=retry,
    )


def _slow_body(value: Slow) -> int:
    append_line(value.path, f'start:{time.time()}')
    time.sleep(value.seconds)
    append_line(value.path, f'end:{time.time()}')
    return os.getpid()


@_isolated('ig_slow', 60)
def slow(attempt: horsies.Attempt, value: Slow) -> horsies.TaskResult[int]:
    _ = attempt
    return horsies.Ok(_slow_body(value))


@_isolated('ig_slow_cap_one', 60, queue=Q_CAP_ONE)
def slow_cap_one(attempt: horsies.Attempt, value: Slow) -> horsies.TaskResult[int]:
    _ = attempt
    return horsies.Ok(_slow_body(value))


@_isolated('ig_slow_cap_two', 60, queue=Q_CAP_TWO)
def slow_cap_two(attempt: horsies.Attempt, value: Slow) -> horsies.TaskResult[int]:
    _ = attempt
    return horsies.Ok(_slow_body(value))


@_isolated('ig_token', 120)
def token_task(attempt: horsies.Attempt, value: Token) -> horsies.TaskResult[str]:
    _ = attempt
    append_line(value.path, f'{value.token}:{os.getpid()}')
    time.sleep(value.seconds)
    return horsies.Ok(value.token)


@_isolated('ig_attempt_worker_text', 30)
def attempt_worker_text(attempt: horsies.Attempt, value: int) -> horsies.TaskResult[str]:
    """The worker of the attempt as text: the worker id, or the name of the state of an attempt that has no worker."""
    worker = attempt.worker
    return horsies.Ok(worker.to_text() if isinstance(worker, horsies.WorkerId) else type(worker).__name__ + f':{value}')


@_isolated('ig_token_retried', 120, retry=horsies.Retry.fixed(
    max_attempts=4, delay=timedelta(seconds=1), on=(horsies.BuiltInCode.ATTEMPT_LOST_WITH_WORKER,)
))
def token_task_retried(attempt: horsies.Attempt, value: Token) -> horsies.TaskResult[str]:
    _ = attempt
    append_line(value.path, f'{value.token}:{os.getpid()}')
    time.sleep(value.seconds)
    return horsies.Ok(value.token)


@horsies.task(
    'ig_hold_killable',
    execution=horsies.Execution.ISOLATED,
    timeout=timedelta(seconds=120),
    cancel_grace=timedelta(milliseconds=500),
    on_stop_request=horsies.OnStopRequest.KILL_AFTER_GRACE,
    retention=horsies.Retention.days(7),
)
def hold_killable(attempt: horsies.Attempt, value: Token) -> horsies.TaskResult[str]:
    _ = attempt
    append_line(value.path, f'{value.token}:{os.getpid()}')
    time.sleep(value.seconds)
    return horsies.Ok(value.token)


@_isolated('ig_fail_reporting_origin', 60)
def fail_reporting_origin(attempt: horsies.Attempt, value: Token) -> horsies.TaskResult[int, Boom]:
    origin = attempt.origin
    source = origin.source if isinstance(origin, horsies.RerunOf) else None
    append_line(value.path, f'{value.token}:{type(origin).__name__}:{type(attempt.root_origin).__name__}:{source}')
    return horsies.Err(Boom(text='reported'))


@_isolated('ig_fail_unlimited', 60)
def fail_cluster_cap(attempt: horsies.Attempt, value: Slow) -> horsies.TaskResult[int, Boom]:
    _ = attempt
    _ = value
    return horsies.Err(Boom(text='no'))


@_isolated('ig_always_fails', 60, retry=horsies.Retry.fixed(
    max_attempts=10, delay=timedelta(seconds=1), on=(Boom,)
))
def always_fails(attempt: horsies.Attempt, value: Slow) -> horsies.TaskResult[int, Boom]:
    _ = attempt
    time.sleep(value.seconds)
    return horsies.Err(Boom(text='no'))


@_isolated('ig_lost_once', 120, retry=horsies.Retry.fixed(
    max_attempts=4, delay=timedelta(seconds=1), on=(horsies.BuiltInCode.ATTEMPT_LOST_WITH_WORKER,)
))
def slow_retried_when_lost(attempt: horsies.Attempt, value: Slow) -> horsies.TaskResult[int]:
    _ = attempt
    return horsies.Ok(_slow_body(value))


@_isolated('ig_fence_isolated_def', 30)
def fence_isolated_def(attempt: horsies.Attempt, value: int) -> horsies.TaskResult[int]:
    _ = value
    return horsies.Ok(attempt.fencing_token)


@_isolated('ig_fence_isolated_async', 30)
async def fence_isolated_async(attempt: horsies.AsyncAttempt, value: int) -> horsies.TaskResult[int]:
    _ = value
    await asyncio.sleep(0)
    return horsies.Ok(attempt.fencing_token)


@horsies.task(
    'ig_fence_shared_async',
    execution=horsies.Execution.SHARED,
    timeout=timedelta(seconds=30),
    cancel_grace=timedelta(milliseconds=500),
    retention=horsies.Retention.days(7),
)
async def fence_shared_async(attempt: horsies.AsyncAttempt, value: int) -> horsies.TaskResult[int]:
    _ = value
    await asyncio.sleep(0)
    return horsies.Ok(attempt.fencing_token)


@horsies.task(
    'ig_fence_shared_thread',
    execution=horsies.Execution.SHARED,
    timeout=timedelta(seconds=30),
    retention=horsies.Retention.days(7),
)
def fence_shared_thread(attempt: horsies.Attempt, value: int) -> horsies.TaskResult[int]:
    _ = value
    return horsies.Ok(attempt.fencing_token)


@horsies.task(
    'ig_shared_sleep',
    execution=horsies.Execution.SHARED,
    timeout=timedelta(seconds=60),
    cancel_grace=timedelta(milliseconds=500),
    retention=horsies.Retention.days(7),
)
async def shared_sleep(attempt: horsies.AsyncAttempt, seconds: float) -> horsies.TaskResult[int]:
    _ = attempt
    await asyncio.sleep(seconds)
    return horsies.Ok(os.getpid())


@_isolated('ig_isolated_quick', 30)
def isolated_quick(attempt: horsies.Attempt, value: int) -> horsies.TaskResult[int]:
    _ = attempt
    return horsies.Ok(value + 1)


IG_DEFS = horsies.Definitions(
    tasks=(
        slow,
        slow_cap_one,
        slow_cap_two,
        token_task,
        token_task_retried,
        hold_killable,
        fail_cluster_cap,
        fail_reporting_origin,
        always_fails,
        slow_retried_when_lost,
        fence_isolated_def,
        fence_isolated_async,
        fence_shared_async,
        fence_shared_thread,
        shared_sleep,
        isolated_quick,
        attempt_worker_text,
    ),
)

SHARED_ONLY_DEFS = horsies.Definitions(tasks=(shared_sleep,))
"""The tasks that a worker with only shared children can serve."""

WITHOUT_QUICK_DEFS = horsies.Definitions(tasks=(slow,))
"""The definitions of a build that has no body for `ig_isolated_quick`."""


@horsies.task(
    'ig_thread_past_its_timeout',
    execution=horsies.Execution.SHARED,
    timeout=timedelta(seconds=1),
    retention=horsies.Retention.days(7),
)
def thread_past_its_timeout(attempt: horsies.Attempt, seconds: float) -> horsies.TaskResult[int]:
    _ = attempt
    time.sleep(seconds)
    return horsies.Ok(0)


@horsies.task(
    'ig_thread_neighbour',
    execution=horsies.Execution.SHARED,
    timeout=timedelta(seconds=300),
    retention=horsies.Retention.days(7),
)
def thread_neighbour(attempt: horsies.Attempt, seconds: float) -> horsies.TaskResult[int]:
    _ = attempt
    time.sleep(seconds)
    return horsies.Ok(0)


DRAIN_DEFS = horsies.Definitions(tasks=(thread_past_its_timeout, thread_neighbour))
"""A thread run that stays past its timeout, and a neighbour that keeps its child process open."""

DRAIN_LIMIT = timedelta(seconds=60)
"""The `max_drain_time` of the drain app: above the about 30 s between two worker snapshots, so a snapshot is written
while the child process drains."""


def _build(
    name: str,
    *,
    isolated: int = 1,
    shared_async: int = 0,
    shared_thread: int = 0,
    cluster: horsies.Cluster | None = None,
    definitions: horsies.Definitions = IG_DEFS,
    telemetry: horsies.Telemetry | None = None,
    max_drain_time: timedelta = timedelta(seconds=5),
    **worker_kwargs: Any,
) -> horsies.AsyncHorsies:
    worker = horsies.Worker(
        name,
        shared_async=horsies.SharedAsyncProcesses(count=shared_async, seats_per_process=4, max_drain_time=max_drain_time)
        if shared_async
        else None,
        shared_thread=horsies.SharedThreadProcesses(count=shared_thread, seats_per_process=2, max_drain_time=max_drain_time)
        if shared_thread
        else None,
        isolated=horsies.IsolatedProcesses(count=isolated) if isolated else None,
        shutdown_wait_limit=timedelta(seconds=10),
        **worker_kwargs,
    )
    if cluster is not None:
        definitions = horsies.Definitions(tasks=definitions._tasks, workflows=definitions._workflows, cluster=cluster)  # pyright: ignore[reportPrivateUsage]  # SAFETY: the test pins a private name of the library; no public name exposes it
    created = horsies.AsyncHorsies.create(
        definitions,
        database=horsies.Database(url=environment.required_variable('DATABASE_URL')),
        worker=worker,
        telemetry=telemetry if telemetry is not None else horsies.Telemetry(),
    )
    assert isinstance(created, horsies.Ok), created
    return created.value


_SHORT_LEASE: dict[str, Any] = {  # SAFETY: the settings of `Worker` as keyword arguments, of different types
    'claim_lease': timedelta(seconds=3),
    'beat_interval': timedelta(seconds=1),
    'self_stop_after': timedelta(seconds=3),
    'liveness_margin': timedelta(seconds=1),
}


def __getattr__(name: str) -> Any:
    match name:
        case 'ig_one_child_app':
            return _build('ig-one', isolated=1)
        case 'ig_two_children_app':
            return _build('ig-two', isolated=2)
        case 'ig_cluster_cap_two_app':
            return _build('ig-cluster-two', isolated=2, cluster=horsies.Cluster(cluster_cap=horsies.Cap.at_most(2)))
        case 'ig_cluster_cap_one_app':
            return _build('ig-cluster-one', isolated=2, cluster=horsies.Cluster(cluster_cap=horsies.Cap.at_most(1)))
        case 'ig_short_lease_app':
            return _build('ig-lease', isolated=1, **_SHORT_LEASE)
        case 'ig_short_lease_prefetch_app':
            return _build('ig-lease-ahead', isolated=1, prefetch_buffer=1, **_SHORT_LEASE)
        case 'ig_all_seats_app':
            return _build('ig-seats', isolated=2, shared_async=1, shared_thread=1)
        case 'ig_shared_only_app':
            return _build('ig-shared-only', isolated=0, shared_async=1, definitions=SHARED_ONLY_DEFS, **_SHORT_LEASE)
        case 'ig_without_quick_app':
            port = environment.optional_variable('HORSIES_METRICS_PORT')
            telemetry = horsies.Telemetry(metrics=None if port is None else horsies.MetricsEndpoint(port=int(port)))
            return _build('ig-without-quick', isolated=1, definitions=WITHOUT_QUICK_DEFS, telemetry=telemetry)
        case 'ig_thread_drain_app':
            return _build(
                'ig-thread-drain', isolated=0, shared_thread=1, definitions=DRAIN_DEFS, max_drain_time=DRAIN_LIMIT
            )
        case 'ig_split_app':
            return _build('ig-split', isolated=1, shared_async=2, **_SHORT_LEASE)
        case 'ig_metrics_app':
            return _build(
                'ig-metrics',
                isolated=1,
                telemetry=horsies.Telemetry(
                    metrics=horsies.MetricsEndpoint(
                        port=int(environment.required_variable('HORSIES_METRICS_PORT')),
                        host=environment.variable_or('HORSIES_METRICS_HOST', 'localhost'),
                    )
                ),
                **_SHORT_LEASE,
            )
        case 'ig_collector_app':
            return _build(
                'ig-collector',
                isolated=1,
                telemetry=horsies.Telemetry(otlp_trace_endpoint=environment.required_variable('HORSIES_OTLP_ENDPOINT')),
            )
        case _:
            raise AttributeError(name)
