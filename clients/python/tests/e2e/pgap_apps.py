# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Tasks, a graph and the worker app (`PERENNIAL_APP_LOCATOR` entry point) of the live test of a graph whose nodes mix
async bodies, thread bodies and isolated child-process bodies."""

from __future__ import annotations

import os
from dataclasses import dataclass
from datetime import timedelta
from typing import Any

import perennial
from tests import environment

SECOND = timedelta(seconds=1)


@dataclass(frozen=True)
class Seed:
    n: int


@dataclass(frozen=True)
class Tagged:
    value: int
    process_ids: tuple[int, ...]


@dataclass(frozen=True)
class Carry:
    tagged: Tagged


@dataclass(frozen=True)
class Pair:
    left: Tagged
    right: Tagged


def _options(execution: perennial.Execution) -> dict[str, Any]:  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
    options: dict[str, Any] = {  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
        'execution': execution,
        'timeout': 20 * SECOND,
        'retry': perennial.Retry.none(),
        'retention': perennial.Retention.days(1),
    }
    if execution is perennial.Execution.ISOLATED:
        options['cancel_grace'] = SECOND
        options['on_stop_request'] = perennial.OnStopRequest.KILL_AFTER_GRACE
    return options


@perennial.task('pgap_mix_async_start', **_options(perennial.Execution.SHARED))
async def async_start(attempt: perennial.AsyncAttempt, seed: Seed) -> perennial.TaskResult[Tagged]:
    return perennial.Ok(Tagged(value=seed.n, process_ids=(os.getpid(),)))


@perennial.task('pgap_mix_thread_double', **_options(perennial.Execution.SHARED))
def thread_double(attempt: perennial.Attempt, carried: Carry) -> perennial.TaskResult[Tagged]:
    return perennial.Ok(Tagged(value=carried.tagged.value * 2, process_ids=(*carried.tagged.process_ids, os.getpid())))


@perennial.task('pgap_mix_isolated_add', **_options(perennial.Execution.ISOLATED))
def isolated_add(attempt: perennial.Attempt, carried: Carry) -> perennial.TaskResult[Tagged]:
    return perennial.Ok(Tagged(value=carried.tagged.value + 100, process_ids=(*carried.tagged.process_ids, os.getpid())))


@perennial.task('pgap_mix_async_join', **_options(perennial.Execution.SHARED))
async def async_join(attempt: perennial.AsyncAttempt, pair: Pair) -> perennial.TaskResult[int]:
    return perennial.Ok(pair.left.value * 1000 + pair.right.value)


@perennial.graph(
    'pgap_mix_graph',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=5)),
    retention=perennial.Retention.days(1),
    check_inputs=(Seed(n=1),),
)
def mix_graph(g: perennial.GraphBuilder, data: Seed) -> perennial.GraphEnd[int]:
    start = g.task('start', async_start, data)
    doubled = g.task('doubled', thread_double, Carry(tagged=start.value()), waits_for=perennial.AllOf(start))
    added = g.task('added', isolated_add, Carry(tagged=doubled.value()), waits_for=perennial.AllOf(doubled))
    joined = g.task(
        'joined',
        async_join,
        Pair(left=doubled.value(), right=added.value()),
        waits_for=perennial.AllOf(doubled, added),
    )
    return g.end(output=joined, completes_when=perennial.AllOf(joined))


DEFINITIONS = perennial.Definitions(
    tasks=(async_start, thread_double, isolated_add, async_join), workflows=(mix_graph,)
)


def _build() -> perennial.AsyncPerennial:
    worker = perennial.Worker(
        'pgap-worker',
        shared_async=perennial.SharedAsyncProcesses(count=1, seats_per_process=1, max_drain_time=5 * SECOND),
        shared_thread=perennial.SharedThreadProcesses(count=1, seats_per_process=2, max_drain_time=5 * SECOND),
        isolated=perennial.IsolatedProcesses(count=1),
        shutdown_wait_limit=10 * SECOND,
        workflows=perennial.WorkflowPolicy(wake_up_crash_limit=2),
    )
    created = perennial.AsyncPerennial.create(
        DEFINITIONS, database=perennial.Database(url=environment.required_variable('DATABASE_URL')), worker=worker
    )
    assert isinstance(created, perennial.Ok), created
    return created.value


def __getattr__(name: str) -> Any:
    match name:
        case 'pgap_app':
            return _build()
        case _:
            raise AttributeError(name)
