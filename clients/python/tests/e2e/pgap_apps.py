# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Tasks, a graph and the worker app (`HORSIES_APP_LOCATOR` entry point) of the live test of a graph whose nodes mix
async bodies, thread bodies and isolated child-process bodies."""

from __future__ import annotations

import os
from dataclasses import dataclass
from datetime import timedelta
from typing import Any

import horsies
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


def _options(execution: horsies.Execution) -> dict[str, Any]:  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
    options: dict[str, Any] = {  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
        'execution': execution,
        'timeout': 20 * SECOND,
        'retry': horsies.Retry.none(),
        'retention': horsies.Retention.days(1),
    }
    if execution is horsies.Execution.ISOLATED:
        options['cancel_grace'] = SECOND
        options['on_stop_request'] = horsies.OnStopRequest.KILL_AFTER_GRACE
    return options


@horsies.task('pgap_mix_async_start', **_options(horsies.Execution.SHARED))
async def async_start(attempt: horsies.AsyncAttempt, seed: Seed) -> horsies.TaskResult[Tagged]:
    return horsies.Ok(Tagged(value=seed.n, process_ids=(os.getpid(),)))


@horsies.task('pgap_mix_thread_double', **_options(horsies.Execution.SHARED))
def thread_double(attempt: horsies.Attempt, carried: Carry) -> horsies.TaskResult[Tagged]:
    return horsies.Ok(Tagged(value=carried.tagged.value * 2, process_ids=(*carried.tagged.process_ids, os.getpid())))


@horsies.task('pgap_mix_isolated_add', **_options(horsies.Execution.ISOLATED))
def isolated_add(attempt: horsies.Attempt, carried: Carry) -> horsies.TaskResult[Tagged]:
    return horsies.Ok(Tagged(value=carried.tagged.value + 100, process_ids=(*carried.tagged.process_ids, os.getpid())))


@horsies.task('pgap_mix_async_join', **_options(horsies.Execution.SHARED))
async def async_join(attempt: horsies.AsyncAttempt, pair: Pair) -> horsies.TaskResult[int]:
    return horsies.Ok(pair.left.value * 1000 + pair.right.value)


@horsies.graph(
    'pgap_mix_graph',
    version=1,
    execution=horsies.Execution.SHARED,
    deadline=timedelta(minutes=5),
    retention=horsies.Retention.days(1),
    check_inputs=(Seed(n=1),),
)
def mix_graph(g: horsies.GraphBuilder, data: Seed) -> horsies.GraphEnd[int]:
    start = g.task('start', async_start, data)
    doubled = g.task('doubled', thread_double, Carry(tagged=start.value()), waits_for=horsies.AllOf(start))
    added = g.task('added', isolated_add, Carry(tagged=doubled.value()), waits_for=horsies.AllOf(doubled))
    joined = g.task(
        'joined',
        async_join,
        Pair(left=doubled.value(), right=added.value()),
        waits_for=horsies.AllOf(doubled, added),
    )
    return g.end(output=joined, completes_when=horsies.AllOf(joined))


DEFINITIONS = horsies.Definitions(
    tasks=(async_start, thread_double, isolated_add, async_join), workflows=(mix_graph,)
)


def _build() -> horsies.AsyncHorsies:
    worker = horsies.Worker(
        'pgap-worker',
        shared_async=horsies.SharedAsyncProcesses(count=1, seats_per_process=1, max_drain_time=5 * SECOND),
        shared_thread=horsies.SharedThreadProcesses(count=1, seats_per_process=2, max_drain_time=5 * SECOND),
        isolated=horsies.IsolatedProcesses(count=1),
        shutdown_wait_limit=10 * SECOND,
        workflows=horsies.WorkflowPolicy(wake_up_crash_limit=2),
    )
    created = horsies.AsyncHorsies.create(
        DEFINITIONS, database=horsies.Database(url=environment.required_variable('DATABASE_URL')), worker=worker
    )
    assert isinstance(created, horsies.Ok), created
    return created.value


def __getattr__(name: str) -> Any:
    match name:
        case 'pgap_app':
            return _build()
        case _:
            raise AttributeError(name)
