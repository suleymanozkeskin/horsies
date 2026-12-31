# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""A wide fan-in graph makes one run per node, and a task that no registry holds is refused at the send."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta

import psycopg
import pytest

import perennial

FAN_WIDTH = 40


@dataclass(frozen=True)
class Number:
    n: int


@dataclass(frozen=True)
class Numbers:
    values: tuple[int, ...]


@perennial.task(
    'wide_part',
    execution=perennial.Execution.SHARED,
    timeout=timedelta(seconds=10),
    cancel_grace=timedelta(seconds=1),
    retention=perennial.Retention.days(7),
)
async def _part(attempt: perennial.AsyncAttempt, value: Number) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(value.n)


@perennial.task(
    'wide_join',
    execution=perennial.Execution.SHARED,
    timeout=timedelta(seconds=10),
    cancel_grace=timedelta(seconds=1),
    retention=perennial.Retention.days(7),
)
async def _join(attempt: perennial.AsyncAttempt, value: Numbers) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(sum(value.values))


@perennial.graph(
    'wide_fan_in',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=5)),
    retention=perennial.Retention.days(7),
    check_inputs=(Number(n=3),),
)
def _wide_graph(g: perennial.GraphBuilder, count: Number) -> perennial.GraphEnd[int]:
    parts = [g.task(f'part_{i}', _part, Number(n=i)) for i in range(count.n)]
    join = g.task(
        'join',
        _join,
        Numbers(values=perennial.values_of(parts)),
        waits_for=perennial.AllOf(*parts),
    )
    return g.end(output=join, completes_when=perennial.AllOf(join))


@perennial.task(
    'never_registered',
    execution=perennial.Execution.SHARED,
    timeout=timedelta(seconds=10),
    cancel_grace=timedelta(seconds=1),
    retention=perennial.Retention.days(7),
)
async def _never_registered(attempt: perennial.AsyncAttempt, value: Number) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(value.n)


REGISTERED = perennial.Definitions(tasks=(_part, _join), workflows=(_wide_graph,))
WITH_UNREGISTERED = perennial.Definitions(tasks=(_part, _join, _never_registered), workflows=(_wide_graph,))


async def _count_task_runs(db_url: str) -> int:
    async with await psycopg.AsyncConnection.connect(db_url) as conn:
        cursor = await conn.execute('SELECT count(*) FROM perennial.perennial_task_runs')
        row = await cursor.fetchone()
        assert row is not None
        return int(row[0])


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_wide_fan_in_completes_and_makes_one_run_per_node_and_no_extra_run(db_url: str) -> None:
    created = await perennial.TestRuntime.create(REGISTERED, url=db_url)
    assert isinstance(created, perennial.Ok), created
    async with created.value as rt:
        started = await rt.app.start(_wide_graph, Number(n=FAN_WIDTH))
        assert isinstance(started, perennial.Started), started
        idle = await rt.run_until_idle(max_items=5_000)
        assert isinstance(idle, perennial.Ok), idle
        out = await rt.app.wait(started.run, max_wait=timedelta(seconds=5))
        runs = await _count_task_runs(db_url)
    assert out == perennial.Completed(sum(range(FAN_WIDTH)))
    assert runs == FAN_WIDTH + 1


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_task_that_no_registry_holds_is_refused_at_the_send_and_no_run_is_left_waiting(db_url: str) -> None:
    created = await perennial.TestRuntime.create(REGISTERED, url=db_url)
    assert isinstance(created, perennial.Ok), created
    async with created.value:
        other = perennial.AsyncPerennial.create(WITH_UNREGISTERED, database=perennial.Database(url=db_url))
        assert isinstance(other, perennial.Ok), other
        async with other.value as producer:
            sent = await producer.send(_never_registered, Number(n=1))
        runs = await _count_task_runs(db_url)
    assert isinstance(sent, perennial.NotSent), sent
    assert isinstance(sent.reason, perennial.DeployError), sent
    assert sent.reason.code is perennial.DeployCode.TASK_NOT_REGISTERED
    assert runs == 0
