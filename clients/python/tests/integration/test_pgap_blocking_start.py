# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportPrivateUsage=false
"""The blocking start of a graph gives the outcome of the async start for each answer of the core: a new start, the
repeat of a keyed start, and a refused start that writes nothing."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import timedelta
from typing import Any

import pytest

import horsies
from tests.flow_support import Num, open_runtime, ok_task, table_count


@dataclass(frozen=True)
class Plan:
    n: int


@horsies.graph(
    'pgap_bs_graph',
    version=1,
    execution=horsies.Execution.SHARED,
    deadline=timedelta(minutes=30),
    retention=horsies.Retention.days(7),
    check_inputs=(Plan(n=1),),
)
def _graph(g: horsies.GraphBuilder, data: Plan) -> horsies.GraphEnd[int]:
    only = g.task('only', ok_task, Num(n=data.n))
    return g.end(output=only, completes_when=horsies.AllOf(only))


DEFINITIONS = horsies.Definitions(tasks=(ok_task,), workflows=(_graph,))


def _blocking_app(db_url: str) -> horsies.Horsies:
    created = horsies.Horsies.create(DEFINITIONS, database=horsies.Database(url=db_url))
    assert isinstance(created, horsies.Ok), created
    return created.value


@pytest.mark.integration
@pytest.mark.asyncio
async def test_the_blocking_start_gives_started_and_the_run_reads_to_its_end_like_an_async_start(db_url: str) -> None:
    runtime = await open_runtime(DEFINITIONS, db_url)
    async with runtime:
        blocking = _blocking_app(db_url)
        started_async = await runtime.app.start(_graph, Plan(n=1))
        started_blocking = await asyncio.to_thread(blocking.start, _graph, Plan(n=2))
        await asyncio.to_thread(blocking.close)
        assert isinstance(started_async, horsies.Started), started_async
        assert isinstance(started_blocking, horsies.Started), started_blocking
        await runtime.run_until_idle(max_steps=5_000)
        ended_async = await runtime.app.wait(started_async.run, max_wait=timedelta(seconds=5))
        ended_blocking = await runtime.app.wait(started_blocking.run, max_wait=timedelta(seconds=5))
    assert type(started_blocking) is type(started_async)
    assert started_blocking.already_started is started_async.already_started is False
    assert (ended_async, ended_blocking) == (horsies.Completed(1), horsies.Completed(2))


@pytest.mark.integration
@pytest.mark.asyncio
async def test_the_blocking_keyed_start_repeats_as_the_async_keyed_start_repeats_and_names_the_first_run(db_url: str) -> None:
    runtime = await open_runtime(DEFINITIONS, db_url)
    async with runtime:
        blocking = _blocking_app(db_url)
        key = horsies.Once.forever('pgap-blocking-key')
        first = await asyncio.to_thread(blocking.start_keyed, _graph, Plan(n=1), key=key)
        repeat_blocking = await asyncio.to_thread(blocking.start_keyed, _graph, Plan(n=1), key=key)
        repeat_async = await runtime.app.start_keyed(_graph, Plan(n=1), key=key)
        runs = await table_count(db_url, 'horsies_workflow_runs')
        await asyncio.to_thread(blocking.close)
    assert isinstance(first, horsies.Started) and first.already_started is False, first
    for repeat in (repeat_blocking, repeat_async):
        assert isinstance(repeat, horsies.Started), repeat
        assert repeat.already_started is True
        assert repeat.run.id == first.run.id
    assert runs == 1


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_start_with_an_input_that_the_wire_cannot_hold_is_refused_in_both_forms_alike_and_writes_nothing(
    db_url: str,
) -> None:
    runtime = await open_runtime(DEFINITIONS, db_url)
    async with runtime:
        blocking = _blocking_app(db_url)
        before = await table_count(db_url, 'horsies_workflow_runs')
        refused_async: Any = await runtime.app.start(_graph, Plan(n=float('nan')))  # type: ignore[arg-type]  # SAFETY: the input holds a value that the wire refuses on purpose: the test sends it to see the refusal
        refused_blocking: Any = await asyncio.to_thread(blocking.start, _graph, Plan(n=float('nan')))  # type: ignore[arg-type]  # SAFETY: the input holds a value that the wire refuses on purpose: the test sends it to see the refusal
        after = await table_count(db_url, 'horsies_workflow_runs')
        await asyncio.to_thread(blocking.close)
    for refused in (refused_async, refused_blocking):
        assert isinstance(refused, horsies.NotStarted) and isinstance(refused.reason, horsies.InvalidCall), refused
        assert refused.reason.code is horsies.InvalidCallCode.INPUT_REFUSED, refused
    assert refused_blocking == refused_async
    assert before == after
