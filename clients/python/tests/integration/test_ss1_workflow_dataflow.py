# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportPrivateUsage=false
"""Values that pass between graph nodes on the test runtime: one source, two sources, a source and the graph input,
two hops, and a nested record. Each task computes on what it receives, so a wrong or missing hop gives a wrong value."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta
from typing import Any

import pytest

import horsies
from tests.flow_support import (
    FlowError,
    Num,
    end_of,
    fail_task,
    is_failed_step,
    is_skipped_step,
    node_of,
    open_runtime,
    run_idle,
    run_state_of,
    start_graph,
)


@dataclass(frozen=True)
class Pair:
    left: int
    right: int


@dataclass(frozen=True)
class Seed:
    first: int
    other: int
    offset: int


@dataclass(frozen=True)
class Sources:
    from_node: int
    from_other_node: int
    from_input: int


@dataclass(frozen=True)
class Inner:
    flag: bool
    depth: int


@dataclass(frozen=True)
class Record:
    key: str
    count: int
    nested: Inner
    items: tuple[int, ...]


@dataclass(frozen=True)
class Carried:
    record: Record


@dataclass(frozen=True)
class Seen:
    key: str
    count: int
    flag: bool
    depth: int
    items: tuple[int, ...]
    nested_is_inner: bool


def _shared(name: str) -> Any:
    return horsies.task(
        name,
        execution=horsies.Execution.SHARED,
        timeout=timedelta(seconds=10),
        cancel_grace=timedelta(seconds=1),
        retry=horsies.Retry.none(),
        retention=horsies.Retention.days(7),
    )


@_shared('ss1_df_const')
async def _const(attempt: horsies.AsyncAttempt, value: Num) -> horsies.TaskResult[int]:
    _ = attempt
    return horsies.Ok(value.n)


@_shared('ss1_df_double')
async def _double(attempt: horsies.AsyncAttempt, value: Num) -> horsies.TaskResult[int]:
    _ = attempt
    return horsies.Ok(value.n * 2)


@_shared('ss1_df_sum_two')
async def _sum_two(attempt: horsies.AsyncAttempt, value: Pair) -> horsies.TaskResult[int]:
    _ = attempt
    return horsies.Ok(value.left + value.right)


@_shared('ss1_df_sources')
async def _sources(attempt: horsies.AsyncAttempt, value: Sources) -> horsies.TaskResult[Sources]:
    _ = attempt
    return horsies.Ok(value)


@_shared('ss1_df_make_record')
async def _make_record(attempt: horsies.AsyncAttempt, value: Num) -> horsies.TaskResult[Record]:
    _ = attempt
    return horsies.Ok(Record(key='test_value', count=value.n, nested=Inner(flag=True, depth=2), items=(1, 2, 3)))


@_shared('ss1_df_receive_record')
async def _receive_record(attempt: horsies.AsyncAttempt, value: Carried) -> horsies.TaskResult[Seen]:
    _ = attempt
    record = value.record
    return horsies.Ok(
        Seen(
            key=record.key,
            count=record.count,
            flag=record.nested.flag,
            depth=record.nested.depth,
            items=record.items,
            nested_is_inner=isinstance(record.nested, Inner),  # pyright: ignore[reportUnnecessaryIsInstance]  # SAFETY: the checker sees the isinstance as always true; the test records the class that the decoder gave
        )
    )


def _graph(name: str, checks: tuple[Any, ...]) -> Any:
    return horsies.graph(
        name,
        version=1,
        execution=horsies.Execution.SHARED,
        deadline=timedelta(minutes=30),
        retention=horsies.Retention.days(7),
        check_inputs=checks,
    )


@_graph('ss1_df_one_source', (Num(n=5),))
def _one_source(g: horsies.GraphBuilder, data: Num) -> horsies.GraphEnd[int]:
    first = g.task('first', _const, data)
    doubled = g.task('doubled', _double, Num(n=first.value()), waits_for=horsies.AllOf(first))
    return g.end(output=doubled, completes_when=horsies.AllOf(doubled))


@_graph('ss1_df_two_sources', (Num(n=1),))
def _two_sources(g: horsies.GraphBuilder, data: Num) -> horsies.GraphEnd[int]:
    left = g.task('left', _const, Num(n=data.n * 10))
    right = g.task('right', _const, Num(n=data.n * 20))
    total = g.task(
        'total', _sum_two, Pair(left=left.value(), right=right.value()), waits_for=horsies.AllOf(left, right)
    )
    return g.end(output=total, completes_when=horsies.AllOf(total))


@_graph('ss1_df_node_other_node_and_input', (Seed(first=1, other=1, offset=1),))
def _node_other_node_and_input(g: horsies.GraphBuilder, data: Seed) -> horsies.GraphEnd[Sources]:
    first = g.task('first', _const, Num(n=data.first))
    doubled = g.task('doubled', _double, Num(n=first.value()), waits_for=horsies.AllOf(first))
    other = g.task('other', _const, Num(n=data.other))
    reader = g.task(
        'reader',
        _sources,
        Sources(from_node=doubled.value(), from_other_node=other.value(), from_input=data.offset),
        waits_for=horsies.AllOf(doubled, other),
    )
    return g.end(output=reader, completes_when=horsies.AllOf(reader))


@_graph('ss1_df_two_hops', (Num(n=3),))
def _two_hops(g: horsies.GraphBuilder, data: Num) -> horsies.GraphEnd[int]:
    first = g.task('first', _const, data)
    second = g.task('second', _double, Num(n=first.value()), waits_for=horsies.AllOf(first))
    third = g.task('third', _double, Num(n=second.value()), waits_for=horsies.AllOf(second))
    return g.end(output=third, completes_when=horsies.AllOf(third))


@_graph('ss1_df_nested_record', (Num(n=42),))
def _nested_record(g: horsies.GraphBuilder, data: Num) -> horsies.GraphEnd[Seen]:
    made = g.task('made', _make_record, data)
    seen = g.task('seen', _receive_record, Carried(record=made.value()), waits_for=horsies.AllOf(made))
    return g.end(output=seen, completes_when=horsies.AllOf(seen))


@_graph('ss1_df_failed_source', (Num(n=4),))
def _failed_source(g: horsies.GraphBuilder, data: Num) -> horsies.GraphEnd[int]:
    source = g.task('source', fail_task, data)
    later = g.task('later', _double, Num(n=source.value()), waits_for=horsies.AllOf(source))
    return g.end(output=later, completes_when=horsies.AllOf(later))


DEFINITIONS = horsies.Definitions(
    tasks=(_const, _double, _sum_two, _sources, _make_record, _receive_record, fail_task),
    workflows=(_one_source, _two_sources, _node_other_node_and_input, _two_hops, _nested_record, _failed_source),
)


async def _run(db_url: str, graph: Any, value: Any) -> tuple[horsies.TestRuntime, Any]:
    runtime = await open_runtime(DEFINITIONS, db_url)
    run = await start_graph(runtime, graph, value)
    await run_idle(runtime)
    return runtime, run


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_later_node_computes_on_the_value_of_one_earlier_node(db_url: str) -> None:
    runtime, run = await _run(db_url, _one_source, Num(n=5))
    async with runtime:
        end = await end_of(runtime, run)
        first = await node_of(runtime, run, 'first', _const)
        doubled = await node_of(runtime, run, 'doubled', _double)
    assert first.outcome == horsies.Completed(5)
    assert doubled.outcome == horsies.Completed(10)
    assert end == horsies.Completed(10)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_later_node_computes_on_the_values_of_two_earlier_nodes(db_url: str) -> None:
    runtime, run = await _run(db_url, _two_sources, Num(n=1))
    async with runtime:
        end = await end_of(runtime, run)
        left = await node_of(runtime, run, 'left', _const)
        right = await node_of(runtime, run, 'right', _const)
    assert left.outcome == horsies.Completed(10)
    assert right.outcome == horsies.Completed(20)
    assert end == horsies.Completed(30)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_node_input_holds_a_computed_value_the_value_of_a_second_node_and_a_field_of_the_graph_input(
    db_url: str,
) -> None:
    runtime, run = await _run(db_url, _node_other_node_and_input, Seed(first=7, other=3, offset=100))
    async with runtime:
        end = await end_of(runtime, run)
    assert end == horsies.Completed(Sources(from_node=14, from_other_node=3, from_input=100))


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_value_that_passes_through_two_nodes_is_computed_at_each_hop(db_url: str) -> None:
    runtime, run = await _run(db_url, _two_hops, Num(n=3))
    async with runtime:
        end = await end_of(runtime, run)
        first = await node_of(runtime, run, 'first', _const)
        second = await node_of(runtime, run, 'second', _double)
        third = await node_of(runtime, run, 'third', _double)
    assert [first.outcome, second.outcome, third.outcome] == [
        horsies.Completed(3),
        horsies.Completed(6),
        horsies.Completed(12),
    ]
    assert end == horsies.Completed(12)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_nested_record_made_by_one_node_arrives_at_the_next_node_with_every_field_and_its_own_types(
    db_url: str,
) -> None:
    runtime, run = await _run(db_url, _nested_record, Num(n=42))
    async with runtime:
        end = await end_of(runtime, run)
        made = await node_of(runtime, run, 'made', _make_record)
    expected = Record(key='test_value', count=42, nested=Inner(flag=True, depth=2), items=(1, 2, 3))
    assert made.outcome == horsies.Completed(expected)
    assert end == horsies.Completed(
        Seen(key='test_value', count=42, flag=True, depth=2, items=(1, 2, 3), nested_is_inner=True)
    )


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_node_that_needs_the_value_of_a_failed_node_is_skipped_the_graph_fails_and_the_error_of_the_node_is_read(
    db_url: str,
) -> None:
    runtime, run = await _run(db_url, _failed_source, Num(n=4))
    async with runtime:
        end = await end_of(runtime, run)
        state = await run_state_of(runtime, run)
        source = await node_of(runtime, run, 'source', fail_task)
        later = await node_of(runtime, run, 'later', _double)
    assert isinstance(end, horsies.NotCompleted) and isinstance(end.reason, horsies.EndJoinNotMet), end
    assert state == horsies.RunEnded(horsies.RunEndKind.FAILED)
    assert is_failed_step(source.facts)
    assert source.outcome == FlowError(why='failed:4')
    assert isinstance(source.outcome, FlowError)
    assert is_skipped_step(later.facts)
    assert isinstance(later.outcome, horsies.NotCompleted) and isinstance(later.outcome.reason, horsies.NodeSkipped)
