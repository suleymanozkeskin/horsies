# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportPrivateUsage=false
"""Values that pass between graph nodes on the test runtime: one source, two sources, a source and the graph input,
two hops, and a nested record. Each task computes on what it receives, so a wrong or missing hop gives a wrong value."""

from __future__ import annotations

from dataclasses import dataclass

import pytest

import perennial
from tests.task_support import WEEK, shared_graph, shared_task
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


@shared_task('ss1_df_const', retention=WEEK)
async def _const(attempt: perennial.AsyncAttempt, value: Num) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(value.n)


@shared_task('ss1_df_double', retention=WEEK)
async def _double(attempt: perennial.AsyncAttempt, value: Num) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(value.n * 2)


@shared_task('ss1_df_sum_two', retention=WEEK)
async def _sum_two(attempt: perennial.AsyncAttempt, value: Pair) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(value.left + value.right)


@shared_task('ss1_df_sources', retention=WEEK)
async def _sources(attempt: perennial.AsyncAttempt, value: Sources) -> perennial.TaskResult[Sources]:
    _ = attempt
    return perennial.Ok(value)


@shared_task('ss1_df_make_record', retention=WEEK)
async def _make_record(attempt: perennial.AsyncAttempt, value: Num) -> perennial.TaskResult[Record]:
    _ = attempt
    return perennial.Ok(Record(key='test_value', count=value.n, nested=Inner(flag=True, depth=2), items=(1, 2, 3)))


@shared_task('ss1_df_receive_record', retention=WEEK)
async def _receive_record(attempt: perennial.AsyncAttempt, value: Carried) -> perennial.TaskResult[Seen]:
    _ = attempt
    record = value.record
    return perennial.Ok(
        Seen(
            key=record.key,
            count=record.count,
            flag=record.nested.flag,
            depth=record.nested.depth,
            items=record.items,
            nested_is_inner=isinstance(record.nested, Inner),  # pyright: ignore[reportUnnecessaryIsInstance]  # SAFETY: the checker sees the isinstance as always true; the test records the class that the decoder gave
        )
    )


@shared_graph('ss1_df_one_source', check_input=Num(n=5), retention=WEEK)
def _one_source(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    first = g.task('first', _const, data)
    doubled = g.task('doubled', _double, Num(n=first.value()), waits_for=perennial.AllOf(first))
    return g.end(output=doubled, completes_when=perennial.AllOf(doubled))


@shared_graph('ss1_df_two_sources', check_input=Num(n=1), retention=WEEK)
def _two_sources(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    left = g.task('left', _const, Num(n=data.n * 10))
    right = g.task('right', _const, Num(n=data.n * 20))
    total = g.task(
        'total', _sum_two, Pair(left=left.value(), right=right.value()), waits_for=perennial.AllOf(left, right)
    )
    return g.end(output=total, completes_when=perennial.AllOf(total))


@shared_graph('ss1_df_node_other_node_and_input', check_input=Seed(first=1, other=1, offset=1), retention=WEEK)
def _node_other_node_and_input(g: perennial.GraphBuilder, data: Seed) -> perennial.GraphEnd[Sources]:
    first = g.task('first', _const, Num(n=data.first))
    doubled = g.task('doubled', _double, Num(n=first.value()), waits_for=perennial.AllOf(first))
    other = g.task('other', _const, Num(n=data.other))
    reader = g.task(
        'reader',
        _sources,
        Sources(from_node=doubled.value(), from_other_node=other.value(), from_input=data.offset),
        waits_for=perennial.AllOf(doubled, other),
    )
    return g.end(output=reader, completes_when=perennial.AllOf(reader))


@shared_graph('ss1_df_two_hops', check_input=Num(n=3), retention=WEEK)
def _two_hops(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    first = g.task('first', _const, data)
    second = g.task('second', _double, Num(n=first.value()), waits_for=perennial.AllOf(first))
    third = g.task('third', _double, Num(n=second.value()), waits_for=perennial.AllOf(second))
    return g.end(output=third, completes_when=perennial.AllOf(third))


@shared_graph('ss1_df_nested_record', check_input=Num(n=42), retention=WEEK)
def _nested_record(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[Seen]:
    made = g.task('made', _make_record, data)
    seen = g.task('seen', _receive_record, Carried(record=made.value()), waits_for=perennial.AllOf(made))
    return g.end(output=seen, completes_when=perennial.AllOf(seen))


@shared_graph('ss1_df_failed_source', check_input=Num(n=4), retention=WEEK)
def _failed_source(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    source = g.task('source', fail_task, data)
    later = g.task('later', _double, Num(n=source.value()), waits_for=perennial.AllOf(source))
    return g.end(output=later, completes_when=perennial.AllOf(later))


DEFINITIONS = perennial.Definitions(
    tasks=(_const, _double, _sum_two, _sources, _make_record, _receive_record, fail_task),
    workflows=(_one_source, _two_sources, _node_other_node_and_input, _two_hops, _nested_record, _failed_source),
)


async def _run[In, T](
    db_url: str, graph: perennial.Graph[In, T], value: In
) -> tuple[perennial.TestRuntime, perennial.GraphRunRef[In, T]]:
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
    assert first.outcome == perennial.Completed(5)
    assert doubled.outcome == perennial.Completed(10)
    assert end == perennial.Completed(10)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_later_node_computes_on_the_values_of_two_earlier_nodes(db_url: str) -> None:
    runtime, run = await _run(db_url, _two_sources, Num(n=1))
    async with runtime:
        end = await end_of(runtime, run)
        left = await node_of(runtime, run, 'left', _const)
        right = await node_of(runtime, run, 'right', _const)
    assert left.outcome == perennial.Completed(10)
    assert right.outcome == perennial.Completed(20)
    assert end == perennial.Completed(30)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_node_input_holds_a_computed_value_the_value_of_a_second_node_and_a_field_of_the_graph_input(
    db_url: str,
) -> None:
    runtime, run = await _run(db_url, _node_other_node_and_input, Seed(first=7, other=3, offset=100))
    async with runtime:
        end = await end_of(runtime, run)
    assert end == perennial.Completed(Sources(from_node=14, from_other_node=3, from_input=100))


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
        perennial.Completed(3),
        perennial.Completed(6),
        perennial.Completed(12),
    ]
    assert end == perennial.Completed(12)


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
    assert made.outcome == perennial.Completed(expected)
    assert end == perennial.Completed(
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
    assert isinstance(end, perennial.NotCompleted) and isinstance(end.reason, perennial.EndJoinNotMet), end
    assert state == perennial.RunEnded(perennial.RunEndKind.FAILED)
    assert is_failed_step(source.facts)
    assert source.outcome == FlowError(why='failed:4')
    assert isinstance(source.outcome, FlowError)
    assert is_skipped_step(later.facts)
    assert isinstance(later.outcome, perennial.NotCompleted) and isinstance(later.outcome.reason, perennial.NodeSkipped)
