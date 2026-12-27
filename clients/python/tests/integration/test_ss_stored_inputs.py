# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportPrivateUsage=false
"""The input that a run stores and that its task reads: an input field that the stored input lacks, the input of
each node of a graph and of a child graph, nodes that read one source twice or not at all, a quorum of one, an
absolute deadline of a node, and the retention of a run."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any

import psycopg
import pydantic
import pytest

import perennial

import perennial.sets
from tests.flow_support import (
    FlowError,
    Num,
    end_of,
    node_of,
    open_runtime,
    run_idle,
    start_graph,
    table_count,
    task_run_id_of_step,
)
from tests.json_support import JsonValue, parse_json
from tests.ss_support import uuid_of
from tests.task_support import WEEK, shared_graph, shared_task


@dataclass(frozen=True)
class Kw:
    value: int
    note: str = 'default note'
    extras: list[int] = field(default_factory=lambda: [10, 20])


@dataclass(frozen=True)
class Pair:
    left: int
    right: int


@dataclass(frozen=True)
class OutcomeOf:
    first: perennial.sets.NodeOutcome[int, FlowError]


class Plan(pydantic.BaseModel):
    title: str
    steps: list[int]
    meta: dict[str, int]


FAR_DEADLINE = datetime(2099, 1, 1, tzinfo=timezone.utc)


@shared_task('ss4_kw', retention=WEEK)
async def _kw(attempt: perennial.AsyncAttempt, value: Kw) -> perennial.TaskResult[Kw]:
    _ = attempt
    return perennial.Ok(value)


@shared_task('ss4_const', retention=WEEK)
async def _const(attempt: perennial.AsyncAttempt, value: Num) -> perennial.TaskResult[int, FlowError]:
    _ = attempt
    return perennial.Ok(value.n)


@shared_task('ss4_pair', retention=WEEK)
async def _pair(attempt: perennial.AsyncAttempt, value: Pair) -> perennial.TaskResult[Pair]:
    _ = attempt
    return perennial.Ok(value)


@shared_task('ss4_plan', retention=WEEK)
async def _plan(attempt: perennial.AsyncAttempt, value: Plan) -> perennial.TaskResult[Plan]:
    _ = attempt
    return perennial.Ok(value)


@shared_task('ss4_plus_five', retention=WEEK)
async def _plus_five(attempt: perennial.AsyncAttempt, value: OutcomeOf) -> perennial.TaskResult[int, FlowError]:
    _ = attempt
    match value.first:
        case perennial.Completed(n):
            return perennial.Ok(n + 5)
        case _:
            return perennial.Ok(-1)


@shared_task('ss4_retention_3', retention=perennial.Retention.days(3))
async def _retention_3(attempt: perennial.AsyncAttempt, value: Num) -> perennial.TaskResult[int, FlowError]:
    _ = attempt
    return perennial.Ok(value.n)


@shared_task('ss4_retention_forever', retention=perennial.Retention.forever())
async def _retention_forever(attempt: perennial.AsyncAttempt, value: Num) -> perennial.TaskResult[int, FlowError]:
    _ = attempt
    return perennial.Ok(value.n)


@shared_graph('ss4_same_source_twice', check_input=Num(n=1), deadline=timedelta(hours=3), retention=WEEK)
def _same_source_twice(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[Pair]:
    first = g.task('first', _const, data)
    both = g.task('both', _pair, Pair(left=first.value(), right=first.value()), waits_for=perennial.AllOf(first))
    return g.end(output=both, completes_when=perennial.AllOf(both))


@shared_graph('ss4_static_input_only', check_input=Num(n=1), deadline=timedelta(hours=3), retention=WEEK)
def _static_input_only(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    only = g.task('only', _const, Num(n=data.n + 1))
    return g.end(output=only, completes_when=perennial.AllOf(only))


@shared_graph('ss4_one_of_two_bound', check_input=Num(n=1), deadline=timedelta(hours=3), retention=WEEK)
def _one_of_two_bound(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    bound = g.task('bound', _const, Num(n=data.n * 10))
    unbound = g.task('unbound', _const, Num(n=data.n * 100))
    reader = g.task('reader', _const, Num(n=bound.value()), waits_for=perennial.AllOf(bound, unbound))
    return g.end(output=reader, completes_when=perennial.AllOf(reader))


@shared_graph('ss4_quorum_of_one', check_input=Num(n=1), deadline=timedelta(hours=3), retention=WEEK)
def _quorum_of_one(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    early = g.task('early', _const, data)
    pause = g.sleep('pause', timedelta(hours=1))
    late = g.task('late', _const, data, waits_for=perennial.AllOf(pause))
    gate = g.task(
        'gate', _plus_five, OutcomeOf(first=early.outcome()), waits_for=perennial.QuorumOf(1, early, late)
    )
    return g.end(output=gate, completes_when=perennial.AllOf(gate, late))


@shared_graph('ss4_child_with_nodes', check_input=Plan(title='t', steps=[1], meta={'a': 1}), deadline=timedelta(hours=3), retention=WEEK)
def _child_with_nodes(g: perennial.GraphBuilder, data: Plan) -> perennial.GraphEnd[Plan]:
    node = g.task('echo', _plan, data)
    return g.end(output=node, completes_when=perennial.AllOf(node))


@shared_graph('ss4_parent_with_static_inputs', check_input=Num(n=1), deadline=timedelta(hours=3), retention=WEEK)
def _parent_with_static_inputs(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[Plan]:
    root = g.task('root', _const, Num(n=data.n + 7))
    plan = Plan(title='release', steps=[data.n, 2, 3], meta={'n': data.n, 'k': 5})
    child = g.child('child', _child_with_nodes, plan)
    return g.end(output=child, completes_when=perennial.AllOf(root, child))


@shared_graph('ss4_deadline_on_a_node', check_input=Num(n=1), deadline=timedelta(hours=3), retention=WEEK)
def _deadline_on_a_node(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    only = g.task('only', _const, data, start_by=perennial.FirstAttempt(FAR_DEADLINE))
    return g.end(output=only, completes_when=perennial.AllOf(only))


DEFINITIONS = perennial.Definitions(
    tasks=(_kw, _const, _pair, _plan, _plus_five, _retention_3, _retention_forever),
    workflows=(
        _same_source_twice,
        _static_input_only,
        _one_of_two_bound,
        _quorum_of_one,
        _child_with_nodes,
        _parent_with_static_inputs,
        _deadline_on_a_node,
    ),
)


async def _open(db_url: str) -> perennial.TestRuntime:
    return await open_runtime(DEFINITIONS, db_url)


def _task_ref_of[In, T, E](step: perennial.StepState[T, E], definition: perennial.Task[In, T, E]) -> perennial.TaskRunRef[In, T, E]:
    assert isinstance(step.facts, perennial.StepEnded | perennial.StepOpen), step.facts
    assert isinstance(step.facts.run, perennial.StepHasRun), step.facts
    assert isinstance(step.facts.run.run_id, perennial.TaskRunId), step.facts
    return definition.ref(step.facts.run.run_id)


async def _stored_input_text(runtime: perennial.TestRuntime, ref: perennial.AnyRunRef) -> JsonValue:
    """The stored input of a run, as the JSON that it holds (the ref is made from an id: values stay encoded)."""
    found = await runtime.app.input(ref)
    assert isinstance(found, perennial.Found), found
    assert isinstance(found.value, perennial.EncodedValue), found
    return parse_json(found.value.text)


async def _set_stored_input(db_url: str, run: perennial.AnyTaskRunRef, input_json: str) -> None:
    """Replaces the stored input of one task run in the test database (the stored form is `\\x00` and the JSON)."""
    async with await psycopg.AsyncConnection.connect(db_url, autocommit=True) as conn:
        await conn.execute(
            'UPDATE perennial.perennial_task_runs SET input = %s WHERE id = %s',
            (b'\x00' + input_json.encode(), uuid_of(run)),
        )


# --- an input field that the stored input lacks ----------------------------------------------------------------


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_stored_input_that_lacks_a_field_with_a_default_gives_the_task_that_default_and_a_stored_field_replaces_it(
    db_url: str,
) -> None:
    runtime = await _open(db_url)
    async with runtime:
        assert isinstance(await runtime.app.queues.pause('default', reason='hold'), perennial.Applied)
        lacking = await runtime.app.send(_kw, Kw(value=4, note='caller note', extras=[1]))
        supplied = await runtime.app.send(_kw, Kw(value=5, note='caller note', extras=[1, 2]))
        assert isinstance(lacking, perennial.Sent) and isinstance(supplied, perennial.Sent)
        await _set_stored_input(db_url, lacking.run, '{"value":4}')
        assert isinstance(await runtime.app.queues.resume('default', reason='go'), perennial.Applied)
        await run_idle(runtime)
        lacking_end = await runtime.app.wait(lacking.run, max_wait=timedelta(seconds=5))
        supplied_end = await runtime.app.wait(supplied.run, max_wait=timedelta(seconds=5))
    assert lacking_end == perennial.Completed(Kw(value=4, note='default note', extras=[10, 20]))
    assert supplied_end == perennial.Completed(Kw(value=5, note='caller note', extras=[1, 2]))


# --- the input of each node ------------------------------------------------------------------------------------


@pytest.mark.integration
@pytest.mark.asyncio
async def test_two_input_fields_bound_to_the_value_of_one_node_both_hold_that_value(db_url: str) -> None:
    runtime = await _open(db_url)
    async with runtime:
        run = await start_graph(runtime, _same_source_twice, Num(n=21))
        await run_idle(runtime)
        end = await end_of(runtime, run)
        both = await node_of(runtime, run, 'both', _pair)
        stored = await _stored_input_text(runtime, perennial.TaskRunRef.of_id(task_run_id_of_step(both.facts)))
    assert end == perennial.Completed(Pair(left=21, right=21))
    assert stored == {'left': 21, 'right': 21}


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_node_with_no_bound_field_stores_only_its_own_input_and_the_task_read_it(db_url: str) -> None:
    runtime = await _open(db_url)
    async with runtime:
        run = await start_graph(runtime, _static_input_only, Num(n=9))
        await run_idle(runtime)
        end = await end_of(runtime, run)
        only = await node_of(runtime, run, 'only', _const)
        typed = await runtime.app.input(_task_ref_of(only, _const))
    assert end == perennial.Completed(10)
    assert typed == perennial.Found(Num(n=10))


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_node_that_waits_for_two_nodes_and_binds_the_value_of_one_stores_that_field_only(db_url: str) -> None:
    runtime = await _open(db_url)
    async with runtime:
        run = await start_graph(runtime, _one_of_two_bound, Num(n=2))
        await run_idle(runtime)
        end = await end_of(runtime, run)
        reader = await node_of(runtime, run, 'reader', _const)
        stored = await _stored_input_text(runtime, perennial.TaskRunRef.of_id(task_run_id_of_step(reader.facts)))
    assert end == perennial.Completed(20)
    assert stored == {'n': 20}


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_node_that_starts_at_a_quorum_of_one_reads_the_completed_outcome_of_the_member_that_ended_and_computes_on_it(
    db_url: str,
) -> None:
    runtime = await _open(db_url)
    async with runtime:
        run = await start_graph(runtime, _quorum_of_one, Num(n=37))
        await run_idle(runtime)
        gate = await node_of(runtime, run, 'gate', _plus_five)
        late = await node_of(runtime, run, 'late', _const)
        assert isinstance(late.facts, perennial.StepOpen), late.facts
        await runtime.clock.advance(timedelta(hours=2))
        await run_idle(runtime)
        end = await end_of(runtime, run)
    assert gate.outcome == perennial.Completed(42)
    assert end == perennial.Completed(42)


# --- the input of a child graph and of its nodes ---------------------------------------------------------------


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_root_node_a_child_graph_and_a_node_of_that_child_each_store_the_input_that_they_were_given(
    db_url: str,
) -> None:
    runtime = await _open(db_url)
    async with runtime:
        run = await start_graph(runtime, _parent_with_static_inputs, Num(n=3))
        await run_idle(runtime)
        end = await end_of(runtime, run)
        root = await node_of(runtime, run, 'root', _const)
        child_step = await node_of(runtime, run, 'child', _child_with_nodes)
        assert isinstance(child_step.facts, perennial.StepEnded) and isinstance(child_step.facts.run, perennial.StepHasRun)
        assert isinstance(child_step.facts.run.run_id, perennial.WorkflowRunId)
        child_ref = _child_with_nodes.ref(child_step.facts.run.run_id)
        child_node = await node_of(runtime, child_ref, 'echo', _plan)
        root_input = await runtime.app.input(_task_ref_of(root, _const))
        child_input = await runtime.app.input(child_ref)
        node_input = await runtime.app.input(_task_ref_of(child_node, _plan))
        raw_child_input = await _stored_input_text(runtime, perennial.GraphRunRef.of_id(child_step.facts.run.run_id))
    expected = Plan(title='release', steps=[3, 2, 3], meta={'n': 3, 'k': 5})
    assert root_input == perennial.Found(Num(n=10))
    assert child_input == perennial.Found(expected)
    assert node_input == perennial.Found(expected)
    assert raw_child_input == {'title': 'release', 'steps': [3, 2, 3], 'meta': {'n': 3, 'k': 5}}
    assert end == perennial.Completed(expected)


# --- the deadline of a node, the retention of a task -----------------------------------------------------------


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_node_with_a_deadline_at_a_future_time_stores_that_time_on_its_task_run(db_url: str) -> None:
    runtime = await _open(db_url)
    async with runtime:
        run = await start_graph(runtime, _deadline_on_a_node, Num(n=1))
        await run_idle(runtime)
        step = await node_of(runtime, run, 'only', _const)
        state = await runtime.app.state(perennial.TaskRunRef.of_id(task_run_id_of_step(step.facts)))
        end = await end_of(runtime, run)
    assert isinstance(state, perennial.Found), state
    assert state.value.start_by == FAR_DEADLINE
    assert end == perennial.Completed(1)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_send_that_names_no_retention_stores_the_retention_of_its_task_for_a_period_and_for_forever(
    db_url: str,
) -> None:
    runtime = await _open(db_url)
    async with runtime:
        three = await runtime.app.send(_retention_3, Num(n=1))
        forever = await runtime.app.send(_retention_forever, Num(n=2))
        seven = await runtime.app.send(_const, Num(n=3))
        assert isinstance(three, perennial.Sent) and isinstance(forever, perennial.Sent) and isinstance(seven, perennial.Sent)
        async with await psycopg.AsyncConnection.connect(db_url) as conn:
            rows: dict[str, tuple[Any, ...]] = {}  # SAFETY: a row of the query: the kind and the period days of a run, by task name
            for name, sent in (('three', three), ('forever', forever), ('seven', seven)):
                cursor = await conn.execute(
                    'SELECT c.kind, c.period_days FROM perennial.perennial_task_runs r '
                    'JOIN perennial.perennial_retention_classes c USING (retention_class_id) WHERE r.id = %s',
                    (uuid_of(sent.run),),
                )
                row = await cursor.fetchone()
                assert row is not None, name
                rows[name] = tuple(row)
    assert rows == {'three': (1, 3), 'forever': (2, None), 'seven': (1, 7)}


# --- a stored result that cannot be read ----------------------------------------------------------------------


async def _complete_and_replace_the_stored_result(
    runtime: perennial.TestRuntime, db_url: str, stored: bytes
) -> perennial.TaskRunRef[Num, int, FlowError]:
    sent = await runtime.app.send(_const, Num(n=5))
    assert isinstance(sent, perennial.Sent), sent
    await run_idle(runtime)
    async with await psycopg.AsyncConnection.connect(db_url, autocommit=True) as conn:
        await conn.execute(
            'UPDATE perennial.perennial_task_run_ends SET result = %s WHERE task_run_id = %s', (stored, uuid_of(sent.run))
        )
    return sent.run


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize(
    'stored',
    [pytest.param(b'\x07123', id='unknown-codec-header'), pytest.param(b'', id='no-bytes')],
)
async def test_a_stored_result_with_a_codec_header_that_is_not_known_is_a_deploy_error_that_names_the_header(
    db_url: str, stored: bytes
) -> None:
    runtime = await _open(db_url)
    async with runtime:
        run = await _complete_and_replace_the_stored_result(runtime, db_url, stored)
        end = await runtime.app.wait(run, max_wait=timedelta(seconds=2))
    assert isinstance(end, perennial.NotRead) and isinstance(end.reason, perennial.DeployError), end
    assert end.reason.code is perennial.DeployCode.VALUE_CODEC_REFUSED
    assert 'header' in end.reason.detail


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize(
    'stored',
    [pytest.param(b'\x00', id='empty-json-text'), pytest.param(b'\x00[1,', id='cut-json-text')],
)
async def test_a_stored_result_whose_json_text_is_empty_or_cut_is_answered_as_not_read_and_the_wait_does_not_raise(
    db_url: str, stored: bytes
) -> None:
    runtime = await _open(db_url)
    async with runtime:
        run = await _complete_and_replace_the_stored_result(runtime, db_url, stored)
        end = await runtime.app.wait(run, max_wait=timedelta(seconds=2))
    assert isinstance(end, perennial.NotRead), end


# --- the retention of a send -----------------------------------------------------------------------------------


async def _retention_of(db_url: str, run: perennial.AnyTaskRunRef) -> tuple[int, int | None]:
    async with await psycopg.AsyncConnection.connect(db_url) as conn:
        cursor = await conn.execute(
            'SELECT c.kind, c.period_days FROM perennial.perennial_task_runs r '
            'JOIN perennial.perennial_retention_classes c USING (retention_class_id) WHERE r.id = %s',
            (uuid_of(run),),
        )
        row = await cursor.fetchone()
    assert row is not None
    return int(row[0]), None if row[1] is None else int(row[1])


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_send_that_names_a_retention_that_a_task_registered_stores_it_for_the_immediate_and_for_the_delayed_send(
    db_url: str,
) -> None:
    runtime = await _open(db_url)
    async with runtime:
        immediate = await runtime.app.send(_const, Num(n=1), retention=perennial.Retention.days(3))
        delayed = await runtime.app.send(
            _const, Num(n=2), retention=perennial.Retention.forever(), delay=timedelta(minutes=5)
        )
        assert isinstance(immediate, perennial.Sent) and isinstance(delayed, perennial.Sent), (immediate, delayed)
        stored = (await _retention_of(db_url, immediate.run), await _retention_of(db_url, delayed.run))
    assert stored == ((1, 3), (2, None))


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_send_that_names_a_retention_that_no_task_registered_is_refused_as_a_deploy_error_and_writes_nothing(
    db_url: str,
) -> None:
    runtime = await _open(db_url)
    async with runtime:
        refused = await runtime.app.send(_const, Num(n=1), retention=perennial.Retention.days(9))
        delayed = await runtime.app.send(
            _const, Num(n=1), retention=perennial.Retention.days(9), delay=timedelta(minutes=5)
        )
        written = await table_count(db_url, 'perennial_task_runs')
    for outcome in (refused, delayed):
        assert isinstance(outcome, perennial.NotSent) and isinstance(outcome.reason, perennial.DeployError), outcome
        assert outcome.reason.code is perennial.DeployCode.RETENTION_CLASS_NOT_REGISTERED
    assert written == 0
