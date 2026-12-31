"""Unit tests for `@perennial.graph`, `GraphBuilder`, nested v2 `JoinTreeData`, dataflow bindings, and graph checks."""

from __future__ import annotations

import json
from dataclasses import dataclass
from collections.abc import Callable
from datetime import datetime, timedelta, timezone
from typing import Any, Literal, TypedDict, cast

import pytest

import perennial
import perennial._core as _core
from perennial.core import compile as compile_mod
from perennial import (
    AllOf,
    AnyOf,
    AsyncAttempt,
    AsyncWorkflowContext,
    CheckPassed,
    CheckProblemCode,
    FirstAttempt,
    Definitions,
    EndHook,
    Execution,
    GraphBuilder,
    GraphEnd,
    Err,
    InvalidConfig,
    Ok,
    PublishedValue,
    Queue,
    QuorumOf,
    Retention,
    Retry,
    RunEndHookInput,
    Signal,
    StepEndHookInput,
    TaskResult,
    WorkflowResult,
    outcomes_of,
    values_of,
)
from perennial.sets import NodeOutcome
from perennial._catalog.defaults import GRAPH_BLUEPRINT_DATA_VERSION
from perennial.core.bridge_dict import BridgeDict
from perennial.core.graph import GraphBuildState


def _build_graph_json[In, T](wf: perennial.Graph[In, T], inp: In) -> str:
    state = GraphBuildState()
    # SAFETY: the test runs the private `_builder` of the graph with a fresh build state to read the blueprint JSON; no public name does this
    end_obj = wf._builder(GraphBuilder(state), inp)  # pyright: ignore[reportPrivateUsage]
    return state.to_blueprint_json(end_obj)

_Q = Queue('g_main', priority=1)


class _TaskKeywords(TypedDict):
    execution: Literal[Execution.SHARED]
    queue: Queue
    cancel_grace: timedelta


class _WorkflowKeywords(TypedDict):
    execution: Literal[Execution.SHARED]
    queue: Queue


_EXEC = _TaskKeywords(execution=Execution.SHARED, queue=_Q, cancel_grace=timedelta(seconds=1))
_WF_EXEC = _WorkflowKeywords(execution=Execution.SHARED, queue=_Q)
_RET = Retention.days(7)
_PROG = PublishedValue('progress', int)


@dataclass(frozen=True)
class _StepIn:
    label: str
    value: int


@dataclass(frozen=True)
class _ListIn:
    items: tuple[int, ...]


@dataclass(frozen=True)
class _OutcomeListIn:
    outcomes: tuple[NodeOutcome[int, object], ...]


@perennial.signal('go_signal', buffer_limit=4)
@dataclass(frozen=True)
class _GoSignal(Signal):
    note: str


@perennial.task('g_step', **_EXEC, timeout=timedelta(seconds=10), retry=Retry.none(), retention=_RET)
async def _g_step(attempt: AsyncAttempt, data: _StepIn) -> TaskResult[int]:
    _ = attempt
    return Ok(data.value * 2)


@perennial.task('g_echo_int', **_EXEC, timeout=timedelta(seconds=10), retry=Retry.none(), retention=_RET)
async def _g_echo_int(attempt: AsyncAttempt, data: int) -> TaskResult[int]:
    _ = attempt
    return Ok(data)


@perennial.task('g_sum', **_EXEC, timeout=timedelta(seconds=10), retry=Retry.none(), retention=_RET)
async def _g_sum(attempt: AsyncAttempt, data: _ListIn) -> TaskResult[int]:
    _ = attempt
    return Ok(sum(data.items))


@perennial.task('g_collect', **_EXEC, timeout=timedelta(seconds=10), retry=Retry.none(), retention=_RET)
async def _g_collect(attempt: AsyncAttempt, data: _OutcomeListIn) -> TaskResult[int]:
    _ = attempt
    return Ok(len(data.outcomes))


@perennial.task('g_step_hook', **_EXEC, timeout=timedelta(seconds=10), retry=Retry.none(), retention=_RET)
async def _g_step_hook(attempt: AsyncAttempt, hook: StepEndHookInput[_StepIn, int, object]) -> TaskResult[None]:
    _ = (attempt, hook)
    return Ok(None)


@perennial.task('g_run_hook', **_EXEC, timeout=timedelta(seconds=10), retry=Retry.none(), retention=_RET)
async def _g_run_hook(attempt: AsyncAttempt, hook: RunEndHookInput[_StepIn, int, object]) -> TaskResult[None]:
    _ = (attempt, hook)
    return Ok(None)


@perennial.durable_function('g_child', version=1, **_WF_EXEC, deadline=perennial.RunDeadline.after(timedelta(minutes=5)), retention=_RET)
async def _g_child(ctx: AsyncWorkflowContext, data: _StepIn) -> WorkflowResult[int]:
    _ = ctx
    return Ok(data.value)


def _check_graph(
    wf: perennial.AnyWorkflow,
    *,
    extra_tasks: tuple[perennial.AnyTask, ...] = (),
    extra_wfs: tuple[perennial.AnyWorkflow, ...] = (),
) -> Ok[CheckPassed] | Err[InvalidConfig]:
    defs = Definitions(
        tasks=(_g_step, _g_sum, _g_collect, _g_step_hook, _g_run_hook, *extra_tasks),
        workflows=(_g_child, wf, *extra_wfs),
    )
    return perennial.check(defs)


def test_graph_v2_blueprint_passes_core_parser() -> None:
    """Linear task + child + sleep + signal_wait graph builds v2 JSON accepted by `parse_graph_blueprint_data`."""

    @perennial.graph(
        'g_full_v2',
        version=1,
        **_WF_EXEC,
        deadline=perennial.RunDeadline.after(timedelta(minutes=5)),
        retention=_RET,
        signals=(_GoSignal,),
        published=(_PROG,),
        check_inputs=(_StepIn(label='a', value=3),),
        end_hooks=(EndHook.task(_g_run_hook),),
    )
    def g_full(g: GraphBuilder, data: _StepIn) -> GraphEnd[int]:
        first = g.task(
            'first',
            _g_step,
            data,
            start_by=FirstAttempt(timedelta(seconds=30)),
            publish_as=_PROG,
            end_hooks=(EndHook.task(_g_step_hook),),
        )
        child = g.child('child', _g_child, data, waits_for=AllOf(first), deadline=timedelta(minutes=2))
        nap = g.sleep('nap', timedelta(seconds=5))
        sig = g.signal_wait('sig', _GoSignal, until=timedelta(minutes=1), waits_for=AnyOf(first, nap))
        join = g.join('enough', QuorumOf(2, first, child, nap, sig))
        last = g.task('last', _g_step, _StepIn(label='last', value=first.value()), waits_for=AllOf(join, first))
        return g.end(output=last, completes_when=AllOf(last, child))

    res = _check_graph(g_full)
    assert isinstance(res, Ok) and isinstance(res.value, CheckPassed), res

    raw = _build_graph_json(g_full, _StepIn(label='a', value=3))
    doc = json.loads(raw)
    assert doc['data_version'] == GRAPH_BLUEPRINT_DATA_VERSION
    _core.parse_graph_blueprint_data(raw)


def test_graph_nested_join_tree_in_waits_for_and_end_completes_when() -> None:
    """Nested `AllOf(AnyOf(...), QuorumOf(...))` encodes as v2 `JoinTreeData` without synthetic join nodes."""

    @perennial.graph(
        'g_nested_joins',
        version=1,
        **_WF_EXEC,
        deadline=perennial.RunDeadline.after(timedelta(minutes=5)),
        retention=_RET,
        check_inputs=(_StepIn(label='n', value=1),),
    )
    def g_nested(g: GraphBuilder, data: _StepIn) -> GraphEnd[int]:
        a = g.task('a', _g_step, data)
        b = g.task('b', _g_step, data)
        c = g.task('c', _g_step, data)
        d = g.task('d', _g_step, data)
        e = g.task('e', _g_step, data)
        final = g.task(
            'final',
            _g_step,
            data,
            waits_for=AllOf(AnyOf(a, b.ended()), QuorumOf(2, c, d, e.ended())),
        )
        return g.end(output=final, completes_when=AllOf(final, AnyOf(a.ended(), b.ended())))

    res = _check_graph(g_nested)
    assert isinstance(res, Ok), res
    doc = json.loads(_build_graph_json(g_nested, _StepIn(label='n', value=1)))
    node_ids = [n['node_id'] for n in doc['nodes']]
    assert node_ids == ['a', 'b', 'c', 'd', 'e', 'final']
    final_node = next(n for n in doc['nodes'] if n['node_id'] == 'final')
    assert final_node['waits_for']['rule'] == 'ALL_OF'
    assert doc['end']['completes_when']['rule'] == 'ALL_OF'


def test_graph_values_of_and_outcomes_of_non_empty_and_empty() -> None:
    """`values_of` and `outcomes_of` emit bindings for non-empty sequences and static `[]` for empty sequences."""

    @perennial.graph(
        'g_fan_collect',
        version=1,
        **_WF_EXEC,
        deadline=perennial.RunDeadline.after(timedelta(minutes=5)),
        retention=_RET,
        check_inputs=(_StepIn(label='x', value=2),),
    )
    def g_fan(g: GraphBuilder, data: _StepIn) -> GraphEnd[int]:
        a = g.task('a', _g_step, data)
        b = g.task('b', _g_step, data)
        s_non_empty = g.task('s1', _g_sum, _ListIn(items=values_of([a, b])), waits_for=AllOf(a, b))
        s_empty = g.task('s2', _g_sum, _ListIn(items=values_of([])))
        o_non_empty = g.task('o1', _g_collect, _OutcomeListIn(outcomes=outcomes_of([a, b])), waits_for=AllOf(a, b))
        o_empty = g.task('o2', _g_collect, _OutcomeListIn(outcomes=outcomes_of([])))
        return g.end(output=s_non_empty, completes_when=AllOf(s_non_empty, s_empty, o_non_empty, o_empty))

    res = _check_graph(g_fan)
    assert isinstance(res, Ok), res
    doc = json.loads(_build_graph_json(g_fan, _StepIn(label='x', value=2)))
    by_id = {n['node_id']: n for n in doc['nodes']}
    assert len(by_id['s1']['body']['TASK']['input_bindings']) == 1
    assert by_id['s2']['body']['TASK']['input_bindings'] == []
    assert len(by_id['o1']['body']['TASK']['input_bindings']) == 1
    assert by_id['o2']['body']['TASK']['input_bindings'] == []


def test_graph_whole_value_node_with_a_keyed_limit_stores_no_key() -> None:
    """A whole-value node's limit key comes from the real upstream value, so the build stores no key."""

    @perennial.task(
        'g_whole_keyed',
        **_EXEC,
        timeout=timedelta(seconds=10),
        retry=Retry.none(),
        retention=_RET,
        run_limit=perennial.RunLimit('whole_keyed', initial_max_open=5, when_full=perennial.WhenFull.WAIT).per_key(field='tenant'),
    )
    async def _g_whole_keyed(attempt: AsyncAttempt, data: int) -> TaskResult[int]:
        _ = attempt
        return Ok(data)

    @perennial.graph(
        'g_whole_keyed_build',
        version=1,
        **_WF_EXEC,
        deadline=perennial.RunDeadline.after(timedelta(minutes=5)),
        retention=_RET,
        check_inputs=(_StepIn(label='whole', value=3),),
    )
    def g_whole_keyed(g: GraphBuilder, data: _StepIn) -> GraphEnd[int]:
        a = g.task('a', _g_step, data)
        b = g.task('b', _g_whole_keyed, a.value(), waits_for=AllOf(a))
        return g.end(output=b, completes_when=AllOf(b))

    raw = _build_graph_json(g_whole_keyed, _StepIn(label='whole', value=3))
    doc = json.loads(raw)
    by_id = {node['node_id']: node for node in doc['nodes']}
    body = by_id['b']['body']['TASK']
    assert body['run_limit_key_field'] == 'tenant'
    assert body['limit_key_json'] is None


def test_graph_whole_value_binding_is_the_whole_input() -> None:
    """A node value passed as the whole input emits one empty-field binding and no static input."""

    @perennial.graph(
        'g_whole_binding',
        version=1,
        **_WF_EXEC,
        deadline=perennial.RunDeadline.after(timedelta(minutes=5)),
        retention=_RET,
        check_inputs=(_StepIn(label='whole', value=3),),
    )
    def g_whole(g: GraphBuilder, data: _StepIn) -> GraphEnd[int]:
        a = g.task('a', _g_step, data)
        b = g.task('b', _g_echo_int, a.value(), waits_for=AllOf(a))
        return g.end(output=b, completes_when=AllOf(b))

    res = _check_graph(g_whole, extra_tasks=(_g_echo_int,))
    assert isinstance(res, Ok) and isinstance(res.value, CheckPassed), res
    raw = _build_graph_json(g_whole, _StepIn(label='whole', value=3))
    _core.parse_graph_blueprint_data(raw)
    doc = json.loads(raw)
    by_id = {node['node_id']: node for node in doc['nodes']}
    body = by_id['b']['body']['TASK']
    assert body['static_input_json'] is None
    assert body['input_bindings'] == [{'NODE_VALUE': {'field': '', 'source_step_seq': 1}}]


def test_graph_sleep_accepts_absolute_utc_datetime() -> None:
    """`g.sleep` accepts both relative `timedelta` and absolute aware `datetime`."""

    @perennial.graph(
        'g_abs_sleep',
        version=1,
        **_WF_EXEC,
        deadline=perennial.RunDeadline.after(timedelta(minutes=5)),
        retention=_RET,
        check_inputs=(_StepIn(label='t', value=1),),
    )
    def g_abs(g: GraphBuilder, data: _StepIn) -> GraphEnd[int]:
        nap = g.sleep('until_ts', datetime(2027, 1, 1, 0, 0, tzinfo=timezone.utc))
        t = g.task('t', _g_step, data, waits_for=AllOf(nap))
        return g.end(output=t, completes_when=AllOf(t))

    res = _check_graph(g_abs)
    assert isinstance(res, Ok), res


@pytest.mark.parametrize(
    ('kind', 'expected_code'),
    [
        pytest.param('dup_node', CheckProblemCode.NODE_ID_REPEATED, id='duplicate_node_name'),
        pytest.param('quorum_zero', CheckProblemCode.QUORUM_NOT_ABOVE_ZERO, id='quorum_zero'),
        pytest.param('quorum_too_high', CheckProblemCode.QUORUM_ABOVE_DEPENDENCY_COUNT, id='quorum_exceeds_members'),
        pytest.param('value_not_dependency', CheckProblemCode.NODE_INPUT_NOT_A_DEPENDENCY, id='value_not_a_dependency'),
        pytest.param('value_not_required', CheckProblemCode.NODE_VALUE_NOT_REQUIRED_BY_WAITS_FOR, id='value_not_required_by_waits_for'),
        pytest.param('placeholder_in_bool', CheckProblemCode.NODE_VALUE_USED_OUTSIDE_INPUT, id='placeholder_in_bool'),
        pytest.param('placeholder_in_len', CheckProblemCode.NODE_VALUE_USED_OUTSIDE_INPUT, id='placeholder_in_len'),
        pytest.param('signal_undeclared', CheckProblemCode.SIGNAL_NOT_DECLARED, id='signal_not_declared'),
        pytest.param('sink_not_in_end', CheckProblemCode.SINK_NODE_NOT_IN_END_JOIN, id='sink_node_not_in_end_join'),
        pytest.param('missing_end', CheckProblemCode.GRAPH_BUILDER_RAISED_ON_CHECK_INPUT, id='missing_graph_end'),
    ],
)
def test_graph_builder_static_defect_detection(
    kind: Literal[
        'dup_node',
        'quorum_zero',
        'quorum_too_high',
        'value_not_dependency',
        'value_not_required',
        'placeholder_in_bool',
        'placeholder_in_len',
        'signal_undeclared',
        'sink_not_in_end',
        'missing_end',
    ],
    expected_code: CheckProblemCode,
) -> None:
    """Every graph structural or placeholder misuse produces its exact `CheckProblemCode`."""

    def _build(g: GraphBuilder, data: _StepIn) -> GraphEnd[int]:
        match kind:
            case 'dup_node':
                a = g.task('same', _g_step, data)
                _b = g.task('same', _g_step, data)
                return g.end(output=a, completes_when=AllOf(a))
            case 'quorum_zero':
                a = g.task('a', _g_step, data)
                j = g.join('j', QuorumOf(0, a))
                b = g.task('b', _g_step, data, waits_for=AllOf(j))
                return g.end(output=b, completes_when=AllOf(b))
            case 'quorum_too_high':
                a = g.task('a', _g_step, data)
                j = g.join('j', QuorumOf(3, a))
                b = g.task('b', _g_step, data, waits_for=AllOf(j))
                return g.end(output=b, completes_when=AllOf(b))
            case 'value_not_dependency':
                a = g.task('a', _g_step, data)
                b = g.task('b', _g_step, _StepIn(label='b', value=a.value()))
                return g.end(output=b, completes_when=AllOf(a, b))
            case 'value_not_required':
                a = g.task('a', _g_step, data)
                other = g.task('other', _g_step, data)
                b = g.task('b', _g_step, _StepIn(label='b', value=a.value()), waits_for=AnyOf(a, other))
                return g.end(output=b, completes_when=AllOf(a, other, b))
            case 'placeholder_in_bool':
                a = g.task('a', _g_step, data)
                if a.value():
                    pass
                return g.end(output=a, completes_when=AllOf(a))
            case 'placeholder_in_len':
                a = g.task('a', _g_step, data)
                _ = len(outcomes_of([a]))
                return g.end(output=a, completes_when=AllOf(a))
            case 'signal_undeclared':
                w = g.signal_wait('w', _GoSignal, until=timedelta(minutes=1))
                a = g.task('a', _g_step, data, waits_for=AllOf(w))
                return g.end(output=a, completes_when=AllOf(a))
            case 'sink_not_in_end':
                a = g.task('a', _g_step, data)
                _orphan = g.task('orphan', _g_step, data)
                return g.end(output=a, completes_when=AllOf(a))
            case 'missing_end':
                # SAFETY: this case builds no `GraphEnd` on purpose: the check must answer `GRAPH_BUILDER_RAISED_ON_CHECK_INPUT`
                return None  # type: ignore[return-value]

    _build.__annotations__ = {'g': GraphBuilder, 'data': object, 'return': GraphEnd[int]}
    wf = perennial.graph(
        f'g_bad_{kind}',
        version=1,
        **_WF_EXEC,
        deadline=perennial.RunDeadline.after(timedelta(minutes=5)),
        retention=_RET,
        check_inputs=(_StepIn(label='x', value=1),),
    )(_build)
    res = _check_graph(wf)
    assert isinstance(res, Err), res
    assert isinstance(res.error, InvalidConfig)
    codes = {p.code for p in res.error.problems}
    assert expected_code in codes, f'for {kind}: expected {expected_code}, got {codes}: {res.error.problems}'


def test_graph_cross_builder_node_reference_rejected() -> None:
    """Referencing a node created in another `GraphBuilder` raises a graph check defect."""
    captured: list[Any] = []

    @perennial.graph(
        'g_donor',
        version=1,
        **_WF_EXEC,
        deadline=perennial.RunDeadline.after(timedelta(minutes=5)),
        retention=_RET,
        check_inputs=(_StepIn(label='d', value=1),),
    )
    def g_donor(g: GraphBuilder, data: _StepIn) -> GraphEnd[int]:
        a = g.task('a', _g_step, data)
        captured.append(a)
        return g.end(output=a, completes_when=AllOf(a))

    @perennial.graph(
        'g_thief',
        version=1,
        **_WF_EXEC,
        deadline=perennial.RunDeadline.after(timedelta(minutes=5)),
        retention=_RET,
        check_inputs=(_StepIn(label='t', value=1),),
    )
    def g_thief(g: GraphBuilder, data: _StepIn) -> GraphEnd[int]:
        foreign = captured[0]
        b = g.task('b', _g_step, data, waits_for=AllOf(foreign))
        return g.end(output=b, completes_when=AllOf(b))

    res = _check_graph(g_thief, extra_wfs=(g_donor,))
    assert isinstance(res, Err), res
    assert isinstance(res.error, InvalidConfig)
    assert len(res.error.problems) >= 1


def _check_graph_with_inputs(
    name: str, check_inputs: tuple[object, *tuple[object, ...]], builder: Callable[[GraphBuilder, object], GraphEnd[int]]
) -> Ok[CheckPassed] | Err[InvalidConfig]:
    wf = perennial.graph(
        name,
        version=1,
        **_WF_EXEC,
        deadline=perennial.RunDeadline.after(timedelta(minutes=5)),
        retention=_RET,
        check_inputs=check_inputs,
    )(builder)
    return _check_graph(wf)


def test_check_input_that_does_not_encode_is_its_own_code_and_names_its_position() -> None:
    """A check input that does not encode is `GRAPH_CHECK_INPUT_DOES_NOT_ENCODE`, not a builder error, with one subject text."""

    class _NotJson:
        pass

    # SAFETY: the builder is passed a check input that does not encode; the builder body ignores its data
    def _build(g: GraphBuilder, data: object) -> GraphEnd[int]:
        _ = data
        a = g.task('a', _g_step, _StepIn(label='a', value=1))
        return g.end(output=a, completes_when=AllOf(a))

    _build.__annotations__ = {'g': GraphBuilder, 'data': object, 'return': GraphEnd[int]}
    res = _check_graph_with_inputs('g_unencodable', (_StepIn(label='ok', value=1), _NotJson()), _build)
    assert isinstance(res, Err), res
    assert [(p.code, p.subject.text) for p in res.error.problems] == [
        (CheckProblemCode.GRAPH_CHECK_INPUT_DOES_NOT_ENCODE, 'workflow g_unencodable version 1 check input 1'),
    ]


def test_builder_that_raises_on_a_check_input_names_the_input_position() -> None:
    """A builder that raises is `GRAPH_BUILDER_RAISED_ON_CHECK_INPUT` and the subject names the check input by position."""

    # SAFETY: the builder is passed a check input; the builder body ignores its data and raises
    def _build(g: GraphBuilder, data: object) -> GraphEnd[int]:
        _ = data
        raise RuntimeError('boom')

    _build.__annotations__ = {'g': GraphBuilder, 'data': object, 'return': GraphEnd[int]}
    res = _check_graph_with_inputs('g_raises', (_StepIn(label='x', value=1),), _build)
    assert isinstance(res, Err), res
    assert [(p.code, p.subject.text) for p in res.error.problems] == [
        (CheckProblemCode.GRAPH_BUILDER_RAISED_ON_CHECK_INPUT, 'workflow g_raises version 1 check input 0'),
    ]


def test_a_graph_whose_data_is_above_the_bound_of_the_core_is_graph_too_large(monkeypatch: pytest.MonkeyPatch) -> None:
    """The builder runs, and its graph blueprint data has one byte more than the 64 MiB that the core reads: the check
    names the graph as too large, not the builder as one that raised."""

    # SAFETY: the builder is passed a check input; the builder body ignores its data
    def _build(g: GraphBuilder, data: object) -> GraphEnd[int]:
        _ = data
        a = g.task('a', _g_step, _StepIn(label='a', value=1))
        return g.end(output=a, completes_when=AllOf(a))

    data_of_the_graph = GraphBuildState.to_blueprint_json

    def _data_above_the_bound(state: GraphBuildState, end: GraphEnd[int]) -> str:
        return data_of_the_graph(state, end).ljust(64 * 1024 * 1024 + 1)

    _build.__annotations__ = {'g': GraphBuilder, 'data': object, 'return': GraphEnd[int]}
    monkeypatch.setattr(GraphBuildState, 'to_blueprint_json', _data_above_the_bound)
    res = _check_graph_with_inputs('g_too_large', (_StepIn(label='x', value=1),), _build)
    assert isinstance(res, Err), res
    assert [(p.code, p.subject.text) for p in res.error.problems] == [
        (CheckProblemCode.GRAPH_TOO_LARGE, 'workflow g_too_large version 1'),
    ]


class _ErrorWithNoText(Exception):
    def __str__(self) -> str:
        raise ValueError('no text')


def test_a_builder_that_raises_an_error_whose_text_cannot_be_read_is_a_problem_of_its_check_input() -> None:
    # SAFETY: the builder is passed a check input; the builder body ignores its data and raises
    def _build(g: GraphBuilder, data: object) -> GraphEnd[int]:
        _ = (g, data)
        raise _ErrorWithNoText

    _build.__annotations__ = {'g': GraphBuilder, 'data': object, 'return': GraphEnd[int]}
    res = _check_graph_with_inputs('g_raises_no_text', (_StepIn(label='x', value=1),), _build)
    assert isinstance(res, Err), res
    [problem] = res.error.problems
    assert problem.code is CheckProblemCode.GRAPH_BUILDER_RAISED_ON_CHECK_INPUT
    assert problem.detail == '_ErrorWithNoText: <exception __str__ failed: ValueError>'


@pytest.mark.parametrize(
    ('word', 'expected_kind'),
    [
        pytest.param(Execution.SHARED, perennial.ExecutionKind.SHARED_ASYNC, id='shared_is_an_async_seat'),
        pytest.param(Execution.ISOLATED, perennial.ExecutionKind.ISOLATED, id='isolated_is_isolated'),
    ],
)
def test_graph_builder_def_body_runs_on_the_seat_kind_that_a_worker_with_async_seats_serves(
    word: Execution, expected_kind: perennial.ExecutionKind
) -> None:
    """A graph builder is a plain `def`; `SHARED` must not resolve to a thread seat, or a worker with async seats never claims the wake-up of the run."""

    @perennial.graph(
        'g_seat_kind',
        version=1,
        execution=word,
        deadline=perennial.RunDeadline.after(timedelta(minutes=5)),
        queue=_Q,
        check_inputs=(_StepIn(label='a', value=1),),
    )
    def g_seat_kind(g: GraphBuilder, data: _StepIn) -> GraphEnd[int]:
        node = g.task('only', _g_step, data)
        return g.end(output=node, completes_when=AllOf(node))

    # SAFETY: `compile_app_definitions` gives the bridge mapping that the core reads by key; the version list is a list of mappings.
    compiled = cast(
        'dict[str, list[dict[str, object]]]',
        compile_mod.compile_app_definitions(Definitions(workflows=(g_seat_kind,))),
    )
    (version_entry,) = compiled['workflow_versions']
    assert version_entry['execution_mode'] == expected_kind.value


def test_whole_value_rule_matches_shared_vectors() -> None:
    """Every shared whole-value vector gives the agreed answer in Python."""
    from pathlib import Path
    from perennial.core.graph import is_whole_value_input

    fixture = Path(__file__).resolve().parents[4] / 'core' / 'tests' / 'fixtures' / 'whole_value' / 'vectors.json'
    data = json.loads(fixture.read_text(encoding='utf-8'))
    for case in data['vectors']:
        bindings: list[BridgeDict] = [
            {item['kind']: {'field': item['field'], 'source_step_seq': index + 1}}
            for index, item in enumerate(case['bindings'])
        ]
        got = is_whole_value_input(case['static_input'], bindings)
        assert got is case['whole_value'], case['name']
