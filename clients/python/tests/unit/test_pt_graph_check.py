# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportPrivateUsage=false
"""What `perennial.check` does with graph builders: one run for each check input in order, the problems of several graphs
in one report, a graph that is its own child, and a lone surrogate in the input of a node."""

from __future__ import annotations

from collections.abc import Callable
from collections.abc import Callable
from datetime import timedelta

import perennial
from perennial import AllOf, CheckPassed, GraphBuilder, GraphEnd, InvalidConfig
from tests.flow_support import ErrorText, Num, error_text_task, fail_task
from tests.unit.test_graph_builder import (
    _RET,
    _WF_EXEC,
    _StepIn,
    _g_child,
    _g_collect,
    _g_run_hook,
    _g_step,
    _g_step_hook,
    _g_sum,
)


def _graph(
    name: str,
    builder: Callable[[GraphBuilder, _StepIn], GraphEnd[int]],
    check_inputs: tuple[_StepIn, *tuple[_StepIn, ...]] = (_StepIn(label='x', value=1),),
) -> perennial.Graph[_StepIn, int]:
    builder.__annotations__ = {'g': GraphBuilder, 'data': _StepIn, 'return': GraphEnd[int]}
    return perennial.graph(
        name,
        version=1,
        **_WF_EXEC,
        deadline=perennial.RunDeadline.after(timedelta(minutes=5)),
        retention=_RET,
        check_inputs=check_inputs,
    )(builder)


def _check(*graphs: perennial.AnyWorkflow) -> perennial.Ok[perennial.CheckPassed] | perennial.Err[perennial.InvalidConfig]:
    definitions = perennial.Definitions(
        tasks=(_g_step, _g_sum, _g_collect, _g_step_hook, _g_run_hook),
        workflows=(_g_child, *graphs),
    )
    return perennial.check(definitions)


def _problems(result: perennial.Ok[perennial.CheckPassed] | perennial.Err[perennial.InvalidConfig]) -> list[tuple[str, str, str]]:
    assert isinstance(result, perennial.Err), result
    assert isinstance(result.error, InvalidConfig), result
    return [(p.code.value, p.subject.text, p.detail) for p in result.error.problems]


def test_the_builder_runs_once_for_each_check_input_in_the_order_of_the_inputs() -> None:
    seen: list[str] = []

    def build(g: GraphBuilder, data: _StepIn) -> GraphEnd[int]:
        seen.append(data.label)
        a = g.task('a', _g_step, data)
        return g.end(output=a, completes_when=AllOf(a))

    inputs = (_StepIn(label='one', value=1), _StepIn(label='two', value=2), _StepIn(label='three', value=3))
    result = _check(_graph('pt_counted', build, inputs))
    assert isinstance(result, perennial.Ok) and isinstance(result.value, CheckPassed), result
    assert result.value.builders_run == 3
    assert seen == ['one', 'two', 'three']


def test_the_problems_of_several_graphs_are_all_in_one_report() -> None:
    def raises_first(g: GraphBuilder, data: _StepIn) -> GraphEnd[int]:
        raise RuntimeError('first failure')

    def raises_second(g: GraphBuilder, data: _StepIn) -> GraphEnd[int]:
        raise ValueError('second failure')

    problems = _problems(_check(_graph('pt_raises_first', raises_first), _graph('pt_raises_second', raises_second)))
    assert [(code, subject) for code, subject, _ in problems] == [
        ('GRAPH_BUILDER_RAISED_ON_CHECK_INPUT', 'workflow pt_raises_first version 1 check input 0'),
        ('GRAPH_BUILDER_RAISED_ON_CHECK_INPUT', 'workflow pt_raises_second version 1 check input 0'),
    ]
    assert 'RuntimeError: first failure' in problems[0][2] and 'ValueError: second failure' in problems[1][2]


def test_a_graph_that_is_its_own_child_is_one_problem_and_the_check_ends() -> None:
    def nests_itself(g: GraphBuilder, data: _StepIn) -> GraphEnd[int]:
        inner = g.child('inner', nesting, data)
        return g.end(output=inner, completes_when=AllOf(inner))

    nesting = _graph('pt_nests_itself', nests_itself)
    problems = _problems(_check(nesting))
    assert [(code, subject) for code, subject, _ in problems] == [
        ('GRAPH_NESTS_ITSELF_WITHOUT_WAITS_FOR', 'workflow pt_nests_itself version 1 node inner')
    ]


def test_a_cleanup_node_behind_a_node_that_the_end_needs_is_refused_and_one_behind_a_node_that_may_fail_is_not() -> None:
    def never_cleans_up(g: GraphBuilder, data: _StepIn) -> GraphEnd[int]:
        work = g.task('work', _g_step, data)
        report = g.task('report', _g_step, data, waits_for=AllOf(work))
        cleanup = g.task('cleanup', _g_step, data, waits_for=AllOf(work.ended()))
        return g.end(output=report, completes_when=AllOf(report, cleanup))

    def cleans_up(g: GraphBuilder, data: _StepIn) -> GraphEnd[int]:
        work = g.task('work', _g_step, data)
        report = g.task('report', _g_step, data, waits_for=AllOf(work))
        cleanup = g.task('cleanup', _g_step, data, waits_for=AllOf(work.ended()))
        return g.end(output=cleanup, completes_when=AllOf(cleanup, report.ended()))

    problems = _problems(_check(_graph('pt_never_cleans_up', never_cleans_up)))
    assert [(code, subject) for code, subject, _ in problems] == [
        ('ENDED_NODE_REQUIRED_BY_END_JOIN', 'workflow pt_never_cleans_up version 1')
    ]
    assert 'cleanup' in problems[0][2] and 'work' in problems[0][2]
    assert isinstance(_check(_graph('pt_cleans_up', cleans_up)), perennial.Ok)


def test_a_lone_surrogate_in_a_node_id_is_one_text_not_utf8_not_a_raise() -> None:
    def surrogate_in_id(g: GraphBuilder, data: _StepIn) -> GraphEnd[int]:
        a = g.task('a\ud800', _g_step, data)
        return g.end(output=a, completes_when=AllOf(a))

    problems = _problems(_check(_graph('pt_surrogate_node_id', surrogate_in_id)))
    assert [(code, subject) for code, subject, _ in problems] == [
        ('TEXT_NOT_UTF8', 'workflow pt_surrogate_node_id version 1 check input 0')
    ]
    assert 'node id' in problems[0][2]


def test_a_lone_surrogate_in_the_input_of_a_node_is_a_builder_refusal_that_names_the_surrogate() -> None:
    def surrogate_in_node(g: GraphBuilder, data: _StepIn) -> GraphEnd[int]:
        a = g.task('a', _g_step, _StepIn(label='bad\ud800', value=1))
        return g.end(output=a, completes_when=AllOf(a))

    problems = _problems(_check(_graph('pt_surrogate_in_node', surrogate_in_node)))
    assert [(code, subject) for code, subject, _ in problems] == [
        ('GRAPH_BUILDER_RAISED_ON_CHECK_INPUT', 'workflow pt_surrogate_in_node version 1 check input 0')
    ]
    assert 'lone UTF-16 surrogate' in problems[0][2]


def test_a_graph_node_with_a_node_outcome_check_input_passes_and_a_wrong_inner_value_fails() -> None:
    @perennial.graph(
        'pt_outcome_pass_through',
        version=1,
        **_WF_EXEC,
        deadline=perennial.RunDeadline.after(timedelta(minutes=5)),
        retention=_RET,
        check_inputs=(ErrorText(outcome=perennial.Completed(1)),),
    )
    def pass_through(g: GraphBuilder, data: ErrorText) -> GraphEnd[str]:
        text = g.task('text', error_text_task, data)
        return g.end(output=text, completes_when=AllOf(text))

    @perennial.graph(
        'pt_outcome_wired',
        version=1,
        **_WF_EXEC,
        deadline=perennial.RunDeadline.after(timedelta(minutes=5)),
        retention=_RET,
        check_inputs=(Num(n=1),),
    )
    def wired(g: GraphBuilder, data: Num) -> GraphEnd[str]:
        failed = g.task('failed', fail_task, data)
        text = g.task('text', error_text_task, ErrorText(outcome=failed.outcome()), waits_for=AllOf(failed.ended()))
        return g.end(output=text, completes_when=AllOf(text, failed.ended()))

    passed = perennial.check(perennial.Definitions(tasks=(error_text_task, fail_task), workflows=(pass_through, wired)))
    assert isinstance(passed, perennial.Ok) and isinstance(passed.value, CheckPassed), passed

    @perennial.graph(
        'pt_outcome_wrong_inner',
        version=1,
        **_WF_EXEC,
        deadline=perennial.RunDeadline.after(timedelta(minutes=5)),
        retention=_RET,
        check_inputs=(Num(n=1),),
    )
    def wrong_inner(g: GraphBuilder, data: Num) -> GraphEnd[str]:
        _ = data
        # SAFETY: the wrong inner type is the subject of this test: the check must answer NODE_INPUT_TYPE_MISMATCH.
        text = g.task('text', error_text_task, ErrorText(outcome=perennial.Completed('bad')))  # type: ignore[arg-type] -- intentional wrong inner type to verify NODE_INPUT_TYPE_MISMATCH
        return g.end(output=text, completes_when=AllOf(text))

    problems = _problems(perennial.check(perennial.Definitions(tasks=(error_text_task,), workflows=(wrong_inner,))))
    assert [code for code, _, _ in problems] == ['NODE_INPUT_TYPE_MISMATCH'], problems
