# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportPrivateUsage=false
"""`TestRuntime.create` on the test database answers a program that the check refuses with the refusal of `horsies.check`:
the same codes, never a hang and never a defect. Programs: a workflow name listed under two forms (create waited forever:
a panic in the conversion of its answer left the awaited future pending), the blueprint mistakes of a graph builder that
the check panicked on, and a retry policy outside 2 to 32,767 attempts (the client coerced the count)."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from datetime import timedelta
from typing import Any, Final

import pytest

import horsies
from horsies import AllOf, AsyncWorkflowContext, GraphBuilder, GraphEnd, WorkflowResult, values_of
from tests.unit.test_graph_builder import _RET, _WF_EXEC, _ListIn, _StepIn, _g_child, _g_step, _g_sum
from tests.unit.test_pt_graph_check import _graph

CREATE_ANSWER_BOUND_SECONDS: Final = 20.0
"""The bound of the wait for one `create` that is refused by its check (no worker boots): a refused create answers in
well under a second; a create that hangs fails the test at the bound instead of hanging the suite."""

SLEEP: Final = timedelta(seconds=1)


async def _durable_body(ctx: AsyncWorkflowContext, data: _StepIn) -> WorkflowResult[int]:
    _ = ctx
    return horsies.Ok(data.value)


def _definitions(*workflows: Any, tasks: tuple[Any, ...] = ()) -> horsies.Definitions:
    return horsies.Definitions(tasks=(_g_step, _g_sum, *tasks), workflows=(_g_child, *workflows))


def _check_codes(definitions: horsies.Definitions) -> list[str]:
    checked = horsies.check(definitions)
    assert isinstance(checked, horsies.Err) and isinstance(checked.error, horsies.InvalidConfig), checked
    return sorted(problem.code.value for problem in checked.error.problems)


async def _create_codes(definitions: horsies.Definitions, url: str) -> list[str]:
    created = await asyncio.wait_for(horsies.TestRuntime.create(definitions, url=url), CREATE_ANSWER_BOUND_SECONDS)
    assert isinstance(created, horsies.Err) and isinstance(created.error, horsies.InvalidConfig), created
    return sorted(problem.code.value for problem in created.error.problems)


def _name_under_two_forms() -> horsies.Definitions:
    durable = horsies.durable_function(
        'ccc_two_forms', version=1, **_WF_EXEC, deadline=timedelta(minutes=5), retention=_RET
    )(_durable_body)

    def build(g: GraphBuilder, data: _StepIn) -> GraphEnd[int]:
        node = g.task('n', _g_step, data)
        return g.end(output=node, completes_when=AllOf(node))

    as_graph = horsies.graph(
        'ccc_two_forms',
        version=2,
        **_WF_EXEC,
        deadline=timedelta(minutes=5),
        retention=_RET,
        check_inputs=(_StepIn(label='x', value=1),),
    )(build)
    return _definitions(durable, as_graph)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_create_of_a_name_under_two_forms_answers_the_refusal_of_the_check(db_url: str) -> None:
    definitions = _name_under_two_forms()
    expected = _check_codes(definitions)
    assert 'WORKFLOW_FORM_MISMATCH' in expected, expected
    assert await _create_codes(definitions, db_url) == expected


def _empty_end_join(g: GraphBuilder, data: _StepIn) -> GraphEnd[int]:
    a = g.task('a', _g_step, data)
    members: list[Any] = []
    return g.end(output=a, completes_when=AllOf(*members))


def _dependency_twice(g: GraphBuilder, data: _StepIn) -> GraphEnd[int]:
    a = g.task('a', _g_step, data)
    b = g.task('b', _g_step, data, waits_for=AllOf(a, a))
    return g.end(output=b, completes_when=AllOf(b))


def _output_sleep(g: GraphBuilder, data: _StepIn) -> GraphEnd[int]:
    a = g.task('a', _g_step, data)
    pause = g.sleep('s', SLEEP, waits_for=AllOf(a))
    return g.end(output=pause, completes_when=AllOf(pause))  # pyright: ignore[reportArgumentType,reportReturnType] -- a sleep as the output


def _value_of_sleep(g: GraphBuilder, data: _StepIn) -> GraphEnd[int]:
    a = g.task('a', _g_step, data)
    pause = g.sleep('s', SLEEP, waits_for=AllOf(a))
    reader = g.task('r', _g_sum, _ListIn(items=values_of([pause])), waits_for=AllOf(pause))  # pyright: ignore[reportArgumentType] -- the value of a sleep
    return g.end(output=reader, completes_when=AllOf(reader))


BLUEPRINT_MISTAKES: Final[list[Any]] = [
    pytest.param(_empty_end_join, 'GRAPH_JOIN_WITHOUT_MEMBERS', id='empty_end_join'),
    pytest.param(_dependency_twice, 'GRAPH_JOIN_MEMBER_REPEATED', id='dependency_twice'),
    pytest.param(_output_sleep, 'OUTPUT_NODE_HAS_NO_VALUE', id='output_sleep'),
    pytest.param(_value_of_sleep, 'NODE_VALUE_OF_NODE_WITHOUT_VALUE', id='value_of_sleep'),
]


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize(('build', 'code'), BLUEPRINT_MISTAKES)
async def test_create_of_a_graph_with_a_blueprint_mistake_answers_its_code(
    build: Callable[[GraphBuilder, _StepIn], GraphEnd[int]], code: str, db_url: str
) -> None:
    definitions = _definitions(_graph(f'ccc_{code.lower()}', build))
    assert _check_codes(definitions) == [code]
    assert await _create_codes(definitions, db_url) == [code]


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('attempts', [1, 32_768])
async def test_create_of_a_retry_policy_outside_its_attempts_answers_value_out_of_bound(
    attempts: int, db_url: str
) -> None:
    @horsies.task(
        'ccc_retrying',
        execution=horsies.Execution.SHARED,
        timeout=timedelta(seconds=10),
        retry=horsies.Retry.fixed(max_attempts=attempts, delay=timedelta(seconds=1), on=(horsies.BuiltInCode.TASK_TIMEOUT,)),
        retention=_RET,
    )
    async def retrying(attempt: horsies.AsyncAttempt, data: _StepIn) -> horsies.TaskResult[int]:
        _ = attempt
        return horsies.Ok(data.value)

    definitions = _definitions(tasks=(retrying,))
    assert _check_codes(definitions) == ['VALUE_OUT_OF_BOUND']
    assert await _create_codes(definitions, db_url) == ['VALUE_OUT_OF_BOUND']
