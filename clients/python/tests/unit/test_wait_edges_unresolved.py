"""A call site that the body scan cannot resolve lists no target: `check` refuses it unless `other_targets` declares
the possible targets.

A call site that names its target (`ctx.run_step(_task_one, ...)`) lists that target only. A call site that the scan
cannot resolve (`ctx.run_step(_PICKED[number % 2], ...)`), a body that passes its context to code that the scan
cannot follow, and a body that the scan cannot read list nothing beyond `other_targets` and are refused with
`WAIT_TARGETS_NOT_DECLARED` when `other_targets` is empty.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from datetime import timedelta
from typing import Any, Never, cast

import perennial
from perennial.core.compile import compile_check_inputs

_QUEUE = perennial.Queue('ue_q', priority=1)


def _task_named(name: str) -> perennial.Task[int, int, Never]:
    @perennial.task(
        name,
        execution=perennial.Execution.SHARED,
        queue=_QUEUE,
        cancel_grace=timedelta(seconds=1),
        timeout=timedelta(seconds=10),
        retry=perennial.Retry.none(),
        retention=perennial.Retention.days(7),
    )
    async def _body(attempt: perennial.AsyncAttempt, number: int) -> perennial.TaskResult[int]:
        _ = attempt
        return perennial.Ok(number)

    return _body


_TASK_ONE = _task_named('ue_task_one')
_TASK_TWO = _task_named('ue_task_two')
_PICKED = (_TASK_ONE, _TASK_TWO)


def _durable(
    name: str, body: Callable[[perennial.AsyncWorkflowContext, int], Awaitable[perennial.WorkflowResult[int]]]
) -> perennial.DurableFunction[int, int, Never]:
    return perennial.durable_function(
        name,
        version=1,
        execution=perennial.Execution.SHARED,
        queue=_QUEUE,
        deadline=perennial.RunDeadline.after(timedelta(hours=1)),
        retention=perennial.Retention.days(7),
    )(body)


async def _named_step(ctx: perennial.AsyncWorkflowContext, number: int) -> perennial.WorkflowResult[int]:
    await ctx.run_step(_TASK_ONE, number)
    return perennial.Ok(number)


async def _picked_step(ctx: perennial.AsyncWorkflowContext, number: int) -> perennial.WorkflowResult[int]:
    await ctx.run_step(_PICKED[number % 2], number)
    return perennial.Ok(number)


async def _leaf(ctx: perennial.AsyncWorkflowContext, number: int) -> perennial.WorkflowResult[int]:
    _ = ctx
    return perennial.Ok(number)


_LEAF = _durable('ue_leaf', _leaf)
_CHILDREN = (_LEAF,)


async def _picked_child(ctx: perennial.AsyncWorkflowContext, number: int) -> perennial.WorkflowResult[int]:
    await ctx.run_child(_CHILDREN[0], number)
    return perennial.Ok(number)


def _opaque(ctx: perennial.AsyncWorkflowContext, number: int) -> None:
    _ = (ctx, number)


_OPAQUE_CALLERS: dict[str, Callable[..., None]] = {'go': _opaque}


async def _passes_context_to_unreadable_code(ctx: perennial.AsyncWorkflowContext, number: int) -> perennial.WorkflowResult[int]:
    _OPAQUE_CALLERS['go'](ctx, number)
    return perennial.Ok(number)


def _definitions(workflow: perennial.AnyWorkflow, *others: perennial.AnyWorkflow) -> perennial.Definitions:
    return perennial.Definitions(tasks=(_TASK_ONE, _TASK_TWO), workflows=(workflow, *others))


def _problem_codes(definitions: perennial.Definitions) -> list[str]:
    checked = perennial.check(definitions)
    if isinstance(checked, perennial.Ok):
        return []
    return [problem.code.value for problem in checked.error.problems]


def _step_edges(workflow: perennial.AnyWorkflow, *others: perennial.AnyWorkflow) -> list[tuple[str, str]]:
    definitions = _definitions(workflow, *others)
    # SAFETY: `compile_check_inputs` returns a bridge dict whose `definitions` entry is the dict of the app definitions
    app_definitions = cast('dict[str, Any]', compile_check_inputs(definitions)['definitions'])
    # SAFETY: the `workflow_versions` entry of the app definitions is the list of workflow version dicts
    versions = cast('list[dict[str, Any]]', app_definitions['workflow_versions'])
    own = next(v for v in versions if v['workflow_name'] == workflow.name)
    return sorted((str(t['kind']), str(t['name'])) for t in own['step_definitions'])


def test_a_call_site_that_names_its_target_lists_that_target_only() -> None:
    named = _durable('ue_named', _named_step)
    assert _step_edges(named) == [('TASK', 'ue_task_one')]
    assert _problem_codes(_definitions(named)) == []


def test_a_step_call_site_that_cannot_be_resolved_lists_no_target_and_is_refused() -> None:
    picked = _durable('ue_picked', _picked_step)
    assert _step_edges(picked) == []
    assert _problem_codes(_definitions(picked)) == ['WAIT_TARGETS_NOT_DECLARED']


def test_a_child_call_site_that_cannot_be_resolved_lists_no_target_and_is_refused() -> None:
    picked = _durable('ue_picked_child', _picked_child)
    assert _step_edges(picked, _LEAF) == []
    assert _problem_codes(_definitions(picked, _LEAF)) == ['WAIT_TARGETS_NOT_DECLARED']


def test_a_body_that_passes_its_context_to_code_that_the_scan_cannot_follow_lists_no_target_and_is_refused() -> None:
    opaque = _durable('ue_opaque', _passes_context_to_unreadable_code)
    assert _step_edges(opaque, _LEAF) == []
    assert _problem_codes(_definitions(opaque, _LEAF)) == ['WAIT_TARGETS_NOT_DECLARED']
