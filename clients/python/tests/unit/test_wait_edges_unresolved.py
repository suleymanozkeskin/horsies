"""A call site that the body scan cannot resolve lists every definition of the kind of the call.

A missed edge stops the run at run time; an extra edge can only refuse a valid program. So the client lists what the
body can call. A call site that names its target (`ctx.run_step(_task_one, ...)`) lists that target only. A call site
that the scan cannot resolve (`ctx.run_step(picked[n], ...)`) lists every task (a step call) or every other workflow
(a child call). A body that passes its context to code that the scan cannot follow lists every definition.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from datetime import timedelta
from typing import Any, cast

import horsies
from horsies.core.compile import compile_check_inputs

_QUEUE = horsies.Queue('ue_q', priority=1)


def _task_named(name: str) -> horsies.AnyTask:
    @horsies.task(
        name,
        execution=horsies.Execution.SHARED,
        queue=_QUEUE,
        cancel_grace=timedelta(seconds=1),
        timeout=timedelta(seconds=10),
        retry=horsies.Retry.none(),
        retention=horsies.Retention.days(7),
    )
    async def _body(attempt: horsies.AsyncAttempt, number: int) -> horsies.TaskResult[int]:
        _ = attempt
        return horsies.Ok(number)

    return _body


_TASK_ONE = _task_named('ue_task_one')
_TASK_TWO = _task_named('ue_task_two')
_PICKED = (_TASK_ONE, _TASK_TWO)


def _durable(
    name: str, body: Callable[[horsies.AsyncWorkflowContext, int], Awaitable[horsies.WorkflowResult[int]]]
) -> horsies.AnyWorkflow:
    return horsies.durable_function(
        name,
        version=1,
        execution=horsies.Execution.SHARED,
        queue=_QUEUE,
        deadline=timedelta(hours=1),
        retention=horsies.Retention.days(7),
    )(body)


async def _named_step(ctx: horsies.AsyncWorkflowContext, number: int) -> horsies.WorkflowResult[int]:
    await ctx.run_step(_TASK_ONE, number)
    return horsies.Ok(number)


async def _picked_step(ctx: horsies.AsyncWorkflowContext, number: int) -> horsies.WorkflowResult[int]:
    await ctx.run_step(_PICKED[number % 2], number)
    return horsies.Ok(number)


async def _leaf(ctx: horsies.AsyncWorkflowContext, number: int) -> horsies.WorkflowResult[int]:
    _ = ctx
    return horsies.Ok(number)


_LEAF = _durable('ue_leaf', _leaf)
_CHILDREN = (_LEAF,)


async def _picked_child(ctx: horsies.AsyncWorkflowContext, number: int) -> horsies.WorkflowResult[int]:
    await ctx.run_child(_CHILDREN[0], number)
    return horsies.Ok(number)


def _opaque(ctx: horsies.AsyncWorkflowContext, number: int) -> None:
    _ = (ctx, number)


_OPAQUE_CALLERS: dict[str, Callable[..., None]] = {'go': _opaque}


async def _passes_context_to_unreadable_code(ctx: horsies.AsyncWorkflowContext, number: int) -> horsies.WorkflowResult[int]:
    _OPAQUE_CALLERS['go'](ctx, number)
    return horsies.Ok(number)


def _step_edges(workflow: horsies.AnyWorkflow, *others: horsies.AnyWorkflow) -> list[tuple[str, str]]:
    definitions = horsies.Definitions(tasks=(_TASK_ONE, _TASK_TWO), workflows=(workflow, *others))
    # SAFETY: `compile_check_inputs` returns a bridge dict whose `definitions` entry is the dict of the app definitions
    app_definitions = cast('dict[str, Any]', compile_check_inputs(definitions)['definitions'])
    # SAFETY: the `workflow_versions` entry of the app definitions is the list of workflow version dicts
    versions = cast('list[dict[str, Any]]', app_definitions['workflow_versions'])
    own = next(v for v in versions if v['workflow_name'] == workflow.name)
    return sorted((str(t['kind']), str(t['name'])) for t in own['step_definitions'])


def test_a_call_site_that_names_its_target_lists_that_target_only() -> None:
    assert _step_edges(_durable('ue_named', _named_step)) == [('TASK', 'ue_task_one')]


def test_a_step_call_site_that_cannot_be_resolved_lists_every_task() -> None:
    assert _step_edges(_durable('ue_picked', _picked_step)) == [('TASK', 'ue_task_one'), ('TASK', 'ue_task_two')]


def test_a_child_call_site_that_cannot_be_resolved_lists_every_other_workflow_and_not_itself() -> None:
    assert _step_edges(_durable('ue_picked_child', _picked_child), _LEAF) == [('WORKFLOW', 'ue_leaf')]


def test_a_body_that_passes_its_context_to_code_that_the_scan_cannot_follow_lists_every_definition() -> None:
    assert _step_edges(_durable('ue_opaque', _passes_context_to_unreadable_code), _LEAF) == [
        ('TASK', 'ue_task_one'),
        ('TASK', 'ue_task_two'),
        ('WORKFLOW', 'ue_leaf'),
    ]
