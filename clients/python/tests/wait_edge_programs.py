"""The programs of the wait edge tests. Every client has the same three programs with the same names, so the edges
that each client sends can be compared by name.

- `UNLIMITED_DURABLE_PARENT`: a durable parent with no run limit runs a durable child with a run limit.
- `UNLIMITED_GRAPH_PARENT`: a graph parent with no run limit starts the same child.
- `LIMIT_CYCLE`: durable function A (limit A) runs B (limit B), and B runs A.
- `LIMIT_CYCLE_THROUGH_UNLIMITED`: durable function A (limit A) runs U (no limit), and U runs A.
"""

from __future__ import annotations

from datetime import timedelta

import horsies

_QUEUE = horsies.Queue('we_q', priority=1)
_LIMIT_A = horsies.RunLimit('we_limit_a', initial_max_open=1, when_full=horsies.WhenFull.REFUSE)
_LIMIT_B = horsies.RunLimit('we_limit_b', initial_max_open=1, when_full=horsies.WhenFull.REFUSE)


@horsies.task(
    'we_task',
    execution=horsies.Execution.SHARED,
    queue=_QUEUE,
    cancel_grace=timedelta(seconds=1),
    timeout=timedelta(seconds=10),
    retry=horsies.Retry.none(),
    retention=horsies.Retention.days(7),
)
async def _task(attempt: horsies.AsyncAttempt, number: int) -> horsies.TaskResult[int]:
    _ = attempt
    return horsies.Ok(number)


@horsies.durable_function(
    'we_limited_child',
    run_limit=_LIMIT_A,
    version=1,
    execution=horsies.Execution.SHARED,
    queue=_QUEUE,
    deadline=timedelta(hours=1),
    retention=horsies.Retention.days(7),
)
async def _limited_child(ctx: horsies.AsyncWorkflowContext, number: int) -> horsies.WorkflowResult[int]:
    await ctx.run_step(_task, number)
    return horsies.Ok(number)


@horsies.durable_function(
    'we_parent',
    version=1,
    execution=horsies.Execution.SHARED,
    queue=_QUEUE,
    deadline=timedelta(hours=1),
    retention=horsies.Retention.days(7),
)
async def _durable_parent(ctx: horsies.AsyncWorkflowContext, number: int) -> horsies.WorkflowResult[int]:
    await ctx.run_child(_limited_child, number)
    return horsies.Ok(number)


@horsies.graph(
    'we_graph_parent',
    check_inputs=(1,),
    version=1,
    execution=horsies.Execution.SHARED,
    queue=_QUEUE,
    deadline=timedelta(hours=1),
    retention=horsies.Retention.days(7),
)
def _graph_parent(builder: horsies.GraphBuilder, number: int) -> horsies.GraphEnd[int]:
    child = builder.child('child', _limited_child, number)
    return builder.end(output=child, completes_when=horsies.AllOf(child))


@horsies.durable_function(
    'we_cycle_a',
    run_limit=_LIMIT_A,
    version=1,
    execution=horsies.Execution.SHARED,
    queue=_QUEUE,
    deadline=timedelta(hours=1),
    retention=horsies.Retention.days(7),
)
async def _cycle_a(ctx: horsies.AsyncWorkflowContext, number: int) -> horsies.WorkflowResult[int]:
    await ctx.run_child(_cycle_b, number)
    return horsies.Ok(number)


@horsies.durable_function(
    'we_cycle_b',
    run_limit=_LIMIT_B,
    version=1,
    execution=horsies.Execution.SHARED,
    queue=_QUEUE,
    deadline=timedelta(hours=1),
    retention=horsies.Retention.days(7),
)
async def _cycle_b(ctx: horsies.AsyncWorkflowContext, number: int) -> horsies.WorkflowResult[int]:
    await ctx.run_child(_cycle_a, number)
    return horsies.Ok(number)


@horsies.durable_function(
    'we_through_a',
    run_limit=_LIMIT_A,
    version=1,
    execution=horsies.Execution.SHARED,
    queue=_QUEUE,
    deadline=timedelta(hours=1),
    retention=horsies.Retention.days(7),
)
async def _through_a(ctx: horsies.AsyncWorkflowContext, number: int) -> horsies.WorkflowResult[int]:
    await ctx.run_child(_through_unlimited, number)
    return horsies.Ok(number)


@horsies.durable_function(
    'we_through_unlimited',
    version=1,
    execution=horsies.Execution.SHARED,
    queue=_QUEUE,
    deadline=timedelta(hours=1),
    retention=horsies.Retention.days(7),
)
async def _through_unlimited(ctx: horsies.AsyncWorkflowContext, number: int) -> horsies.WorkflowResult[int]:
    await ctx.run_child(_through_a, number)
    return horsies.Ok(number)


UNLIMITED_DURABLE_PARENT = horsies.Definitions(tasks=(_task,), workflows=(_durable_parent, _limited_child))
UNLIMITED_GRAPH_PARENT = horsies.Definitions(tasks=(_task,), workflows=(_graph_parent, _limited_child))
LIMIT_CYCLE = horsies.Definitions(tasks=(_task,), workflows=(_cycle_a, _cycle_b))
LIMIT_CYCLE_THROUGH_UNLIMITED = horsies.Definitions(tasks=(_task,), workflows=(_through_a, _through_unlimited))
