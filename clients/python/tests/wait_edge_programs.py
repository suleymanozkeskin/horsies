"""The programs of the wait edge tests. Every client has the same three programs with the same names, so the edges
that each client sends can be compared by name.

- `UNLIMITED_DURABLE_PARENT`: a durable parent with no run limit runs a durable child with a run limit.
- `UNLIMITED_GRAPH_PARENT`: a graph parent with no run limit starts the same child.
- `LIMIT_CYCLE`: durable function A (limit A) runs B (limit B), and B runs A.
- `LIMIT_CYCLE_THROUGH_UNLIMITED`: durable function A (limit A) runs U (no limit), and U runs A.
"""

from __future__ import annotations

from datetime import timedelta

import perennial

_QUEUE = perennial.Queue('we_q', priority=1)
_LIMIT_A = perennial.RunLimit('we_limit_a', initial_max_open=1, when_full=perennial.WhenFull.REFUSE)
_LIMIT_B = perennial.RunLimit('we_limit_b', initial_max_open=1, when_full=perennial.WhenFull.REFUSE)


@perennial.task(
    'we_task',
    execution=perennial.Execution.SHARED,
    queue=_QUEUE,
    cancel_grace=timedelta(seconds=1),
    timeout=timedelta(seconds=10),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(7),
)
async def _task(attempt: perennial.AsyncAttempt, number: int) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(number)


@perennial.durable_function(
    'we_limited_child',
    run_limit=_LIMIT_A,
    version=1,
    execution=perennial.Execution.SHARED,
    queue=_QUEUE,
    deadline=perennial.RunDeadline.after(timedelta(hours=1)),
    retention=perennial.Retention.days(7),
)
async def _limited_child(ctx: perennial.AsyncWorkflowContext, number: int) -> perennial.WorkflowResult[int]:
    await ctx.run_step(_task, number)
    return perennial.Ok(number)


@perennial.durable_function(
    'we_parent',
    version=1,
    execution=perennial.Execution.SHARED,
    queue=_QUEUE,
    deadline=perennial.RunDeadline.after(timedelta(hours=1)),
    retention=perennial.Retention.days(7),
)
async def _durable_parent(ctx: perennial.AsyncWorkflowContext, number: int) -> perennial.WorkflowResult[int]:
    await ctx.run_child(_limited_child, number)
    return perennial.Ok(number)


@perennial.graph(
    'we_graph_parent',
    check_inputs=(1,),
    version=1,
    execution=perennial.Execution.SHARED,
    queue=_QUEUE,
    deadline=perennial.RunDeadline.after(timedelta(hours=1)),
    retention=perennial.Retention.days(7),
)
def _graph_parent(builder: perennial.GraphBuilder, number: int) -> perennial.GraphEnd[int]:
    child = builder.child('child', _limited_child, number)
    return builder.end(output=child, completes_when=perennial.AllOf(child))


@perennial.durable_function(
    'we_cycle_a',
    run_limit=_LIMIT_A,
    version=1,
    execution=perennial.Execution.SHARED,
    queue=_QUEUE,
    deadline=perennial.RunDeadline.after(timedelta(hours=1)),
    retention=perennial.Retention.days(7),
)
async def _cycle_a(ctx: perennial.AsyncWorkflowContext, number: int) -> perennial.WorkflowResult[int]:
    await ctx.run_child(_cycle_b, number)
    return perennial.Ok(number)


@perennial.durable_function(
    'we_cycle_b',
    run_limit=_LIMIT_B,
    version=1,
    execution=perennial.Execution.SHARED,
    queue=_QUEUE,
    deadline=perennial.RunDeadline.after(timedelta(hours=1)),
    retention=perennial.Retention.days(7),
)
async def _cycle_b(ctx: perennial.AsyncWorkflowContext, number: int) -> perennial.WorkflowResult[int]:
    await ctx.run_child(_cycle_a, number)
    return perennial.Ok(number)


@perennial.durable_function(
    'we_through_a',
    run_limit=_LIMIT_A,
    version=1,
    execution=perennial.Execution.SHARED,
    queue=_QUEUE,
    deadline=perennial.RunDeadline.after(timedelta(hours=1)),
    retention=perennial.Retention.days(7),
)
async def _through_a(ctx: perennial.AsyncWorkflowContext, number: int) -> perennial.WorkflowResult[int]:
    await ctx.run_child(_through_unlimited, number)
    return perennial.Ok(number)


@perennial.durable_function(
    'we_through_unlimited',
    version=1,
    execution=perennial.Execution.SHARED,
    queue=_QUEUE,
    deadline=perennial.RunDeadline.after(timedelta(hours=1)),
    retention=perennial.Retention.days(7),
)
async def _through_unlimited(ctx: perennial.AsyncWorkflowContext, number: int) -> perennial.WorkflowResult[int]:
    await ctx.run_child(_through_a, number)
    return perennial.Ok(number)


UNLIMITED_DURABLE_PARENT = perennial.Definitions(tasks=(_task,), workflows=(_durable_parent, _limited_child))
UNLIMITED_GRAPH_PARENT = perennial.Definitions(tasks=(_task,), workflows=(_graph_parent, _limited_child))
LIMIT_CYCLE = perennial.Definitions(tasks=(_task,), workflows=(_cycle_a, _cycle_b))
LIMIT_CYCLE_THROUGH_UNLIMITED = perennial.Definitions(tasks=(_task,), workflows=(_through_a, _through_unlimited))
