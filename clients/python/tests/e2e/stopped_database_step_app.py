"""The worker app of `test_stopped_database_step_live.py`: durable functions whose database step runs one long statement."""

from __future__ import annotations

from datetime import timedelta
from typing import Final

import perennial
from tests import environment

WEEK: Final = perennial.Retention.days(7)
LONG_STATEMENT: Final = 'SELECT pg_sleep(50)'
"""The statement of the step: far longer than the time in which a stop must end it."""


@perennial.database_step_task('stopped_step', timeout=timedelta(seconds=55))
async def long_step(tx: perennial.AsyncCallerTransaction, number: int) -> perennial.DatabaseStepResult[int]:
    await tx.connection.execute('INSERT INTO stopped_step_writes (number) VALUES ($1)', (number,))
    await tx.connection.execute(LONG_STATEMENT, ())
    return perennial.Ok(number)


async def _run_the_step(ctx: perennial.AsyncWorkflowContext, number: int) -> perennial.WorkflowResult[int]:
    match await ctx.run_database_step(long_step, number):
        case perennial.Completed(value):
            return perennial.Ok(value)
        case perennial.NotCompleted():
            return perennial.Ok(-1)


@perennial.durable_function(
    'stopped_step_on_a_shared_child',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=5)),
    retention=WEEK,
    other_targets=(long_step,),
)
async def on_a_shared_child(ctx: perennial.AsyncWorkflowContext, number: int) -> perennial.WorkflowResult[int]:
    return await _run_the_step(ctx, number)


@perennial.durable_function(
    'stopped_step_on_an_isolated_child',
    version=1,
    execution=perennial.Execution.ISOLATED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=5)),
    retention=WEEK,
    other_targets=(long_step,),
)
async def on_an_isolated_child(ctx: perennial.AsyncWorkflowContext, number: int) -> perennial.WorkflowResult[int]:
    return await _run_the_step(ctx, number)


DEFINITIONS = perennial.Definitions(tasks=(long_step,), workflows=(on_a_shared_child, on_an_isolated_child))


def __getattr__(name: str) -> perennial.AsyncPerennial:
    if name != 'app':
        raise AttributeError(name)
    created = perennial.AsyncPerennial.create(
        DEFINITIONS,
        database=perennial.Database(url=environment.app_database_url()),
        worker=perennial.Worker(
            'stopped-step',
            shared_async=perennial.SharedAsyncProcesses(count=1, seats_per_process=2, max_drain_time=timedelta(seconds=5)),
            isolated=perennial.IsolatedProcesses(count=1),
            workflows=perennial.WorkflowPolicy(wake_up_crash_limit=2),
        ),
    )
    assert isinstance(created, perennial.Ok), created
    return created.value
