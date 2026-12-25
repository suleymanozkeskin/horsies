"""The worker app of `test_stopped_database_step_live.py`: durable functions whose database step runs one long statement."""

from __future__ import annotations

from datetime import timedelta
from typing import Final

import horsies
from tests import environment

WEEK: Final = horsies.Retention.days(7)
LONG_STATEMENT: Final = 'SELECT pg_sleep(50)'
"""The statement of the step: far longer than the time in which a stop must end it."""


@horsies.database_step_task('stopped_step', timeout=timedelta(seconds=55))
async def long_step(tx: horsies.AsyncCallerTransaction, number: int) -> horsies.DatabaseStepResult[int]:
    await tx.connection.execute('INSERT INTO stopped_step_writes (number) VALUES ($1)', (number,))
    await tx.connection.execute(LONG_STATEMENT, ())
    return horsies.Ok(number)


async def _run_the_step(ctx: horsies.AsyncWorkflowContext, number: int) -> horsies.WorkflowResult[int]:
    match await ctx.run_database_step(long_step, number):
        case horsies.Completed(value):
            return horsies.Ok(value)
        case horsies.NotCompleted():
            return horsies.Ok(-1)


@horsies.durable_function(
    'stopped_step_on_a_shared_child',
    version=1,
    execution=horsies.Execution.SHARED,
    deadline=timedelta(minutes=5),
    retention=WEEK,
    other_targets=(long_step,),
)
async def on_a_shared_child(ctx: horsies.AsyncWorkflowContext, number: int) -> horsies.WorkflowResult[int]:
    return await _run_the_step(ctx, number)


@horsies.durable_function(
    'stopped_step_on_an_isolated_child',
    version=1,
    execution=horsies.Execution.ISOLATED,
    deadline=timedelta(minutes=5),
    retention=WEEK,
    other_targets=(long_step,),
)
async def on_an_isolated_child(ctx: horsies.AsyncWorkflowContext, number: int) -> horsies.WorkflowResult[int]:
    return await _run_the_step(ctx, number)


DEFINITIONS = horsies.Definitions(tasks=(long_step,), workflows=(on_a_shared_child, on_an_isolated_child))


def __getattr__(name: str) -> horsies.AsyncHorsies:
    if name != 'app':
        raise AttributeError(name)
    created = horsies.AsyncHorsies.create(
        DEFINITIONS,
        database=horsies.Database(url=environment.app_database_url()),
        worker=horsies.Worker(
            'stopped-step',
            shared_async=horsies.SharedAsyncProcesses(count=1, seats_per_process=2, max_drain_time=timedelta(seconds=5)),
            isolated=horsies.IsolatedProcesses(count=1),
            workflows=horsies.WorkflowPolicy(wake_up_crash_limit=2),
        ),
    )
    assert isinstance(created, horsies.Ok), created
    return created.value
