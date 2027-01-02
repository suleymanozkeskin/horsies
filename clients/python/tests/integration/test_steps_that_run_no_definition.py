"""`app.step` of a step that runs no task and no workflow: its value is never given as the output of the definition that
the call names."""

from __future__ import annotations

from datetime import timedelta

import pytest

import perennial
from tests.flow_support import open_runtime, run_idle
from tests.task_support import WEEK, shared_task


@shared_task('no_definition_charge', retention=WEEK)
async def _charge(attempt: perennial.AsyncAttempt, cents: int) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(cents)


def _discount() -> int:
    return 42


@perennial.durable_function(
    'no_definition_order',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=5)),
    retention=WEEK,
    other_targets=(_charge,),
)
async def _order(ctx: perennial.AsyncWorkflowContext, cents: int) -> perennial.WorkflowResult[int]:
    """Step 1 records the discount, and step 2 charges the rest."""
    discount = await ctx.record(_discount)
    assert isinstance(discount, perennial.Ok), discount
    match await ctx.run_step(_charge, cents - discount.value):
        case perennial.Completed(charged):
            return perennial.Ok(charged)
        case other:
            return other


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_recorded_value_is_not_given_as_the_output_of_a_task(db_url: str) -> None:
    definitions = perennial.Definitions(tasks=(_charge,), workflows=(_order,))
    async with await open_runtime(definitions, db_url) as rt:
        started = await rt.app.start(_order, 500)
        assert isinstance(started, perennial.Started), started
        _ = await run_idle(rt)
        charged = await rt.app.step(started.run, 2, _charge)
        recorded = await rt.app.step(started.run, 1, _charge)
    assert isinstance(charged, perennial.Found), charged
    assert charged.value.outcome == perennial.Completed(458), charged
    assert isinstance(recorded, perennial.NotRead), recorded
    assert isinstance(recorded.reason, perennial.InvalidCall), recorded
    assert recorded.reason.code is perennial.InvalidCallCode.STEP_OF_ANOTHER_DEFINITION, recorded
    assert recorded.reason.field == 'step', recorded
    assert 'RECORDED_VALUE' in (recorded.reason.detail or ''), recorded
