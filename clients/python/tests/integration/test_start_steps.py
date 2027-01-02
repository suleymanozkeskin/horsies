"""`ctx.start_steps`: one call starts a queued step for each item, in item order. An item that is refused is a step that
failed, and a list that the engine or the client refuses starts no step."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any, cast

import pytest

import perennial

import perennial.sets
from tests.flow_support import FlowError, Num, open_runtime, run_idle, run_state_of, task_run_count
from tests.task_support import WEEK, shared_task

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

HOUR = timedelta(hours=1)
LONG_AGO = datetime(2020, 1, 1, tzinfo=UTC)
ABOVE_ONE_CALL = 1_001
"""One item more than one call to the engine takes, so the client makes two."""


@shared_task('start_steps_halve', retention=WEEK)
async def halve(attempt: perennial.AsyncAttempt, value: Num) -> perennial.TaskResult[int, FlowError]:
    _ = attempt
    return perennial.Err(FlowError(why=f'odd:{value.n}')) if value.n % 2 else perennial.Ok(value.n // 2)


def _text_of(outcome: perennial.sets.StepOutcome[int, FlowError]) -> str:
    match outcome:
        case perennial.Completed(value):
            return str(value)
        case FlowError(why=why):
            return why
        case perennial.NotCompleted(reason=reason):
            return type(reason).__name__


@perennial.durable_function(
    'start_steps_fan_out', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.after(HOUR), retention=WEEK, other_targets=(halve,)
)
async def fan_out(ctx: perennial.AsyncWorkflowContext, count: int) -> perennial.WorkflowResult[list[str]]:
    """Halves the numbers below `count`; the last one gets a deadline that passed long ago."""
    items = [perennial.StepItem(Num(n=n)) for n in range(count - 1)]
    late = perennial.StepItem(Num(n=count), start_by=perennial.FirstAttempt(LONG_AGO))
    pending = await ctx.start_steps(halve, [*items, late])
    return perennial.Ok([_text_of(outcome) for outcome in await ctx.wait_all_list(pending)])


@perennial.durable_function(
    'start_steps_count', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.after(HOUR), retention=WEEK,
    max_steps_per_segment=2_000,
)
async def start_and_count(ctx: perennial.AsyncWorkflowContext, count: int) -> perennial.WorkflowResult[int]:
    """Starts `count` steps, and ends with the count of their `Pending`."""
    return perennial.Ok(len(await ctx.start_steps(halve, [perennial.StepItem(Num(n=n)) for n in range(count)])))


@perennial.durable_function(
    'start_steps_bad_item', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.after(HOUR), retention=WEEK
)
async def with_a_bad_item(ctx: perennial.AsyncWorkflowContext, value: None) -> perennial.WorkflowResult[int]:
    _ = value
    # SAFETY: the test gives an input of another type than the task declares; the call must refuse it.
    bad = cast('perennial.StepItem[Num]', perennial.StepItem(cast('Any', 'no number')))
    return perennial.Ok(len(await ctx.start_steps(halve, [perennial.StepItem(Num(n=1)), bad])))


DEFINITIONS = perennial.Definitions(tasks=(halve,), workflows=(fan_out, start_and_count, with_a_bad_item))


async def test_the_answers_stand_in_item_order_and_a_refused_item_stops_no_other(db_url: str) -> None:
    runtime = await open_runtime(DEFINITIONS, db_url)
    async with runtime:
        started = await runtime.app.start(fan_out, 6)
        assert isinstance(started, perennial.Started), started
        await run_idle(runtime)
        ended = await runtime.app.wait(started.run, max_wait=timedelta(seconds=5))
    assert ended == perennial.Completed(['0', 'odd:1', '1', 'odd:3', '2', 'DeadlinePassed'])


async def test_a_list_above_the_items_of_one_call_starts_each_step_once(db_url: str) -> None:
    runtime = await open_runtime(DEFINITIONS, db_url)
    async with runtime:
        started = await runtime.app.start(start_and_count, ABOVE_ONE_CALL)
        assert isinstance(started, perennial.Started), started
        await run_idle(runtime)
        ended = await runtime.app.wait(started.run, max_wait=timedelta(seconds=5))
        task_runs = await task_run_count(db_url)
    assert ended == perennial.Completed(ABOVE_ONE_CALL)
    assert task_runs == ABOVE_ONE_CALL


async def test_an_empty_list_is_an_invalid_call(db_url: str) -> None:
    runtime = await open_runtime(DEFINITIONS, db_url)
    async with runtime:
        started = await runtime.app.start(start_and_count, 0)
        assert isinstance(started, perennial.Started), started
        await run_idle(runtime)
        state = await run_state_of(runtime, started.run)
    assert isinstance(state, perennial.WorkflowRunQuarantined), state
    assert 'start_steps takes 1..=10000 items, got 0' in state.quarantine.detail, state


async def test_an_item_that_does_not_encode_starts_no_step_and_the_defect_names_it(db_url: str) -> None:
    runtime = await open_runtime(DEFINITIONS, db_url)
    async with runtime:
        started = await runtime.app.start(with_a_bad_item, None)
        assert isinstance(started, perennial.Started), started
        await run_idle(runtime)
        state = await run_state_of(runtime, started.run)
        task_runs = await task_run_count(db_url)
    assert isinstance(state, perennial.WorkflowRunQuarantined), state
    assert 'the input of item 1 cannot be encoded' in state.quarantine.detail, state
    assert task_runs == 0
