"""`among`: the list of the definitions that one step call, child call or graph node can start. A pick outside the list
quarantines the run, also when the version lists the definition. A pick from the list runs."""

from __future__ import annotations

from datetime import timedelta
from enum import StrEnum

import pytest

import horsies
from tests.task_support import WEEK, shared_task

_QUEUE = horsies.Queue('cc_flows', priority=10)


@shared_task('cc_by_road', retention=WEEK)
async def _by_road(attempt: horsies.AsyncAttempt, value: int) -> horsies.TaskResult[int]:
    _ = attempt
    return horsies.Ok(value)


@shared_task('cc_by_sea', retention=WEEK)
async def _by_sea(attempt: horsies.AsyncAttempt, value: int) -> horsies.TaskResult[int]:
    _ = attempt
    return horsies.Ok(value)


@shared_task('cc_by_air', retention=WEEK)
async def _by_air(attempt: horsies.AsyncAttempt, value: int) -> horsies.TaskResult[int]:
    _ = attempt
    return horsies.Ok(value)


@horsies.database_step_task('cc_book_road', timeout=timedelta(seconds=10), retry=horsies.Retry.none())
async def _book_road(tx: horsies.AsyncCallerTransaction, value: int) -> horsies.DatabaseStepResult[int]:
    _ = tx
    return horsies.Ok(value)


@horsies.database_step_task('cc_book_sea', timeout=timedelta(seconds=10), retry=horsies.Retry.none())
async def _book_sea(tx: horsies.AsyncCallerTransaction, value: int) -> horsies.DatabaseStepResult[int]:
    _ = tx
    return horsies.Ok(value)


@horsies.database_step_task('cc_book_air', timeout=timedelta(seconds=10), retry=horsies.Retry.none())
async def _book_air(tx: horsies.AsyncCallerTransaction, value: int) -> horsies.DatabaseStepResult[int]:
    _ = tx
    return horsies.Ok(value)


@horsies.durable_function(
    'cc_road_flow', version=1, execution=horsies.Execution.SHARED, queue=_QUEUE, deadline=timedelta(hours=1), retention=WEEK
)
async def _road_flow(ctx: horsies.AsyncWorkflowContext, value: int) -> horsies.WorkflowResult[int]:
    _ = ctx
    return horsies.Ok(value)


@horsies.durable_function(
    'cc_sea_flow', version=1, execution=horsies.Execution.SHARED, queue=_QUEUE, deadline=timedelta(hours=1), retention=WEEK
)
async def _sea_flow(ctx: horsies.AsyncWorkflowContext, value: int) -> horsies.WorkflowResult[int]:
    _ = ctx
    return horsies.Ok(value)


@horsies.durable_function(
    'cc_air_flow', version=1, execution=horsies.Execution.SHARED, queue=_QUEUE, deadline=timedelta(hours=1), retention=WEEK
)
async def _air_flow(ctx: horsies.AsyncWorkflowContext, value: int) -> horsies.WorkflowResult[int]:
    _ = ctx
    return horsies.Ok(value)


class Form(StrEnum):
    RUN_STEP = 'RUN_STEP'
    START_STEP = 'START_STEP'
    START_STEPS = 'START_STEPS'
    RUN_INLINE_STEP = 'RUN_INLINE_STEP'
    RUN_DATABASE_STEP = 'RUN_DATABASE_STEP'
    RUN_CHILD = 'RUN_CHILD'
    START_CHILD = 'START_CHILD'


async def _call(ctx: horsies.AsyncWorkflowContext, form: Form, in_the_list: bool) -> None:
    """Makes the call `form`. Its list names both definitions. With `in_the_list` the code picks one of them, and else the
    definition by air, which the version lists for another call."""
    task = _by_road if in_the_list else _by_air
    booking = _book_road if in_the_list else _book_air
    flow = _road_flow if in_the_list else _air_flow
    match form:
        case Form.RUN_STEP:
            horsies.ignore(await ctx.run_step(task, 1, among=(_by_sea, _by_road)))
        case Form.START_STEP:
            _ = await ctx.start_step(task, 1, among=(_by_sea, _by_road))
        case Form.START_STEPS:
            _ = await ctx.start_steps(task, [horsies.StepItem(1), horsies.StepItem(2)], among=(_by_sea, _by_road))
        case Form.RUN_INLINE_STEP:
            horsies.ignore(await ctx.run_inline_step(task, 1, among=(_by_sea, _by_road)))
        case Form.RUN_DATABASE_STEP:
            horsies.ignore(await ctx.run_database_step(booking, 1, among=(_book_sea, _book_road)))
        case Form.RUN_CHILD:
            horsies.ignore(await ctx.run_child(flow, 1, among=(_sea_flow, _road_flow)))
        case Form.START_CHILD:
            _ = await ctx.start_child(
                flow, 1, when_parent_ends=horsies.ChildAtParentEnd.CANCEL, among=(_sea_flow, _road_flow)
            )


@horsies.durable_function(
    'cc_flow',
    version=1,
    execution=horsies.Execution.SHARED,
    queue=_QUEUE,
    deadline=timedelta(hours=1),
    retention=WEEK,
    other_targets=(_by_air, _book_air, _air_flow),
)
async def _flow(ctx: horsies.AsyncWorkflowContext, call: tuple[Form, bool]) -> horsies.WorkflowResult[str]:
    form, in_the_list = call
    await _call(ctx, form, in_the_list)
    return horsies.Ok('ended')


@horsies.graph(
    'cc_graph',
    version=1,
    execution=horsies.Execution.SHARED,
    queue=_QUEUE,
    deadline=timedelta(hours=1),
    retention=WEEK,
    check_inputs=(True,),
    other_targets=(_by_air, _air_flow),
)
def _graph(g: horsies.GraphBuilder, in_the_list: bool) -> horsies.GraphEnd[int]:
    first = g.task('task', _by_road if in_the_list else _by_air, 1, among=(_by_sea, _by_road))
    second = g.child('child', _road_flow if in_the_list else _air_flow, 1, among=(_sea_flow, _road_flow))
    return g.end(output=first, completes_when=horsies.AllOf(first, second))


_DEFS = horsies.Definitions(
    tasks=(_by_road, _by_sea, _by_air, _book_road, _book_sea, _book_air),
    workflows=(_road_flow, _sea_flow, _air_flow, _flow, _graph),
)


async def _end_of(db_url: str, form: Form | None, in_the_list: bool) -> str:
    """How the run of the graph (no `form`) or of the durable function ended: `ended`, or the reason and the detail of its
    quarantine."""
    created = await horsies.TestRuntime.create(_DEFS, url=db_url)
    assert isinstance(created, horsies.Ok), created
    async with created.value as rt:
        started = (
            await rt.app.start(_graph, in_the_list) if form is None else await rt.app.start(_flow, (form, in_the_list))
        )
        assert isinstance(started, horsies.Started), started
        idle = await rt.run_until_idle(max_items=200)
        assert isinstance(idle, horsies.Ok), idle
        found = await rt.app.state(started.run)
        assert isinstance(found, horsies.Found), found
        match found.value.state:
            case horsies.WorkflowRunQuarantined(quarantine=held):
                return f'{held.reason.value}: {held.detail}'
            case horsies.RunEnded():
                return 'ended'
            case other:
                return f'open: {other}'


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize('form', list(Form))
async def test_a_pick_outside_the_list_of_its_call_quarantines_the_run_with_its_reason(db_url: str, form: Form) -> None:
    end = await _end_of(db_url, form, in_the_list=False)
    assert end.startswith('STEP_NOT_IN_DEFINITIONS: '), end
    assert "is not in the call's among list" in end, end


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize('form', list(Form))
async def test_a_pick_from_the_list_of_its_call_runs(db_url: str, form: Form) -> None:
    assert await _end_of(db_url, form, in_the_list=True) == 'ended'


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_graph_node_outside_the_list_of_its_call_refuses_the_build(db_url: str) -> None:
    end = await _end_of(db_url, None, in_the_list=False)
    assert end.startswith('GRAPH_BUILD_REFUSED: the graph build has 2 problem(s); NODE_DEFINITION_NOT_IN_CANDIDATES: '), end


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_graph_node_from_the_list_of_its_call_runs(db_url: str) -> None:
    assert await _end_of(db_url, None, in_the_list=True) == 'ended'
