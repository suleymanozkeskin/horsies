# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Code schedules on the test runtime: the stored state before a fire, and the fire of a due schedule at a step."""

from __future__ import annotations

from datetime import timedelta
from zoneinfo import ZoneInfo

import pytest

import horsies
from tests.flow_support import FLOW_TASKS, Num, ok_task, open_runtime, run_idle, task_run_count

_SCHEDULE = horsies.Schedule(
    'tr_every_minute',
    ok_task,
    Num(n=4),
    pattern=horsies.SchedulePattern.interval(timedelta(minutes=1)),
    timezone=ZoneInfo('UTC'),
    catch_up=1,
)
DEFINITIONS = horsies.Definitions(tasks=FLOW_TASKS, schedules=(_SCHEDULE,))


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_code_schedule_is_stored_with_a_next_fire_after_the_clock_and_no_fire_and_makes_no_run_before_it_is_due(
    db_url: str,
) -> None:
    runtime = await open_runtime(DEFINITIONS, db_url)
    async with runtime:
        now = await runtime.clock.now()
        assert isinstance(now, horsies.Ok), now
        state = await runtime.app.schedules.state('tr_every_minute')
        fires = await runtime.app.schedules.fires('tr_every_minute', page_size=10)
        await run_idle(runtime)
        runs = await task_run_count(db_url)
    assert isinstance(state, horsies.Found), state
    assert state.value.owner is horsies.ScheduleOwner.CODE
    assert state.value.state is horsies.ScheduleStateCode.FIRING
    assert state.value.next_fire_at is not None and state.value.next_fire_at > now.value
    assert isinstance(fires, horsies.Found) and fires.value.items == ()
    assert runs == 0


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.xfail(
    strict=True,
    reason=(
        'a due schedule fires at a step of the test runtime (TestRuntime.step: "a schedule fire"): after the clock '
        'passes next_fire_at, run_until_idle runs 0 steps, the fire history stays empty and no task run exists'
    ),
)
async def test_a_schedule_that_is_due_on_the_test_clock_fires_at_the_next_step_and_its_task_run_completes(db_url: str) -> None:
    runtime = await open_runtime(DEFINITIONS, db_url)
    async with runtime:
        assert isinstance(await runtime.clock.advance(timedelta(minutes=2)), horsies.Ok)
        await run_idle(runtime)
        fires = await runtime.app.schedules.fires('tr_every_minute', page_size=10)
    assert isinstance(fires, horsies.Found), fires
    assert len(fires.value.items) >= 1
