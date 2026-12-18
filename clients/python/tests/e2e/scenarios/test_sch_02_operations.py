# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario SCH-02 (schedules): two schedulers, pause and resume of a graph schedule, a fire by hand, a data schedule
made, changed and removed, and refused schedule definitions."""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any, Final

import pytest

import horsies
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import open_app, wait_until, when_range_open
from tests.e2e.scenarios.helpers_a import STEP_BOUND, live_worker_id
from tests.e2e.scenarios.programs.common import Mode
from tests.e2e.scenarios.programs.sched_ops import (
    AUDIT_CHANGED_EVERY,
    AUDIT_FIRST_EVERY,
    NIGHTLY_CATCH_UP,
    NIGHTLY_EVERY,
    UTC,
    Label,
    program,
)

FIRES_SEEN: Final = 5
"""The fires of `tick` that the two schedulers must have made before the scenario goes on."""
PAUSE_FOR: Final = 3 * NIGHTLY_EVERY + timedelta(seconds=1)
"""The pause of `nightly`: more than `NIGHTLY_CATCH_UP` fire times pass, so some are skipped."""
SETTLE: Final = timedelta(seconds=2)
"""Time after a pause or a removal for a fire that the scheduler had decided before the command to commit."""


async def history_of(app: horsies.AsyncHorsies, name: str) -> list[Any]:
    """The fire history of a schedule: every entry (a fired run or a refusal), oldest first."""
    entries: list[Any] = []
    after: horsies.PageCursor | None = None
    for _ in range(inv.PAGE_BOUND):
        found = await app.schedules.fires(name, page_size=inv.PAGE_SIZE, after=after)
        assert isinstance(found, horsies.Found), (name, found)
        entries.extend(found.value.items)
        after = found.value.next_page
        if after is None:
            return sorted(entries, key=lambda entry: entry.fire_time)
    raise AssertionError(f'{name}: more than {inv.PAGE_BOUND} pages of fires')


async def fires_of(app: horsies.AsyncHorsies, name: str) -> list[Any]:
    """The fires of a schedule that made a run. A fire time that the scheduler met before the worker opened the id
    range of the new database is refused `ID_RANGE_CLOSED` and stays refused; no other refusal may appear."""
    entries = await history_of(app, name)
    for entry in entries:
        if isinstance(entry, horsies.FireRefused):
            assert entry.code is horsies.ReasonCode.ID_RANGE_CLOSED, f'{name}: {entry}'
    return [entry for entry in entries if isinstance(entry, horsies.FiredRun)]


async def database_time(app: horsies.AsyncHorsies) -> datetime:
    read = await app.ops.database_time()
    assert isinstance(read, horsies.Found), read
    return read.value


async def pass_database_time(app: horsies.AsyncHorsies, span: timedelta, what: str) -> datetime:
    """Wait until the database clock has advanced by `span`; gives the time that it read at the end."""
    until = (await database_time(app)) + span

    async def read() -> datetime | None:
        now = await database_time(app)
        return now if now >= until else None

    return await wait_until(read, bound=span + STEP_BOUND, what=what)


async def wait_fires(app: horsies.AsyncHorsies, name: str, count: int) -> list[Any]:
    async def read() -> list[Any] | None:
        fires = await fires_of(app, name)
        return fires if len(fires) >= count else None

    try:
        return await wait_until(read, bound=STEP_BOUND, what=f'{count} fires of {name}')
    except AssertionError as failure:
        state = await app.schedules.state(name)
        raise AssertionError(f'{failure}: {await fires_of(app, name)}; state {state}') from failure


def grid_points(anchor: datetime, step: timedelta, after: datetime, until: datetime) -> list[datetime]:
    """The fire times `anchor + k * step` in the open-closed window `(after, until]`."""
    first = anchor + step * (((after - anchor) // step) + 1)
    points: list[datetime] = []
    current = first
    while current <= until:
        points.append(current)
        current += step
    return points


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_sch_02_two_schedulers_pause_resume_fire_by_hand_and_a_data_schedule_through_its_life(
    scenario: Scenario,
) -> None:
    prog = program(Mode.SHARED_ASYNC)
    locator = 'tests.e2e.scenarios.programs.sched_ops:app_shared_async'
    workers = [scenario.workers.start(locator, name='w1'), scenario.workers.start(locator, name='w2')]
    async with open_app(prog.definitions, scenario.url) as app:
        for worker in workers:
            await live_worker_id(app, worker.pid)

        # Two schedulers: every fire time of `tick` has one run.
        ticks = await wait_fires(app, 'tick', FIRES_SEEN)
        assert len({f.fire_time for f in ticks}) == len(ticks), 'a fire time listed twice'
        assert len({f.run for f in ticks}) == len(ticks), f'one run for two fire times: {ticks}'

        # Pause and resume of the graph schedule: no fire while paused; after the resume, the newest catch_up fire
        # times that were missed fire once each, oldest first, and the older ones are skipped and counted.
        await wait_fires(app, 'nightly', 2)
        paused = await app.schedules.pause('nightly', reason='scenario')
        assert isinstance(paused, horsies.Applied), paused
        paused_at = await pass_database_time(app, SETTLE, 'the pause settled')
        before = await fires_of(app, 'nightly')
        last_before = before[-1].fire_time
        await pass_database_time(app, PAUSE_FOR, 'the pause window passed')
        during = await fires_of(app, 'nightly')
        assert [f.fire_time for f in during] == [f.fire_time for f in before], 'a fire while the schedule was paused'
        state = await app.schedules.state('nightly')
        assert isinstance(state, horsies.Found) and state.value.state is horsies.ScheduleStateCode.PAUSED, state
        resumed = await app.schedules.resume('nightly', reason='scenario')
        assert isinstance(resumed, horsies.Applied), resumed
        resumed_at = await database_time(app)

        async def caught_up() -> list[Any] | None:
            after = [f for f in await fires_of(app, 'nightly') if f.fire_time > last_before]
            return after if len(after) >= NIGHTLY_CATCH_UP else None

        after = await wait_until(caught_up, bound=STEP_BOUND, what='the catch-up fires of nightly after the resume')
        missed = grid_points(last_before, NIGHTLY_EVERY, last_before, resumed_at)
        assert len(missed) >= 3, f'the pause missed only {len(missed)} fire times'
        window = [f for f in after if f.fire_time <= resumed_at]
        assert [f.fire_time for f in window] == missed[-NIGHTLY_CATCH_UP:], (
            f'catch-up fire times {[f.fire_time for f in window]}, the newest {NIGHTLY_CATCH_UP} of {missed}'
        )
        assert sum(f.skipped_before for f in window) == len(missed) - NIGHTLY_CATCH_UP, window
        assert paused_at >= last_before

        # A fire by hand: Fired once, then AlreadyFired with the same run.
        by_hand = (last_before - timedelta(hours=1)).replace(microsecond=0)
        fired = await app.schedules.fire('tick', fire_time=by_hand, reason='scenario')
        assert isinstance(fired, horsies.Fired), fired
        again = await app.schedules.fire('tick', fire_time=by_hand, reason='scenario')
        assert isinstance(again, horsies.AlreadyFired) and again.run == fired.run and again.fire_time == fired.fire_time, again
        assert isinstance(await app.wait(prog.tick.ref(fired.run), max_wait=STEP_BOUND), horsies.Completed)
        listed = [f for f in await fires_of(app, 'tick') if f.fire_time == fired.fire_time]
        assert len(listed) == 1 and listed[0].run == fired.run, listed

        # A data schedule: made, changed (its next fire is recomputed) and removed (no more fires).
        created = await app.schedules.create(
            'audit', prog.audit, Label(label='audit'), pattern=horsies.SchedulePattern.interval(AUDIT_FIRST_EVERY),
            timezone=UTC, catch_up=1, reason='scenario',
        )
        assert isinstance(created, horsies.Created), created
        taken = await app.schedules.create(
            'audit', prog.audit, Label(label='audit'), pattern=horsies.SchedulePattern.interval(AUDIT_FIRST_EVERY),
            timezone=UTC, catch_up=1, reason='scenario',
        )
        assert isinstance(taken, horsies.ScheduleNameTaken), taken
        code_name = await app.schedules.create(
            'tick', prog.audit, Label(label='audit'), pattern=horsies.SchedulePattern.interval(AUDIT_FIRST_EVERY),
            timezone=UTC, catch_up=1, reason='scenario',
        )
        assert isinstance(code_name, horsies.ScheduleNameTaken), code_name
        zero = await app.schedules.create(
            'zero', prog.audit, Label(label='zero'), pattern=horsies.SchedulePattern.interval(timedelta(0)),
            timezone=UTC, catch_up=1, reason='scenario',
        )
        assert isinstance(zero, horsies.NotCreated), zero
        await wait_fires(app, 'audit', 2)
        changed = await app.schedules.change(
            'audit', prog.audit, Label(label='audit'), pattern=horsies.SchedulePattern.interval(AUDIT_CHANGED_EVERY),
            timezone=UTC, catch_up=1, reason='scenario',
        )
        assert isinstance(changed, horsies.Applied), changed
        changed_at = await database_time(app)
        audit_state = await app.schedules.state('audit')
        assert isinstance(audit_state, horsies.Found), audit_state
        assert audit_state.value.next_fire_at is not None
        assert audit_state.value.next_fire_at >= changed_at + AUDIT_CHANGED_EVERY - SETTLE, audit_state.value
        await pass_database_time(app, SETTLE, 'the change settled')
        audit_fires_after_change = len(await fires_of(app, 'audit'))
        removed = await app.schedules.remove('audit', reason='scenario')
        assert isinstance(removed, horsies.Applied), removed
        gone = await app.schedules.state('audit')
        assert isinstance(gone, horsies.NotRead) and isinstance(gone.reason, horsies.ScheduleWasRemoved), gone

        # Stop the code schedules, let the open runs end, and compare the runs with the fires.
        for name in ('tick', 'nightly'):
            stopped = await app.schedules.pause(name, reason='scenario end')
            assert isinstance(stopped, horsies.Applied), stopped
        await pass_database_time(app, SETTLE, 'the schedules stopped')

        async def runs_ended() -> bool | None:
            live = await app.ops.list_runs(horsies.RunFilter.live_task_runs(), page_size=inv.PAGE_SIZE)
            assert isinstance(live, horsies.Found), live
            open_workflows = await app.ops.list_runs(
                horsies.RunFilter.workflow_runs(state=horsies.WorkflowRunStateCode.ACTIVE), page_size=inv.PAGE_SIZE
            )
            assert isinstance(open_workflows, horsies.Found), open_workflows
            waiting = await app.ops.list_runs(
                horsies.RunFilter.task_runs(state=horsies.TaskRunStateCode.WAITING), page_size=inv.PAGE_SIZE
            )
            assert isinstance(waiting, horsies.Found), waiting
            return True if not (live.value.items or open_workflows.value.items or waiting.value.items) else None

        await wait_until(runs_ended, bound=STEP_BOUND, what='the fired runs ended')
        tick_fires = await fires_of(app, 'tick')
        nightly_fires = await fires_of(app, 'nightly')
        audit_effects = {e.key for e in ledger.effects(scenario.url) if e.effect == 'audit'}
        assert len(audit_effects) == audit_fires_after_change, (audit_effects, audit_fires_after_change)
        expected: dict[str, set[str]] = {
            'tick': {datetime_key(f.fire_time) for f in tick_fires},
            'nightly': {datetime_key(f.fire_time) for f in nightly_fires},
            'audit': audit_effects,
        }
        applied = {e.effect: set() for e in ledger.effects(scenario.url)}
        for e in ledger.effects(scenario.url):
            applied[e.effect].add(datetime_key(datetime.fromisoformat(e.key)))
        expected['audit'] = {datetime_key(datetime.fromisoformat(k)) for k in audit_effects}
        assert applied == expected, (applied, expected)
        assert ledger.repeats(scenario.url) == [], 'a fire time made two runs'
        await inv.check_no_stuck_run(app)


def datetime_key(value: datetime) -> str:
    """One text for a fire time, whatever time zone its source reads it in."""
    return value.astimezone(UTC).isoformat()
