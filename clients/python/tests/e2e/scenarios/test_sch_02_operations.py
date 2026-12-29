# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario SCH-02 (schedules): two schedulers, pause and resume of a graph schedule, a fire by hand, a data schedule
made, changed and removed, and refused schedule definitions."""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any, Final

import pytest

import perennial
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import open_app, wait_until
from tests.e2e.scenarios.helpers_a import STEP_BOUND, check_fresh_app_reads, live_worker_id
from tests.e2e.scenarios.helpers_g import (
    UTC,
    database_time,
    datetime_key,
    check_catch_up,
    fires_of,
    pass_database_time,
    wait_fires,
)
from tests.e2e.scenarios.programs.common import Mode
from tests.e2e.scenarios.programs.sched_ops import (
    AUDIT_CHANGED_EVERY,
    AUDIT_FIRST_EVERY,
    NIGHTLY_CATCH_UP,
    NIGHTLY_EVERY,
    Done,
    Label,
    program,
)

FIRES_SEEN: Final = 5
"""The fires of `tick` that the two schedulers must have made before the scenario goes on."""
PAUSE_FOR: Final = 3 * NIGHTLY_EVERY + timedelta(seconds=1)
"""The pause of `nightly`: more than `NIGHTLY_CATCH_UP` fire times pass, so some are skipped."""
SETTLE: Final = timedelta(seconds=2)
"""Time after a pause or a removal for a fire that the scheduler had decided before the command to commit."""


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
        # guarantee: SC2
        assert len({f.fire_time for f in ticks}) == len(ticks), 'a fire time listed twice'
        # guarantee: SC10
        assert len({f.run_id for f in ticks}) == len(ticks), f'one run for two fire times: {ticks}'

        # Pause and resume of the graph schedule: no fire while paused; after the resume, the newest catch_up fire
        # times that were missed fire once each, oldest first, and the older ones are skipped and counted.
        await wait_fires(app, 'nightly', 2)
        paused = await app.schedules.pause('nightly', reason='scenario')
        # guarantee: SC11
        assert isinstance(paused, perennial.Applied), paused
        paused_at = await pass_database_time(app, SETTLE, 'the pause settled')
        before = await fires_of(app, 'nightly')
        last_before = before[-1].fire_time
        await pass_database_time(app, PAUSE_FOR, 'the pause window passed')
        during = await fires_of(app, 'nightly')
        # guarantee: SC12
        assert [f.fire_time for f in during] == [f.fire_time for f in before], 'a fire while the schedule was paused'
        state = await app.schedules.state('nightly')
        assert isinstance(state, perennial.Found) and state.value.state is perennial.ScheduleStateCode.PAUSED, state
        # A restart of both schedulers keeps the paused state and fires nothing during the pause window.
        for worker in workers:
            worker.terminate()
        workers = [scenario.workers.start(locator, name='w3'), scenario.workers.start(locator, name='w4')]
        for worker in workers:
            await live_worker_id(app, worker.pid)
        restarted_at = await database_time(app)

        async def tick_after_the_restart() -> bool | None:
            return True if any(f.fire_time > restarted_at for f in await fires_of(app, 'tick')) else None

        await wait_until(tick_after_the_restart, bound=STEP_BOUND, what='a tick fire by a restarted scheduler')
        await pass_database_time(app, 3 * NIGHTLY_EVERY, 'paused schedule across scheduler restart')
        restarted_state = await app.schedules.state('nightly')
        # guarantee: SC11
        assert isinstance(restarted_state, perennial.Found) and restarted_state.value.state is perennial.ScheduleStateCode.PAUSED, restarted_state
        after_restart = await fires_of(app, 'nightly')
        # guarantee: SC11
        assert [f.fire_time for f in after_restart] == [f.fire_time for f in before], 'a fire after restart while paused'
        resumed = await app.schedules.resume('nightly', reason='scenario')
        # guarantee: SC3
        assert isinstance(resumed, perennial.Applied), resumed

        async def caught_up() -> list[perennial.FiredRun] | None:
            after = [f for f in await fires_of(app, 'nightly') if f.fire_time > last_before]
            return after if len(after) >= NIGHTLY_CATCH_UP + 1 else None

        after = await wait_until(caught_up, bound=STEP_BOUND, what='the catch-up fires of nightly after the resume')
        await check_catch_up(app, prog.nightly_graph, after, last_before, NIGHTLY_EVERY, NIGHTLY_CATCH_UP, subject='nightly')
        # guarantee: SC4
        assert paused_at >= last_before

        # A fire by hand: Fired once, then AlreadyFired with the same run.
        by_hand = (last_before - timedelta(hours=1)).replace(microsecond=0)
        fired = await app.schedules.fire('tick', fire_time=by_hand, reason='scenario')
        assert isinstance(fired, perennial.Fired), fired
        run = fired.run
        assert isinstance(run, perennial.TaskRunRef) and run.task_name == prog.tick.name, run
        again = await app.schedules.fire('tick', fire_time=by_hand, reason='scenario')
        assert isinstance(again, perennial.AlreadyFired) and again.run == run and again.fire_time == fired.fire_time, again
        assert isinstance(await app.wait(run, max_wait=STEP_BOUND), perennial.Completed)
        listed = [f for f in await fires_of(app, 'tick') if f.fire_time == fired.fire_time]
        assert len(listed) == 1 and listed[0].run_id == run.id, listed

        # A data schedule: made, changed (its next fire is recomputed) and removed (no more fires).
        created = await app.schedules.create(
            'audit', prog.audit, Label(label='audit'), pattern=perennial.SchedulePattern.interval(AUDIT_FIRST_EVERY),
            timezone=UTC, catch_up=1, reason='scenario',
        )
        assert isinstance(created, perennial.ScheduleCreated), created
        created_again = await app.schedules.create(
            'audit', prog.audit, Label(label='audit'), pattern=perennial.SchedulePattern.interval(AUDIT_FIRST_EVERY),
            timezone=UTC, catch_up=1, reason='scenario',
        )
        assert isinstance(created_again, perennial.ScheduleAlreadyCreated) and created_again.name == 'audit', created_again
        taken = await app.schedules.create(
            'audit', prog.audit, Label(label='other'), pattern=perennial.SchedulePattern.interval(AUDIT_FIRST_EVERY),
            timezone=UTC, catch_up=1, reason='scenario',
        )
        assert isinstance(taken, perennial.ScheduleNameTaken), taken
        code_name = await app.schedules.create(
            'tick', prog.audit, Label(label='audit'), pattern=perennial.SchedulePattern.interval(AUDIT_FIRST_EVERY),
            timezone=UTC, catch_up=1, reason='scenario',
        )
        assert isinstance(code_name, perennial.ScheduleNameTaken), code_name
        zero = await app.schedules.create(
            'zero', prog.audit, Label(label='zero'), pattern=perennial.SchedulePattern.interval(timedelta(0)),
            timezone=UTC, catch_up=1, reason='scenario',
        )
        assert isinstance(zero, perennial.ScheduleNotCreated), zero
        await wait_fires(app, 'audit', 2)
        changed = await app.schedules.change(
            'audit', prog.audit, Label(label='audit'), pattern=perennial.SchedulePattern.interval(AUDIT_CHANGED_EVERY),
            timezone=UTC, catch_up=1, reason='scenario',
        )
        assert isinstance(changed, perennial.Applied), changed
        changed_at = await database_time(app)
        audit_state = await app.schedules.state('audit')
        assert isinstance(audit_state, perennial.Found), audit_state
        assert audit_state.value.next_fire_at is not None
        assert audit_state.value.next_fire_at >= changed_at + AUDIT_CHANGED_EVERY - SETTLE, audit_state.value
        assert audit_state.value.next_fire_at <= changed_at + AUDIT_CHANGED_EVERY + STEP_BOUND, audit_state.value
        await pass_database_time(app, SETTLE, 'the change settled')
        audit_fires_after_change = len(await fires_of(app, 'audit'))
        audit_fires = await fires_of(app, 'audit')
        removed = await app.schedules.remove('audit', reason='scenario')
        assert isinstance(removed, perennial.Applied), removed
        gone = await app.schedules.state('audit')
        assert isinstance(gone, perennial.NotRead) and isinstance(gone.reason, perennial.ScheduleWasRemoved), gone

        # Stop the code schedules, let the open runs end, and compare the runs with the fires.
        for name in ('tick', 'nightly'):
            stopped = await app.schedules.pause(name, reason='scenario end')
            assert isinstance(stopped, perennial.Applied), stopped
        await pass_database_time(app, SETTLE, 'the schedules stopped')

        async def runs_ended() -> bool | None:
            live = await app.ops.list_runs(perennial.RunFilter.open_task_runs(states=frozenset({perennial.TaskRunStateCode.CLAIMED, perennial.TaskRunStateCode.RUNNING, perennial.TaskRunStateCode.CANCELLING})), page_size=inv.PAGE_SIZE)
            assert isinstance(live, perennial.Found), live
            open_workflows = await app.ops.list_runs(
                perennial.RunFilter.open_workflow_runs(states=frozenset({perennial.WorkflowRunStateCode.ACTIVE})), page_size=inv.PAGE_SIZE
            )
            assert isinstance(open_workflows, perennial.Found), open_workflows
            waiting = await app.ops.list_runs(
                perennial.RunFilter.open_task_runs(states=frozenset({perennial.TaskRunStateCode.WAITING})), page_size=inv.PAGE_SIZE
            )
            assert isinstance(waiting, perennial.Found), waiting
            return True if not (live.value.items or open_workflows.value.items or waiting.value.items) else None

        await wait_until(runs_ended, bound=STEP_BOUND, what='the fired runs ended')
        tick_fires = await fires_of(app, 'tick')
        nightly_fires = await fires_of(app, 'nightly')
        # Every fire of every schedule is listed once with its run, and every fired run ended COMPLETED with the
        # ScheduledFire origin of its fire time, on every end surface and on a fresh app.
        fresh_reads: list[tuple[Any, object]] = []
        for name, fires, target in (
            ('tick', tick_fires, prog.tick), ('nightly', nightly_fires, prog.nightly_graph), ('audit', audit_fires, prog.audit),
        ):
            assert len({f.fire_time for f in fires}) == len(fires), f'{name}: a fire time listed twice'
            assert len({f.run_id for f in fires}) == len(fires), f'{name}: one run for two fire times: {fires}'
            for fire in fires:
                origin = perennial.ScheduledFire(schedule=name, fire_time=fire.fire_time)
                expected_end = perennial.Completed(Done(label=name))
                if isinstance(target, perennial.Task):
                    assert isinstance(fire.run_id, perennial.TaskRunId), fire
                    task_ref = target.ref(fire.run_id)
                    await inv.check_origin(app, task_ref, origin)
                    # guarantee: T05p
                    assert await app.wait(task_ref, max_wait=timedelta(0)) == expected_end, (fire, expected_end)
                    state = await app.state(task_ref)
                    assert isinstance(state, perennial.Found) and state.value.state == perennial.RunEnded(
                        end=perennial.RunEndKind.COMPLETED
                    ), (fire, state)
                    # No task run is made before its fire time.
                    # guarantee: SC11
                    assert state.value.sent_at >= fire.fire_time, (name, fire, state.value.sent_at)
                    fresh_reads.append((task_ref, expected_end))
                else:
                    assert isinstance(fire.run_id, perennial.WorkflowRunId), fire
                    workflow_ref = target.ref(fire.run_id)
                    wf_state = await app.state(workflow_ref)
                    assert isinstance(wf_state, perennial.Found), (fire, wf_state)
                    # No workflow run is made before its fire time.
                    # guarantee: SC11
                    assert wf_state.value.started_at >= fire.fire_time, (name, fire, wf_state.value.started_at)
                    await inv.check_origin(app, workflow_ref, origin)
                    await inv.check_workflow_end(app, workflow_ref, perennial.RunEndKind.COMPLETED, expected_end)
                    fresh_reads.append((workflow_ref, expected_end))
        await check_fresh_app_reads(prog.definitions, scenario.url, fresh_reads)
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
