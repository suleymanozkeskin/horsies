# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario SCH-01 (schedules): one scheduler fires a graph, a durable function and a limited durable flow; catch-up
after downtime; a refused fire; an end hook that starts a durable function."""

from __future__ import annotations

import signal
from datetime import datetime, timedelta
from typing import Any, Final

import pytest

import perennial
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import open_app, wait_until, when_range_open
from tests.e2e.scenarios.helpers_a import STEP_BOUND, check_fresh_app_reads, live_worker_id
from tests.e2e.scenarios.helpers_g import (
    database_time,
    check_catch_up,
    datetime_key,
    fires_of,
    history_of,
    pass_database_time,
    pids_of,
    wait_fires,
)
from tests.e2e.scenarios.programs.back_office import (
    EVERY,
    QUOTA_HOLD_GATE,
    QUOTA_LIMIT_NAME,
    ROLLUP_QUEUE,
    create_rollup_builds,
    SYNC_CATCH_UP,
    Done,
    QuotaIn,
    program,
    rollup_build_pids,
)
from tests.e2e.scenarios.programs.common import Mode

FIRES_BEFORE_DOWNTIME: Final = 3
DOWNTIME: Final = 4 * EVERY + timedelta(seconds=1)
"""The scheduler is down for more than `SYNC_CATCH_UP` fire times, so some are skipped."""
SCHEDULES: Final = ('rollup', 'sync', 'quota')
ALLOWED_REFUSALS: Final = {
    'rollup': frozenset({perennial.FireRefusalCode.ID_RANGE_CLOSED}), 'sync': frozenset({perennial.FireRefusalCode.ID_RANGE_CLOSED}),
    'quota': frozenset({perennial.FireRefusalCode.ID_RANGE_CLOSED, perennial.FireRefusalCode.RUN_LIMIT_FULL}),
}
"""The refusals that a schedule may have: the fire times met before the worker opened the id range of the new database, and
for the limited `quota` the fire times that met the one open run (the first run needs a booting seat, the holder holds)."""


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_sch_01_a_scheduler_fires_a_graph_a_durable_and_a_limited_flow_with_catch_up_a_refusal_and_an_end_hook(
    scenario: Scenario,
) -> None:
    prog = program(Mode.SHARED_ASYNC)
    locator = 'tests.e2e.scenarios.programs.back_office:app_shared_async'
    create_rollup_builds(scenario.url)
    first = scenario.workers.start(locator, name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, first.pid)

        # The scheduler fires a graph, a durable function and a limited durable flow every 2 s.
        for name in SCHEDULES:
            await wait_fires(app, name, FIRES_BEFORE_DOWNTIME, allowed=ALLOWED_REFUSALS[name])

        # The worker is killed with its scheduler: no drain, no release of a claim. The scheduler is down: the newest
        # SYNC_CATCH_UP missed fire times of `sync` fire once each, oldest first; the older ones are skipped and counted.
        sync_before = await fires_of(app, 'sync')
        assert first.alive(), f'the worker ended before the kill: {first.log_tail()}'
        first.kill_tree()
        assert first.process.returncode == -signal.SIGKILL, f'no kill ended the worker: exit code {first.process.returncode}'
        down_since = await database_time(app)
        last_before = max(f.fire_time for f in sync_before)
        await pass_database_time(app, DOWNTIME, 'the scheduler stayed down')
        second = scenario.workers.start(locator, name='w2')
        await live_worker_id(app, second.pid)

        async def caught_up() -> list[perennial.FiredRun] | None:
            after = [f for f in await fires_of(app, 'sync') if f.fire_time > last_before]
            return after if len(after) >= SYNC_CATCH_UP + 1 else None

        after = await wait_until(caught_up, bound=STEP_BOUND, what='the catch-up fires of sync after the restart')
        await check_catch_up(app, prog.sync_accounts, after, last_before, EVERY, SYNC_CATCH_UP, subject='sync')
        # guarantee: T05p
        assert down_since >= sync_before[0].fire_time

        # A long quota_check holds the only place: the next fire of `quota` is refused and stays refused.
        holder_start = await database_time(app)

        async def take_the_place() -> perennial.Started[perennial.DurableRunRef[QuotaIn, Done, object]] | None:
            started = await when_range_open(lambda: app.start(prog.quota_check, QuotaIn(label='holder', hold=True)))
            match started:
                case perennial.Started():
                    return started
                case perennial.NotStarted(reason=perennial.RunLimitFull()):
                    return None  # a scheduled run holds the place for now: try again
                case other:
                    raise AssertionError(f'the holder start gave {other}')

        held = await wait_until(take_the_place, bound=STEP_BOUND, what='the holder taking the only quota place')

        async def refused() -> perennial.FireRefused | None:
            for entry in await history_of(app, 'quota'):
                if (
                    isinstance(entry, perennial.FireRefused) and entry.code is perennial.FireRefusalCode.RUN_LIMIT_FULL
                    and entry.fire_time > holder_start
                ):
                    return entry
            return None

        refusal = await wait_until(refused, bound=STEP_BOUND, what='a refused fire of quota')
        places = await app.limits.list_runs(QUOTA_LIMIT_NAME, role=perennial.LimitPlace.HOLDS_PLACE, page_size=inv.PAGE_SIZE)
        # guarantee: T06p
        assert isinstance(places, perennial.Found) and [p.run_id for p in places.value.items] == [held.run.id], places
        ledger.open_gate(scenario.url, QUOTA_HOLD_GATE)
        # guarantee: T07p
        assert await app.wait(held.run, max_wait=STEP_BOUND) == perennial.Completed(Done(label='holder'))
        quota_fired = len([e for e in await history_of(app, 'quota') if isinstance(e, perennial.FiredRun)])
        await wait_fires(app, 'quota', quota_fired + 2, allowed=ALLOWED_REFUSALS['quota'])
        same_time = [e for e in await history_of(app, 'quota') if e.fire_time == refusal.fire_time]
        # guarantee: T08p
        assert len(same_time) == 1 and isinstance(same_time[0], perennial.FireRefused), same_time

        # The scheduler fires `rollup` while no worker can take its wake-up: the run is committed and its graph is not
        # built. A worker builds it after the queue resumes.
        paused_rollup = await app.queues.pause(ROLLUP_QUEUE.name, reason='sch01: no worker builds the rollup graph')
        assert isinstance(paused_rollup, perennial.Applied), paused_rollup
        paused_at = await database_time(app)

        async def fired_while_paused() -> perennial.FiredRun | None:
            return next((f for f in await fires_of(app, 'rollup') if f.fire_time > paused_at), None)

        unbuilt_fire = await wait_until(fired_while_paused, bound=STEP_BOUND, what='a rollup fire while its queue is paused')
        assert isinstance(unbuilt_fire.run_id, perennial.WorkflowRunId), unbuilt_fire
        unbuilt_ref = prog.daily_rollup.ref(unbuilt_fire.run_id)
        builds_while_paused = len(rollup_build_pids(scenario.url))
        unbuilt_step = await app.step(unbuilt_ref, 'roll', prog.rollup_node)
        # guarantee: T06p
        assert isinstance(unbuilt_step, perennial.NotRead) and isinstance(unbuilt_step.reason, perennial.GraphNotBuiltYet), unbuilt_step
        resumed_rollup = await app.queues.resume(ROLLUP_QUEUE.name, reason='sch01: a worker builds the rollup graph')
        assert isinstance(resumed_rollup, perennial.Applied), resumed_rollup
        assert await app.wait(unbuilt_ref, max_wait=STEP_BOUND) == perennial.Completed(Done(label='rollup'))
        # guarantee: T06p
        assert len(rollup_build_pids(scenario.url)) > builds_while_paused, builds_while_paused

        # Stop the schedules, let the runs end, and compare fires, effects, origins and hooks.
        for name in SCHEDULES:
            stopped = await app.schedules.pause(name, reason='scenario end')
            # guarantee: SC9
            assert isinstance(stopped, perennial.Applied), stopped
        await pass_database_time(app, timedelta(seconds=2), 'the schedules stopped')

        async def runs_ended() -> bool | None:
            not_stopped = perennial.RunFilter.open_workflow_runs(
                states=frozenset({perennial.WorkflowRunStateCode.ACTIVE, perennial.WorkflowRunStateCode.ENDING})
            )
            found = await app.ops.list_runs(not_stopped, page_size=inv.PAGE_SIZE)
            # guarantee: D20p
            assert isinstance(found, perennial.Found), found
            if found.value.items:
                return None
            live = await app.ops.list_runs(perennial.RunFilter.open_task_runs(states=frozenset({perennial.TaskRunStateCode.CLAIMED, perennial.TaskRunStateCode.RUNNING, perennial.TaskRunStateCode.CANCELLING})), page_size=inv.PAGE_SIZE)
            waiting = await app.ops.list_runs(
                perennial.RunFilter.open_task_runs(states=frozenset({perennial.TaskRunStateCode.WAITING})), page_size=inv.PAGE_SIZE
            )
            # guarantee: R27p
            assert isinstance(live, perennial.Found) and isinstance(waiting, perennial.Found)
            return True if not (live.value.items or waiting.value.items) else None

        await wait_until(runs_ended, bound=STEP_BOUND, what='the fired runs and the hook runs ended')
        fired = {name: await fires_of(app, name, allowed=ALLOWED_REFUSALS[name]) for name in SCHEDULES}
        applied: dict[str, set[str]] = {}
        for effect in ledger.effects(scenario.url):
            key = effect.key if effect.effect == 'report' else (
                effect.key if effect.key == 'hand' else datetime_key(datetime.fromisoformat(effect.key))
            )
            applied.setdefault(effect.effect, set()).add(key)
        for name in SCHEDULES:
            expected = {datetime_key(f.fire_time) for f in fired[name]}
            if name == 'quota':
                expected = expected | {'hand'}
            # guarantee: SC8
            assert applied.get(name, set()) == expected, (name, applied.get(name), expected)
        # guarantee: E18p
        assert ledger.repeats(scenario.url) == [], 'a fire time made two runs'

        # lineage and outcome_everywhere for each fired run: its schedule fire time as origin, and its exact
        # completed value through wait, state, end event and feed.
        fresh_reads: list[tuple[Any, object]] = [(held.run, perennial.Completed(Done(label='holder')))]
        for name, target in (('rollup', prog.daily_rollup), ('sync', prog.sync_accounts), ('quota', prog.quota_check)):
            for fire in fired[name]:
                assert isinstance(fire.run_id, perennial.WorkflowRunId), fire
                ref = target.ref(fire.run_id)
                await inv.check_origin(app, ref, perennial.ScheduledFire(schedule=name, fire_time=fire.fire_time))
                expected = perennial.Completed(Done(label=name))
                await inv.check_workflow_end(app, ref, perennial.RunEndKind.COMPLETED, expected)
                fresh_reads.append((ref, expected))
        ended_quota_map = {f.run_id.to_text(): f.run_id for f in fired['quota']} | {held.run.id.to_text(): held.run.id}
        ended_quota_runs = set(ended_quota_map)
        assert applied['report'] == ended_quota_runs, (applied['report'], ended_quota_runs)
        hooks = await inv.every_workflow_run(app, prog.quota_report)
        assert len(hooks) == len(ended_quota_runs), (len(hooks), len(ended_quota_runs))
        origins = set()
        for item in hooks:
            assert isinstance(item.run_id, perennial.WorkflowRunId), item
            ref = prog.quota_report.ref(item.run_id)
            state = await app.state(ref)
            assert isinstance(state, perennial.Found) and isinstance(state.value.origin, perennial.EndHookOf), state
            origin = state.value.origin
            run_id = origin.run_id.to_text() if hasattr(origin.run_id, 'to_text') else str(origin.run_id)
            assert run_id in ended_quota_map, origin
            assert origin == perennial.EndHookOf(run_id=ended_quota_map[run_id], step=None), origin
            origins.add(run_id)
            hook_end = await app.wait(ref, max_wait=STEP_BOUND)
            assert hook_end == perennial.Completed(Done(label=run_id)), (run_id, hook_end)
            await inv.check_workflow_end(app, ref, perennial.RunEndKind.COMPLETED, hook_end)
            fresh_reads.append((ref, hook_end))
        assert origins == ended_quota_runs, (origins, ended_quota_runs)

        # Every rollup graph build ran in a worker child process, never in the scheduler parent process.
        build_records = rollup_build_pids(scenario.url)
        assert len(build_records) >= len(fired['rollup']), (build_records, len(fired['rollup']))
        parent_pids = {first.pid, second.pid}
        worker_child_pids = pids_of(second) - {second.pid}
        for _label, build_pid in build_records:
            # guarantee: T06p
            assert build_pid not in parent_pids, (build_pid, parent_pids)
        assert any(build_pid in worker_child_pids for _label, build_pid in build_records), (
            build_records, worker_child_pids
        )

        await check_fresh_app_reads(prog.definitions, scenario.url, fresh_reads)
        await inv.check_no_stuck_run(app)
