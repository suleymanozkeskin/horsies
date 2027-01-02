"""Live feature-surface tests: quarantines, refusal reasons, outcomes, records and the definition options of the
durable and operator surfaces, on real workers and a real PostgreSQL server."""

from __future__ import annotations

import asyncio
import os
import signal
import uuid
from collections.abc import Awaitable, Callable
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Final, Never
from zoneinfo import ZoneInfo

import psycopg
import pytest
from opentelemetry.sdk.trace import TracerProvider

import perennial

import perennial.sets
from perennial import sets
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import open_app, wait_until, when_range_open
from tests.e2e.scenarios.helpers_a import live_worker_id
from tests.e2e.scenarios.helpers_h import STEP_BOUND, wait_quarantined, wait_suspended_in
from tests.e2e.scenarios.programs.surface_reasons import (
    DRAIN_DEADLINE_SECONDS,
    END_WINDOW,
    OUTBOX_NAME,
    OUTBOX_URL_VARIABLE,
    Extra,
    Go,
    Label,
    Done,
    Declined,
    OwnReport,
    Versioned,
    WaitSeen,
    gate_name,
    program,
)
from tests.give_up_bounds import CLOSED_PORT_GIVE_UP

LOCATOR: Final = 'tests.e2e.scenarios.programs.surface_reasons:app'
CRASH_ONE_LOCATOR: Final = 'tests.e2e.scenarios.programs.surface_reasons:app_crash_one'
DRAIN_CLOCK_LOCATOR: Final = 'tests.e2e.scenarios.programs.surface_reasons:app_drain_clock'
SUBSET_LOCATOR: Final = 'tests.e2e.scenarios.programs.surface_reasons:app_subset'
OUTBOX_LOCATOR: Final = 'tests.e2e.scenarios.programs.surface_reasons:app_outbox'
BOUND: Final = timedelta(seconds=90)
READER_LAG: Final = timedelta(minutes=10)
FEED_WAIT: Final = timedelta(milliseconds=500)
UTC: Final = ZoneInfo('UTC')


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_surface_02_durable_body_quarantine_reasons(scenario: Scenario) -> None:
    prog = program()
    worker = scenario.workers.start(LOCATOR, name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)

        async def quarantined_by(
            workflow: perennial.DurableFunction[Label, Done, Never],
            label: str,
            reason: perennial.QuarantineReason,
            detail_part: str,
        ) -> None:
            started = await when_range_open(lambda: app.start(workflow, Label(label=label)))
            assert isinstance(started, perennial.Started), started
            run = started.run
            held = await wait_quarantined(app, run, what=f'{label} quarantined with {reason.value}')
            # guarantee: D65p
            assert held.reason is reason, f'quarantine reason of {label}: {held}'
            assert detail_part in held.detail, (label, held.detail)
            assert await inv.steps(app, run) == [], (label, await inv.steps(app, run))
            cancelled = await app.cancel(
                run, running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS, reason='surface: end'
            )
            assert isinstance(cancelled, perennial.Applied), (label, cancelled)
            end = await app.wait(run, max_wait=STEP_BOUND)
            assert isinstance(end, perennial.NotCompleted), (label, end)
            assert isinstance(end.reason, perennial.Cancelled), (label, end)
            # guarantee: R33p
            assert end.reason.code is perennial.CancelCause.CANCELLED_BY_OPERATOR, f'cancel cause of the quarantined run: {(label, end)}'

        await quarantined_by(
            prog.sr_send_missing, 'send-missing', perennial.QuarantineReason.SENT_RUN_NOT_IN_DEFINITIONS, 'sr_ghost_task'
        )
        await quarantined_by(
            prog.sr_end_hook_missing,
            'hook-missing',
            perennial.QuarantineReason.END_HOOK_TARGET_NOT_IN_DEFINITIONS,
            'sr_ghost_hook',
        )
        await quarantined_by(
            prog.sr_step_deploy,
            'step-deploy',
            perennial.QuarantineReason.STEP_START_DEPLOYMENT_PROBLEM,
            'RETENTION_CLASS_NOT_REGISTERED',
        )
        await quarantined_by(
            prog.sr_segmenter_1,
            'segment-version',
            perennial.QuarantineReason.NEW_SEGMENT_VERSION_NOT_REGISTERED,
            'version 2',
        )
        await inv.check_no_stuck_run(app)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_surface_02_ending_run_refuses_signal_fail_and_keyed_calls(scenario: Scenario) -> None:
    prog = program()
    worker = scenario.workers.start(LOCATOR, name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)
        key = perennial.Once.forever('sr-keyed-key')
        first = await when_range_open(
            lambda: app.signal_or_start(
                prog.sr_keyed, Label(label='keyed'), Go(note='start'), key=key, match_key='keyed', dedup_key='keyed-start'
            )
        )
        assert isinstance(first, perennial.StartedWithSignal), first
        run = first.run
        assert isinstance(first.sent, perennial.SignalSent), first

        async def step_at_gate() -> bool | None:
            return True if any(s.key == 'keyed:step' for s in ledger.body_starts(scenario.url, 'sr_gated')) else None

        await wait_until(step_at_gate, bound=STEP_BOUND, what='the keyed run step at its gate')
        cancelled = await app.cancel(
            run, running_steps=perennial.RunningSteps.LET_RUNNING_STEPS_FINISH, reason='surface: end'
        )
        assert isinstance(cancelled, perennial.Applied), cancelled

        async def ending_now() -> bool | None:
            state = await app.state(run)
            assert isinstance(state, perennial.Found), state
            return (
                True
                if state.value.state == perennial.WorkflowRunOpen(code=perennial.WorkflowRunStateCode.ENDING)
                else None
            )

        await wait_until(ending_now, bound=STEP_BOUND, what='the keyed run ENDING')

        late_signal = await app.signal(run, Go(note='late'), match_key='keyed')
        assert isinstance(late_signal, perennial.NotSignaled), late_signal
        # guarantee: R14p
        assert isinstance(late_signal.reason, perennial.SignalRefusedWorkflowRunEnding), f'reason of the signal to an ending run: {late_signal}'
        assert late_signal.reason.code is perennial.ReasonCode.SIGNAL_REFUSED_WORKFLOW_RUN_ENDING, late_signal

        late_fail = await app.fail(
            run, running_steps=perennial.RunningSteps.LET_RUNNING_STEPS_FINISH, reason='surface: fail'
        )
        assert isinstance(late_fail, perennial.NotApplied), late_fail
        assert isinstance(late_fail.reason, perennial.CommandNotAllowedInState), late_fail
        assert late_fail.reason.code is perennial.ReasonCode.COMMAND_NOT_ALLOWED_IN_STATE, late_fail
        assert late_fail.reason.state is perennial.WorkflowRunStateCode.ENDING, late_fail

        late_keyed = await app.signal_or_start(
            prog.sr_keyed, Label(label='keyed'), Go(note='again'), key=key, match_key='keyed', dedup_key='keyed-again'
        )
        assert isinstance(late_keyed, perennial.NotSignaledOrStarted), late_keyed
        assert isinstance(late_keyed.reason, perennial.KeyRunEnding), late_keyed
        assert late_keyed.reason.code is perennial.ReasonCode.KEY_RUN_ENDING, late_keyed
        assert late_keyed.reason.run_id == run.id, late_keyed

        worker_gate = gate_name('keyed:step')
        ledger.open_gate(scenario.url, worker_gate)
        end = await app.wait(run, max_wait=STEP_BOUND)
        assert isinstance(end, perennial.NotCompleted), end
        assert isinstance(end.reason, perennial.Cancelled), end
        assert end.reason.code is perennial.CancelCause.CANCELLED_BY_OPERATOR, end

        after_end = await app.signal_or_start(
            prog.sr_keyed, Label(label='keyed'), Go(note='after end'), key=key, match_key='keyed', dedup_key='keyed-after end'
        )
        assert isinstance(after_end, perennial.NotSignaledOrStarted), after_end
        assert isinstance(after_end.reason, perennial.KeyRunEndedKeyKeptForever), after_end
        assert after_end.reason.code is perennial.ReasonCode.KEY_RUN_ENDED_KEY_KEPT_FOREVER, after_end
        assert after_end.reason.ended_run == run.id, after_end
        await inv.check_no_stuck_run(app)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_surface_02_a_paused_run_quarantines_on_a_wake_up_crash_and_unblock_returns_it_to_paused(
    scenario: Scenario,
) -> None:
    prog = program()
    worker = scenario.workers.start(CRASH_ONE_LOCATOR, name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)
        started = await when_range_open(lambda: app.start(prog.sr_pause_poison, Label(label='paused')))
        assert isinstance(started, perennial.Started), started
        run = started.run

        async def wake_up_at_gate() -> int | None:
            for start in ledger.body_starts(scenario.url, 'sr_pause_kill'):
                if start.key == 'paused':
                    return start.pid
            return None

        child_pid = await wait_until(
            wake_up_at_gate, bound=STEP_BOUND, what='the inline step of the wake-up at its gate'
        )
        paused = await app.pause(run, reason='surface: pause the running wake-up')
        assert isinstance(paused, perennial.Applied), paused
        state_before_kill = await app.state(run)
        assert isinstance(state_before_kill, perennial.Found), state_before_kill
        assert state_before_kill.value.state == perennial.WorkflowRunPaused(
            pause_reason=perennial.PauseReason.OPERATOR
        ), state_before_kill.value
        os.kill(child_pid, signal.SIGKILL)

        async def quarantined_while_paused() -> perennial.WorkflowRunQuarantinedWhilePaused | None:
            state = await app.state(run)
            assert isinstance(state, perennial.Found), state
            status = state.value.state
            if isinstance(status, perennial.WorkflowRunQuarantinedWhilePaused):
                return status
            return None

        held = await wait_until(
            quarantined_while_paused, bound=STEP_BOUND, what='the paused run quarantined at the wake-up crash limit'
        )
        # guarantee: G19
        assert held.quarantine.reason is perennial.QuarantineReason.WAKE_UP_CRASH_LIMIT_REACHED, f'quarantine reason of the paused run: {held}'
        assert held.pause_reason is perennial.PauseReason.OPERATOR, held
        assert held.quarantine.detail is not None, held
        state = await app.state(run)
        assert isinstance(state, perennial.Found), state
        assert state.value.state == held, state.value.state
        assert state.value.allowed_commands == frozenset({
            perennial.WorkflowCommand.UNBLOCK,
            perennial.WorkflowCommand.RESUME,
            perennial.WorkflowCommand.FAIL,
            perennial.WorkflowCommand.CANCEL,
            perennial.WorkflowCommand.MOVE_TO_VERSION,
        }), state.value.allowed_commands

        unblocked = await app.unblock(run, quarantine=held.quarantine.id, reason='surface: unblock the paused run')
        assert isinstance(unblocked, perennial.Applied), unblocked
        paused_state = await app.state(run)
        assert isinstance(paused_state, perennial.Found), paused_state
        # guarantee: R41p
        assert paused_state.value.state == perennial.WorkflowRunPaused(pause_reason=perennial.PauseReason.OPERATOR), f'state after the unblock of a paused run: {paused_state.value}'
        assert paused_state.value.allowed_commands == frozenset({
            perennial.WorkflowCommand.RESUME,
            perennial.WorkflowCommand.FAIL,
            perennial.WorkflowCommand.CANCEL,
            perennial.WorkflowCommand.MOVE_TO_VERSION,
        }), paused_state.value.allowed_commands
        cancelled = await app.cancel(
            run, running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS, reason='surface: cancel the paused run'
        )
        assert isinstance(cancelled, perennial.Applied), cancelled
        end = await app.wait(run, max_wait=STEP_BOUND)
        assert isinstance(end, perennial.NotCompleted), end
        assert isinstance(end.reason, perennial.Cancelled), end
        assert end.reason.code is perennial.CancelCause.CANCELLED_BY_OPERATOR, end
        await inv.check_no_stuck_run(app)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_surface_02_single_run_reason_refusals(scenario: Scenario) -> None:
    prog = program()
    worker = scenario.workers.start(LOCATOR, name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)

        # CommandOnOwnRun: a task body cancels its own run.
        own = await when_range_open(lambda: app.send(prog.sr_own_command, Label(label='own')))
        assert isinstance(own, perennial.Sent), own
        own_end = await app.wait(own.run, max_wait=BOUND)
        assert isinstance(own_end, perennial.Completed), own_end
        report = own_end.value
        assert isinstance(report, OwnReport), report
        assert report.outcome_class == 'NotApplied', report
        assert report.reason_class == 'CommandOnOwnRun', f'reason of the cancel of the own run: {report}'
        assert report.subject_call == perennial.CallName.CANCEL_RUN.value, report

        # RunOfAnotherDefinition: a task ref names a run of another task.
        echo = await when_range_open(lambda: app.send(prog.sr_echo, Label(label='echo')))
        assert isinstance(echo, perennial.Sent), echo
        decline = await when_range_open(lambda: app.send(prog.sr_decline, Label(label='decline')))
        assert isinstance(decline, perennial.Sent), decline
        assert isinstance(await app.wait(decline.run, max_wait=BOUND), Declined)
        wrong = await app.state(prog.sr_echo.ref(decline.run.id))
        assert isinstance(wrong, perennial.NotRead), wrong
        assert isinstance(wrong.reason, perennial.RunOfAnotherDefinition), wrong
        assert wrong.reason.code is perennial.ReasonCode.RUN_OF_ANOTHER_DEFINITION, wrong
        assert wrong.reason.found == perennial.NamedTarget(kind=perennial.NameKind.TASK, name='sr_decline'), wrong

        # RerunSourceIsChild: a child workflow run is rerun through its root.
        parent_start = await when_range_open(lambda: app.start(prog.sr_parent, Label(label='parent')))
        assert isinstance(parent_start, perennial.Started), parent_start
        parent_run = parent_start.run
        parent_end = await app.wait(parent_run, max_wait=BOUND)
        assert parent_end == perennial.Completed(Done(label='parent:child')), parent_end
        child_id = await inv.step_run_id(app, parent_run, 1, prog.sr_child)
        assert isinstance(child_id, perennial.WorkflowRunId), child_id
        child_ref = prog.sr_child.ref(child_id)
        rerun = await app.rerun(child_ref, reason='surface: rerun child')
        assert isinstance(rerun, perennial.NotRerun), rerun
        assert isinstance(rerun.reason, perennial.RerunSourceIsChild), rerun
        assert rerun.reason.code is perennial.ReasonCode.RERUN_SOURCE_IS_CHILD, rerun
        assert rerun.reason.root == parent_run.id, rerun

        # QuarantineNotCurrent: unblock with a stale quarantine id.
        raised = await when_range_open(lambda: app.start(prog.sr_always_raise, Label(label='raise')))
        assert isinstance(raised, perennial.Started), raised
        run = raised.run
        first = await wait_quarantined(app, run, what='the first quarantine of the raising run')
        assert first.reason is perennial.QuarantineReason.WORKFLOW_CODE_RAISED, first
        unblocked = await app.unblock(run, quarantine=first.id, reason='surface: first unblock')
        assert isinstance(unblocked, perennial.Applied), unblocked

        async def second_quarantine() -> perennial.Quarantine | None:
            state = await app.state(run)
            if isinstance(state, perennial.Found) and isinstance(state.value.state, perennial.WorkflowRunQuarantined):
                held = state.value.state.quarantine
                if held.id != first.id:
                    return held
            return None

        second = await wait_until(second_quarantine, bound=STEP_BOUND, what='a second quarantine of the raising run')
        stale = await app.unblock(run, quarantine=first.id, reason='surface: stale unblock')
        assert isinstance(stale, perennial.NotApplied), stale
        assert isinstance(stale.reason, perennial.QuarantineNotCurrent), stale
        assert stale.reason.code is perennial.ReasonCode.QUARANTINE_NOT_CURRENT, stale
        assert stale.reason.current == second.id, stale
        assert stale.reason.subject.call is perennial.CallName.UNBLOCK_WORKFLOW_RUN, stale
        cancelled = await app.cancel(
            run, running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS, reason='surface: end'
        )
        assert isinstance(cancelled, perennial.Applied), cancelled
        assert isinstance(await app.wait(run, max_wait=STEP_BOUND), perennial.NotCompleted)
        await inv.check_no_stuck_run(app)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_surface_02_feed_and_step_reason_refusals(scenario: Scenario) -> None:
    prog = program()
    worker = scenario.workers.start(LOCATOR, name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)

        # FeedPositionAheadOfReader: read after a position above the feed.
        registered = await app.feed.register('ahead', start=perennial.FeedStart.NOW, max_lag=READER_LAG)
        assert isinstance(registered, perennial.ReaderRegistered), registered
        ahead_position = perennial.FeedPosition('END_OF_GROUP', 10_000_000, 0)
        ahead = await app.feed.acknowledge_and_read('ahead', acknowledge_to=ahead_position, max_wait=FEED_WAIT)
        assert isinstance(ahead, perennial.NotRead), ahead
        assert isinstance(ahead.reason, perennial.FeedPositionAheadOfReader), f'reason of the read ahead of the feed: {ahead}'
        assert ahead.reason.code is perennial.ReasonCode.FEED_POSITION_AHEAD_OF_READER, ahead
        assert ahead.reason.subject.call is perennial.CallName.READ_FEED, ahead

        # WorkerNotFound: a drain of a worker id that no worker has.
        unknown_worker = perennial.WorkerId(2_000_000_000)
        not_found = await app.ops.drain_worker(unknown_worker, reason='surface: unknown worker')
        assert isinstance(not_found, perennial.NotApplied), not_found
        assert isinstance(not_found.reason, perennial.WorkerNotFound), not_found
        assert not_found.reason.code is perennial.ReasonCode.WORKER_NOT_FOUND, not_found
        assert not_found.reason.subject.call is perennial.CallName.DRAIN_WORKER, not_found

        # StepNotInGraph: a node id that the built graph has not.
        graph_start = await when_range_open(lambda: app.start(prog.sr_graph, Label(label='graph-step')))
        assert isinstance(graph_start, perennial.Started), graph_start
        graph_run = graph_start.run
        graph_end = await app.wait(graph_run, max_wait=BOUND)
        assert graph_end == perennial.Completed(Done(label='graph-step')), graph_end
        absent_node = await app.step(graph_run, 'no-such-node', prog.sr_echo)
        assert isinstance(absent_node, perennial.NotRead), absent_node
        assert isinstance(absent_node.reason, perennial.StepNotInGraph), absent_node
        assert absent_node.reason.code is perennial.ReasonCode.STEP_NOT_IN_GRAPH, absent_node
        assert absent_node.reason.subject.call is perennial.CallName.STEP, absent_node
        present_node = await app.step(graph_run, 'echo', prog.sr_echo)
        assert isinstance(present_node, perennial.Found), present_node
        assert present_node.value.outcome == perennial.Completed(Done(label='graph-step')), present_node.value.outcome

        # StepNotRecordedYet: a durable step number that the journal has not.
        flow_start = await when_range_open(lambda: app.start(prog.sr_wait_go, Label(label='step-not-yet')))
        assert isinstance(flow_start, perennial.Started), flow_start
        flow_run = flow_start.run
        await wait_suspended_in(app, flow_run, perennial.StepKind.WAIT_FOR_FIRST, what='the wait step of sr_wait_go')
        early_step = await app.step(flow_run, 99, prog.sr_echo)
        assert isinstance(early_step, perennial.NotRead), early_step
        assert isinstance(early_step.reason, perennial.StepNotRecordedYet), early_step
        assert early_step.reason.code is perennial.ReasonCode.STEP_NOT_RECORDED_YET, early_step
        assert early_step.reason.subject.call is perennial.CallName.STEP, early_step
        sent = await app.signal(flow_run, Go(note='step-recorded'), match_key='step-not-yet')
        assert isinstance(sent, perennial.Signaled), sent
        assert await app.wait(flow_run, max_wait=BOUND) == perennial.Completed(Done(label='step-not-yet'))

        # GraphNotBuiltYet: a graph run started while no worker runs, then built by the next worker.
        exit_code = worker.terminate()
        assert exit_code == 0, (exit_code, worker.log_tail())
        assert worker.leaked_children() == [], worker.leaked_children()
        unbuilt_start = await when_range_open(lambda: app.start(prog.sr_graph, Label(label='unbuilt')))
        assert isinstance(unbuilt_start, perennial.Started), unbuilt_start
        unbuilt_run = unbuilt_start.run
        unbuilt_step = await app.step(unbuilt_run, 'echo', prog.sr_echo)
        assert isinstance(unbuilt_step, perennial.NotRead), unbuilt_step
        assert isinstance(unbuilt_step.reason, perennial.GraphNotBuiltYet), unbuilt_step
        assert unbuilt_step.reason.code is perennial.ReasonCode.GRAPH_NOT_BUILT_YET, unbuilt_step
        assert unbuilt_step.reason.subject.call is perennial.CallName.STEP, unbuilt_step
        worker2 = scenario.workers.start(LOCATOR, name='w2')
        await live_worker_id(app, worker2.pid)
        unbuilt_end = await app.wait(unbuilt_run, max_wait=BOUND)
        assert unbuilt_end == perennial.Completed(Done(label='unbuilt')), unbuilt_end
        built_step = await app.step(unbuilt_run, 'echo', prog.sr_echo)
        assert isinstance(built_step, perennial.Found), built_step
        await inv.check_no_stuck_run(app)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_surface_02_a_drain_of_a_declared_dead_worker_is_refused(scenario: Scenario) -> None:
    prog = program()
    worker1 = scenario.workers.start(LOCATOR, name='w1')
    worker2 = scenario.workers.start(LOCATOR, name='w2')
    async with open_app(prog.definitions, scenario.url) as app:
        w1_id = await live_worker_id(app, worker1.pid)
        await live_worker_id(app, worker2.pid)
        worker1.kill_tree()

        async def declared_dead() -> bool | None:
            health = await app.ops.health()
            assert isinstance(health, perennial.Found), health
            for facts in health.value.workers:
                if facts.id == w1_id:
                    return True if facts.state is perennial.WorkerStateCode.DECLARED_DEAD else None
            return None

        await wait_until(declared_dead, bound=timedelta(seconds=90), what='the killed worker declared dead')
        refused = await app.ops.drain_worker(w1_id, reason='surface: drain a declared-dead worker')
        assert isinstance(refused, perennial.NotApplied), refused
        assert isinstance(refused.reason, perennial.WorkerAlreadyDeclaredDead), f'reason of the drain of a dead worker: {refused}'
        assert refused.reason.code is perennial.ReasonCode.WORKER_ALREADY_DECLARED_DEAD, refused
        assert isinstance(refused.reason.dead_at, datetime), refused.reason.dead_at
        assert refused.reason.subject.call is perennial.CallName.DRAIN_WORKER, refused
        assert worker2.alive(), 'the serving worker stopped'


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_surface_02_schedule_ownership_and_fire_time_reasons(scenario: Scenario) -> None:
    prog = program()
    worker = scenario.workers.start(LOCATOR, name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)

        # ScheduleOwnedByCode: change and remove a schedule declared in Definitions.
        pattern = perennial.SchedulePattern.interval(timedelta(hours=1))
        changed = await app.schedules.change(
            'sr_code_sched', prog.sr_echo, Label(label='changed'), pattern=pattern,
            timezone=UTC, catch_up=1, reason='surface: change code schedule',
        )
        assert isinstance(changed, perennial.NotApplied), changed
        assert isinstance(changed.reason, perennial.ScheduleOwnedByCode), f'reason of the change of a code schedule: {changed}'
        assert changed.reason.code is perennial.ReasonCode.SCHEDULE_OWNED_BY_CODE, changed
        assert changed.reason.subject.call is perennial.CallName.CHANGE_SCHEDULE, changed
        removed = await app.schedules.remove('sr_code_sched', reason='surface: remove code schedule')
        assert isinstance(removed, perennial.NotApplied), removed
        assert isinstance(removed.reason, perennial.ScheduleOwnedByCode), removed
        assert removed.reason.subject.call is perennial.CallName.REMOVE_SCHEDULE, removed
        paused = await app.schedules.pause('sr_code_sched', reason='surface: pause code schedule')
        assert isinstance(paused, perennial.Applied), paused
        resumed = await app.schedules.resume('sr_code_sched', reason='surface: resume code schedule')
        assert isinstance(resumed, perennial.Applied), resumed

        # FireTimeTakenByAnotherRun: a manual fire of a fire time that another run holds.
        created = await app.schedules.create(
            'sr_data_sched', prog.sr_echo, Label(label='sched-a'), pattern=pattern,
            timezone=UTC, catch_up=1, reason='surface: create data schedule',
        )
        assert isinstance(created, perennial.ScheduleCreated), created
        state = await app.schedules.state('sr_data_sched')
        assert isinstance(state, perennial.Found), state
        fire_at = state.value.next_fire_at
        assert isinstance(fire_at, datetime), state.value
        fired = await app.schedules.fire('sr_data_sched', fire_time=fire_at, reason='surface: fire the slot')
        assert isinstance(fired, perennial.Fired), fired
        assert fired.fire_time == fire_at, fired
        assert isinstance(fired.run, perennial.TaskRunRef), fired
        changed_data = await app.schedules.change(
            'sr_data_sched', prog.sr_echo, Label(label='sched-b'), pattern=pattern,
            timezone=UTC, catch_up=1, reason='surface: change the input',
        )
        assert isinstance(changed_data, perennial.Applied), changed_data
        again = await app.schedules.fire('sr_data_sched', fire_time=fire_at, reason='surface: fire the held slot')
        assert isinstance(again, perennial.NotFired), again
        assert isinstance(again.reason, perennial.FireTimeTakenByAnotherRun), again
        assert again.reason.code is perennial.ReasonCode.FIRE_TIME_TAKEN_BY_ANOTHER_RUN, again
        assert again.reason.run_id == fired.run.id, again
        assert again.reason.subject.call is perennial.CallName.FIRE_SCHEDULE, again
        fired_ref = prog.sr_echo.ref(fired.run.id)
        fired_end = await app.wait(fired_ref, max_wait=BOUND)
        assert fired_end == perennial.Completed(Done(label='sched-a')), fired_end
        removed_data = await app.schedules.remove('sr_data_sched', reason='surface: remove the data schedule')
        assert isinstance(removed_data, perennial.Applied), removed_data
        await inv.check_no_stuck_run(app)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_surface_02_an_attempt_released_at_drain_is_read_and_the_retry_completes(scenario: Scenario) -> None:
    prog = program()
    worker = scenario.workers.start(LOCATOR, name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        w1_id = await live_worker_id(app, worker.pid)
        sent = await when_range_open(lambda: app.send(prog.sr_cooperate, Label(label='cooperate')))
        assert isinstance(sent, perennial.Sent), sent
        run = sent.run

        async def body_started() -> bool | None:
            return (
                True
                if any(s.key == 'cooperate' for s in ledger.body_starts(scenario.url, 'sr_cooperate'))
                else None
            )

        await wait_until(body_started, bound=STEP_BOUND, what='the cooperative task body started')
        exit_code = worker.terminate()
        assert exit_code == 0, (exit_code, worker.log_tail())
        assert worker.leaked_children() == [], worker.leaked_children()
        found = await app.attempts(run)
        assert isinstance(found, perennial.Found), found
        released = [a for a in found.value if isinstance(a, perennial.AttemptReleasedAtDrain)]
        if len(released) != 1:
            raise AssertionError(f'expected one AttemptReleasedAtDrain, got {found.value!r}')
        attempt = released[0]
        # guarantee: E16p
        assert attempt.worker == w1_id, f'worker of the released attempt: {attempt}'
        assert isinstance(attempt.began_at, datetime) and isinstance(attempt.released_at, datetime), attempt
        assert attempt.claimed_at <= attempt.began_at <= attempt.released_at, attempt
        assert attempt.claims >= 1, attempt

        worker2 = scenario.workers.start(LOCATOR, name='w2')
        w2_id = await live_worker_id(app, worker2.pid)
        end = await app.wait(run, max_wait=BOUND)
        assert end == perennial.Completed(Done(label='cooperate')), end
        after = await app.attempts(run)
        assert isinstance(after, perennial.Found), after
        ended = [a for a in after.value if isinstance(a, perennial.AttemptEnded)]
        # guarantee: R3
        assert len(ended) == 1, f'ended attempts after the drain: {after.value}'
        assert ended[0].worker == w2_id, ended[0]
        assert isinstance(ended[0].end, perennial.AttemptCompleted), ended[0]
        await inv.check_no_stuck_run(app)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_surface_02_child_drain_clock_reads_running_while_a_thread_occupant_is_stuck(scenario: Scenario) -> None:
    prog = program()
    worker = scenario.workers.start(DRAIN_CLOCK_LOCATOR, name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)

        async def worker_facts() -> perennial.WorkerFacts | None:
            health = await app.ops.health()
            assert isinstance(health, perennial.Found), health
            for facts in health.value.workers:
                if isinstance(facts, perennial.WorkerFacts) and facts.pid == worker.pid and facts.child_processes:
                    return facts
            return None

        before = await wait_until(worker_facts, bound=STEP_BOUND, what='the worker snapshot with its children')
        serving = [child for child in before.child_processes if child.state == 'SERVING']
        assert serving, before.child_processes
        for child in serving:
            assert isinstance(child.drain, perennial.NoDrainClock), child

        neighbour = await when_range_open(lambda: app.send(prog.sr_thread_neighbour, Label(label='healthy')))
        assert isinstance(neighbour, perennial.Sent), neighbour

        async def neighbour_started() -> bool | None:
            return (
                True
                if any(s.key == 'healthy' for s in ledger.body_starts(scenario.url, 'sr_thread_neighbour'))
                else None
            )

        await wait_until(neighbour_started, bound=STEP_BOUND, what='the healthy thread neighbour started')
        sent = await when_range_open(lambda: app.send(prog.sr_thread_stuck, Label(label='stuck-thread')))
        assert isinstance(sent, perennial.Sent), sent
        run = sent.run

        async def body_started() -> bool | None:
            return True if any(s.key == 'stuck-thread' for s in ledger.body_starts(scenario.url, 'sr_thread_stuck')) else None

        await wait_until(body_started, bound=STEP_BOUND, what='the stuck thread body started')

        async def draining_child() -> tuple[perennial.ChildProcessFacts, perennial.DrainClockRunning] | None:
            facts = await worker_facts()
            if facts is None:
                return None
            for child in facts.child_processes:
                if child.state == 'DRAINING' and isinstance(child.drain, perennial.DrainClockRunning):
                    return child, child.drain
            return None

        child, clock = await wait_until(
            draining_child, bound=STEP_BOUND, what='a draining child with a running drain clock in ops.health()'
        )
        # guarantee: O6
        assert child.occupants >= 1 and child.stuck >= 1, f'occupants of the draining child: {child}'
        assert isinstance(child.execution, perennial.ExecutionKind), child
        assert clock.started_at <= clock.deadline, clock
        assert clock.deadline - clock.started_at == timedelta(seconds=DRAIN_DEADLINE_SECONDS), clock
        assert child.pid > 0, child
        os.kill(child.pid, signal.SIGKILL)
        await app.cancel(run, scope=perennial.CancelScope.STOP_IF_RUNNING, reason='surface: end the stuck task')
        await app.cancel(neighbour.run, scope=perennial.CancelScope.STOP_IF_RUNNING, reason='surface: end the neighbour')
        end = await app.wait(run, max_wait=BOUND)
        assert isinstance(end, perennial.NotCompleted), end
        neighbour_end = await app.wait(neighbour.run, max_wait=BOUND)
        assert isinstance(neighbour_end, perennial.NotCompleted), neighbour_end



POSITION_NAMES: Final = (
    'First', 'Second', 'Third', 'Fourth', 'Fifth', 'Sixth', 'Seventh', 'Eighth',
)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_surface_02_durable_wait_and_returned_outcomes(scenario: Scenario) -> None:
    prog = program()
    worker = scenario.workers.start(LOCATOR, name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)

        # First to Eighth: each member of an eight-member wait_first comes first once.
        for position, name in enumerate(POSITION_NAMES, start=1):
            label = f'rank-{position}'
            started = await when_range_open(lambda label=label: app.start(prog.sr_wait_rank, Label(label=label)))
            assert isinstance(started, perennial.Started), started
            run = started.run
            await wait_suspended_in(app, run, perennial.StepKind.WAIT_FOR_FIRST, what=f'{label} waiting')
            match_key = f'{label}:{position - 1}'
            note = f'note-{position}'
            signaled = await app.signal(run, Go(note=note), match_key=match_key)
            assert isinstance(signaled, perennial.Signaled), signaled
            end = await app.wait(run, max_wait=BOUND)
            # guarantee: D25p
            assert end == perennial.Completed(
                WaitSeen(position=position, outcome=name, note=note, match_key=match_key, window_ok=False)
            ), f'end of the ranked wait: {end}'

        # TimeReached: the until bound comes before the signal.
        timed_start = await app.start(prog.sr_wait_timeout, Label(label='timeout'))
        assert isinstance(timed_start, perennial.Started), timed_start
        timed_end = await app.wait(timed_start.run, max_wait=BOUND)
        assert timed_end == perennial.Completed(
            WaitSeen(position=0, outcome='TimeReached', note='', match_key='', window_ok=False)
        ), timed_end

        # EndRequested: the end request arrives inside the wait; its window is the requested window.
        end_start = await app.start(prog.sr_wait_end, Label(label='end-request'))
        assert isinstance(end_start, perennial.Started), end_start
        await wait_suspended_in(app, end_start.run, perennial.StepKind.WAIT_FOR_FIRST, what='end request wait')
        requested = await app.request_end(
            end_start.run, window=END_WINDOW, reason='surface: graceful end'
        )
        assert isinstance(requested, perennial.EndRequestRecorded), requested
        assert isinstance(requested.window_ends_at, datetime), requested
        end_seen = await app.wait(end_start.run, max_wait=BOUND)
        assert end_seen == perennial.Completed(
            WaitSeen(position=1, outcome='EndRequested', note='surface: graceful end', match_key='', window_ok=True)
        ), end_seen

        # ReturnedOutcome: a declared error, a failed call outcome, and a nested returned failed outcome.
        declared_start = await app.start(prog.sr_return_declared, Label(label='returned-declared'))
        assert isinstance(declared_start, perennial.Started), declared_start
        declared_end = await app.wait(declared_start.run, max_wait=BOUND)
        assert isinstance(declared_end, perennial.NotCompleted), declared_end
        assert isinstance(declared_end.reason, perennial.FailedOutcomeReturned), declared_end
        assert declared_end.reason.code is perennial.BuiltInCode.FAILED_OUTCOME_RETURNED, declared_end
        declared_cause = declared_end.reason.cause
        assert isinstance(declared_cause, perennial.ReturnedDeclaredError), declared_cause
        assert declared_cause.code == 'SR_DECLINED', declared_cause
        assert isinstance(declared_cause.data, perennial.EncodedValue), declared_cause
        assert 'returned-declared' in declared_cause.data.text, declared_cause

        failed_start = await app.start(prog.sr_return_failed, Label(label='returned-failed'))
        assert isinstance(failed_start, perennial.Started), failed_start
        failed_end = await app.wait(failed_start.run, max_wait=BOUND)
        assert isinstance(failed_end, perennial.NotCompleted), failed_end
        assert isinstance(failed_end.reason, perennial.FailedOutcomeReturned), failed_end
        failed_cause = failed_end.reason.cause
        assert isinstance(failed_cause, perennial.FailedOutcome), failed_cause
        assert failed_cause.code is perennial.BuiltInCode.UNHANDLED_EXCEPTION, failed_cause

        nested_start = await app.start(prog.sr_return_nested, Label(label='returned-nested'))
        assert isinstance(nested_start, perennial.Started), nested_start
        nested_end = await app.wait(nested_start.run, max_wait=BOUND)
        assert isinstance(nested_end, perennial.NotCompleted), nested_end
        assert isinstance(nested_end.reason, perennial.FailedOutcomeReturned), nested_end
        nested_cause = nested_end.reason.cause
        assert isinstance(nested_cause, perennial.FailedOutcomeWithCause), nested_cause
        assert isinstance(nested_cause.cause, perennial.FailedOutcome), nested_cause
        assert nested_cause.cause.code is perennial.BuiltInCode.UNHANDLED_EXCEPTION, nested_cause
        await inv.check_no_stuck_run(app)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_surface_02_version_move_refusals_for_changed_limit_and_buffered_signal(scenario: Scenario) -> None:
    prog = program()
    worker = scenario.workers.start(LOCATOR, name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)

        # VersionMoveChangesRunLimit: the target version declares another run limit.
        limited = await when_range_open(lambda: app.start(prog.sr_limited_1, Label(label='changed-limit')))
        assert isinstance(limited, perennial.Started), limited
        await wait_suspended_in(
            app, limited.run, perennial.StepKind.WAIT_FOR_FIRST, what='the limited run waiting for Go'
        )
        moved_limit = await app.move_to_version(limited.run, version=2, reason='surface: move to changed limit')
        assert isinstance(moved_limit, perennial.NotApplied), moved_limit
        # guarantee: P8-10
        assert isinstance(moved_limit.reason, perennial.VersionMoveChangesRunLimit), f'reason of the move that changes the run limit: {moved_limit}'
        assert moved_limit.reason.code is perennial.ReasonCode.VERSION_MOVE_CHANGES_RUN_LIMIT, moved_limit
        assert moved_limit.reason.subject.call is perennial.CallName.MOVE_WORKFLOW_TO_VERSION, moved_limit
        sent_go = await app.signal(limited.run, Go(note='after refusal'), match_key='changed-limit')
        assert isinstance(sent_go, perennial.Signaled), sent_go
        limited_end = await app.wait(limited.run, max_wait=BOUND)
        assert limited_end == perennial.Completed(Versioned(label='changed-limit', version=1)), limited_end

        # VersionMoveDropsBufferedSignal: the target version drops a signal that the run buffers.
        moved = await app.start(prog.sr_move_signal_1, Label(label='buffered-signal'))
        assert isinstance(moved, perennial.Started), moved
        await wait_suspended_in(
            app, moved.run, perennial.StepKind.WAIT_FOR_FIRST, what='the signal run waiting for Go'
        )
        extra = await app.signal(moved.run, Extra(note='stays buffered'), match_key='buffered-extra')
        assert isinstance(extra, perennial.Signaled), extra
        assert extra.sent.delivery is perennial.SignalDelivery.BUFFERED, extra
        dropped = await app.move_to_version(moved.run, version=2, reason='surface: move drops the signal')
        assert isinstance(dropped, perennial.NotApplied), dropped
        # guarantee: P8-10
        assert isinstance(dropped.reason, perennial.VersionMoveDropsBufferedSignal), f'reason of the move that drops a signal: {dropped}'
        assert dropped.reason.signal == 'sr_extra', dropped
        assert dropped.reason.code is perennial.ReasonCode.VERSION_MOVE_DROPS_BUFFERED_SIGNAL, dropped
        assert dropped.reason.subject.call is perennial.CallName.MOVE_WORKFLOW_TO_VERSION, dropped
        sent = await app.signal(moved.run, Go(note='version one'), match_key='buffered-signal')
        assert isinstance(sent, perennial.Signaled), sent
        end = await app.wait(moved.run, max_wait=BOUND)
        assert end == perennial.Completed(Versioned(label='buffered-signal', version=1)), end
        await inv.check_no_stuck_run(app)



PENDING_CALL: Final = (perennial.CallNotCommittedYet, perennial.CallNotYetApplied)


async def wait_held_answer[A](
    read_answer: Callable[[], Awaitable[sets.HeldAnswerOutcome[A]]], *, what: str,
) -> sets.HeldAnswerOutcome[A]:
    """Polls `read_answer`, one `app.held_answer` of a held call, until it leaves the pending states, within `BOUND`."""

    async def read() -> sets.HeldAnswerOutcome[A] | None:
        answer = await read_answer()
        return None if isinstance(answer, PENDING_CALL) else answer

    return await wait_until(read, bound=BOUND, what=f'the answer of {what}')


async def transaction_send[In, T, E, Seen](
    app: perennial.AsyncPerennial,
    url: str,
    task: perennial.Task[In, T, E],
    value: In,
    *,
    key: perennial.Once,
    commit: bool,
    before_commit: Callable[[sets.TxKeyedSendOutcome[perennial.TaskRunRef[In, T, E]]], Awaitable[Seen]] | None = None,
) -> tuple[sets.TxKeyedSendOutcome[perennial.TaskRunRef[In, T, E]], Seen | None]:
    """Sends with a key in a caller transaction and commits or rolls it back; `before_commit(held)` runs inside the
    transaction. Gives `(held outcome, before_commit result)`."""
    inside: list[Seen] = []
    async with await psycopg.AsyncConnection.connect(url) as conn:
        async with conn.transaction():
            tx = app.transaction(conn)
            held = await tx.after_commit.send_keyed(task, value, key=key)
            if before_commit is not None:
                inside.append(await before_commit(held))
            if not commit:
                raise psycopg.Rollback()
    return held, inside[0] if inside else None


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_surface_02_held_answer_reports_pending_rollback_apply_and_refusal(scenario: Scenario) -> None:
    prog = program()
    worker = scenario.workers.start(LOCATOR, name='w1')
    url = scenario.url
    async with open_app(prog.definitions, url) as app:
        await live_worker_id(app, worker.pid)
        warm = await when_range_open(lambda: app.send(prog.sr_echo, Label(label='call-answer-warm')))
        assert isinstance(warm, perennial.Sent), warm
        assert await app.wait(warm.run, max_wait=BOUND) == perennial.Completed(Done(label='call-answer-warm'))

        # CallNotCommittedYet: the caller transaction is still open; then CallNotCommitted after rollback.
        async def read_while_open(
            held: sets.TxKeyedSendOutcome[perennial.TaskRunRef[Label, Done, Never]],
        ) -> perennial.CallNotCommittedYet:
            assert isinstance(held, perennial.SendHeld), held
            answer = await app.held_answer(held.call)
            assert isinstance(answer, perennial.CallNotCommittedYet), f'answer of the open transaction: {answer}'
            return answer

        held, answer = await transaction_send(
            app,
            url,
            prog.sr_echo,
            Label(label='call-answer-rolled'),
            key=perennial.Once.forever('call-answer-rolled-key'),
            commit=False,
            before_commit=read_while_open,
        )
        assert isinstance(held, perennial.SendHeld), held
        # guarantee: O16p
        assert isinstance(answer, perennial.CallNotCommittedYet), answer
        rolled = await app.held_answer(held.call)
        # guarantee: O16p
        assert isinstance(rolled, perennial.CallNotCommitted), f'answer of the rolled back call: {rolled}'
        assert not await run_exists_after_refusal(app, held.run), 'a rolled back send made a run'

        # CallNotYetApplied: the transaction commits while no worker runs; then a worker applies it to Sent.
        exit_code = worker.terminate()
        assert exit_code == 0, (exit_code, worker.log_tail())
        assert worker.leaked_children() == [], worker.leaked_children()
        held, answer = await transaction_send(
            app,
            url,
            prog.sr_echo,
            Label(label='call-answer-committed'),
            key=perennial.Once.forever('call-answer-committed-key'),
            commit=True,
        )
        assert isinstance(held, perennial.SendHeld), held
        pending = await app.held_answer(held.call)
        assert isinstance(pending, perennial.CallNotYetApplied), pending
        worker2 = scenario.workers.start(LOCATOR, name='w2')
        await live_worker_id(app, worker2.pid)
        applied = await wait_held_answer(lambda: app.held_answer(held.call), what='the committed keyed send')
        assert isinstance(applied, perennial.Sent), applied
        assert applied.run.id == held.run.id, applied
        assert await app.wait(applied.run, max_wait=BOUND) == perennial.Completed(
            Done(label='call-answer-committed')
        )
        await inv.check_no_stuck_run(app)


async def open_outbox_app(definitions: perennial.Definitions, url: str, app_db_url: str) -> perennial.AsyncPerennial:
    created = perennial.AsyncPerennial.create(
        definitions,
        database=perennial.Database(url=url),
        app_databases=(
            perennial.AppDatabase(
                OUTBOX_NAME, url=app_db_url, relay_wake=perennial.RelayWake.poll(timedelta(milliseconds=100))
            ),
        ),
    )
    assert isinstance(created, perennial.Ok), created
    return created.value


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_surface_02_apply_refused_for_a_task_the_worker_does_not_register(
    scenario: Scenario, tmp_path: Path
) -> None:
    from tests.conftest import create_temp_database, drop_temp_database

    prog = program()
    admin_url, app_db_name, app_db_url = create_temp_database()
    try:
        schema_worker = scenario.workers.start(SUBSET_LOCATOR, name='schema')
        async with open_app(prog.subset_definitions, scenario.url) as schema_app:
            await live_worker_id(schema_app, schema_worker.pid)
        exit_code = schema_worker.terminate()
        assert exit_code == 0, (exit_code, schema_worker.log_tail())
        assert schema_worker.leaked_children() == [], schema_worker.leaked_children()
        setup_app = await open_outbox_app(prog.definitions, scenario.url, app_db_url)
        async with setup_app:
            installed = await setup_app.ops.install_outbox(OUTBOX_NAME)
            assert isinstance(installed, perennial.OutboxInstalled), installed
        worker = scenario.workers.start(
            OUTBOX_LOCATOR, name='w1', env={OUTBOX_URL_VARIABLE: app_db_url}
        )
        app = await open_outbox_app(prog.definitions, scenario.url, app_db_url)
        async with app:
            await live_worker_id(app, worker.pid)
            warm = await when_range_open(lambda: app.send(prog.sr_echo, Label(label='apply-refused-warm')))
            assert isinstance(warm, perennial.Sent), warm
            assert await app.wait(warm.run, max_wait=BOUND) == perennial.Completed(
                Done(label='apply-refused-warm')
            )
            async with await psycopg.AsyncConnection.connect(app_db_url) as conn:
                async with conn.transaction():
                    tx = app.transaction(conn, database=OUTBOX_NAME)
                    held = await tx.after_commit.send_keyed(
                        prog.sr_gated, Label(label='apply-refused'), key=perennial.Once.forever('apply-refused-key')
                    )
                    assert isinstance(held, perennial.SendHeld), held
            answer = await wait_held_answer(lambda: app.held_answer(held.call), what='the keyed send of an unregistered task')
            assert isinstance(answer, perennial.NotSent), answer
            refused = answer.reason
            # guarantee: O16p
            assert isinstance(refused, perennial.ApplyRefused), f'reason of the refused apply: {refused}'
            assert refused.code is perennial.ReasonCode.APPLY_REFUSED, refused
            assert refused.retry is perennial.RetryCondition.AFTER_DEPLOYMENT_CHANGE, refused
            assert refused.subject.call is perennial.CallName.HELD_ANSWER, refused
            cause = refused.cause
            assert isinstance(cause, perennial.DeployError), cause
            assert cause.code is perennial.DeployCode.TASK_NOT_REGISTERED, cause
            assert not await run_exists_after_refusal(app, held.run), 'the refused send made a run'
            await inv.check_no_stuck_run(app)
    finally:
        drop_temp_database(admin_url, app_db_name)


async def run_exists_after_refusal(app: perennial.AsyncPerennial, run: perennial.AnyTaskRunRef) -> bool:
    state = await app.state(run)
    return isinstance(state, perennial.Found)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_surface_02_feed_outcomes_replay_test_and_live_check(scenario: Scenario) -> None:
    prog = program()
    worker = scenario.workers.start(LOCATOR, name='w1')
    url = scenario.url
    async with open_app(prog.definitions, url) as app:
        await live_worker_id(app, worker.pid)

        # Feed: register, the same name again, read empty then a window, remove and remove again.
        registered = await app.feed.register('feed-outcomes', start=perennial.FeedStart.NOW, max_lag=READER_LAG)
        assert isinstance(registered, perennial.ReaderRegistered), registered
        start_position = registered.position
        assert isinstance(start_position, perennial.FeedPosition), registered
        again = await app.feed.register('feed-outcomes', start=perennial.FeedStart.OLDEST, max_lag=READER_LAG)
        assert isinstance(again, perennial.ReaderAlreadyRegistered), again
        assert again.position == start_position, again
        empty = await app.feed.acknowledge_and_read('feed-outcomes', acknowledge_to=start_position, max_wait=FEED_WAIT)
        assert isinstance(empty, perennial.FeedEmpty), empty
        assert empty.position == start_position, empty

        sent = await when_range_open(lambda: app.send(prog.sr_echo, Label(label='feed-event')))
        assert isinstance(sent, perennial.Sent), sent
        assert await app.wait(sent.run, max_wait=BOUND) == perennial.Completed(Done(label='feed-event'))
        window = await app.feed.acknowledge_and_read('feed-outcomes', acknowledge_to=start_position, max_wait=BOUND)
        assert isinstance(window, perennial.FeedWindow), window
        assert len(window.events) >= 1, window
        for item in window.events:
            assert isinstance(item, perennial.EventAtPosition), item
            assert isinstance(item.position, perennial.FeedPosition), item
            assert isinstance(item.at, datetime), item
        assert window.last_position == window.events[-1].position, window
        position = window.last_position
        while True:
            next_window = await app.feed.acknowledge_and_read('feed-outcomes', acknowledge_to=position, max_wait=FEED_WAIT)
            if isinstance(next_window, perennial.FeedEmpty):
                assert next_window.position == position, next_window
                break
            assert isinstance(next_window, perennial.FeedWindow), next_window
            assert next_window.events, next_window
            position = next_window.last_position

        bad_name = 'feed\ud800bad'
        not_registered = await app.feed.register(bad_name, start=perennial.FeedStart.NOW, max_lag=READER_LAG)
        assert isinstance(not_registered, perennial.ReaderNotRegistered), not_registered
        assert isinstance(not_registered.reason, perennial.InvalidCall), not_registered
        assert not_registered.reason.code is perennial.InvalidCallCode.TEXT_NOT_UTF8, not_registered
        assert not_registered.reason.field == 'name', not_registered
        assert not_registered.reason.subject.call is perennial.CallName.REGISTER_FEED_READER, not_registered
        not_removed = await app.feed.unregister(bad_name)
        assert isinstance(not_removed, perennial.ReaderNotRemoved), not_removed
        assert isinstance(not_removed.reason, perennial.InvalidCall), not_removed
        assert not_removed.reason.code is perennial.InvalidCallCode.TEXT_NOT_UTF8, not_removed
        assert not_removed.reason.field == 'name', not_removed
        assert not_removed.reason.subject.call is perennial.CallName.UNREGISTER_FEED_READER, not_removed
        not_read_invalid = await app.feed.acknowledge_and_read(bad_name, acknowledge_to=start_position, max_wait=FEED_WAIT)
        assert isinstance(not_read_invalid, perennial.NotRead), not_read_invalid
        assert isinstance(not_read_invalid.reason, perennial.InvalidCall), not_read_invalid
        assert not_read_invalid.reason.code is perennial.InvalidCallCode.TEXT_NOT_UTF8, not_read_invalid
        assert not_read_invalid.reason.field == 'name', not_read_invalid
        assert not_read_invalid.reason.subject.call is perennial.CallName.READ_FEED, not_read_invalid

        removed = await app.feed.unregister('feed-outcomes')
        assert isinstance(removed, perennial.ReaderRemoved), removed
        absent = await app.feed.unregister('feed-outcomes')
        assert isinstance(absent, perennial.ReaderAlreadyAbsent), absent
        gone = await app.feed.acknowledge_and_read('feed-outcomes', acknowledge_to=start_position, max_wait=FEED_WAIT)
        assert isinstance(gone, perennial.NotRead), gone
        assert isinstance(gone.reason, perennial.FeedReaderNotRegistered), gone

        # replay_test: clean with no live durable runs; Incomplete over max_runs; NotTested for max_runs=0.
        clean = await app.ops.replay_test(max_runs=10)
        assert isinstance(clean, perennial.ReplayClean), clean
        assert clean.report.tested == 0 and clean.report.not_tested == 0, clean
        assert clean.report.could_not_test == (), clean

        first = await when_range_open(lambda: app.start(prog.sr_wait_go, Label(label='replay-first')))
        second = await when_range_open(lambda: app.start(prog.sr_wait_go, Label(label='replay-second')))
        assert isinstance(first, perennial.Started) and isinstance(second, perennial.Started), (first, second)
        await wait_suspended_in(app, first.run, perennial.StepKind.WAIT_FOR_FIRST, what='first replay run')
        await wait_suspended_in(app, second.run, perennial.StepKind.WAIT_FOR_FIRST, what='second replay run')
        incomplete = await app.ops.replay_test(max_runs=1)
        assert isinstance(incomplete, perennial.ReplayIncomplete), f'replay test over its maximum: {incomplete}'
        assert incomplete.report.tested == 1, incomplete
        assert incomplete.report.not_tested == 1, incomplete
        assert incomplete.report.could_not_test == (), incomplete
        not_tested = await app.ops.replay_test(max_runs=0)
        assert isinstance(not_tested, perennial.NotTested), not_tested
        assert isinstance(not_tested.reason, perennial.InvalidCall), not_tested
        assert not_tested.reason.code is perennial.InvalidCallCode.COUNT_OUT_OF_RANGE, not_tested
        assert not_tested.reason.field == 'max_runs', not_tested
        assert not_tested.reason.subject.call is perennial.CallName.REPLAY_TEST, not_tested

        # check_live: a known installation, with problems or none; NotChecked on an unreachable database.
        live = await app.ops.check_live()
        assert isinstance(live, (perennial.LiveCheckPassed, perennial.LiveCheckReport)), live
        assert isinstance(live.installation, str) and live.installation != '', live
        if isinstance(live, perennial.LiveCheckReport):
            assert live.problems or live.findings, live
        for label, started in (('replay-first', first), ('replay-second', second)):
            signaled = await app.signal(started.run, Go(note='replay-done'), match_key=label)
            assert isinstance(signaled, perennial.Signaled), signaled
            end = await app.wait(started.run, max_wait=BOUND)
            assert isinstance(end, perennial.Completed), end
        await inv.check_no_stuck_run(app)

    unreachable = perennial.AsyncPerennial.create(
        prog.definitions,
        database=perennial.Database(url='postgresql://postgres@127.0.0.1:1/surface_unreachable'),
        give_up_after=CLOSED_PORT_GIVE_UP,
    )
    assert isinstance(unreachable, perennial.Ok), unreachable
    try:
        checked = await unreachable.value.ops.check_live()
    finally:
        await unreachable.value.close()
    assert isinstance(checked, perennial.NotChecked), checked
    assert isinstance(checked.reason, perennial.TransientError), checked
    assert checked.reason.code is perennial.TransientCode.DATABASE_UNREACHABLE, checked
    assert checked.reason.subject.call is perennial.CallName.CHECK_LIVE, checked


async def list_run_rows(app: perennial.AsyncPerennial, run_filter: perennial.RunFilter) -> list[perennial.RunSummary]:
    rows: list[perennial.RunSummary] = []
    after: perennial.PageCursor | None = None
    for _ in range(inv.PAGE_BOUND):
        found = await app.ops.list_runs(run_filter, page_size=inv.PAGE_SIZE, after=after)
        assert isinstance(found, perennial.Found), found
        rows.extend(found.value.items)
        after = found.value.next_page
        if after is None:
            return rows
    raise AssertionError(f'more than {inv.PAGE_BOUND} pages of runs')


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_surface_02_run_states_summaries_and_keyed_open_ended(scenario: Scenario) -> None:
    prog = program()
    worker = scenario.workers.start(LOCATOR, name='w1')
    tracer = TracerProvider().get_tracer('surface-reasons-test')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)

        # TaskRunFacts of a waiting task: priority set by the call, deadline set, queue, origin, and trace id.
        paused_queue = await app.queues.pause('default', reason='surface: read a waiting task state')
        assert isinstance(paused_queue, perennial.Applied), paused_queue
        with tracer.start_as_current_span('surface-task-state') as span:
            task_trace = f'{span.get_span_context().trace_id:032x}'
            sent = await when_range_open(
                lambda: app.send(
                    prog.sr_echo,
                    Label(label='state-task'),
                    priority=37,
                    start_by=perennial.EveryAttempt(timedelta(seconds=30)),
                )
            )
        assert isinstance(sent, perennial.Sent), sent
        task_state_read = await app.state(sent.run)
        assert isinstance(task_state_read, perennial.Found), task_state_read
        task_state = task_state_read.value
        assert isinstance(task_state, perennial.TaskRunFacts), task_state
        assert task_state.state == perennial.TaskRunOpen(code=perennial.TaskRunStateCode.WAITING), task_state
        assert task_state.task_name == 'sr_echo', task_state
        assert task_state.queue == perennial.OnQueue('default'), task_state
        assert task_state.origin == perennial.SentByCaller(), task_state
        assert isinstance(task_state.sent_at, datetime), task_state
        assert isinstance(task_state.due_at, datetime), task_state
        assert isinstance(task_state.start_by, datetime), task_state
        assert task_state.start_by > task_state.due_at, task_state
        assert task_state.idempotency_key is None, task_state
        assert isinstance(task_state.operation_key, str) and task_state.operation_key != '', task_state
        assert task_state.priority == 37, task_state
        assert task_state.limit_place is perennial.LimitPlace.NO_RUN_LIMIT, task_state
        assert task_state.trace_id == task_trace, (task_state.trace_id, task_trace)
        sent_at = task_state.sent_at
        resumed_queue = await app.queues.resume('default', reason='surface: release the waiting task')
        assert isinstance(resumed_queue, perennial.Applied), resumed_queue
        assert await app.wait(sent.run, max_wait=BOUND) == perennial.Completed(Done(label='state-task'))
        ended_task_read = await app.state(sent.run)
        assert isinstance(ended_task_read, perennial.Found), ended_task_read
        assert ended_task_read.value.state == perennial.RunEnded(end=perennial.RunEndKind.COMPLETED), ended_task_read

        # A keyed task keeps its idempotency key in TaskRunFacts.
        paused_again = await app.queues.pause('default', reason='surface: read a keyed waiting task')
        assert isinstance(paused_again, perennial.Applied), paused_again
        keyed_task = await when_range_open(
            lambda: app.send_keyed(
                prog.sr_echo, Label(label='state-keyed-task'), key=perennial.Once.forever('state-task-key')
            )
        )
        assert isinstance(keyed_task, perennial.Sent), keyed_task
        keyed_task_state = await app.state(keyed_task.run)
        assert isinstance(keyed_task_state, perennial.Found), keyed_task_state
        assert keyed_task_state.value.idempotency_key == 'state-task-key', keyed_task_state
        resumed_again = await app.queues.resume('default', reason='surface: release the keyed task')
        assert isinstance(resumed_again, perennial.Applied), resumed_again
        assert await app.wait(keyed_task.run, max_wait=BOUND) == perennial.Completed(
            Done(label='state-keyed-task')
        )

        # WorkflowRunFacts of an active durable run, then its end request fields.
        with tracer.start_as_current_span('surface-wf-state') as span:
            wf_trace = f'{span.get_span_context().trace_id:032x}'
            started = await when_range_open(lambda: app.start(prog.sr_wait_go, Label(label='state-active')))
        assert isinstance(started, perennial.Started), started
        active_run = started.run
        await wait_suspended_in(app, active_run, perennial.StepKind.WAIT_FOR_FIRST, what='the active state run')
        active_read = await app.state(active_run)
        assert isinstance(active_read, perennial.Found), active_read
        active = active_read.value
        assert isinstance(active, perennial.WorkflowRunFacts), active
        assert active.state == perennial.WorkflowRunOpen(code=perennial.WorkflowRunStateCode.ACTIVE), active
        assert active.allowed_commands == frozenset({
            perennial.WorkflowCommand.PAUSE,
            perennial.WorkflowCommand.FAIL,
            perennial.WorkflowCommand.CANCEL,
            perennial.WorkflowCommand.REQUEST_END,
            perennial.WorkflowCommand.MOVE_TO_VERSION,
        }), active.allowed_commands
        assert active.workflow_name == 'sr_wait_go', active
        assert active.workflow_version == 1, active
        assert active.form is perennial.RunForm.DURABLE_FUNCTION, active
        assert active.origin == perennial.SentByCaller(), active
        assert isinstance(active.started_at, datetime), active
        assert isinstance(active.due_at, datetime), active
        assert isinstance(active.deadline, datetime), active
        assert active.idempotency_key is None, active
        assert active.limit_place is perennial.LimitPlace.NO_RUN_LIMIT, active
        assert active.end_requested_at is None and active.end_window_ends_at is None, active
        assert active.pending_version_move is None, active
        assert active.trace_id == wf_trace, (active.trace_id, wf_trace)

        end_window = timedelta(seconds=30)
        requested = await app.request_end(active_run, window=end_window, reason='surface: read end fields')
        assert isinstance(requested, perennial.EndRequestRecorded), requested
        requested_read = await app.state(active_run)
        assert isinstance(requested_read, perennial.Found), requested_read
        end_fields = requested_read.value
        assert isinstance(end_fields.end_requested_at, datetime), end_fields
        assert isinstance(end_fields.end_window_ends_at, datetime), end_fields
        window_delta = end_fields.end_window_ends_at - end_fields.end_requested_at
        assert end_window - timedelta(seconds=1) <= window_delta <= end_window, end_fields
        assert end_fields.end_requested_at >= active.started_at, end_fields
        signaled = await app.signal(active_run, Go(note='state-active-done'), match_key='state-active')
        assert isinstance(signaled, perennial.Signaled), signaled
        assert await app.wait(active_run, max_wait=BOUND) == perennial.Completed(Done(label='state-active'))

        # WorkflowRunFacts of a paused run and its listed summary row; then resume and complete it.
        paused_start = await when_range_open(
            lambda: app.start(prog.sr_wait_go, Label(label='state-paused'))
        )
        assert isinstance(paused_start, perennial.Started), paused_start
        paused_run = paused_start.run
        await wait_suspended_in(app, paused_run, perennial.StepKind.WAIT_FOR_FIRST, what='the paused state run')
        paused_cmd = await app.pause(paused_run, reason='surface: paused state read')
        assert isinstance(paused_cmd, perennial.Applied), paused_cmd
        paused_read = await app.state(paused_run)
        assert isinstance(paused_read, perennial.Found), paused_read
        paused_state = paused_read.value
        assert paused_state.state == perennial.WorkflowRunPaused(pause_reason=perennial.PauseReason.OPERATOR), paused_state
        assert paused_state.allowed_commands == frozenset({
            perennial.WorkflowCommand.RESUME,
            perennial.WorkflowCommand.FAIL,
            perennial.WorkflowCommand.CANCEL,
            perennial.WorkflowCommand.MOVE_TO_VERSION,
        }), paused_state.allowed_commands
        rows = await list_run_rows(app, perennial.RunFilter.open_workflow_runs(workflow=prog.sr_wait_go))
        paused_rows = [row for row in rows if row.run_id == paused_run.id]
        assert len(paused_rows) == 1, paused_rows
        paused_row = paused_rows[0]
        assert isinstance(paused_row, perennial.WorkflowRunSummary), paused_row
        assert paused_row.form is perennial.RunForm.DURABLE_FUNCTION, paused_row
        assert paused_row.name == 'sr_wait_go' and paused_row.workflow_version == 1, paused_row
        assert paused_row.state == perennial.WorkflowRunPaused(
            pause_reason=perennial.PauseReason.OPERATOR
        ), paused_row
        assert isinstance(paused_row.sent_at, datetime), paused_row
        resumed_cmd = await app.resume(paused_run, reason='surface: resumed state read')
        assert isinstance(resumed_cmd, perennial.Applied), resumed_cmd
        resumed_read = await app.state(paused_run)
        assert isinstance(resumed_read, perennial.Found), resumed_read
        assert resumed_read.value.state == perennial.WorkflowRunOpen(
            code=perennial.WorkflowRunStateCode.ACTIVE
        ), resumed_read
        signaled_paused = await app.signal(paused_run, Go(note='state-paused-done'), match_key='state-paused')
        assert isinstance(signaled_paused, perennial.Signaled), signaled_paused
        assert await app.wait(paused_run, max_wait=BOUND) == perennial.Completed(Done(label='state-paused'))

        # Quarantined status and its allowed commands; a failed task summary row.
        quarantined_start = await when_range_open(
            lambda: app.start(prog.sr_always_raise, Label(label='state-quarantine'))
        )
        assert isinstance(quarantined_start, perennial.Started), quarantined_start
        quarantined_run = quarantined_start.run
        held = await wait_quarantined(app, quarantined_run, what='the state quarantine')
        quarantined_read = await app.state(quarantined_run)
        assert isinstance(quarantined_read, perennial.Found), quarantined_read
        quarantined_state = quarantined_read.value
        assert quarantined_state.state == perennial.WorkflowRunQuarantined(
            code=perennial.WorkflowRunStateCode.QUARANTINED, quarantine=held
        ), quarantined_state
        assert quarantined_state.allowed_commands == frozenset({
            perennial.WorkflowCommand.UNBLOCK,
            perennial.WorkflowCommand.FAIL,
            perennial.WorkflowCommand.CANCEL,
            perennial.WorkflowCommand.MOVE_TO_VERSION,
        }), quarantined_state.allowed_commands
        cancelled_quarantine = await app.cancel(
            quarantined_run, running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS, reason='surface: end quarantine'
        )
        assert isinstance(cancelled_quarantine, perennial.Applied), cancelled_quarantine
        assert isinstance(await app.wait(quarantined_run, max_wait=BOUND), perennial.NotCompleted)

        failed_task = await when_range_open(lambda: app.send(prog.sr_raise_task, Label(label='state-failed-task')))
        assert isinstance(failed_task, perennial.Sent), failed_task
        failed_end = await app.wait(failed_task.run, max_wait=BOUND)
        assert isinstance(failed_end, perennial.NotCompleted), failed_end
        task_rows = await list_run_rows(app, perennial.RunFilter.ended_task_runs(task=prog.sr_raise_task))
        failed_rows = [row for row in task_rows if row.run_id == failed_task.run.id]
        assert len(failed_rows) == 1, failed_rows
        failed_row = failed_rows[0]
        assert isinstance(failed_row, perennial.TaskRunSummary), failed_row
        assert failed_row.form is perennial.RunForm.TASK, failed_row
        assert failed_row.name == 'sr_raise_task', failed_row
        assert failed_row.state == perennial.RunEnded(end=perennial.RunEndKind.FAILED), failed_row
        assert isinstance(failed_row.sent_at, datetime), failed_row

        # A pending version move and a held run-limit place.
        moving = await when_range_open(
            lambda: app.start(prog.sr_move_signal_1, Label(label='state-move'))
        )
        assert isinstance(moving, perennial.Started), moving
        await wait_suspended_in(app, moving.run, perennial.StepKind.WAIT_FOR_FIRST, what='the moving state run')
        moved_cmd = await app.move_to_version(moving.run, version=2, reason='surface: pending version move')
        assert moved_cmd == perennial.VersionMoveRecorded(version=2), moved_cmd
        moving_read = await app.state(moving.run)
        assert isinstance(moving_read, perennial.Found), moving_read
        assert moving_read.value.workflow_version == 1, moving_read
        assert moving_read.value.pending_version_move == 2, moving_read
        moved_signal = await app.signal(moving.run, Go(note='moved'), match_key='state-move')
        assert isinstance(moved_signal, perennial.Signaled), moved_signal
        assert await app.wait(moving.run, max_wait=BOUND) == perennial.Completed(
            Versioned(label='state-move', version=2)
        )
        moving_end = await app.state(moving.run)
        assert isinstance(moving_end, perennial.Found), moving_end
        assert moving_end.value.workflow_version == 2 and moving_end.value.pending_version_move is None, moving_end
        assert moving_end.value.state == perennial.RunEnded(end=perennial.RunEndKind.COMPLETED), moving_end

        limited = await when_range_open(
            lambda: app.start(prog.sr_limited_1, Label(label='state-limit'))
        )
        assert isinstance(limited, perennial.Started), limited
        await wait_suspended_in(app, limited.run, perennial.StepKind.WAIT_FOR_FIRST, what='the limited state run')
        limited_read = await app.state(limited.run)
        assert isinstance(limited_read, perennial.Found), limited_read
        assert limited_read.value.limit_place is perennial.LimitPlace.HOLDS_PLACE, limited_read
        limited_signal = await app.signal(limited.run, Go(note='limited'), match_key='state-limit')
        assert isinstance(limited_signal, perennial.Signaled), limited_signal
        assert await app.wait(limited.run, max_wait=BOUND) == perennial.Completed(
            Versioned(label='state-limit', version=1)
        )

        # Keyed workflow: idempotency key on state, KeyedRunOpen while open, KeyedRunEnded after it ends.
        state_key = perennial.Once.forever('surface-state-key')
        keyed_start = await when_range_open(
            lambda: app.start_keyed(prog.sr_wait_go, Label(label='state-keyed'), key=state_key)
        )
        assert isinstance(keyed_start, perennial.Started), keyed_start
        keyed_run = keyed_start.run
        await wait_suspended_in(app, keyed_run, perennial.StepKind.WAIT_FOR_FIRST, what='the keyed state run')
        keyed_read = await app.state(keyed_run)
        assert isinstance(keyed_read, perennial.Found), keyed_read
        assert keyed_read.value.idempotency_key == 'surface-state-key', keyed_read
        open_key = await app.run_for_key(prog.sr_wait_go, 'surface-state-key')
        assert isinstance(open_key, perennial.Found), open_key
        # guarantee: R05p
        assert open_key.value == perennial.KeyedRunOpen(run=keyed_run), f'keyed read of the open run: {open_key}'
        missing_key = await app.run_for_key(prog.sr_wait_go, 'surface-key-not-used')
        assert isinstance(missing_key, perennial.NoRunForKey), missing_key
        keyed_signal = await app.signal(keyed_run, Go(note='keyed-done'), match_key='state-keyed')
        assert isinstance(keyed_signal, perennial.Signaled), keyed_signal
        assert await app.wait(keyed_run, max_wait=BOUND) == perennial.Completed(Done(label='state-keyed'))
        ended_key = await app.run_for_key(prog.sr_wait_go, 'surface-state-key')
        assert isinstance(ended_key, perennial.Found), ended_key
        assert ended_key.value == perennial.KeyedRunEnded(
            run=keyed_run, end=perennial.RunEndKind.COMPLETED
        ), ended_key

        # Graph form and its workflow summary row.
        graph_start = await when_range_open(lambda: app.start(prog.sr_graph, Label(label='graph-state')))
        assert isinstance(graph_start, perennial.Started), graph_start
        graph_run = graph_start.run
        assert await app.wait(graph_run, max_wait=BOUND) == perennial.Completed(Done(label='graph-state'))
        graph_state_read = await app.state(graph_run)
        assert isinstance(graph_state_read, perennial.Found), graph_state_read
        assert graph_state_read.value.form is perennial.RunForm.GRAPH, graph_state_read
        graph_rows = await list_run_rows(app, perennial.RunFilter.ended_workflow_runs(children=perennial.ChildRuns.INCLUDED, workflow=prog.sr_graph))
        graph_summary = [row for row in graph_rows if row.run_id == graph_run.id]
        assert len(graph_summary) == 1, graph_summary
        row = graph_summary[0]
        assert isinstance(row, perennial.WorkflowRunSummary), row
        assert row.form is perennial.RunForm.GRAPH, row
        assert row.name == 'sr_graph' and row.workflow_version == 1, row
        assert row.state == perennial.RunEnded(end=perennial.RunEndKind.COMPLETED), row
        assert isinstance(row.sent_at, datetime), row

        # The completed task's sent_at came from the state read; the run list shows the same summary form for a failed task.
        assert sent_at <= datetime.now(timezone.utc), sent_at
        await inv.check_no_stuck_run(app)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_surface_02_every_held_call_text_parses_to_its_held_variant(scenario: Scenario) -> None:
    from tests.conftest import create_temp_database, drop_temp_database

    prog = program()
    admin_url, app_db_name, app_db_url = create_temp_database()
    try:
        worker = scenario.workers.start(LOCATOR, name='w1')
        async with await open_outbox_app(prog.definitions, scenario.url, app_db_url) as app:
            await live_worker_id(app, worker.pid)
            installed = await app.ops.install_outbox(OUTBOX_NAME)
            assert isinstance(installed, perennial.OutboxInstalled), installed
            source = await when_range_open(lambda: app.send(prog.sr_echo, Label(label='dc-source')))
            assert isinstance(source, perennial.Sent), source
            assert await app.wait(source.run, max_wait=BOUND) == perennial.Completed(Done(label='dc-source'))
            open_start = await when_range_open(
                lambda: app.start(prog.sr_wait_go, Label(label='dc-open'))
            )
            assert isinstance(open_start, perennial.Started), open_start
            open_run = open_start.run
            await wait_suspended_in(app, open_run, perennial.StepKind.WAIT_FOR_FIRST, what='the dc-open wait')

            cases: list[tuple[str, Any, type[perennial.HeldCall]]] = []
            async with await psycopg.AsyncConnection.connect(app_db_url) as conn:
                async with conn.transaction():
                    tx = app.transaction(conn, database=OUTBOX_NAME)

                    send = await tx.after_commit.send(prog.sr_echo, Label(label='dc-send'))
                    assert isinstance(send, perennial.SendHeld), send
                    cases.append(('send', send.call, perennial.HeldSend))

                    send_keyed = await tx.after_commit.send_keyed(
                        prog.sr_echo, Label(label='dc-send-keyed'), key=perennial.Once.forever('dc-send-key')
                    )
                    assert isinstance(send_keyed, perennial.SendHeld), send_keyed
                    cases.append(('send_keyed', send_keyed.call, perennial.HeldKeyedSend))

                    send_batch = await tx.after_commit.send_batch(prog.sr_echo, [perennial.SendItem(Label(label='dc-batch'))])
                    assert isinstance(send_batch, perennial.SendBatchHeld), send_batch
                    cases.append(('send_batch', send_batch.call, perennial.HeldBatchSend))

                    send_batch_keyed = await tx.after_commit.send_batch_keyed(
                        prog.sr_echo,
                        [
                            perennial.KeyedSendItem(
                                Label(label='dc-batch-keyed'), key=perennial.Once.forever('dc-batch-key')
                            )
                        ],
                    )
                    assert isinstance(send_batch_keyed, perennial.SendBatchHeld), send_batch_keyed
                    cases.append(
                        ('send_batch_keyed', send_batch_keyed.call, perennial.HeldKeyedBatchSend)
                    )

                    start = await tx.after_commit.start(prog.sr_wait_go, Label(label='dc-start'))
                    assert isinstance(start, perennial.StartHeld), start
                    cases.append(('start', start.call, perennial.HeldStart))

                    start_keyed = await tx.after_commit.start_keyed(
                        prog.sr_wait_go, Label(label='dc-start-keyed'), key=perennial.Once.forever('dc-start-key')
                    )
                    assert isinstance(start_keyed, perennial.StartHeld), start_keyed
                    cases.append(('start_keyed', start_keyed.call, perennial.HeldKeyedStart))

                    start_batch = await tx.after_commit.start_batch(
                        prog.sr_wait_go, [perennial.StartItem(Label(label='dc-start-batch'))]
                    )
                    assert isinstance(start_batch, perennial.StartBatchHeld), start_batch
                    cases.append(('start_batch', start_batch.call, perennial.HeldBatchStart))

                    start_batch_keyed = await tx.after_commit.start_batch_keyed(
                        prog.sr_wait_go,
                        [
                            perennial.KeyedStartItem(
                                Label(label='dc-start-batch-keyed'),
                                key=perennial.Once.forever('dc-start-batch-key'),
                            )
                        ],
                    )
                    assert isinstance(start_batch_keyed, perennial.StartBatchHeld), start_batch_keyed
                    cases.append(
                        ('start_batch_keyed', start_batch_keyed.call, perennial.HeldKeyedBatchStart)
                    )

                    signal = await tx.after_commit.signal(open_run, Go(note='dc-signal'), match_key='dc-open')
                    assert isinstance(signal, perennial.SignalHeld), signal
                    cases.append(('signal', signal.call, perennial.HeldSignal))

                    signal_or_start = await tx.after_commit.signal_or_start(
                        prog.sr_wait_go,
                        Label(label='dc-sos'),
                        Go(note='dc-sos'),
                        key=perennial.Once.forever('dc-sos-key'),
                        match_key='dc-sos',
                    )
                    assert isinstance(signal_or_start, perennial.SignalOrStartHeld), signal_or_start
                    cases.append(('signal_or_start', signal_or_start.call, perennial.HeldSignalOrStart))

                    rerun = await tx.after_commit.rerun(source.run, reason='dc-rerun')
                    assert isinstance(rerun, perennial.RerunHeld), rerun
                    cases.append(('rerun', rerun.call, perennial.HeldRerun))

                    rerun_keyed = await tx.after_commit.rerun_keyed(
                        source.run, reason='dc-rerun-keyed', key=perennial.Once.forever('dc-rerun-key')
                    )
                    assert isinstance(rerun_keyed, perennial.RerunHeld), rerun_keyed
                    cases.append(('rerun_keyed', rerun_keyed.call, perennial.HeldKeyedRerun))

                    for label, call, expected in cases:
                        assert type(call) is expected, (label, type(call), expected)
                        text = call.to_text()
                        assert isinstance(text, str) and text != '', (label, text)
                        parsed = perennial.HeldCall.parse(text)
                        assert isinstance(parsed, perennial.Ok), (label, parsed)
                        assert type(parsed.value) is expected, (label, type(parsed.value), expected)
                        # guarantee: P8-8
                        assert parsed.value == call, f'parsed form of a held call: {(label, parsed.value, call)}'
                        assert parsed.value.to_text() == text, label
                    assert len(cases) == 12, len(cases)
                    raise psycopg.Rollback()
            cancelled = await app.cancel(
                open_run, running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS, reason='surface: end dc-open'
            )
            assert isinstance(cancelled, perennial.Applied), cancelled
            assert isinstance(await app.wait(open_run, max_wait=BOUND), perennial.NotCompleted)
    finally:
        drop_temp_database(admin_url, app_db_name)


CALL_NAMES: Final = (
    'SEND', 'SEND_BATCH', 'START', 'START_BATCH', 'SIGNAL', 'SIGNAL_OR_START', 'RERUN', 'REPEAT',
    'RUN_FOR_KEY', 'HELD_ANSWER', 'WAIT', 'WAIT_CHANGE', 'WAIT_PUBLISHED', 'WAIT_REPLY', 'WAIT_OUTPUT',
    'STATE', 'INPUT', 'PUBLISHED', 'ATTEMPTS', 'STEPS', 'STEP', 'END_HOOKS', 'HISTORY', 'CANCEL_RUN',
    'PAUSE_WORKFLOW_RUN', 'RESUME_WORKFLOW_RUN', 'UNBLOCK_WORKFLOW_RUN', 'FAIL_WORKFLOW_RUN',
    'REQUEST_WORKFLOW_END', 'MOVE_WORKFLOW_TO_VERSION', 'PUBLISH', 'READ_PUBLISHED', 'WRITE_OUTPUT',
    'REPLY', 'CREATE_SCHEDULE', 'CHANGE_SCHEDULE', 'REMOVE_SCHEDULE', 'PAUSE_SCHEDULE', 'RESUME_SCHEDULE',
    'FIRE_SCHEDULE', 'SCHEDULE_STATE', 'SCHEDULE_FIRES', 'QUEUE_STATE', 'PAUSE_QUEUE', 'RESUME_QUEUE',
    'TASK_STATE', 'RUN_TASK_ALONE', 'SHARE_TASK_AGAIN',
    'SET_MAX_OPEN', 'LIMIT_STATE', 'LIMIT_RUNS', 'REGISTER_FEED_READER', 'UNREGISTER_FEED_READER', 'READ_FEED',
    'FEED_POSITION', 'LIST_RUNS', 'HEALTH', 'DRAIN_WORKER', 'REGISTERED_WORKFLOW', 'DATABASE_TIME', 'CHECK_LIVE',
    'REPLAY_TEST', 'INSTALL_OUTBOX', 'SERVE', 'CREATE', 'CHECK', 'PARSE', 'TEST_RUNTIME',
)


def subject_call_of(outcome: perennial.sets.AnyOutcome) -> perennial.CallName:
    """The `subject.call` of the reason of a failed outcome or of an `Err`."""
    if isinstance(outcome, perennial.Err):
        reason = outcome.error
    else:
        reason = getattr(outcome, 'reason', None)
    assert isinstance(reason, perennial.Reason), outcome
    return reason.subject.call


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_surface_02_call_name_enum_and_live_subject_calls(scenario: Scenario) -> None:
    from tests.ss_support import unknown_task_run_ref, unknown_workflow_run_ref

    assert tuple(member.value for member in perennial.CallName) == CALL_NAMES
    assert len(list(perennial.CallName)) == 68
    for member in perennial.CallName:
        assert member.name == member.value
        assert perennial.CallName[member.value] is member

    prog = program()
    worker = scenario.workers.start(LOCATOR, name='w1')
    url = scenario.url
    old = datetime.now(timezone.utc) - timedelta(days=2)
    unknown_task = unknown_task_run_ref(old)
    unknown_wf = unknown_workflow_run_ref(old)
    unknown_durable = perennial.DurableRunRef.of_id(unknown_wf.id)
    published = perennial.PublishedValue('surface_call_name_published', Done)
    bad_name = 'surface\ud800bad'
    pattern = perennial.SchedulePattern.interval(timedelta(hours=1))
    async with open_app(prog.definitions, url) as app:
        await live_worker_id(app, worker.pid)

        def called(outcome: perennial.sets.AnyOutcome, expected: perennial.CallName) -> None:
            assert subject_call_of(outcome) is expected, f'subject call of {expected.value}: {outcome}'

        # Send and start verbs refuse an invalid priority or an empty batch.
        called(await app.send(prog.sr_echo, Label(label='cn-send'), priority=0), perennial.CallName.SEND)
        called(await app.send_batch(prog.sr_echo, []), perennial.CallName.SEND_BATCH)
        called(await app.start(prog.sr_wait_go, Label(label='cn-start'), priority=0), perennial.CallName.START)
        called(await app.start_batch(prog.sr_wait_go, []), perennial.CallName.START_BATCH)
        called(
            await app.signal(unknown_wf, Go(note='cn'), match_key='cn'),
            perennial.CallName.SIGNAL,
        )
        called(
            await app.signal_or_start(
                prog.sr_wait_go,
                Label(label='cn-sos'),
                Go(note='cn'),
                key=perennial.Once.forever('k' * 300),
                match_key='cn',
                dedup_key='cn',
            ),
            perennial.CallName.SIGNAL_OR_START,
        )
        called(await app.rerun(unknown_task, reason='cn-rerun'), perennial.CallName.RERUN)
        called(
            await app.run_for_key(prog.sr_wait_go, 'bad\ud800key'),
            perennial.CallName.RUN_FOR_KEY,
        )

        # Labeled reads and waits of an absent run.
        zero = timedelta(0)
        called(await app.wait(unknown_wf, max_wait=zero), perennial.CallName.WAIT)
        called(await app.wait_change(unknown_wf, max_wait=zero), perennial.CallName.WAIT_CHANGE)
        called(
            await app.wait_published(unknown_wf, published, max_wait=zero),
            perennial.CallName.WAIT_PUBLISHED,
        )
        called(await app.wait_output(unknown_task, max_wait=zero), perennial.CallName.WAIT_OUTPUT)
        called(await app.state(unknown_wf), perennial.CallName.STATE)
        called(await app.input(unknown_wf), perennial.CallName.INPUT)
        called(await app.published(unknown_wf, published), perennial.CallName.PUBLISHED)
        called(await app.attempts(unknown_task), perennial.CallName.ATTEMPTS)
        called(await app.steps(unknown_wf, page_size=10), perennial.CallName.STEPS)
        called(await app.step(unknown_wf, 'missing', prog.sr_echo), perennial.CallName.STEP)
        called(await app.end_hooks(unknown_wf), perennial.CallName.END_HOOKS)
        called(await app.history(unknown_wf, page_size=10), perennial.CallName.HISTORY)

        fake_reply: perennial.SignalAwaitingReply[Done] = perennial.SignalAwaitingReply(
            run_id=unknown_wf.id,
            delivery=perennial.SignalDelivery.DELIVERED,
            buffered=None,
            reply_type_hint=Done,
            retention_class_id=1,
            dedup_digest=uuid.uuid4(),
        )
        called(
            await app.wait_reply(fake_reply, max_wait=zero),
            perennial.CallName.WAIT_REPLY,
        )

        # Operator commands on absent targets.
        called(
            await app.cancel(unknown_task, scope=perennial.CancelScope.STOP_IF_RUNNING, reason='cn'),
            perennial.CallName.CANCEL_RUN,
        )
        called(await app.pause(unknown_wf, reason='cn'), perennial.CallName.PAUSE_WORKFLOW_RUN)
        called(await app.resume(unknown_wf, reason='cn'), perennial.CallName.RESUME_WORKFLOW_RUN)
        called(
            await app.fail(unknown_wf, running_steps=perennial.RunningSteps.LET_RUNNING_STEPS_FINISH, reason='cn'),
            perennial.CallName.FAIL_WORKFLOW_RUN,
        )
        called(
            await app.request_end(unknown_durable, window=timedelta(seconds=10), reason='cn'),
            perennial.CallName.REQUEST_WORKFLOW_END,
        )
        called(
            await app.move_to_version(unknown_durable, version=2, reason='cn'),
            perennial.CallName.MOVE_WORKFLOW_TO_VERSION,
        )

        # Schedules, queues and limits with an invalid name.
        called(
            await app.schedules.create(
                bad_name, prog.sr_echo, Label(label='cn'), pattern=pattern, timezone=UTC, catch_up=1, reason='cn'
            ),
            perennial.CallName.CREATE_SCHEDULE,
        )
        called(await app.schedules.pause(bad_name, reason='cn'), perennial.CallName.PAUSE_SCHEDULE)
        called(await app.schedules.resume(bad_name, reason='cn'), perennial.CallName.RESUME_SCHEDULE)
        called(
            await app.schedules.fire(bad_name, fire_time=datetime.now(timezone.utc), reason='cn'),
            perennial.CallName.FIRE_SCHEDULE,
        )
        called(await app.schedules.state(bad_name), perennial.CallName.SCHEDULE_STATE)
        called(await app.schedules.fires(bad_name, page_size=10), perennial.CallName.SCHEDULE_FIRES)
        called(await app.queues.state(bad_name), perennial.CallName.QUEUE_STATE)
        called(await app.queues.pause(bad_name, reason='cn'), perennial.CallName.PAUSE_QUEUE)
        called(await app.queues.resume(bad_name, reason='cn'), perennial.CallName.RESUME_QUEUE)
        called(
            await app.limits.set_max_open(bad_name, max_open=1, reason='cn'),
            perennial.CallName.SET_MAX_OPEN,
        )
        called(await app.limits.state(bad_name), perennial.CallName.LIMIT_STATE)
        called(await app.limits.list_runs(bad_name, page_size=10), perennial.CallName.LIMIT_RUNS)
        called(
            await app.ops.registered_workflow(bad_name),
            perennial.CallName.REGISTERED_WORKFLOW,
        )
        called(
            await app.ops.install_outbox('not_declared'),
            perennial.CallName.INSTALL_OUTBOX,
        )

        # Client and local parse checks.
        created = perennial.AsyncPerennial.create(
            prog.definitions,
            database=perennial.Database(url=url),
            give_up_after=timedelta(seconds=-1),
        )
        assert isinstance(created, perennial.Err) and isinstance(created.error, perennial.InvalidConfig), created
        assert created.error.subject.call is perennial.CallName.CREATE, created

        @perennial.task(
            'surface_call_name_bad_task',
            execution=perennial.Execution.SHARED,
            timeout=timedelta(seconds=1),
            retry=perennial.Retry.fixed(
                max_attempts=1,
                delay=timedelta(seconds=1),
                on=(perennial.BuiltInCode.TASK_TIMEOUT,),
            ),
        )
        async def bad_task(attempt: perennial.AsyncAttempt, value: Label) -> perennial.TaskResult[Done]:
            _ = attempt
            return perennial.Ok(Done(label=value.label))

        checked = perennial.check(perennial.Definitions(tasks=(bad_task,)))
        assert isinstance(checked, perennial.Err) and isinstance(checked.error, perennial.InvalidConfig), checked
        assert checked.error.subject.call is perennial.CallName.CHECK, checked

        parsed = perennial.WorkflowRunId.parse('not-a-workflow-run-id')
        assert isinstance(parsed, perennial.Err) and isinstance(parsed.error, perennial.InvalidCall), parsed
        assert parsed.error.subject.call is perennial.CallName.PARSE, parsed

        served = await asyncio.wait_for(app.serve(), timeout=5.0)
        assert isinstance(served, perennial.Err) and isinstance(served.error, perennial.InvalidCall), served
        assert served.error.code is perennial.InvalidCallCode.WORKER_CONFIG_MISSING, served
        assert served.error.subject.call is perennial.CallName.SERVE, served

    unreachable = perennial.AsyncPerennial.create(
        prog.definitions,
        database=perennial.Database(url='postgresql://postgres@127.0.0.1:1/surface_call_names'),
        give_up_after=CLOSED_PORT_GIVE_UP,
    )
    assert isinstance(unreachable, perennial.Ok), unreachable
    try:
        called(await unreachable.value.feed.current_position(), perennial.CallName.FEED_POSITION)
        called(
            await unreachable.value.ops.list_runs(perennial.RunFilter.open_task_runs(), page_size=10),
            perennial.CallName.LIST_RUNS,
        )
        called(await unreachable.value.ops.health(), perennial.CallName.HEALTH)
        called(await unreachable.value.ops.database_time(), perennial.CallName.DATABASE_TIME)
    finally:
        await unreachable.value.close()
