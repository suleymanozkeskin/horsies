# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario VER-03: a pricing engine upgrade. Version routing between workers of two builds, a version move after a
verified replay, a move that the replay of the target refuses, a child on the newest version, and a rolling deploy that
refuses new runs."""

from __future__ import annotations

from datetime import timedelta
from typing import Any, Final

import pytest

import perennial
from tests.e2e.scenarios.helpers_feed import feed_since, watch_feed
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import WorkerProcess, open_app, wait_until, when_range_open
from tests.e2e.scenarios.helpers_a import check_attempts_match_ledger, check_fresh_app_reads, live_worker_id
from tests.e2e.scenarios.helpers_g import UTC, task_run_refs
from tests.e2e.scenarios.helpers_e import child_run
from tests.e2e.scenarios.helpers_h import STEP_BOUND, wait_suspended_in
from tests.e2e.scenarios.programs.common import Mode
from tests.e2e.scenarios.programs.pricing import (
    ALL_VERSIONS,
    VERSIONS_VARIABLE,
    Begin,
    Go,
    Label,
    Priced,
    program,
)

END_BOUND: Final = timedelta(seconds=60)
MODE: Final = Mode.SHARED_ASYNC


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_ver_03_workers_serve_the_versions_they_register_a_move_replays_first_and_a_child_takes_the_newest_version(
    scenario: Scenario,
) -> None:
    everything = program(MODE, ALL_VERSIONS)
    locator = f'tests.e2e.scenarios.programs.pricing:app_{MODE.value}'
    url = scenario.url

    def worker(name: str, versions: tuple[int, ...]) -> WorkerProcess:
        return scenario.workers.start(locator, name=name, env={VERSIONS_VARIABLE: ','.join(str(v) for v in versions)})

    async with open_app(everything.definitions, url) as app:
        # Version 2 is registered by a worker of the new build, which then stops: the registry keeps the version. Worker A
        # registers version 1 only. A run of version 2 is started first and a run of version 1 after it: A claims the
        # run of version 1 and never the run of version 2.
        registrar = worker('registrar', (1, 2))
        await live_worker_id(app, registrar.pid)
        feed_start = await watch_feed(app, 'ver03')
        registrar.terminate()
        worker_a = worker('worker-a', (1,))
        a_id = await live_worker_id(app, worker_a.pid)
        started = await when_range_open(lambda: app.start(everything.price_runs[2], Label(label='V2')))
        # guarantee: P8-10
        assert isinstance(started, perennial.Started), started
        v2_run = started.run
        started = await app.start(everything.price_runs[1], Label(label='P'))
        # guarantee: D40p
        assert isinstance(started, perennial.Started), started
        p_run = started.run
        await wait_suspended_in(app, p_run, perennial.StepKind.WAIT_FOR_FIRST, what='P waiting for Go on worker A')
        # guarantee: D41p
        assert [type(e) for _, e in await inv.history(app, v2_run)] == [perennial.WorkflowRunStartedEvent], 'worker A claimed the run of version 2'
        # guarantee: D42p
        assert ledger.body_starts(url, 'quote') == [s for s in ledger.body_starts(url, 'quote') if s.key == 'P']
        worker_b = worker('worker-b', (1, 2))
        b_id = await live_worker_id(app, worker_b.pid)
        await wait_suspended_in(app, v2_run, perennial.StepKind.WAIT_FOR_FIRST, what='V2 waiting for Go on worker B')
        # guarantee: R50p
        assert {e.worker for e in inv.events_of(await inv.history(app, v2_run), perennial.WakeUpEndedEvent)} == {b_id}
        p_workers = [e.worker for e in inv.events_of(await inv.history(app, p_run), perennial.WakeUpEndedEvent)]
        # guarantee: E08p
        assert set(p_workers) <= {a_id, b_id} and p_workers[0] == a_id, p_workers

        # move: recorded now, and it wakes the run: the version changes when that wake-up replays on version 2, which can be
        # before the next read.
        moved = await app.move_to_version(p_run, version=2, reason='P moves to version 2')
        assert moved == perennial.VersionMoveRecorded(version=2), moved
        state = await app.state(p_run)
        assert isinstance(state, perennial.Found) and (state.value.workflow_version, state.value.pending_version_move) in ((1, 2), (2, None)), state
        started = await app.start(everything.price_runs[1], Label(label='Q'))
        assert isinstance(started, perennial.Started), started
        q_run = started.run
        await wait_suspended_in(app, q_run, perennial.StepKind.WAIT_FOR_FIRST, what='Q waiting for Go')
        unregistered = await app.move_to_version(q_run, version=3, reason='Q to a version nobody registered')
        assert isinstance(unregistered, perennial.NotApplied) and isinstance(unregistered.reason, perennial.DeployError), unregistered
        assert unregistered.reason.code is perennial.DeployCode.WORKFLOW_VERSION_NOT_REGISTERED, unregistered
        for label, run in (('P', p_run), ('V2', v2_run)):
            sent = await app.signal(run, Go(by='ops'), match_key=label)
            assert isinstance(sent, perennial.Signaled), (label, sent)
        p_end = await app.wait(p_run, max_wait=END_BOUND)
        v2_end = await app.wait(v2_run, max_wait=END_BOUND)
        assert p_end == perennial.Completed(Priced(label='P', code_version=2)), p_end
        assert v2_end == perennial.Completed(Priced(label='V2', code_version=2)), v2_end
        p_state = await app.state(p_run)
        assert isinstance(p_state, perennial.Found) and (p_state.value.workflow_version, p_state.value.pending_version_move) == (2, None), p_state
        moves = [e for e in await feed_since(app, 'ver03', feed_start) if isinstance(e, perennial.VersionMovedEvent)]
        # guarantee: E11p
        assert moves == [perennial.VersionMovedEvent(run_id=p_run.id, version=2)], moves
        p_events = await inv.history(app, p_run)
        assert inv.events_of(p_events, perennial.VersionMovedEvent) == [perennial.VersionMovedEvent(run_id=p_run.id, version=2)], p_events
        after_move = p_events[[type(e) for _, e in p_events].index(perennial.VersionMovedEvent):]
        assert {e.worker for e in inv.events_of(after_move, perennial.WakeUpEndedEvent)} == {b_id}, after_move
        # The family runs its child on the newest registered version once every worker registers version 2: worker A
        # restarts on version 2. The parent stays on version 1.
        worker_a.terminate()
        worker_a2 = worker('worker-a2', (1, 2))
        a2_id = await live_worker_id(app, worker_a2.pid)
        started = await app.start(everything.price_family, Label(label='F'))
        assert isinstance(started, perennial.Started), started
        f_run = started.run
        await wait_suspended_in(app, f_run, perennial.StepKind.WAIT_FOR_FIRST, what='F waiting for Begin')
        sent = await app.signal(f_run, Begin(by='ops'), match_key='F')
        assert isinstance(sent, perennial.Signaled), sent
        child_number = (await wait_for_child_step(app, f_run)).number
        child = await child_run(app, f_run, child_number, everything.price_runs[2], what='the child of F')
        child_ref = everything.price_runs[2].ref(child.id)
        await wait_suspended_in(app, child_ref, perennial.StepKind.WAIT_FOR_FIRST, what='the child of F waiting for Go')
        child_wake_workers = {
            e.worker for e in inv.events_of(await inv.history(app, child_ref), perennial.WakeUpEndedEvent)
        }
        assert child_wake_workers and child_wake_workers <= {b_id, a2_id}, (
            f'the v2 child wake-ups ran on {child_wake_workers}, expected workers serving v2: B {b_id} or A2 {a2_id}'
        )
        child_state = await app.state(child_ref)
        f_state = await app.state(f_run)
        assert isinstance(child_state, perennial.Found) and isinstance(f_state, perennial.Found), (child_state, f_state)
        assert (child_state.value.workflow_version, f_state.value.workflow_version) == (2, 1), (child_state, f_state)
        sent = await app.signal(child_ref, Go(by='ops'), match_key='F-child')
        assert isinstance(sent, perennial.Signaled), sent
        f_end = await app.wait(f_run, max_wait=END_BOUND)
        assert f_end == perennial.Completed(Priced(label='F-child', code_version=2)), f_end

        # Version 3 is registered by worker B's replacement: the move of Q is recorded, and the replay on version 3
        # (another first step) refuses it; Q goes on and ends on version 1. Worker A2 is stopped first: it also serves
        # version 1 and could claim Q's continuation, while the assertion expects worker B2 only.
        worker_a2.terminate()
        worker_b.terminate()
        worker_b2 = worker('worker-b2', (1, 2, 3))
        b2_id = await live_worker_id(app, worker_b2.pid)
        moved = await app.move_to_version(q_run, version=3, reason='Q to version 3')
        assert moved == perennial.VersionMoveRecorded(version=3), moved
        sent = await app.signal(q_run, Go(by='ops'), match_key='Q')
        assert isinstance(sent, perennial.Signaled), sent
        q_end = await app.wait(q_run, max_wait=END_BOUND)
        assert q_end == perennial.Completed(Priced(label='Q', code_version=1)), q_end
        q_events = await inv.history(app, q_run)
        refused = inv.events_of(q_events, perennial.VersionMoveRefusedEvent)
        assert [(e.run_id, e.version) for e in refused] == [(q_run.id, 3)], q_events
        assert inv.events_of(q_events, perennial.VersionMovedEvent) == []
        q_state = await app.state(q_run)
        assert isinstance(q_state, perennial.Found) and (q_state.value.workflow_version, q_state.value.pending_version_move) == (1, None), q_state
        assert 'step 1' in refused[0].detail, refused
        refused_at = [type(e) for _, e in q_events].index(perennial.VersionMoveRefusedEvent)
        # The replay on version 3 (the refusal) runs on B2, the one worker of version 3; the run goes on on version 1,
        # which A2 and B2 both serve, so a later wake-up may run on either.
        after_refused = {e.worker for e in inv.events_of(q_events[refused_at:], perennial.WakeUpEndedEvent)}
        assert b2_id in after_refused and after_refused <= {a2_id, b2_id}, q_events

        # A rolling deploy: an app made with refuse_sends_and_starts refuses runs and writes nothing; the workers keep
        # serving the run that is open.
        started = await app.start(everything.price_runs[1], Label(label='R'))
        assert isinstance(started, perennial.Started), started
        r_run = started.run
        await wait_suspended_in(app, r_run, perennial.StepKind.WAIT_FOR_FIRST, what='R waiting for Go')
        quote_starts_before = len(ledger.body_starts(url, 'quote'))
        refusing = perennial.AsyncPerennial.create(
            everything.definitions, database=perennial.Database(url=url), refuse_sends_and_starts=True
        )
        assert isinstance(refusing, perennial.Ok), refusing
        async with refusing.value as turned_off:
            not_started = await turned_off.start(everything.price_runs[1], Label(label='X'))
            not_sent = await turned_off.send(everything.tasks['quote'], Label(label='S'))
        for refusal in (not_started, not_sent):
            assert isinstance(refusal, (perennial.NotStarted, perennial.NotSent)), refusal
            assert isinstance(refusal.reason, perennial.DeployError), refusal
            assert refusal.reason.code is perennial.DeployCode.SENDS_AND_STARTS_TURNED_OFF, refusal
        open_runs = await app.ops.list_runs(perennial.RunFilter.open_workflow_runs(states=frozenset({perennial.WorkflowRunStateCode.ACTIVE})), page_size=inv.PAGE_SIZE)
        assert isinstance(open_runs, perennial.Found) and [row.run_id for row in open_runs.value.items] == [r_run.id], open_runs
        sent = await app.signal(r_run, Go(by='ops'), match_key='R')
        assert isinstance(sent, perennial.Signaled), sent
        r_end = await app.wait(r_run, max_wait=END_BOUND)
        assert r_end == perennial.Completed(Priced(label='R', code_version=1)), r_end
        assert len(ledger.body_starts(url, 'quote')) == quote_starts_before, 'a refused send or start ran a body'

        # outcome_everywhere: every run read through wait, state, the end event and a fresh app.
        ends: list[tuple[Any, object]] = [
            (p_run, p_end), (v2_run, v2_end), (q_run, q_end), (f_run, f_end), (r_run, r_end),
            (child_ref, perennial.Completed(Priced(label='F-child', code_version=2))),
        ]
        for run, end in ends:
            await inv.check_workflow_end(app, run, perennial.RunEndKind.COMPLETED, end)
        await check_fresh_app_reads(everything.definitions, url, ends)

        # signals_once and lineage.
        for run in (p_run, v2_run, q_run, r_run, child_ref, f_run):
            await inv.check_signals_once(app, run, [(perennial.SignalDelivery.DELIVERED, inv.SignalResolution.CONSUMED)])
        for run in (p_run, v2_run, q_run, r_run, f_run):
            await inv.check_origin(app, run, perennial.SentByCaller())
        await inv.check_origin(app, child_ref, perennial.SentByRun(run_id=f_run.id, step=child_number))

        # effects_once and bodies_bounded: the steps of each run ran once, whatever the version moves did.
        everyone = {'P', 'V2', 'Q', 'F-child', 'R'}
        audited = {'P', 'V2', 'F-child'}
        inv.check_effects_once(url, {'quote': everyone, 'finalize': everyone, 'audit': audited})
        starts: dict[tuple[str, str], int] = {('quote', label): 1 for label in everyone}
        starts.update({('finalize', label): 1 for label in everyone})
        starts.update({('audit', label): 1 for label in audited})
        inv.check_body_starts(url, starts)

        # history_matches_effects: one completed attempt for each body start.
        attempts: dict[tuple[str, str], Any] = {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
        for label, run in (('P', p_run), ('V2', v2_run), ('Q', q_run), ('R', r_run), ('F-child', child_ref)):
            quote_run = (await task_run_refs(app, run, everything.tasks['quote'], [1]))[0]
            finalize_run = (await task_run_refs(app, run, everything.tasks['finalize'], [3]))[0]
            attempts[('quote', label)], attempts[('finalize', label)] = quote_run, finalize_run
            if label in audited:
                attempts[('audit', label)] = (await task_run_refs(app, run, everything.tasks['audit'], [4]))[0]
        await check_attempts_match_ledger(app, url, attempts)
        await inv.check_no_stuck_run(app)


async def wait_for_child_step(app: perennial.AsyncPerennial, run: perennial.AnyWorkflowRunRef) -> perennial.StepFacts:
    """The CHILD step of `run`, once it has one."""

    async def read() -> perennial.StepFacts | None:
        return next((s for s in await inv.steps(app, run) if s.kind is perennial.StepKind.CHILD), None)

    return await wait_until(read, bound=STEP_BOUND, what='the child step of the family')


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_ver_03_a_rerun_runs_its_source_version_and_a_schedule_fire_runs_its_declared_version(
    scenario: Scenario,
) -> None:
    everything = program(MODE, (1, 2))
    locator = f'tests.e2e.scenarios.programs.pricing:app_{MODE.value}'
    url = scenario.url
    worker = scenario.workers.start(locator, name='w12', env={VERSIONS_VARIABLE: '1,2'})
    async with open_app(everything.definitions, url) as app:
        await live_worker_id(app, worker.pid)
        started = await when_range_open(lambda: app.start(everything.price_runs[1], Label(label='SRC')))
        assert isinstance(started, perennial.Started), started
        source = started.run
        await wait_suspended_in(app, source, perennial.StepKind.WAIT_FOR_FIRST, what='SRC waiting for Go')
        cancelled = await app.cancel(source, running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS, reason='end source')
        assert isinstance(cancelled, perennial.Applied), cancelled
        assert isinstance(await app.wait(source, max_wait=END_BOUND), perennial.NotCompleted)

        rerun_ans = await app.rerun(source, reason='rerun keeps source version')
        assert isinstance(rerun_ans, perennial.Rerun), rerun_ans
        rerun = rerun_ans.run
        assert isinstance(rerun, perennial.DurableRunRef), rerun
        await wait_suspended_in(app, rerun, perennial.StepKind.WAIT_FOR_FIRST, what='SRC rerun waiting for Go')
        rerun_state = await app.state(rerun)
        # guarantee: D42p
        assert isinstance(rerun_state, perennial.Found) and rerun_state.value.workflow_version == 1, rerun_state
        sent = await app.signal(rerun, Go(by='ops'), match_key='SRC')
        assert isinstance(sent, perennial.Signaled), sent
        rerun_end = await app.wait(rerun, max_wait=END_BOUND)
        # guarantee: D42p
        assert rerun_end == perennial.Completed(Priced(label='SRC', code_version=1)), rerun_end

        created = await app.schedules.create(
            'ver03_v1_fire',
            everything.price_runs[1],
            Label(label='SCHED'),
            pattern=perennial.SchedulePattern.interval(timedelta(hours=1)),
            timezone=UTC,
            catch_up=1,
            reason='test declared version fire',
        )
        assert isinstance(created, perennial.ScheduleCreated), created
        sched_state = await app.schedules.state('ver03_v1_fire')
        assert isinstance(sched_state, perennial.Found) and sched_state.value.next_fire_at is not None, sched_state
        fire_time = sched_state.value.next_fire_at - timedelta(hours=1)
        fired = await app.schedules.fire('ver03_v1_fire', fire_time=fire_time, reason='fire declared version')
        assert isinstance(fired, perennial.Fired), fired
        assert isinstance(fired.run, perennial.DurableRunRef), fired
        fired_run = everything.price_runs[1].ref(fired.run.id)
        await wait_suspended_in(app, fired_run, perennial.StepKind.WAIT_FOR_FIRST, what='SCHED waiting for Go')
        fired_state = await app.state(fired_run)
        # guarantee: D42p
        assert isinstance(fired_state, perennial.Found) and fired_state.value.workflow_version == 1, fired_state
        sent = await app.signal(fired_run, Go(by='ops'), match_key='SCHED')
        assert isinstance(sent, perennial.Signaled), sent
        fired_end = await app.wait(fired_run, max_wait=END_BOUND)
        # guarantee: D42p
        assert fired_end == perennial.Completed(Priced(label='SCHED', code_version=1)), fired_end
        await inv.check_no_stuck_run(app)
