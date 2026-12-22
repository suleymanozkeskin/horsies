# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario VER-02: an unsafe deploy of a claims flow. `replay_test` names the runs that a reorder breaks, they
quarantine, a fixed build and the operator's unblock restore them, a changed step input quarantines too, and a run that
stays quarantined reaches its deadline."""

from __future__ import annotations

import asyncio
from datetime import timedelta
from typing import Any, Final

import pytest

import horsies
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import WorkerProcess, open_app, wait_until, when_range_open
from tests.e2e.scenarios.helpers_a import STEP_BOUND, check_attempts_match_ledger, check_fresh_app_reads, live_worker_id, wait_for_end
from tests.e2e.scenarios.helpers_e import wait_body_keys
from tests.e2e.scenarios.helpers_g import task_run_refs
from tests.e2e.scenarios.helpers_h import (
    events_between_quarantine_and_unblock,
    quarantine_of,
    wait_quarantined,
    wait_suspended_in,
)
from tests.e2e.scenarios.programs import body_guards, ending_poison
from tests.e2e.scenarios.programs.claim_flow import (
    BAD_RUN_INPUT_BUILD,
    BAD_STEP_INPUT_BUILD,
    BUILD_VARIABLE,
    CHANGED_INPUT_BUILD,
    COMPATIBLE_OUTPUT_BUILD,
    EARLY_RETURN_BUILD,
    FIRST_BUILD,
    FIXED_BUILD,
    INTAKE_QUEUE_NAME,
    OUTPUT_CHANGED_BUILD,
    REORDERED_BUILD,
    Claim,
    Decision,
    Paid,
    program,
)
from tests.e2e.scenarios.programs.common import Mode

MODES: Final = [pytest.param(Mode.ISOLATED, id='isolated'), pytest.param(Mode.SHARED_ASYNC, id='shared_async')]
END_BOUND: Final = timedelta(seconds=60)
DEADLINE_OF_R4: Final = timedelta(seconds=30)
"""The deadline of R4: above the time from its start to its quarantine by build 2 (a replay test, a worker stop, a
worker boot: under 15 s on a loaded machine), so that it is quarantined first and reaches the deadline after."""
R1, R2, R3, R4, R5, R6 = 'R1', 'R2', 'R3', 'R4', 'R5', 'R6'
PAST_BOTH_STEPS: Final = (R1, R2, R4)


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODES)
async def test_ver_02_a_reorder_quarantines_the_runs_past_it_and_a_fixed_build_and_an_unblock_restore_them(
    scenario: Scenario, mode: Mode
) -> None:
    builds = {n: program(mode, n) for n in (FIRST_BUILD, REORDERED_BUILD, FIXED_BUILD, CHANGED_INPUT_BUILD)}
    first = builds[FIRST_BUILD]
    locator = f'tests.e2e.scenarios.programs.claim_flow:app_{mode.value}'
    url = scenario.url

    def worker(name: str, build: int) -> WorkerProcess:
        return scenario.workers.start(locator, name=name, env={BUILD_VARIABLE: str(build)})

    async with (
        open_app(first.definitions, url) as app,
        open_app(builds[REORDERED_BUILD].definitions, url) as app_reordered,
        open_app(builds[CHANGED_INPUT_BUILD].definitions, url) as app_changed,
    ):
        w1 = worker('build1', FIRST_BUILD)
        build1_id = await live_worker_id(app, w1.pid)
        runs: dict[str, Any] = {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
        for claim in (R1, R2):
            started = await when_range_open(lambda claim=claim: app.start(first.claim_flow, Claim(claim_id=claim)))
            assert isinstance(started, horsies.Started), started
            runs[claim] = started.run
        started = await when_range_open(
            lambda: app.start(first.claim_flow, Claim(claim_id=R4), deadline=DEADLINE_OF_R4)
        )
        # guarantee: D32p
        assert isinstance(started, horsies.Started), started
        runs[R4] = started.run
        for claim in PAST_BOTH_STEPS:
            await wait_suspended_in(app, runs[claim], horsies.StepKind.WAIT_FOR_FIRST, what=f'{claim} waiting for its decision')

        # R3 stops in front of intake: its step is a task run that waits on the paused intake queue.
        paused = await app.queues.pause(INTAKE_QUEUE_NAME, reason='hold R3 in front of intake')
        # guarantee: D44p
        assert isinstance(paused, horsies.Applied), paused
        started = await when_range_open(lambda: app.start(first.claim_flow, Claim(claim_id=R3)))
        # guarantee: C25p
        assert isinstance(started, horsies.Started), started
        runs[R3] = started.run
        await wait_suspended_in(app, runs[R3], horsies.StepKind.TASK, what='R3 waiting for its intake step')
        started_r6 = await when_range_open(lambda: app.start(first.claim_flow, Claim(claim_id=R6)))
        assert isinstance(started_r6, horsies.Started), started_r6
        runs[R6] = started_r6.run
        await wait_suspended_in(app, runs[R6], horsies.StepKind.TASK, what='R6 waiting for its intake step')

        await wait_body_keys(url, 'review', {R1, R2, R4})

        # build 2 reorders steps 2 and 3: replay_test names the three runs whose journals reach step 2, with the
        # first difference, and not R3, whose journal ends in step 1.
        replay = await app_reordered.ops.replay_test(max_runs=100)
        # guarantee: C27p
        assert isinstance(replay, horsies.ReplayFoundProblems), replay
        (group,) = replay.groups
        # guarantee: R45p
        assert (group.workflow_name, group.workflow_version, group.total) == ('ver02_claim_flow', 1, 3), group
        # guarantee: R40p
        assert set(group.runs) == {runs[c].id for c in PAST_BOTH_STEPS}, group
        # guarantee: R41p
        assert 'step 2' in group.first_difference and 'ver02_assess' in group.first_difference and 'ver02_review' in group.first_difference, group
        # guarantee: C27p
        assert runs[R6].id not in set(group.runs), group
        # guarantee: X12p
        assert replay.report.tested == 5 and replay.report.not_tested == 0 and replay.report.could_not_test == (), replay.report

        w1.terminate()
        w2 = worker('build2', REORDERED_BUILD)
        build2_id = await live_worker_id(app, w2.pid)
        # A suspended run replays when something wakes it: the decision of the adjuster does. Build 2 replays the three
        # runs and quarantines each at step 2; the decisions stay buffered.
        for claim in PAST_BOTH_STEPS:
            sent = await app.signal(runs[claim], Decision(adjuster=f'adjuster-{claim}'), match_key=claim)
            assert isinstance(sent, horsies.Signaled), (claim, sent)
        quarantines: dict[str, horsies.Quarantine] = {}
        for claim in PAST_BOTH_STEPS:
            quarantines[claim] = await wait_quarantined(app, runs[claim], what=f'{claim} quarantined by build 2')
            # guarantee: D31p
            assert quarantines[claim].reason is horsies.QuarantineReason.JOURNAL_MISMATCH, quarantines[claim]
            # guarantee: D31p
            assert 'step 2' in quarantines[claim].detail, quarantines[claim]
        assert await quarantine_of(app, runs[R3]) is None
        for claim in PAST_BOTH_STEPS:
            assert quarantines[claim].detail == quarantines[R1].detail, quarantines[claim]

        # deadline_where while_quarantined: R4 stays quarantined until its deadline passes and ends DEADLINE_PASSED.
        await check_deadline_end(app, runs[R4])

        # Hold R3 paused so only R6 (not reported by replay_test) runs steps 2 and 3 on build 2.
        held_r3 = await app.pause(runs[R3], reason='hold R3 for build 3')
        assert isinstance(held_r3, horsies.Applied), held_r3
        resumed_on_b2 = await app.queues.resume(INTAKE_QUEUE_NAME, reason='R6 may run on build 2')
        assert isinstance(resumed_on_b2, horsies.Applied), resumed_on_b2
        await wait_suspended_in(app, runs[R6], horsies.StepKind.WAIT_FOR_FIRST, what='R6 waiting for its decision on build 2')
        sent_r6 = await app.signal(runs[R6], Decision(adjuster=f'adjuster-{R6}'), match_key=R6)
        assert isinstance(sent_r6, horsies.Signaled), sent_r6
        end_r6 = await app.wait(runs[R6], max_wait=END_BOUND)
        assert end_r6 == horsies.Completed(Paid(claim_id=R6, adjuster=f'adjuster-{R6}')), end_r6
        # guarantee: C27p
        assert inv.events_of(await inv.history(app, runs[R6]), horsies.WorkflowRunQuarantinedEvent) == [], runs[R6]
        r6_workers = [e.worker for e in inv.events_of(await inv.history(app, runs[R6]), horsies.WakeUpEndedEvent)]
        # guarantee: C27p
        assert build2_id in r6_workers, r6_workers

        # build 3 is the fix: the order of build 1. The operator unblocks R1 and R2 with their current quarantine ids;
        # their buffered decisions complete them. A second unblock with the same id is refused.
        w2.terminate()
        w3 = worker('build3', FIXED_BUILD)
        build3_id = await live_worker_id(app, w3.pid)
        for claim in (R1, R2):
            unblocked = await app.unblock(runs[claim], quarantine=quarantines[claim].id, reason=f'build 3 fixes the order: {claim}')
            assert isinstance(unblocked, horsies.Applied), (claim, unblocked)
            again = await app.unblock(runs[claim], quarantine=quarantines[claim].id, reason=f'again {claim}')
            # The run is not quarantined any more: still open (NotQuarantined) or already ended by its decision
            # (RunAlreadyEnded), by how fast it ran after the first unblock.
            assert isinstance(again, horsies.NotApplied), (claim, again)
            assert isinstance(again.reason, (horsies.NotQuarantined, horsies.RunAlreadyEnded)), (claim, again)
        # R3 goes on: resume R3, and R3 runs its whole journal on build 3.
        resumed = await app.resume(runs[R3], reason='R3 may run on build 3')
        assert isinstance(resumed, horsies.Applied), resumed
        started = await when_range_open(lambda: app.start(first.claim_flow, Claim(claim_id=R5)))
        assert isinstance(started, horsies.Started), started
        runs[R5] = started.run
        for claim in (R1, R2):
            end = await app.wait(runs[claim], max_wait=END_BOUND)
            assert end == horsies.Completed(Paid(claim_id=claim, adjuster=f'adjuster-{claim}')), (claim, end)

        await wait_suspended_in(app, runs[R5], horsies.StepKind.WAIT_FOR_FIRST, what='R5 waiting for its decision on build 3')
        await wait_suspended_in(app, runs[R3], horsies.StepKind.WAIT_FOR_FIRST, what='R3 waiting for its decision')
        sent = await app.signal(runs[R3], Decision(adjuster=f'adjuster-{R3}'), match_key=R3)
        assert isinstance(sent, horsies.Signaled), sent
        end = await app.wait(runs[R3], max_wait=END_BOUND)
        assert end == horsies.Completed(Paid(claim_id=R3, adjuster=f'adjuster-{R3}')), end

        # build 4 changes the input of assess: replay_test names R5, and its next wake-up quarantines it
        # STEP_INPUT_CHANGED. The operator cancels it.
        changed = await app_changed.ops.replay_test(max_runs=100)
        assert isinstance(changed, horsies.ReplayFoundProblems), changed
        (changed_group,) = changed.groups
        assert set(changed_group.runs) == {runs[R5].id} and changed_group.total == 1, changed_group
        w3.terminate()
        w4 = worker('build4', CHANGED_INPUT_BUILD)
        build4_id = await live_worker_id(app, w4.pid)
        sent = await app.signal(runs[R5], Decision(adjuster=f'adjuster-{R5}'), match_key=R5)
        assert isinstance(sent, horsies.Signaled), sent
        r5_quarantine = await wait_quarantined(app, runs[R5], what='R5 quarantined by build 4')
        assert r5_quarantine.reason is horsies.QuarantineReason.STEP_INPUT_CHANGED, r5_quarantine
        # The detail names the changed field, and no value of it.
        # guarantee: D31p
        assert r5_quarantine.detail == (
            'step 2: the task step "ver02_assess" has another input than in the record. Changed: rules.'
        ), r5_quarantine
        cancelled = await app.cancel(runs[R5], running_steps=horsies.RunningSteps.STOP_RUNNING_STEPS, reason='the input changed')
        assert isinstance(cancelled, horsies.Applied), cancelled
        assert isinstance(await app.wait(runs[R5], max_wait=END_BOUND), horsies.NotCompleted)
        await inv.check_workflow_not_completed(
            app, runs[R5], horsies.RunEndKind.CANCELLED, horsies.Cancelled, horsies.CancelCause.CANCELLED_BY_OPERATOR
        )

        # outcome_everywhere.
        ends: list[tuple[Any, object]] = []
        for claim in (R1, R2, R3, R6):
            end = await app.wait(runs[claim], max_wait=timedelta(0))
            assert end == horsies.Completed(Paid(claim_id=claim, adjuster=f'adjuster-{claim}')), (claim, end)
            await inv.check_workflow_end(app, runs[claim], horsies.RunEndKind.COMPLETED, end)
            ends.append((runs[claim], end))
        await check_fresh_app_reads(first.definitions, url, ends)

        # history: R1 and R2 quarantined once (JOURNAL_MISMATCH), no step record until the unblock, then unblocked once;
        # R3 never quarantined; R4 quarantined once and ended by its deadline; R5 quarantined by the changed input.
        for claim in (R1, R2):
            events = await inv.history(app, runs[claim])
            held = inv.events_of(events, horsies.WorkflowRunQuarantinedEvent)
            # guarantee: G21
            assert [(e.reason, e.quarantine_id) for e in held] == [(horsies.QuarantineReason.JOURNAL_MISMATCH, quarantines[claim].id)], (claim, held)
            between = await events_between_quarantine_and_unblock(app, runs[claim], quarantines[claim].id)
            assert not any(isinstance(e, horsies.StepRecordedEvent) for e in between), (claim, between)
            causes = await inv.state_causes(app, runs[claim])
            # guarantee: G21
            assert causes.count(horsies.StateChangeCause.UNBLOCKED_BY_OPERATOR) == 1, (claim, causes)
            await inv.check_signals_once(app, runs[claim], [(horsies.SignalDelivery.DELIVERED, inv.SignalResolution.CONSUMED)])
        r3_events = await inv.history(app, runs[R3])
        assert inv.events_of(r3_events, horsies.WorkflowRunQuarantinedEvent) == []
        assert horsies.StateChangeCause.UNBLOCKED_BY_OPERATOR not in await inv.state_causes(app, runs[R3])
        r4_held = inv.events_of(await inv.history(app, runs[R4]), horsies.WorkflowRunQuarantinedEvent)
        assert [e.reason for e in r4_held] == [horsies.QuarantineReason.JOURNAL_MISMATCH]
        r5_held = inv.events_of(await inv.history(app, runs[R5]), horsies.WorkflowRunQuarantinedEvent)
        assert [e.reason for e in r5_held] == [horsies.QuarantineReason.STEP_INPUT_CHANGED]

        # The wake-ups: build 2 quarantined R1, build 3 replayed it after the unblock, build 4 quarantined R5.
        for claim in (R1, R2):
            workers = [e.worker for e in inv.events_of(await inv.history(app, runs[claim]), horsies.WakeUpEndedEvent)]
            assert workers[-1] == build3_id and build2_id in workers and build1_id in workers, (claim, workers)
        r5_workers = [e.worker for e in inv.events_of(await inv.history(app, runs[R5]), horsies.WakeUpEndedEvent)]
        assert r5_workers[-1] == build4_id, r5_workers

        # effects_once, bodies_bounded: every step body of every run ran once; the quarantined runs ran no body again.
        claims = {R1, R2, R3, R4, R5, R6}
        inv.check_effects_once(
            url,
            {'intake': claims, 'assess': claims, 'review': claims, 'pay': {R1, R2, R3, R6}},
        )
        starts: dict[tuple[str, str], int] = {(body, claim): 1 for body in ('intake', 'assess', 'review') for claim in claims}
        starts.update({('pay', claim): 1 for claim in (R1, R2, R3, R6)})
        inv.check_body_starts(url, starts)
        await check_attempts_of_every_step(app, url, first, runs)
        await inv.check_no_stuck_run(app)


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODES)
async def test_ver_02_a_body_that_returns_over_recorded_steps_quarantines_with_journal_mismatch(
    scenario: Scenario, mode: Mode
) -> None:
    first = program(mode, FIRST_BUILD)
    early = program(mode, EARLY_RETURN_BUILD)
    locator = f'tests.e2e.scenarios.programs.claim_flow:app_{mode.value}'
    url = scenario.url

    def worker(name: str, build: int) -> WorkerProcess:
        return scenario.workers.start(locator, name=name, env={BUILD_VARIABLE: str(build)})

    async with open_app(first.definitions, url) as app, open_app(early.definitions, url) as app_early:
        w1 = worker('build1', FIRST_BUILD)
        await live_worker_id(app, w1.pid)
        started = await when_range_open(lambda: app.start(first.claim_flow, Claim(claim_id='R6')))
        assert isinstance(started, horsies.Started), started
        run = started.run
        await wait_suspended_in(app, run, horsies.StepKind.WAIT_FOR_FIRST, what='R6 waiting for its decision')
        await wait_body_keys(url, 'review', {'R6'})
        w1.terminate()
        w2 = worker('build5', EARLY_RETURN_BUILD)
        await live_worker_id(app, w2.pid)
        sent = await app.signal(run, Decision(adjuster='early'), match_key='R6')
        assert isinstance(sent, horsies.Signaled), sent
        held = await wait_quarantined(app, run, what='R6 quarantined by the body that returns early')
        # guarantee: D37p
        assert held.reason is horsies.QuarantineReason.JOURNAL_MISMATCH, held
        # guarantee: D37p
        assert held.detail == (
            'step 2: the code returned at step 2, where the record has the task step "ver02_assess"'
        ), held.detail
        cancelled = await app.cancel(run, running_steps=horsies.RunningSteps.STOP_RUNNING_STEPS, reason='scenario end')
        assert isinstance(cancelled, horsies.Applied), cancelled
        assert isinstance(await app.wait(run, max_wait=END_BOUND), horsies.NotCompleted)
        await inv.check_workflow_not_completed(
            app, run, horsies.RunEndKind.CANCELLED, horsies.Cancelled, horsies.CancelCause.CANCELLED_BY_OPERATOR
        )
        inv.check_effects_once(url, {'intake': {'R6'}, 'assess': {'R6'}, 'review': {'R6'}})
        inv.check_body_starts(url, {('intake', 'R6'): 1, ('assess', 'R6'): 1, ('review', 'R6'): 1})
        await inv.check_no_stuck_run(app)


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODES)
async def test_ver_02_a_changed_stored_outcome_type_is_reported_by_check_live(
    scenario: Scenario, mode: Mode
) -> None:
    first = program(mode, FIRST_BUILD)
    changed = program(mode, OUTPUT_CHANGED_BUILD)
    locator = f'tests.e2e.scenarios.programs.claim_flow:app_{mode.value}'
    url = scenario.url

    def worker(name: str, build: int) -> WorkerProcess:
        return scenario.workers.start(locator, name=name, env={BUILD_VARIABLE: str(build)})

    async with open_app(first.definitions, url) as app, open_app(changed.definitions, url) as app_changed:
        w1 = worker('build1', FIRST_BUILD)
        await live_worker_id(app, w1.pid)
        started = await when_range_open(lambda: app.start(first.claim_flow, Claim(claim_id='R7')))
        assert isinstance(started, horsies.Started), started
        run = started.run
        await wait_suspended_in(app, run, horsies.StepKind.WAIT_FOR_FIRST, what='R7 waiting for its decision')
        await wait_body_keys(url, 'assess', {'R7'})
        w1.terminate()
        w2 = worker('build6', OUTPUT_CHANGED_BUILD)
        await live_worker_id(app, w2.pid)
        live = await app_changed.ops.check_live()
        assert isinstance(live, (horsies.LiveCheckPassed, horsies.LiveCheckFoundProblems)), live
        problems = live.problems if isinstance(live, horsies.LiveCheckFoundProblems) else ()
        changed_outcomes = [p.severity for p in problems if p.code is horsies.CheckProblemCode.STORED_OUTCOME_TYPE_CHANGED]
        # guarantee: C19p
        assert changed_outcomes == ['PROBLEM'], live
        cancelled = await app.cancel(run, running_steps=horsies.RunningSteps.STOP_RUNNING_STEPS, reason='scenario end')
        assert isinstance(cancelled, horsies.Applied), cancelled
        assert isinstance(await app.wait(run, max_wait=END_BOUND), horsies.NotCompleted)
        await inv.check_no_stuck_run(app)


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODES)
async def test_ver_02_a_changed_stored_outcome_type_quarantines_record_unreadable(
    scenario: Scenario, mode: Mode
) -> None:
    first = program(mode, FIRST_BUILD)
    changed = program(mode, OUTPUT_CHANGED_BUILD)
    locator = f'tests.e2e.scenarios.programs.claim_flow:app_{mode.value}'
    url = scenario.url

    def worker(name: str, build: int) -> WorkerProcess:
        return scenario.workers.start(locator, name=name, env={BUILD_VARIABLE: str(build)})

    async with open_app(first.definitions, url) as app:
        w1 = worker('build1', FIRST_BUILD)
        await live_worker_id(app, w1.pid)
        started = await when_range_open(lambda: app.start(first.claim_flow, Claim(claim_id='R7')))
        assert isinstance(started, horsies.Started), started
        run = started.run
        await wait_suspended_in(app, run, horsies.StepKind.WAIT_FOR_FIRST, what='R7 waiting for its decision')
        await wait_body_keys(url, 'assess', {'R7'})
        w1.terminate()
        w2 = worker('build6', OUTPUT_CHANGED_BUILD)
        await live_worker_id(app, w2.pid)
        sent = await app.signal(run, Decision(adjuster='changed'), match_key='R7')
        assert isinstance(sent, horsies.Signaled), sent
        held = await wait_quarantined(app, run, what='R7 quarantined by the changed stored outcome type')
        assert held.reason is horsies.QuarantineReason.RECORD_UNREADABLE, held
        cancelled = await app.cancel(run, running_steps=horsies.RunningSteps.STOP_RUNNING_STEPS, reason='scenario end')
        assert isinstance(cancelled, horsies.Applied), cancelled
        assert isinstance(await app.wait(run, max_wait=END_BOUND), horsies.NotCompleted)
        await inv.check_no_stuck_run(app)


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODES)
async def test_ver_02_a_cancelled_run_quarantined_while_ending_runs_its_end_hook_after_the_final_end(
    scenario: Scenario, mode: Mode
) -> None:
    prog = ending_poison.program(mode)
    locator = f'tests.e2e.scenarios.programs.ending_poison:app_{mode.value}'
    url = scenario.url

    worker = scenario.workers.start(locator, name='w1')
    async with open_app(prog.definitions, url) as app:
        await live_worker_id(app, worker.pid)
        started = await when_range_open(
            lambda: app.start(prog.poison, ending_poison.Label(label=ending_poison.LABEL))
        )
        assert isinstance(started, horsies.Started), started
        run = started.run

        async def step_at_gate() -> bool | None:
            starts = ledger.body_starts(url, 'ending_poison')
            return True if any(start.key == ending_poison.LABEL for start in starts) else None

        await wait_until(step_at_gate, bound=STEP_BOUND, what='the ending poison inline step at its gate')
        cancelled = await app.cancel(
            run, running_steps=horsies.RunningSteps.LET_RUNNING_STEPS_FINISH, reason='r29p: let the running step finish'
        )
        assert isinstance(cancelled, horsies.Applied), cancelled

        async def ending() -> bool | None:
            state = await app.state(run)
            assert isinstance(state, horsies.Found), state
            return True if state.value.state == horsies.WorkflowRunOpen(code=horsies.WorkflowRunStateCode.ENDING) else None

        await wait_until(ending, bound=STEP_BOUND, what='the cancelled run ENDING while its inline step runs')
        refused_ending = await app.signal(run, ending_poison.EndingNote(text='too-late'))
        # guarantee: R14p
        assert isinstance(refused_ending, horsies.NotSignaled) and isinstance(
            refused_ending.reason, horsies.SignalRefusedWorkflowRunEnding
        ), f'the ending run took the signal: {refused_ending}'
        assert ledger.body_starts(url, 'ending_hook') == [], 'the run end hook started while the run was ending'
        ledger.open_gate(url, ending_poison.GATE)

        async def quarantined_while_ending() -> horsies.WorkflowRunQuarantined | None:
            state = await app.state(run)
            assert isinstance(state, horsies.Found), state
            status = state.value.state
            if (
                isinstance(status, horsies.WorkflowRunQuarantined)
                and status.code is horsies.WorkflowRunStateCode.QUARANTINED_WHILE_ENDING
            ):
                return status
            return None

        status = await wait_until(quarantined_while_ending, bound=STEP_BOUND, what='the run quarantined while ending')
        # guarantee: R29p
        assert status.quarantine.reason is horsies.QuarantineReason.WAKE_UP_CRASH_LIMIT_REACHED, status
        # guarantee: R29p
        # guarantee: R19p
        # guarantee: D66p
        assert ledger.body_starts(url, 'ending_hook') == [], 'the run end hook started while quarantined while ending'
        hook_runs_while_held = await app.ops.list_runs(
            horsies.RunFilter.task_runs(task=prog.hook), page_size=inv.PAGE_SIZE
        )
        # guarantee: R29p
        assert isinstance(hook_runs_while_held, horsies.Found) and hook_runs_while_held.value.items == (), hook_runs_while_held
        unblocked = await app.unblock(run, quarantine=status.quarantine.id, reason='r29p: unblock the ending')
        assert isinstance(unblocked, horsies.Applied), unblocked
        end = await wait_for_end(app, run, bound=STEP_BOUND)
        assert isinstance(end, horsies.NotCompleted) and isinstance(end.reason, horsies.Cancelled), end
        assert end.reason.code is horsies.CancelCause.CANCELLED_BY_OPERATOR, end
        await inv.check_workflow_not_completed(
            app, run, horsies.RunEndKind.CANCELLED, horsies.Cancelled, horsies.CancelCause.CANCELLED_BY_OPERATOR
        )

        async def hook_started() -> list[ledger.BodyStart] | None:
            starts = ledger.body_starts(url, 'ending_hook')
            return starts if starts else None

        starts = await wait_until(hook_started, bound=STEP_BOUND, what='the run end hook after the final end')
        # guarantee: D66p
        assert [start.key for start in starts] == [ending_poison.LABEL], starts
        end_events = [
            (at, event)
            for at, event in await inv.history(app, run)
            if isinstance(event, horsies.WorkflowRunEndedEvent)
        ]
        assert len(end_events) == 1, end_events
        final_end_at = end_events[0][0]
        hook_list = await app.end_hooks(run)
        assert isinstance(hook_list, horsies.Found) and len(hook_list.value.runs) == 1, hook_list
        hook_run_id = hook_list.value.runs[0]
        assert isinstance(hook_run_id, horsies.TaskRunId), hook_run_id
        hook_attempts = await inv.attempts(app, prog.hook.ref(hook_run_id))
        assert len(hook_attempts) == 1 and isinstance(hook_attempts[0], horsies.AttemptEnded), hook_attempts
        assert hook_attempts[0].began_at is not None, hook_attempts[0]
        # guarantee: R29p
        assert hook_attempts[0].began_at > final_end_at, (hook_attempts[0].began_at, final_end_at)

        async def hook_effect() -> bool | None:
            effects = ledger.effects(url)
            return True if any(e.effect == 'ending_hook' and e.key == ending_poison.LABEL for e in effects) else None

        await wait_until(hook_effect, bound=STEP_BOUND, what='the end hook effect after the final end')
        inv.check_effects_once(url, {'ending_hook': {ending_poison.LABEL}})
        inv.check_body_starts(url, {('ending_poison', ending_poison.LABEL): 1, ('ending_hook', ending_poison.LABEL): 1})
        await inv.check_no_stuck_run(app)


async def _cancel_quarantined(app: horsies.AsyncHorsies, run: horsies.AnyWorkflowRunRef, reason: str) -> None:
    cancelled = await app.cancel(run, running_steps=horsies.RunningSteps.STOP_RUNNING_STEPS, reason=reason)
    assert isinstance(cancelled, horsies.Applied), cancelled
    assert isinstance(await app.wait(run, max_wait=END_BOUND), horsies.NotCompleted)


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODES)
async def test_ver_02_concurrent_journal_calls_and_a_swallowed_suspend_quarantine_the_run(
    scenario: Scenario, mode: Mode
) -> None:
    prog = body_guards.program(mode)
    locator = f'tests.e2e.scenarios.programs.body_guards:app_{mode.value}'
    url = scenario.url
    worker = scenario.workers.start(locator, name='w1')
    async with open_app(prog.definitions, url) as app:
        await live_worker_id(app, worker.pid)
        started = await when_range_open(
            lambda: app.start(prog.concurrent, body_guards.GuardIn(label='concurrent'))
        )
        assert isinstance(started, horsies.Started), started
        concurrent = started.run
        held = await wait_quarantined(app, concurrent, what='the concurrent journal calls quarantined the run')
        assert held.reason is horsies.QuarantineReason.WORKFLOW_CODE_RAISED, held
        # guarantee: D38p
        assert 'another context call' in held.detail.lower(), held.detail
        await _cancel_quarantined(app, concurrent, 'scenario end concurrent')
        await inv.check_no_stuck_run(app)

        started = await when_range_open(
            lambda: app.start(prog.swallow, body_guards.GuardIn(label='swallow'))
        )
        assert isinstance(started, horsies.Started), started
        swallow = started.run
        held = await wait_quarantined(app, swallow, what='the swallowed suspend quarantined the run')
        assert held.reason is horsies.QuarantineReason.DURABLE_SUSPEND_SWALLOWED, held
        await _cancel_quarantined(app, swallow, 'scenario end swallow')
        await inv.check_no_stuck_run(app)


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODES)
async def test_ver_02_a_dynamic_target_missing_from_the_derived_lists_quarantines_before_a_write(
    scenario: Scenario, mode: Mode
) -> None:
    prog = body_guards.program(mode)
    locator = f'tests.e2e.scenarios.programs.body_guards:app_{mode.value}'
    url = scenario.url
    worker = scenario.workers.start(locator, name='w1')
    async with open_app(prog.definitions, url) as app:
        await live_worker_id(app, worker.pid)
        started = await when_range_open(
            lambda: app.start(prog.undeclared, body_guards.GuardIn(label='undeclared'))
        )
        assert isinstance(started, horsies.Started), started
        undeclared = started.run
        held = await wait_quarantined(app, undeclared, what='the undeclared step target quarantined the run')
        # guarantee: D65p
        assert held.reason is horsies.QuarantineReason.STEP_NOT_IN_DEFINITIONS, held
        assert 'ver02_guard_step' in held.detail, held.detail
        steps = await inv.steps(app, undeclared)
        assert steps == [], steps
        assert ledger.body_starts(url, 'guard_step') == [], ledger.body_starts(url, 'guard_step')
        await _cancel_quarantined(app, undeclared, 'scenario end undeclared')
        await inv.check_no_stuck_run(app)


async def check_deadline_end(app: horsies.AsyncHorsies, run: horsies.AnyWorkflowRunRef) -> None:
    """The quarantined run ends DEADLINE_PASSED on all three surfaces."""
    waited = await app.wait(run, max_wait=END_BOUND)
    assert isinstance(waited, horsies.NotCompleted), waited
    await inv.check_workflow_not_completed(
        app, run, horsies.RunEndKind.DEADLINE_PASSED, horsies.DeadlinePassed,
        horsies.DeadlineCause.WORKFLOW_RUN_DEADLINE_PASSED,
    )


async def check_attempts_of_every_step(
    app: horsies.AsyncHorsies, url: str, first: Any, runs: dict[str, Any]  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
) -> None:
    """history_matches_effects: each task step of each run has as many attempts as body starts, completed once."""
    attempts: dict[tuple[str, str], Any] = {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
    for claim, run in runs.items():
        numbers = {'intake': 1, 'review': 2, 'assess': 3} if claim == R6 else {'intake': 1, 'assess': 2, 'review': 3}
        definitions = {'intake': first.intake, 'assess': first.assess, 'review': first.review}
        for body, number in numbers.items():
            refs = await task_run_refs(app, run, definitions[body], [number])
            attempts[(body, claim)] = refs[0]
        if claim in (R1, R2, R3, R6):
            attempts[('pay', claim)] = (await task_run_refs(app, run, first.pay, [5]))[0]
    await check_attempts_match_ledger(app, url, attempts)


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODES)
async def test_ver_02_a_compatible_output_change_decodes_in_the_new_type(
    scenario: Scenario, mode: Mode
) -> None:
    first = program(mode, FIRST_BUILD)
    locator = f'tests.e2e.scenarios.programs.claim_flow:app_{mode.value}'
    url = scenario.url

    def worker(name: str, build: int) -> WorkerProcess:
        return scenario.workers.start(locator, name=name, env={BUILD_VARIABLE: str(build)})

    async with open_app(first.definitions, url) as app:
        w1 = worker('build1', FIRST_BUILD)
        await live_worker_id(app, w1.pid)
        started = await when_range_open(lambda: app.start(first.claim_flow, Claim(claim_id='R8')))
        assert isinstance(started, horsies.Started), started
        run = started.run
        await wait_suspended_in(app, run, horsies.StepKind.WAIT_FOR_FIRST, what='R8 waiting for its decision')
        await wait_body_keys(url, 'assess', {'R8'})
        w1.terminate()
        w2 = worker('build7', COMPATIBLE_OUTPUT_BUILD)
        await live_worker_id(app, w2.pid)
        sent = await app.signal(run, Decision(adjuster='compat'), match_key='R8')
        assert isinstance(sent, horsies.Signaled), sent
        end = await app.wait(run, max_wait=END_BOUND)
        # guarantee: D39p
        assert end == horsies.Completed(Paid(claim_id='R8', adjuster='compat')), end
        # guarantee: D39p
        assert {e.key for e in ledger.effects(url) if e.effect == 'assess_note'} == {'R8|default-note'}, ledger.effects(url)
        await inv.check_no_stuck_run(app)


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODES)
async def test_ver_02_a_step_input_that_a_newer_build_cannot_decode_ends_the_step_and_the_run(
    scenario: Scenario, mode: Mode
) -> None:
    first = program(mode, FIRST_BUILD)
    locator = f'tests.e2e.scenarios.programs.claim_flow:app_{mode.value}'
    url = scenario.url

    def worker(name: str, build: int) -> WorkerProcess:
        return scenario.workers.start(locator, name=name, env={BUILD_VARIABLE: str(build)})

    async with open_app(first.definitions, url) as app:
        w1 = worker('build1', FIRST_BUILD)
        await live_worker_id(app, w1.pid)
        paused = await app.queues.pause(INTAKE_QUEUE_NAME, reason='hold S1 before intake claim')
        assert isinstance(paused, horsies.Applied), paused
        started = await when_range_open(lambda: app.start(first.claim_flow, Claim(claim_id='S1')))
        assert isinstance(started, horsies.Started), started
        run = started.run
        await wait_suspended_in(app, run, horsies.StepKind.TASK, what='S1 waiting in front of intake')
        w1.terminate()
        w2 = worker('build8', BAD_STEP_INPUT_BUILD)
        await live_worker_id(app, w2.pid)
        resumed = await app.queues.resume(INTAKE_QUEUE_NAME, reason='let build 8 claim S1')
        assert isinstance(resumed, horsies.Applied), resumed
        intake_ref = (await task_run_refs(app, run, first.intake, [1]))[0]

        async def attempt_ended() -> bool | None:
            made = await inv.attempts(app, intake_ref)
            return True if made and isinstance(made[0], horsies.AttemptEnded) else None

        await wait_until(attempt_ended, bound=STEP_BOUND, what='the intake attempt ended on build 8')
        attempts = await inv.attempts(app, intake_ref)
        # guarantee: B07
        assert len(attempts) == 1 and isinstance(attempts[0], horsies.AttemptEnded), attempts
        # guarantee: B07
        assert isinstance(attempts[0].end, horsies.AttemptEndedByHorsies) and attempts[0].end.code is horsies.BuiltInCode.STORED_INPUT_UNREADABLE, attempts[0]
        assert ledger.body_starts(url, 'intake') == [], ledger.body_starts(url, 'intake')

        # Build 1 reads the failed outcome of the step: it has the wake-up that build 8 could not run.
        w2.terminate()
        w1_again = worker('build1-again', FIRST_BUILD)
        await live_worker_id(app, w1_again.pid)
        end = await app.wait(run, max_wait=END_BOUND)
        # guarantee: B07
        assert isinstance(end, horsies.NotCompleted) and isinstance(end.reason, horsies.FailedOutcomeReturned), end
        # guarantee: B07
        assert isinstance(end.reason.cause, horsies.FailedOutcome) and end.reason.cause.code is horsies.BuiltInCode.STORED_INPUT_UNREADABLE, end
        await inv.check_no_stuck_run(app)


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODES)
async def test_ver_02_an_unreadable_run_input_quarantines_a_durable_run_until_a_build_reads_it(
    scenario: Scenario, mode: Mode
) -> None:
    first = program(mode, FIRST_BUILD)
    locator = f'tests.e2e.scenarios.programs.claim_flow:app_{mode.value}'
    url = scenario.url

    def worker(name: str, build: int) -> WorkerProcess:
        return scenario.workers.start(locator, name=name, env={BUILD_VARIABLE: str(build)})

    async with open_app(first.definitions, url) as app:
        # Build 1 installs the schema and registers the version, then stops: the run is started while no worker runs.
        w1 = worker('build1', FIRST_BUILD)
        await live_worker_id(app, w1.pid)
        w1.terminate()
        started = await when_range_open(lambda: app.start(first.claim_flow, Claim(claim_id='R9')))
        assert isinstance(started, horsies.Started), started
        run = started.run
        w9 = worker('build9', BAD_RUN_INPUT_BUILD)
        await live_worker_id(app, w9.pid)
        held = await wait_quarantined(app, run, what='R9 quarantined by the build that cannot read its input')
        # guarantee: D39p
        assert held.reason is horsies.QuarantineReason.RECORD_UNREADABLE, held
        # guarantee: D39p
        assert await inv.steps(app, run) == [], held
        # guarantee: D39p
        assert ledger.body_starts(url, 'intake') == [], ledger.body_starts(url, 'intake')

        w9.terminate()
        w1_again = worker('build1-again', FIRST_BUILD)
        await live_worker_id(app, w1_again.pid)
        unblocked = await app.unblock(run, quarantine=held.id, reason='a build that reads the input')
        assert isinstance(unblocked, horsies.Applied), unblocked
        await wait_suspended_in(app, run, horsies.StepKind.WAIT_FOR_FIRST, what='R9 waiting for its decision')
        sent = await app.signal(run, Decision(adjuster='reread'), match_key='R9')
        assert isinstance(sent, horsies.Signaled), sent
        end = await app.wait(run, max_wait=END_BOUND)
        # guarantee: D39p
        assert end == horsies.Completed(Paid(claim_id='R9', adjuster='reread')), end
        await inv.check_no_stuck_run(app)


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODES)
async def test_ver_02_unblock_returns_a_run_quarantined_while_paused_to_paused(
    scenario: Scenario, mode: Mode
) -> None:
    prog = ending_poison.program(mode)
    locator = f'tests.e2e.scenarios.programs.ending_poison:app_{mode.value}'
    url = scenario.url
    w1 = scenario.workers.start(locator, name='build1')
    async with open_app(prog.definitions, url) as app:
        await live_worker_id(app, w1.pid)
        started = await when_range_open(
            lambda: app.start(prog.poison, ending_poison.Label(label='paused'))
        )
        assert isinstance(started, horsies.Started), started
        run = started.run
        await wait_body_keys(url, 'ending_poison', {'paused'})
        paused = await app.pause(run, reason='pause before inline crash')
        assert isinstance(paused, horsies.Applied), paused
        ledger.open_gate(url, ending_poison.GATE)

        async def quarantined_paused() -> horsies.WorkflowRunQuarantinedWhilePaused | None:
            st = await app.state(run)
            assert isinstance(st, horsies.Found), st
            if isinstance(st.value.state, horsies.WorkflowRunQuarantinedWhilePaused):
                return st.value.state
            return None

        held = await wait_until(quarantined_paused, bound=STEP_BOUND, what='paused run quarantined while paused')
        w1.terminate()
        w2 = scenario.workers.start(locator, name='build2', env={ending_poison.FIX_VARIABLE: '1'})
        await live_worker_id(app, w2.pid)
        unblocked = await app.unblock(run, quarantine=held.quarantine.id, reason='build 2 fixed')
        assert isinstance(unblocked, horsies.Applied), unblocked
        state = await app.state(run)
        # guarantee: R41p
        assert isinstance(state, horsies.Found) and isinstance(state.value.state, horsies.WorkflowRunPaused), state
        # guarantee: R41p
        assert state.value.state.pause_reason is horsies.PauseReason.OPERATOR, state
        # Waits of a paused run may still resolve, so wake-ups are allowed. New work is not: the inline step that
        # crashed must not start again. 2 s is many wake-ups of an idle worker.
        await asyncio.sleep(2)
        state = await app.state(run)
        assert isinstance(state, horsies.Found) and isinstance(state.value.state, horsies.WorkflowRunPaused), state
        # guarantee: R41p
        assert len(ledger.body_starts(url, 'ending_poison')) == 1, ledger.body_starts(url, 'ending_poison')
        resumed = await app.resume(run, reason='let paused run finish')
        assert isinstance(resumed, horsies.Applied), resumed
        end = await app.wait(run, max_wait=END_BOUND)
        assert isinstance(end, horsies.NotCompleted) and isinstance(end.reason, horsies.FailedOutcomeReturned), end
        assert isinstance(end.reason.cause, horsies.FailedOutcome) and end.reason.cause.code is horsies.BuiltInCode.ATTEMPT_CRASHED_ITS_CHILD_PROCESS, end
        await wait_until(
            lambda: _effect_done(url, 'ending_hook', 'paused'),
            bound=STEP_BOUND,
            what='ending_hook finished after paused run ended',
        )
        await inv.check_no_stuck_run(app)


async def _effect_done(url: str, effect: str, key: str) -> bool | None:
    return True if any(e.effect == effect and e.key == key for e in ledger.effects(url)) else None
