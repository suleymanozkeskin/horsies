# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario VER-02: an unsafe deploy of a claims flow. `replay_test` names the runs that a reorder breaks, they
quarantine, a fixed build and the operator's unblock restore them, a changed step input quarantines too, and a run that
stays quarantined reaches its deadline."""

from __future__ import annotations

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
    BUILD_VARIABLE,
    CHANGED_INPUT_BUILD,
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
R1, R2, R3, R4, R5 = 'R1', 'R2', 'R3', 'R4', 'R5'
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
        # guarantee: X12p
        assert replay.report.tested == 4 and replay.report.not_tested == 0 and replay.report.could_not_test == (), replay.report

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
        # R3 goes on: the intake queue opens, and R3 runs its whole journal on build 3.
        resumed = await app.queues.resume(INTAKE_QUEUE_NAME, reason='R3 may run')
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
        # guarantee: D37p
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
        for claim in (R1, R2, R3):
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
        claims = {R1, R2, R3, R4, R5}
        inv.check_effects_once(
            url,
            {'intake': claims, 'assess': claims, 'review': claims, 'pay': {R1, R2, R3}},
        )
        starts: dict[tuple[str, str], int] = {(body, claim): 1 for body in ('intake', 'assess', 'review') for claim in claims}
        starts.update({('pay', claim): 1 for claim in (R1, R2, R3)})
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
        assert horsies.CheckProblemCode.STORED_OUTCOME_TYPE_CHANGED in {p.code for p in problems}, live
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
        # guarantee: R19p
        # guarantee: D66p
        assert ledger.body_starts(url, 'ending_hook') == [], 'the run end hook started while quarantined while ending'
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
        numbers = {'intake': 1, 'assess': 2, 'review': 3}
        definitions = {'intake': first.intake, 'assess': first.assess, 'review': first.review}
        for body, number in numbers.items():
            refs = await task_run_refs(app, run, definitions[body], [number])
            attempts[(body, claim)] = refs[0]
        if claim in (R1, R2, R3):
            attempts[('pay', claim)] = (await task_run_refs(app, run, first.pay, [5]))[0]
    await check_attempts_match_ledger(app, url, attempts)
