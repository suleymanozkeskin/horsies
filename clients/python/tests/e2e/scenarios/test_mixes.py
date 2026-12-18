# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Mode-mix scenarios of the catalog (MIX-...): one run tree on all three seat kinds, under a fault or a stop."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final

import pytest

import horsies
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import live_worker_id, open_app
from tests.e2e.scenarios.mix import (
    LOOP_BLOCK_BOUND,
    RECOVERY_BOUND,
    STEP_BOUND,
    effect_time,
    end_event_time,
    kill_child,
    lost_wake_up_codes,
    send_task,
    start_run,
    task_step_run,
    wait_body_starts,
    wait_effect,
    wait_not_ended,
    wait_state_change,
    attempt_end_time,
)
from tests.e2e.scenarios.programs import claims
from tests.e2e.scenarios.programs.claims import (
    DOCUMENTS_PER_CLAIM,
    SCAN_GATE,
    SCORE_GATE,
    SCORE_OF_CLAIM,
    Claim,
    Recorded,
)

CLAIMS_LOCATOR: Final = 'tests.e2e.scenarios.programs.claims:app'

SCAN_STEP: Final = 1
SCORE_STEP: Final = 2
"""The step numbers of the two queued steps of `intake` (start_step in program order)."""

CLAIM_DEADLINE: Final = timedelta(seconds=6)
"""The deadline of the deadline event (catalog MIX-01 event D): long against the boot of two bodies at their gates, so
the deadline passes while the thread body stands at its gate."""

BLOCK_SECONDS: Final = 30.0
"""How long the culprit of the blocked-loop event blocks the shared event loop in its first attempt: far above the
time the worker needs to find the block, so the worker kills the shared child before the body ends by itself."""


def expected_recorded(claim_id: str) -> Recorded:
    """The specification of `intake`: the documents of the scan and the score of the thread step, in one record."""
    return Recorded(claim_id=claim_id, documents=DOCUMENTS_PER_CLAIM, score=SCORE_OF_CLAIM)


async def claim_at_its_gates(
    scenario: Scenario, app: horsies.AsyncHorsies, worker_pid: int, claim_id: str, **options: Any
) -> tuple[Any, Any, Any]:
    """Start `intake` for `claim_id`; wait until the isolated scan and the thread score stand at their gates. Gives the
    run and the two task runs of its steps."""
    prog = claims.program()
    root = await start_run(app, prog.intake, Claim(claim_id=claim_id), **options)
    scan_run = await task_step_run(app, root, SCAN_STEP, prog.scan_documents)
    score_run = await task_step_run(app, root, SCORE_STEP, prog.score_claim)
    await wait_body_starts(scenario.url, 'scan', claim_id, 1)
    await wait_body_starts(scenario.url, 'score', claim_id, 1)
    _ = worker_pid
    return root, scan_run, score_run


def start_pid(url: str, body: str, claim_id: str, number: int) -> int:
    """The pid of the process that ran start `number` (1-based) of `body` for `claim_id`."""
    starts = [s for s in ledger.body_starts(url, body) if s.key == claim_id]
    assert len(starts) >= number, f'{body} {claim_id}: {len(starts)} starts, start {number} wanted'
    return starts[number - 1].pid


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_mix_01_intake_waiting_on_isolated_and_thread_steps_survives_a_worker_kill(scenario: Scenario) -> None:
    prog = claims.program()
    claim_id = 'claim-k'
    first = scenario.workers.start(CLAIMS_LOCATOR, name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        killed = await live_worker_id(app, first.pid)
        root, scan_run, score_run = await claim_at_its_gates(scenario, app, first.pid, claim_id)
        first.kill_tree()
        second = scenario.workers.start(CLAIMS_LOCATOR, name='w2')
        await live_worker_id(app, second.pid)
        ledger.open_gate(scenario.url, SCAN_GATE)
        ledger.open_gate(scenario.url, SCORE_GATE)
        end = await app.wait(root, max_wait=RECOVERY_BOUND)

        assert end == horsies.Completed(expected_recorded(claim_id)), end
        await inv.check_workflow_end(app, root, horsies.RunEndKind.COMPLETED, end)
        inv.check_effects_once(scenario.url, {'scan': {claim_id}, 'score': {claim_id}, 'record': {claim_id}})
        inv.check_body_starts(
            scenario.url, {('scan', claim_id): 2, ('score', claim_id): 2, ('record', claim_id): 1}
        )
        inv.check_tokens_grow(scenario.url, 'scan')
        inv.check_tokens_grow(scenario.url, 'score')
        for name, run in (('scan', scan_run), ('score', score_run)):
            lost = inv.check_lost_then_retried(await inv.attempts(app, run), worker=killed, subject=name)
            assert lost == 1, f'{name} stood at its gate at the kill and lost {lost} attempts'
        await inv.check_lost_wake_ups(app, root, killed)
        await inv.check_no_stuck_run(app)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_mix_01_intake_survives_the_kill_of_the_isolated_child_of_its_scan(scenario: Scenario) -> None:
    prog = claims.program()
    claim_id = 'claim-c'
    worker = scenario.workers.start(CLAIMS_LOCATOR, name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        worker_id = await live_worker_id(app, worker.pid)
        root, scan_run, score_run = await claim_at_its_gates(scenario, app, worker.pid, claim_id)
        scan_pid = start_pid(scenario.url, 'scan', claim_id, 1)
        score_pid = start_pid(scenario.url, 'score', claim_id, 1)
        assert scan_pid != score_pid, 'the isolated scan and the thread score ran in one process'
        kill_child(worker, scan_pid)
        await wait_body_starts(scenario.url, 'scan', claim_id, 2)  # the retry stands at the gate again
        ledger.open_gate(scenario.url, SCAN_GATE)
        ledger.open_gate(scenario.url, SCORE_GATE)
        end = await app.wait(root, max_wait=STEP_BOUND)

        assert end == horsies.Completed(expected_recorded(claim_id)), end
        await inv.check_workflow_end(app, root, horsies.RunEndKind.COMPLETED, end)
        inv.check_effects_once(scenario.url, {'scan': {claim_id}, 'score': {claim_id}, 'record': {claim_id}})
        inv.check_body_starts(
            scenario.url, {('scan', claim_id): 2, ('score', claim_id): 1, ('record', claim_id): 1}
        )
        scan_attempts = await inv.attempts(app, scan_run)
        assert len(scan_attempts) == 2, scan_attempts
        lost = scan_attempts[0]
        assert isinstance(lost, horsies.AttemptEnded) and isinstance(lost.end, horsies.AttemptEndedByHorsies), lost
        assert lost.end.code is horsies.BuiltInCode.ATTEMPT_CRASHED_ITS_CHILD_PROCESS, lost
        assert lost.worker == worker_id, f'the loss is on {lost.worker}, the worker is {worker_id}'
        assert len(await inv.attempts(app, score_run)) == 1, 'the thread step of the neighbour mode lost an attempt'
        events = await inv.history(app, root)
        assert lost_wake_up_codes(events) == [], f'a wake-up of intake was lost: {lost_wake_up_codes(events)}'
        await inv.check_no_stuck_run(app)


async def stop_while_thread_body_runs(
    scenario: Scenario, app: horsies.AsyncHorsies, worker_pid: int, claim_id: str, *, by_cancel: bool
) -> tuple[Any, Any, Any, Any]:
    """The common path of the cancel event and the deadline event: the scan ends, then the run is stopped (an operator
    cancel, or its own deadline) while the thread body stands at its gate; the run is ending and has not ended; then
    the gate opens. Gives the run, the score task run, the time of the ENDING state change and the end of the run."""
    prog = claims.program()
    options: dict[str, Any] = {} if by_cancel else {'deadline': CLAIM_DEADLINE}
    root, _scan_run, score_run = await claim_at_its_gates(scenario, app, worker_pid, claim_id, **options)
    ledger.open_gate(scenario.url, SCAN_GATE)
    await wait_effect(scenario.url, 'scan', claim_id)
    if by_cancel:
        cancelled = await app.cancel(
            root, running_steps=horsies.RunningSteps.STOP_RUNNING_STEPS, reason='operator stops the claim'
        )
        assert isinstance(cancelled, horsies.Applied), cancelled
        cause = horsies.StateChangeCause.ENDING_BY_OPERATOR_CANCEL
    else:
        cause = horsies.StateChangeCause.ENDING_BY_DEADLINE
    ending_at = await wait_state_change(app, root, horsies.WorkflowRunStateCode.ENDING, cause)
    await wait_not_ended(app, root)
    assert not ledger.effect_times(scenario.url, 'score'), 'the thread body ended before its gate opened'
    ledger.open_gate(scenario.url, SCORE_GATE)
    waited = await app.wait(root, max_wait=STEP_BOUND)
    _ = prog
    return root, score_run, ending_at, waited


async def check_thread_step_ended_between(
    app: horsies.AsyncHorsies, scenario: Scenario, root: Any, score_run: Any, claim_id: str, ending_at: Any
) -> None:
    """history_matches_effects: the thread body applied its effect after the run began to end; its attempt ended after
    that and before the run's end event; the step ended cancelled."""
    events = await inv.history(app, root)
    ended_at = end_event_time(events)
    applied_at = effect_time(scenario.url, 'score', claim_id)
    attempts = await inv.attempts(app, score_run)
    assert len(attempts) == 1, attempts
    attempt_ended_at = attempt_end_time(attempts[0])
    assert ending_at <= applied_at <= attempt_ended_at <= ended_at, (
        f'order broken: ending {ending_at}, effect {applied_at}, attempt end {attempt_ended_at}, run end {ended_at}'
    )
    outcome = await app.wait(score_run, max_wait=timedelta(0))
    assert isinstance(outcome, horsies.NotCompleted) and isinstance(outcome.reason, horsies.Cancelled), outcome
    assert outcome.reason.code is horsies.CancelCause.CANCELLED_BY_WORKFLOW_ENDING, outcome


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_mix_01_a_cancel_while_the_thread_step_runs_ends_the_run_after_the_thread_body_returns(
    scenario: Scenario,
) -> None:
    prog = claims.program()
    claim_id = 'claim-x'
    worker = scenario.workers.start(CLAIMS_LOCATOR, name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)
        root, score_run, ending_at, end = await stop_while_thread_body_runs(
            scenario, app, worker.pid, claim_id, by_cancel=True
        )

        def cancelled_by_operator(waited: Any) -> bool:
            return (
                isinstance(waited, horsies.NotCompleted) and isinstance(waited.reason, horsies.Cancelled)
                and waited.reason.code is horsies.CancelCause.CANCELLED_BY_OPERATOR
            )

        await inv.check_end_reads(app, root, horsies.RunEndKind.CANCELLED, cancelled_by_operator, subject=str(root.id))
        assert cancelled_by_operator(end), end
        await check_thread_step_ended_between(app, scenario, root, score_run, claim_id, ending_at)
        inv.check_effects_once(scenario.url, {'scan': {claim_id}, 'score': {claim_id}})
        inv.check_body_starts(scenario.url, {('scan', claim_id): 1, ('score', claim_id): 1})
        await inv.check_no_stuck_run(app)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_mix_01_a_deadline_while_the_thread_step_runs_ends_the_run_after_the_thread_body_returns(
    scenario: Scenario,
) -> None:
    prog = claims.program()
    claim_id = 'claim-d'
    worker = scenario.workers.start(CLAIMS_LOCATOR, name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)
        root, score_run, ending_at, end = await stop_while_thread_body_runs(
            scenario, app, worker.pid, claim_id, by_cancel=False
        )

        def deadline_passed(waited: Any) -> bool:
            return (
                isinstance(waited, horsies.NotCompleted) and isinstance(waited.reason, horsies.DeadlinePassed)
                and waited.reason.code is horsies.DeadlineCause.WORKFLOW_RUN_DEADLINE_PASSED
            )

        await inv.check_end_reads(app, root, horsies.RunEndKind.DEADLINE_PASSED, deadline_passed, subject=str(root.id))
        assert deadline_passed(end), end
        await check_thread_step_ended_between(app, scenario, root, score_run, claim_id, ending_at)
        inv.check_effects_once(scenario.url, {'scan': {claim_id}, 'score': {claim_id}})
        inv.check_body_starts(scenario.url, {('scan', claim_id): 1, ('score', claim_id): 1})
        await inv.check_no_stuck_run(app)


@dataclass(frozen=True)
class BlockedLoopRun:
    """What the blocked-loop event of MIX-01 left behind, read after every run ended."""

    culprit_first_attempt: horsies.AttemptEnded
    wake_up_losses: list[horsies.WakeUpEndCode]


async def run_blocked_loop_event(scenario: Scenario, claim_id: str) -> BlockedLoopRun:
    """The blocked-loop event: the culprit blocks the shared loop while both steps of intake are at their gates; both
    gates open then, so the wake-up of intake is due while that loop is blocked. Checks everything that holds whether
    or not horsies names the culprit, and gives the rest."""
    prog = claims.program()
    worker = scenario.workers.start(CLAIMS_LOCATOR, name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)
        root, scan_run, score_run = await claim_at_its_gates(scenario, app, worker.pid, claim_id)
        culprit = await send_task(app, prog.blocker, claims.BlockIn(claim_id=claim_id, seconds=BLOCK_SECONDS))
        await wait_body_starts(scenario.url, 'block', claim_id, 1)
        ledger.open_gate(scenario.url, SCAN_GATE)
        ledger.open_gate(scenario.url, SCORE_GATE)
        end = await app.wait(root, max_wait=LOOP_BLOCK_BOUND)
        culprit_end = await app.wait(culprit, max_wait=LOOP_BLOCK_BOUND)

        assert end == horsies.Completed(expected_recorded(claim_id)), end
        await inv.check_workflow_end(app, root, horsies.RunEndKind.COMPLETED, end)
        assert culprit_end == horsies.Completed(claims.Blocked(claim_id=claim_id)), culprit_end
        culprit_attempts = await inv.attempts(app, culprit)
        assert len(culprit_attempts) == 2, culprit_attempts
        first_attempt = culprit_attempts[0]
        assert isinstance(first_attempt, horsies.AttemptEnded), first_attempt
        assert isinstance(culprit_attempts[1], horsies.AttemptEnded) and isinstance(
            culprit_attempts[1].end, horsies.AttemptCompleted
        ), culprit_attempts[1]
        inv.check_effects_once(
            scenario.url,
            {'scan': {claim_id}, 'score': {claim_id}, 'record': {claim_id}, 'block': {claim_id}},
        )
        inv.check_body_starts(
            scenario.url,
            {('scan', claim_id): 1, ('score', claim_id): 1, ('record', claim_id): 1, ('block', claim_id): 2},
        )
        for name, run in (('scan', scan_run), ('score', score_run)):
            assert len(await inv.attempts(app, run)) == 1, f'{name} of another mode lost an attempt'
        await inv.check_no_stuck_run(app)
        return BlockedLoopRun(
            culprit_first_attempt=first_attempt, wake_up_losses=lost_wake_up_codes(await inv.history(app, root))
        )


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_mix_01_a_blocked_shared_loop_costs_only_its_own_child_and_intake_completes(scenario: Scenario) -> None:
    found = await run_blocked_loop_event(scenario, 'claim-b')
    end = found.culprit_first_attempt.end
    assert isinstance(end, horsies.AttemptEndedByHorsies), found.culprit_first_attempt
    assert end.code in {
        horsies.BuiltInCode.TASK_BLOCKED_EVENT_LOOP, horsies.BuiltInCode.ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS
    }, found.culprit_first_attempt
    # The wake-up of intake was in that child: it was lost once, and the run went on (a loss is not a crash of intake).
    assert len(found.wake_up_losses) == 1, found.wake_up_losses
    assert found.wake_up_losses[0] in {
        horsies.WakeUpEndCode.KILLED_AS_NEIGHBOUR_OF_BLOCKED_LOOP, horsies.WakeUpEndCode.LOST_WITH_SHARED_CHILD_PROCESS
    }, found.wake_up_losses


@pytest.mark.xfail(
    strict=True,
    reason=(
        'a blocked loop of a shared child names the culprit: the culprit attempt ends TASK_BLOCKED_EVENT_LOOP and the '
        'wake-up of intake ends KILLED_AS_NEIGHBOUR_OF_BLOCKED_LOOP; the worker gives ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS '
        'and LOST_WITH_SHARED_CHILD_PROCESS (suspected: the LoopBlocked frame in core/src/worker/executor/slots/'
        'shared_slot.rs, holder and culprit naming; the same defect as the strict xfail in test_task_shared_children_live)'
    ),
)
@pytest.mark.e2e
@pytest.mark.asyncio
async def test_mix_01_a_blocked_shared_loop_names_the_culprit_and_the_neighbour_wake_up(scenario: Scenario) -> None:
    found = await run_blocked_loop_event(scenario, 'claim-n')
    end = found.culprit_first_attempt.end
    assert isinstance(end, horsies.AttemptEndedByHorsies), found.culprit_first_attempt
    assert end.code is horsies.BuiltInCode.TASK_BLOCKED_EVENT_LOOP, found.culprit_first_attempt
    assert found.wake_up_losses == [horsies.WakeUpEndCode.KILLED_AS_NEIGHBOUR_OF_BLOCKED_LOOP], found.wake_up_losses
