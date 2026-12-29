# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Mode-mix scenarios of the catalog (MIX-...): one run tree on all three seat kinds, under a fault or a stop."""

from __future__ import annotations

import uuid

import asyncio
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, Final

import psycopg
import pytest

import perennial
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import live_worker_id, open_app, wait_until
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
from tests.e2e.scenarios.helpers_a import WAITING_WAKE_UP_ENDS, task_status_within
from tests.e2e.scenarios.helpers_j import wait_child_modes
from tests.e2e.scenarios.programs import books, claims, stops
from tests.e2e.scenarios.programs.claims import (
    DOCUMENTS_PER_CLAIM,
    RECORD_GATE,
    SCAN_GATE,
    SCORE_GATE,
    SCORE_OF_CLAIM,
    Claim,
    Recorded,
)
from tests.ss_support import uuid_of

CLAIMS_LOCATOR: Final = 'tests.e2e.scenarios.programs.claims:app'

SCAN_STEP: Final = 1
SCORE_STEP: Final = 2
RECORD_STEP: Final = 4
"""The step numbers of the two queued steps of `intake` (start_step in program order)."""

CLAIM_DEADLINE: Final = timedelta(seconds=6)
"""The deadline of the deadline event (catalog MIX-01 event D): long against the boot of two bodies at their gates, so
the deadline passes while the thread body stands at its gate."""

SHARED_CHILD_DEATH_CODES: Final = frozenset({
    perennial.BuiltInCode.ATTEMPT_CRASHED_ITS_CHILD_PROCESS, perennial.BuiltInCode.ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS,
})
"""How a body that a killed shared child held may end: alone in the child it crashed its child process; with other
occupants it was lost with the shared child."""

BLOCK_SECONDS: Final = 30.0
"""How long the culprit of the blocked-loop event blocks the shared event loop in its first attempt: far above the
time the worker needs to find the block, so the worker kills the shared child before the body ends by itself."""


def expected_recorded(claim_id: str) -> Recorded:
    """The specification of `intake`: the documents of the scan and the score of the thread step, in one record."""
    return Recorded(claim_id=claim_id, documents=DOCUMENTS_PER_CLAIM, score=SCORE_OF_CLAIM)


async def claim_at_its_gates(
    scenario: Scenario, app: perennial.AsyncPerennial, worker_pid: int, claim_id: str, *, hold_record: bool = False,
    **options: Any,
) -> tuple[
    perennial.DurableRunRef[Claim, claims.Recorded, None],
    perennial.TaskRunRef[claims.ScanIn, claims.Scanned, None],
    perennial.TaskRunRef[claims.ScoreIn, claims.Scored, None],
]:
    """Start `intake` for `claim_id`; wait until the isolated scan and the thread score stand at their gates. Gives the
    run and the two task runs of its steps."""
    prog = claims.program()
    root = await start_run(app, prog.intake, Claim(claim_id=claim_id, hold_record=hold_record), **options)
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

        # guarantee: X1
        assert end == perennial.Completed(expected_recorded(claim_id)), end
        await inv.check_workflow_end(app, root, perennial.RunEndKind.COMPLETED, end)
        inv.check_effects_once(scenario.url, {'scan': {claim_id}, 'score': {claim_id}, 'record': {claim_id}})
        inv.check_body_starts(
            scenario.url, {('scan', claim_id): 2, ('score', claim_id): 2, ('record', claim_id): 1}
        )
        inv.check_tokens_grow(scenario.url, 'scan')
        inv.check_tokens_grow(scenario.url, 'score')
        for name, run in (('scan', scan_run), ('score', score_run)):
            lost = inv.check_lost_then_retried(await inv.attempts(app, run), worker=killed, subject=name)
            # guarantee: X2
            assert lost == 1, f'{name} stood at its gate at the kill and lost {lost} attempts'
        await inv.check_lost_wake_ups(app, root, killed, require_loss=False)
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
        # guarantee: X5
        assert scan_pid != score_pid, 'the isolated scan and the thread score ran in one process'
        kill_child(worker, scan_pid)
        await wait_body_starts(scenario.url, 'scan', claim_id, 2)  # the retry stands at the gate again
        ledger.open_gate(scenario.url, SCAN_GATE)
        ledger.open_gate(scenario.url, SCORE_GATE)
        end = await app.wait(root, max_wait=STEP_BOUND)

        # guarantee: X7
        assert end == perennial.Completed(expected_recorded(claim_id)), end
        await inv.check_workflow_end(app, root, perennial.RunEndKind.COMPLETED, end)
        inv.check_effects_once(scenario.url, {'scan': {claim_id}, 'score': {claim_id}, 'record': {claim_id}})
        inv.check_body_starts(
            scenario.url, {('scan', claim_id): 2, ('score', claim_id): 1, ('record', claim_id): 1}
        )
        inv.check_tokens_grow(scenario.url, 'scan')
        scan_attempts = await inv.attempts(app, scan_run)
        # guarantee: C16
        assert len(scan_attempts) == 2, scan_attempts
        lost = scan_attempts[0]
        # guarantee: R31p
        assert isinstance(lost, perennial.AttemptEnded) and isinstance(lost.end, perennial.AttemptEndedByEngine), lost
        # guarantee: D60p
        assert lost.end.code is perennial.BuiltInCode.ATTEMPT_CRASHED_ITS_CHILD_PROCESS, lost
        # guarantee: R14
        assert lost.worker == worker_id, f'the loss is on {lost.worker}, the worker is {worker_id}'
        # guarantee: RR4
        assert len(await inv.attempts(app, score_run)) == 1, 'the thread step of the neighbour mode lost an attempt'
        events = await inv.history(app, root)
        # guarantee: RR5
        assert lost_wake_up_codes(events) == [], f'a wake-up of intake was lost: {lost_wake_up_codes(events)}'
        await inv.check_no_stuck_run(app)


async def stop_run_while_thread_body_runs(
    scenario: Scenario, app: perennial.AsyncPerennial, root: perennial.AnyWorkflowRunRef, key: str, *, by_cancel: bool,
    finished: tuple[tuple[str, str], ...], thread_run: perennial.AnyTaskRunRef, thread_gate: str, thread_effect: str,
) -> tuple[datetime, inv.WorkflowWaitOutcome]:
    """The common path of the cancel event and the deadline event: each `(gate, effect)` of `finished` opens and its
    effect is applied, then the run is stopped (an operator cancel, or its own deadline, which the caller gave at the
    start) while the thread body stands at `thread_gate`. The run is then ending and has not ended, and the stop
    request reached `thread_run`; then the gate opens. Gives the time of the ENDING state change and the end of the run.

    The next wake-up of the run writes the stop request, after the command wrote ENDING. A body that returns between the
    two completes its step."""
    for gate, effect in finished:
        ledger.open_gate(scenario.url, gate)
        await wait_effect(scenario.url, effect, key)
    if by_cancel:
        cancelled = await app.cancel(
            root, running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS, reason='operator stops the run'
        )
        assert isinstance(cancelled, perennial.Applied), cancelled
        cause = perennial.StateChangeCause.ENDING_BY_OPERATOR_CANCEL
    else:
        cause = perennial.StateChangeCause.ENDING_BY_DEADLINE
    ending_at = await wait_state_change(app, root, perennial.WorkflowRunStateCode.ENDING, cause)
    stopping = await task_status_within(app, thread_run, perennial.TaskRunStateCode.CANCELLING, bound=STEP_BOUND)
    assert isinstance(stopping, perennial.TaskRunOpen), stopping
    assert stopping.code is perennial.TaskRunStateCode.CANCELLING, stopping
    await wait_not_ended(app, root)
    assert thread_effect not in {e.effect for e in ledger.effects(scenario.url)}, (
        'the thread body ended before its gate opened'
    )
    ledger.open_gate(scenario.url, thread_gate)
    return ending_at, await app.wait(root, max_wait=STEP_BOUND)


async def check_thread_step_ended_between(
    app: perennial.AsyncPerennial, scenario: Scenario, root: perennial.AnyWorkflowRunRef, thread_run: perennial.AnyTaskRunRef, effect: str, key: str, ending_at: datetime
) -> None:
    """history_matches_effects: the thread body applied its effect `effect` of `key` after the run began to end; its
    attempt ended after that and before the run's end event; the step ended cancelled."""
    events = await inv.history(app, root)
    ended_at = end_event_time(events)
    applied_at = effect_time(scenario.url, effect, key)
    attempts = await inv.attempts(app, thread_run)
    assert len(attempts) == 1, attempts
    attempt_ended_at = attempt_end_time(attempts[0])
    assert ending_at <= applied_at <= attempt_ended_at <= ended_at, (
        f'order broken: ending {ending_at}, effect {applied_at}, attempt end {attempt_ended_at}, run end {ended_at}'
    )
    outcome = await app.wait(thread_run, max_wait=timedelta(0))
    assert isinstance(outcome, perennial.NotCompleted) and isinstance(outcome.reason, perennial.Cancelled), outcome
    # guarantee: R32p
    assert outcome.reason.code is perennial.CancelCause.CANCELLED_BY_WORKFLOW_ENDING, outcome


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
        root, _scan_run, score_run = await claim_at_its_gates(scenario, app, worker.pid, claim_id)
        ending_at, end = await stop_run_while_thread_body_runs(
            scenario, app, root, claim_id, by_cancel=True, finished=((SCAN_GATE, 'scan'),), thread_run=score_run,
            thread_gate=SCORE_GATE, thread_effect='score',
        )

        def cancelled_by_operator(waited: object) -> bool:  # SAFETY: the outcome of `app.wait`, of the kind of the run; the function narrows it by `isinstance`
            return (
                isinstance(waited, perennial.NotCompleted) and isinstance(waited.reason, perennial.Cancelled)
                and waited.reason.code is perennial.CancelCause.CANCELLED_BY_OPERATOR
            )

        await inv.check_end_reads(app, root, perennial.RunEndKind.CANCELLED, cancelled_by_operator, subject=str(root.id))
        assert cancelled_by_operator(end), end
        await check_thread_step_ended_between(app, scenario, root, score_run, 'score', claim_id, ending_at)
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
        root, _scan_run, score_run = await claim_at_its_gates(
            scenario, app, worker.pid, claim_id, deadline=CLAIM_DEADLINE
        )
        ending_at, end = await stop_run_while_thread_body_runs(
            scenario, app, root, claim_id, by_cancel=False, finished=((SCAN_GATE, 'scan'),), thread_run=score_run,
            thread_gate=SCORE_GATE, thread_effect='score',
        )

        def deadline_passed(waited: object) -> bool:  # SAFETY: the outcome of `app.wait`, of the kind of the run; the function narrows it by `isinstance`
            return (
                isinstance(waited, perennial.NotCompleted) and isinstance(waited.reason, perennial.DeadlinePassed)
                and waited.reason.code is perennial.DeadlineCause.WORKFLOW_RUN_DEADLINE_PASSED
            )

        await inv.check_end_reads(app, root, perennial.RunEndKind.DEADLINE_PASSED, deadline_passed, subject=str(root.id))
        assert deadline_passed(end), end
        await check_thread_step_ended_between(app, scenario, root, score_run, 'score', claim_id, ending_at)
        inv.check_effects_once(scenario.url, {'scan': {claim_id}, 'score': {claim_id}})
        inv.check_body_starts(scenario.url, {('scan', claim_id): 1, ('score', claim_id): 1})
        await inv.check_no_stuck_run(app)


@dataclass(frozen=True)
class BlockedLoopRun:
    """What the blocked-loop event of MIX-01 left behind, read after every run ended."""

    culprit_first_attempt: perennial.AttemptEnded
    neighbour_first_attempt: perennial.AttemptEnded
    wake_up_losses: list[perennial.WakeUpEndCode]


async def run_blocked_loop_event(scenario: Scenario, claim_id: str) -> BlockedLoopRun:
    """The blocked-loop event: the step `record` of intake holds its seat in the shared child at a gate (a neighbour
    that cannot leave); the culprit then blocks that child's loop. Checks everything that holds whether or not Perennial
    names the culprit, and gives the rest."""
    prog = claims.program()
    worker = scenario.workers.start(CLAIMS_LOCATOR, name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)
        root, scan_run, score_run = await claim_at_its_gates(scenario, app, worker.pid, claim_id, hold_record=True)
        ledger.open_gate(scenario.url, SCAN_GATE)
        ledger.open_gate(scenario.url, SCORE_GATE)
        await wait_body_starts(scenario.url, 'record', claim_id, 1)
        record_run = await task_step_run(app, root, RECORD_STEP, prog.record)
        culprit = await send_task(app, prog.blocker, claims.BlockIn(claim_id=claim_id, seconds=BLOCK_SECONDS))
        await wait_body_starts(scenario.url, 'block', claim_id, 1)
        await wait_body_starts(scenario.url, 'record', claim_id, 2)  # the neighbour was lost, its retry stands at the gate
        ledger.open_gate(scenario.url, RECORD_GATE)
        end = await app.wait(root, max_wait=LOOP_BLOCK_BOUND)
        culprit_end = await app.wait(culprit, max_wait=LOOP_BLOCK_BOUND)

        assert end == perennial.Completed(expected_recorded(claim_id)), end
        await inv.check_workflow_end(app, root, perennial.RunEndKind.COMPLETED, end)
        assert culprit_end == perennial.Completed(claims.Blocked(claim_id=claim_id)), culprit_end
        culprit_attempts = await inv.attempts(app, culprit)
        record_attempts = await inv.attempts(app, record_run)
        for name, attempts in (('culprit', culprit_attempts), ('record', record_attempts)):
            assert len(attempts) == 2, f'{name}: {attempts}'
            assert isinstance(attempts[0], perennial.AttemptEnded), attempts[0]
            assert isinstance(attempts[1], perennial.AttemptEnded), attempts[1]
            assert isinstance(attempts[1].end, perennial.AttemptCompleted), attempts[1]
        inv.check_effects_once(
            scenario.url,
            {'scan': {claim_id}, 'score': {claim_id}, 'record': {claim_id}, 'block': {claim_id}},
        )
        inv.check_body_starts(
            scenario.url,
            {('scan', claim_id): 1, ('score', claim_id): 1, ('record', claim_id): 2, ('block', claim_id): 2},
        )
        inv.check_tokens_grow(scenario.url, 'record')
        inv.check_tokens_grow(scenario.url, 'block')
        for name, run in (('scan', scan_run), ('score', score_run)):
            assert len(await inv.attempts(app, run)) == 1, f'{name} of another mode lost an attempt'
        await inv.check_no_stuck_run(app)
        assert isinstance(culprit_attempts[0], perennial.AttemptEnded) and isinstance(record_attempts[0], perennial.AttemptEnded)
        return BlockedLoopRun(
            culprit_first_attempt=culprit_attempts[0], neighbour_first_attempt=record_attempts[0],
            wake_up_losses=lost_wake_up_codes(await inv.history(app, root)),
        )


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_mix_01_a_blocked_shared_loop_costs_only_its_own_child_and_intake_completes(scenario: Scenario) -> None:
    found = await run_blocked_loop_event(scenario, 'claim-b')
    culprit_end = found.culprit_first_attempt.end
    assert isinstance(culprit_end, perennial.AttemptEndedByEngine), found.culprit_first_attempt
    assert culprit_end.code is perennial.BuiltInCode.TASK_BLOCKED_EVENT_LOOP, culprit_end
    neighbour_end = found.neighbour_first_attempt.end
    assert isinstance(neighbour_end, perennial.AttemptEndedByEngine), found.neighbour_first_attempt
    assert neighbour_end.code is perennial.BuiltInCode.NEIGHBOUR_BLOCKED_LOOP, neighbour_end
    # Whether the wake-up of intake was handed to that child before the worker saw the block depends on timing: if it
    # was, it was lost as a neighbour, once, and the run went on.
    assert set(found.wake_up_losses) <= {perennial.WakeUpEndCode.KILLED_AS_NEIGHBOUR_OF_BLOCKED_LOOP}, found.wake_up_losses
    assert len(found.wake_up_losses) <= 1, found.wake_up_losses


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_mix_01_a_blocked_shared_loop_names_the_culprit_and_the_neighbour(scenario: Scenario) -> None:
    found = await run_blocked_loop_event(scenario, 'claim-n')
    culprit_end = found.culprit_first_attempt.end
    assert isinstance(culprit_end, perennial.AttemptEndedByEngine), found.culprit_first_attempt
    assert culprit_end.code is perennial.BuiltInCode.TASK_BLOCKED_EVENT_LOOP, found.culprit_first_attempt
    neighbour_end = found.neighbour_first_attempt.end
    assert isinstance(neighbour_end, perennial.AttemptEndedByEngine), found.neighbour_first_attempt
    assert neighbour_end.code is perennial.BuiltInCode.NEIGHBOUR_BLOCKED_LOOP, found.neighbour_first_attempt


# --- MIX-02: the nightly ledger graph across the three seat kinds

BOOKS_LOCATOR: Final = 'tests.e2e.scenarios.programs.books:app'
BOOKS_DEADLINE: Final = timedelta(seconds=6)
"""The deadline of the deadline event of MIX-02: the nodes start together, so it passes while `load` stands at its gate."""
BOOKS_NODES: Final = ('extract', 'transform', 'load')


def expected_closed(period: str) -> books.Closed:
    """The specification of `close_books`: the rows that `extract` read, less the rows that `transform` dropped, each
    loaded once."""
    return books.Closed(period=period, rows_kept=(books.ROWS_EXTRACTED - books.ROWS_DROPPED) * books.ROWS_LOADED_PER_ROW)


def all_books_effects(period: str) -> dict[str, set[str]]:
    return {name: {period} for name in (*BOOKS_NODES, 'reconcile')}


async def books_node_runs(app: perennial.AsyncPerennial, root: Any) -> dict[str, Any]:  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
    """The task run of each of the three nodes that start together, once each has made its run."""
    prog = books.program()
    tasks = {'extract': prog.extract_ledger, 'transform': prog.transform_entries, 'load': prog.load_warehouse}
    runs: dict[str, Any] = {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
    for node, task in tasks.items():
        run_id = await wait_until(
            lambda node=node, task=task: inv.step_run_id(app, root, node, task), bound=STEP_BOUND, what=f'node {node}'
        )
        runs[node] = task.ref(run_id)
    return runs


# SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
async def books_at_their_gates(
    scenario: Scenario, app: perennial.AsyncPerennial, period: str, *, block_seconds: float = 0.0, **options: Any
) -> tuple[perennial.AnyWorkflowRunRef, dict[str, Any]]:
    """Start `close_books`; wait until its three nodes made their runs and their bodies started. Gives the run and the
    node runs."""
    prog = books.program()
    root = await start_run(
        app, prog.close_books, books.Books(period=period, block_seconds=block_seconds), **options
    )
    runs = await books_node_runs(app, root)
    for node in BOOKS_NODES:
        await wait_body_starts(scenario.url, node, period, 1)
    return root, runs


async def check_unstarted_reconcile(app: perennial.AsyncPerennial, scenario: Scenario, root: perennial.AnyWorkflowRunRef, period: str) -> None:
    """The node `reconcile` of a run that ended before its three nodes: SKIPPED, no run, no body start."""
    skipped = [s for s in await inv.steps(app, root) if getattr(s, 'node', None) == 'reconcile']
    assert len(skipped) == 1 and isinstance(skipped[0], perennial.StepSkipped), skipped
    assert all(s.key != period for s in ledger.body_starts(scenario.url, 'reconcile')), 'reconcile ran'


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_mix_02_the_ledger_graph_with_nodes_on_three_seat_kinds_survives_a_worker_kill(scenario: Scenario) -> None:
    prog = books.program()
    period = '2026-11'
    first = scenario.workers.start(BOOKS_LOCATOR, name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        killed = await live_worker_id(app, first.pid)
        root, runs = await books_at_their_gates(scenario, app, period)
        first.kill_tree()
        second = scenario.workers.start(BOOKS_LOCATOR, name='w2')
        await live_worker_id(app, second.pid)
        for gate in (books.EXTRACT_GATE, books.TRANSFORM_GATE, books.LOAD_GATE):
            ledger.open_gate(scenario.url, gate)
        end = await app.wait(root, max_wait=RECOVERY_BOUND)

        # guarantee: X1
        assert end == perennial.Completed(expected_closed(period)), end
        await inv.check_workflow_end(app, root, perennial.RunEndKind.COMPLETED, end)
        inv.check_effects_once(scenario.url, all_books_effects(period))
        inv.check_body_starts(
            scenario.url, {(node, period): 2 for node in BOOKS_NODES} | {('reconcile', period): 1}
        )
        for node, run in runs.items():
            lost = inv.check_lost_then_retried(await inv.attempts(app, run), worker=killed, subject=node)
            # guarantee: X5
            assert lost == 1, f'{node} stood at its gate at the kill and lost {lost} attempts'
            inv.check_tokens_grow(scenario.url, node)
        await inv.check_lost_wake_ups(app, root, killed, require_loss=False)
        await inv.check_no_stuck_run(app)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_mix_02_the_kill_of_the_shared_async_child_costs_only_its_node(scenario: Scenario) -> None:
    prog = books.program()
    period = '2026-10'
    worker = scenario.workers.start(BOOKS_LOCATOR, name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        worker_id = await live_worker_id(app, worker.pid)
        root, runs = await books_at_their_gates(scenario, app, period)
        pids = {node: start_pid(scenario.url, node, period, 1) for node in BOOKS_NODES}
        # guarantee: X7
        assert len(set(pids.values())) == len(pids), f'two nodes ran in one process: {pids}'
        kill_child(worker, pids['transform'])
        await wait_body_starts(scenario.url, 'transform', period, 2)  # the retry stands at the gate
        for gate in (books.EXTRACT_GATE, books.TRANSFORM_GATE, books.LOAD_GATE):
            ledger.open_gate(scenario.url, gate)
        end = await app.wait(root, max_wait=STEP_BOUND)

        # guarantee: G4
        assert end == perennial.Completed(expected_closed(period)), end
        await inv.check_workflow_end(app, root, perennial.RunEndKind.COMPLETED, end)
        inv.check_effects_once(scenario.url, all_books_effects(period))
        inv.check_body_starts(
            scenario.url,
            {('extract', period): 1, ('transform', period): 2, ('load', period): 1, ('reconcile', period): 1},
        )
        inv.check_tokens_grow(scenario.url, 'transform')
        attempts = await inv.attempts(app, runs['transform'])
        # guarantee: G9
        assert len(attempts) == 2, attempts
        lost = attempts[0]
        # guarantee: C16
        assert isinstance(lost, perennial.AttemptEnded) and isinstance(lost.end, perennial.AttemptEndedByEngine), lost
        # guarantee: R14
        assert lost.end.code in SHARED_CHILD_DEATH_CODES, lost
        # guarantee: RR4
        assert lost.worker == worker_id
        for node in ('extract', 'load'):
            assert len(await inv.attempts(app, runs[node])) == 1, f'{node} of another mode lost an attempt'
        assert lost_wake_up_codes(await inv.history(app, root)) == [], 'a wake-up of the graph was lost'
        await inv.check_no_stuck_run(app)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_mix_02_a_cancel_while_the_thread_node_runs_ends_the_graph_after_the_thread_body_returns(
    scenario: Scenario,
) -> None:
    prog = books.program()
    period = '2026-09-x'
    worker = scenario.workers.start(BOOKS_LOCATOR, name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)
        root, runs = await books_at_their_gates(scenario, app, period)
        ending_at, end = await stop_run_while_thread_body_runs(
            scenario, app, root, period, by_cancel=True,
            finished=((books.EXTRACT_GATE, 'extract'), (books.TRANSFORM_GATE, 'transform')),
            thread_run=runs['load'], thread_gate=books.LOAD_GATE, thread_effect='load',
        )

        def cancelled_by_operator(waited: object) -> bool:  # SAFETY: the outcome of `app.wait`, of the kind of the run; the function narrows it by `isinstance`
            return (
                isinstance(waited, perennial.NotCompleted) and isinstance(waited.reason, perennial.Cancelled)
                and waited.reason.code is perennial.CancelCause.CANCELLED_BY_OPERATOR
            )

        await inv.check_end_reads(app, root, perennial.RunEndKind.CANCELLED, cancelled_by_operator, subject=str(root.id))
        assert cancelled_by_operator(end), end
        await check_thread_step_ended_between(app, scenario, root, runs['load'], 'load', period, ending_at)
        await check_unstarted_reconcile(app, scenario, root, period)
        inv.check_effects_once(scenario.url, {name: {period} for name in BOOKS_NODES})
        inv.check_body_starts(scenario.url, {(node, period): 1 for node in BOOKS_NODES})
        await inv.check_no_stuck_run(app)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_mix_02_a_deadline_while_the_thread_node_runs_ends_the_graph_after_the_thread_body_returns(
    scenario: Scenario,
) -> None:
    prog = books.program()
    period = '2026-09-d'
    worker = scenario.workers.start(BOOKS_LOCATOR, name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)
        root, runs = await books_at_their_gates(scenario, app, period, deadline=BOOKS_DEADLINE)
        ending_at, end = await stop_run_while_thread_body_runs(
            scenario, app, root, period, by_cancel=False,
            finished=((books.EXTRACT_GATE, 'extract'), (books.TRANSFORM_GATE, 'transform')),
            thread_run=runs['load'], thread_gate=books.LOAD_GATE, thread_effect='load',
        )

        def deadline_passed(waited: object) -> bool:  # SAFETY: the outcome of `app.wait`, of the kind of the run; the function narrows it by `isinstance`
            return (
                isinstance(waited, perennial.NotCompleted) and isinstance(waited.reason, perennial.DeadlinePassed)
                and waited.reason.code is perennial.DeadlineCause.WORKFLOW_RUN_DEADLINE_PASSED
            )

        await inv.check_end_reads(app, root, perennial.RunEndKind.DEADLINE_PASSED, deadline_passed, subject=str(root.id))
        assert deadline_passed(end), end
        await check_thread_step_ended_between(app, scenario, root, runs['load'], 'load', period, ending_at)
        await check_unstarted_reconcile(app, scenario, root, period)
        inv.check_effects_once(scenario.url, {name: {period} for name in BOOKS_NODES})
        inv.check_body_starts(scenario.url, {(node, period): 1 for node in BOOKS_NODES})
        await inv.check_no_stuck_run(app)


@dataclass(frozen=True)
class BlockedBooksRun:
    """What the blocked-loop event of MIX-02 left behind, read after the run ended."""

    culprit_first_attempt: perennial.AttemptEnded


async def run_blocked_books_event(scenario: Scenario, period: str) -> BlockedBooksRun:
    """The blocked-loop event: the first attempt of `transform` blocks the shared loop while `extract` and `load` wait
    at their gates and the graph's wake-ups wait. Checks what holds whether or not Perennial names the culprit."""
    prog = books.program()
    worker = scenario.workers.start(BOOKS_LOCATOR, name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)
        root = await start_run(
            app, prog.close_books, books.Books(period=period, block_seconds=BLOCK_SECONDS)
        )
        runs = await books_node_runs(app, root)
        for node in BOOKS_NODES:
            await wait_body_starts(scenario.url, node, period, 1)
        for gate in (books.EXTRACT_GATE, books.TRANSFORM_GATE, books.LOAD_GATE):
            ledger.open_gate(scenario.url, gate)
        end = await app.wait(root, max_wait=LOOP_BLOCK_BOUND)

        assert end == perennial.Completed(expected_closed(period)), end
        await inv.check_workflow_end(app, root, perennial.RunEndKind.COMPLETED, end)
        inv.check_effects_once(scenario.url, all_books_effects(period))
        inv.check_body_starts(
            scenario.url,
            {('extract', period): 1, ('transform', period): 2, ('load', period): 1, ('reconcile', period): 1},
        )
        inv.check_tokens_grow(scenario.url, 'transform')
        attempts = await inv.attempts(app, runs['transform'])
        assert len(attempts) == 2, attempts
        assert isinstance(attempts[0], perennial.AttemptEnded) and isinstance(attempts[1], perennial.AttemptEnded)
        assert isinstance(attempts[1].end, perennial.AttemptCompleted), attempts[1]
        for node in ('extract', 'load'):
            assert len(await inv.attempts(app, runs[node])) == 1, f'{node} of another mode lost an attempt'
        transform_starts = [s for s in ledger.body_starts(scenario.url, 'transform') if s.key == period]
        assert len(transform_starts) == 2, transform_starts
        await wait_child_modes(
            app, worker.pid, {transform_starts[-1].pid}, perennial.ExecutionKind.ISOLATED,
            what='MIX-02: the transform retry runs on an isolated seat',
        )
        assert lost_wake_up_codes(await inv.history(app, root)) == [], 'a wake-up of the graph was lost'
        await inv.check_no_stuck_run(app)
        return BlockedBooksRun(culprit_first_attempt=attempts[0])


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_mix_02_a_blocked_shared_loop_costs_only_the_node_that_blocks_it(scenario: Scenario) -> None:
    found = await run_blocked_books_event(scenario, '2026-08')
    end = found.culprit_first_attempt.end
    assert isinstance(end, perennial.AttemptEndedByEngine), found.culprit_first_attempt
    assert end.code is perennial.BuiltInCode.TASK_BLOCKED_EVENT_LOOP, found.culprit_first_attempt


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_mix_02_a_blocked_shared_loop_names_the_node_that_blocked_it(scenario: Scenario) -> None:
    found = await run_blocked_books_event(scenario, '2026-07')
    end = found.culprit_first_attempt.end
    assert isinstance(end, perennial.AttemptEndedByEngine), found.culprit_first_attempt
    assert end.code is perennial.BuiltInCode.TASK_BLOCKED_EVENT_LOOP, found.culprit_first_attempt


# --- MIX-03: a dispatch across the three seat kinds under stops

STOPS_LOCATOR: Final = 'tests.e2e.scenarios.programs.stops:app'
DISPATCH_DEADLINE: Final = timedelta(seconds=6)
"""The deadline of the deadline event of MIX-03: the inline step of `fulfil` holds its thread wake-up at a gate, so
the deadline passes while that wake-up runs."""
DISPATCH_ITEMS: Final = ('a', 'b')


def expected_report(dispatch_id: str) -> stops.Report:
    """The specification of `dispatch`: the order is approved and shipped."""
    return stops.Report(dispatch_id=dispatch_id, shipped=True)


def expected_stops_effects(dispatch_id: str) -> dict[str, set[str]]:
    return {
        'quote': {dispatch_id}, 'pack': {f'{dispatch_id}:{item}' for item in DISPATCH_ITEMS}, 'seal': {dispatch_id},
        'ship': {dispatch_id}, 'summary': {dispatch_id},
    }


async def dispatch_at_the_quote(
    scenario: Scenario, app: perennial.AsyncPerennial, dispatch_id: str, *, hold_seal: bool = False, **options: Any
) -> tuple[perennial.AnyWorkflowRunRef, perennial.AnyDurableRunRef]:
    """Start `dispatch`; wait until `fulfil` runs its inline step (its thread wake-up stands at the quote gate). Gives
    the graph run and the durable run."""
    prog = stops.program()
    root = await start_run(app, prog.dispatch, stops.Dispatch(dispatch_id=dispatch_id, items=DISPATCH_ITEMS, hold_seal=hold_seal), **options
    )

    async def read() -> perennial.WorkflowRunId | None:
        return await inv.step_run_id(app, root, 'order', prog.fulfil)

    order = prog.fulfil.ref(await wait_until(read, bound=STEP_BOUND, what='the run of node order'))
    await wait_body_starts(scenario.url, 'quote', dispatch_id, 1)
    return root, order


async def wait_for_approval(app: perennial.AsyncPerennial, order: perennial.AnyDurableRunRef) -> None:
    """Wait until `fulfil` waits for its approval (its WAIT_FOR_FIRST step is open)."""

    async def read() -> bool | None:
        for step in await inv.steps(app, order):
            if isinstance(step, perennial.StepOpen) and step.kind is perennial.StepKind.WAIT_FOR_FIRST:
                return True
        return None

    await wait_until(read, bound=STEP_BOUND, what='fulfil waiting for its approval')


async def approve(app: perennial.AsyncPerennial, order: perennial.AnyDurableRunRef, dispatch_id: str) -> None:
    sent = await app.signal(order, stops.Approved(approver=stops.APPROVER), match_key=dispatch_id)
    assert isinstance(sent, perennial.Signaled), f'signal to {dispatch_id}: {sent}'


async def pack_runs(
    app: perennial.AsyncPerennial, order: perennial.AnyDurableRunRef
) -> tuple[perennial.AnyGraphRunRef, dict[str, perennial.TaskRunRef[stops.PackItemIn, stops.PackedItem, None]]]:
    """The child graph of `fulfil` (step 2) and the task run of each pack node, once they exist."""
    prog = stops.program()

    async def read_graph() -> perennial.WorkflowRunId | None:
        return await inv.step_run_id(app, order, 2, prog.pack_order)

    graph = prog.pack_order.ref(await wait_until(read_graph, bound=STEP_BOUND, what='the child graph pack_order'))
    runs: dict[str, perennial.TaskRunRef[stops.PackItemIn, stops.PackedItem, None]] = {}
    for item in DISPATCH_ITEMS:

        async def read_pack(item: str = item) -> perennial.TaskRunId | None:
            return await inv.step_run_id(app, graph, f'pack_{item}', prog.pack_item)

        runs[item] = prog.pack_item.ref(await wait_until(read_pack, bound=STEP_BOUND, what=f'node pack_{item}'))
    return graph, runs


async def check_completed_dispatch(
    app: perennial.AsyncPerennial, scenario: Scenario, root: perennial.AnyWorkflowRunRef, order: perennial.AnyDurableRunRef, dispatch_id: str, end: object  # SAFETY: the outcome of app.wait for the root graph run, of a workflow run outcome kind
) -> perennial.AnyGraphRunRef:
    """outcome_everywhere, signals_once and lineage for a dispatch that completed. Gives the child graph run."""
    prog = stops.program()
    assert end == perennial.Completed(expected_report(dispatch_id)), end
    await inv.check_workflow_end(app, root, perennial.RunEndKind.COMPLETED, end)
    shipment = perennial.Completed(stops.Shipment(order_id=dispatch_id, approver=stops.APPROVER))
    await inv.check_workflow_end(app, order, perennial.RunEndKind.COMPLETED, shipment)
    node = await app.step(root, 'order', prog.fulfil)  # pyright: ignore[reportCallIssue, reportArgumentType]  # SAFETY: `root` is the dispatch graph run and `order` is its child step of `fulfil`; the overload returns the graph node state, which carries facts and an outcome
    assert isinstance(node, perennial.Found) and node.value.outcome == shipment, node
    graph, _runs = await pack_runs(app, order)
    packed = perennial.Completed(stops.Packed(order_id=dispatch_id, items=DISPATCH_ITEMS))
    await inv.check_workflow_end(app, graph, perennial.RunEndKind.COMPLETED, packed)
    await inv.check_signals_once(app, order, [(perennial.SignalDelivery.DELIVERED, inv.SignalResolution.CONSUMED)])
    await inv.check_origin(app, order, perennial.SentByRun(run_id=root.id, step=node.value.facts.number))
    await inv.check_no_stuck_run(app)
    return graph


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_mix_03_the_kill_of_an_isolated_pack_child_leaves_the_thread_durable_waiting_on_its_child_graph(
    scenario: Scenario,
) -> None:
    prog = stops.program()
    dispatch_id = 'd-kill'
    worker = scenario.workers.start(STOPS_LOCATOR, name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        worker_id = await live_worker_id(app, worker.pid)
        root, order = await dispatch_at_the_quote(scenario, app, dispatch_id)
        ledger.open_gate(scenario.url, stops.QUOTE_GATE)
        for item in DISPATCH_ITEMS:
            await wait_body_starts(scenario.url, 'pack', f'{dispatch_id}:{item}', 1)
        victim = start_pid(scenario.url, 'pack', f'{dispatch_id}:a', 1)
        other = start_pid(scenario.url, 'pack', f'{dispatch_id}:b', 1)
        # guarantee: X1
        assert victim != other, 'two isolated pack bodies ran in one process'
        kill_child(worker, victim)
        await wait_body_starts(scenario.url, 'pack', f'{dispatch_id}:a', 2)  # the retry stands at the gate
        ledger.open_gate(scenario.url, stops.PACK_GATE)
        await wait_for_approval(app, order)
        await approve(app, order, dispatch_id)
        end = await app.wait(root, max_wait=STEP_BOUND)

        graph, runs = await pack_runs(app, order)
        _ = graph
        await check_completed_dispatch(app, scenario, root, order, dispatch_id, end)
        inv.check_effects_once(scenario.url, expected_stops_effects(dispatch_id))
        inv.check_body_starts(
            scenario.url,
            {
                ('quote', dispatch_id): 1, ('pack', f'{dispatch_id}:a'): 2, ('pack', f'{dispatch_id}:b'): 1,
                ('seal', dispatch_id): 1, ('ship', dispatch_id): 1, ('summary', dispatch_id): 1,
            },
        )
        attempts = await inv.attempts(app, runs['a'])
        # guarantee: X7
        assert len(attempts) == 2, attempts
        lost = attempts[0]
        # guarantee: W3
        assert isinstance(lost, perennial.AttemptEnded) and isinstance(lost.end, perennial.AttemptEndedByEngine), lost
        # guarantee: R32p
        assert lost.end.code is perennial.BuiltInCode.ATTEMPT_CRASHED_ITS_CHILD_PROCESS, lost
        # guarantee: C16
        assert lost.worker == worker_id
        # guarantee: D60p
        assert len(await inv.attempts(app, runs['b'])) == 1, 'the other pack lost an attempt'
        for run in (root, order, graph):
            # guarantee: RR4
            assert lost_wake_up_codes(await inv.history(app, run)) == [], f'a wake-up of {run.id} was lost'


def cascade_cancel_accepted(url: str, workflow_run_id: uuid.UUID) -> bool:
    """Whether the cancel command of a parent's ending cascade is in the run's inbox now."""
    with psycopg.connect(url, autocommit=True) as connection:
        row = connection.execute(
            'SELECT EXISTS (SELECT 1 FROM perennial.perennial_workflow_run_inbox '
            'WHERE workflow_run_id = %s AND kind = 4 AND command = 3)',
            (workflow_run_id,),
        ).fetchone()
    assert row is not None, f'no inbox read for workflow run {workflow_run_id}'
    return bool(row[0])


async def stop_dispatch_while_thread_wake_up_runs(
    scenario: Scenario, app: perennial.AsyncPerennial, root: perennial.AnyWorkflowRunRef, order: perennial.AnyDurableRunRef, dispatch_id: str, *, by_cancel: bool
) -> tuple[datetime, inv.WorkflowWaitOutcome, inv.WorkflowWaitOutcome]:
    """The cancel event and the deadline event: the root is stopped while the thread wake-up of `fulfil` runs its
    inline step. The root is then ending; neither run has ended (the wake-up is not interrupted); the root's ending
    drain delivers its cancel cascade into `fulfil`'s inbox; then the quote gate opens. Gives the time of the ENDING
    state change of the root and the end that the root and `fulfil` read."""
    if by_cancel:
        cancelled = await app.cancel(
            root, running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS, reason='operator stops the dispatch'
        )
        assert isinstance(cancelled, perennial.Applied), cancelled
        root_cause = perennial.StateChangeCause.ENDING_BY_OPERATOR_CANCEL
    else:
        root_cause = perennial.StateChangeCause.ENDING_BY_DEADLINE
    root_ending_at = await wait_state_change(app, root, perennial.WorkflowRunStateCode.ENDING, root_cause)
    await wait_not_ended(app, root)
    await wait_not_ended(app, order)
    assert 'quote' not in {e.effect for e in ledger.effects(scenario.url)}, 'the inline step ended before its gate opened'

    # A parent's cancel cascade runs in the root's ending drain after the root is ENDING: it is not atomic with the
    # root's cancel (an accepted window-end race). Wait for the cascade cancel to be in fulfil's inbox - the stop
    # of fulfil accepted - before opening its gate, so the next recorded call of fulfil is checked against an
    # accepted stop, not against when the root happened to enter ENDING.
    async def stop_accepted() -> bool | None:
        accepted = await asyncio.to_thread(cascade_cancel_accepted, scenario.url, uuid_of(order))
        return True if accepted else None

    await wait_until(stop_accepted, bound=STEP_BOUND, what='the cascade cancel accepted in fulfil inbox')
    ledger.open_gate(scenario.url, stops.QUOTE_GATE)
    root_end = await app.wait(root, max_wait=STEP_BOUND)
    order_end = await app.wait(order, max_wait=STEP_BOUND)
    return root_ending_at, root_end, order_end


async def check_stopped_dispatch(
    app: perennial.AsyncPerennial, scenario: Scenario, root: perennial.AnyWorkflowRunRef, order: perennial.AnyDurableRunRef, dispatch_id: str,
    root_end_kind: perennial.RunEndKind, root_matches: Callable[[object], bool], root_ending_at: datetime, root_end: inv.WorkflowWaitOutcome, order_end: inv.WorkflowWaitOutcome,
) -> None:
    """The checks that the cancel event and the deadline event share: the inline step ran once and was not
    interrupted (its wake-up ended after it); `fulfil` went on no further than its next recorded call (no child, no signal wait,
    no seal, no ship, no report) and its last wake-up ended its run."""

    def cancelled_by_parent(waited: object) -> bool:  # SAFETY: the outcome of `app.wait`, of the kind of the run; the function narrows it by `isinstance`
        return (
            isinstance(waited, perennial.NotCompleted) and isinstance(waited.reason, perennial.Cancelled)
            and waited.reason.code is perennial.CancelCause.CANCELLED_BY_PARENT
        )

    assert root_matches(root_end), root_end
    assert cancelled_by_parent(order_end), order_end
    await inv.check_end_reads(app, root, root_end_kind, root_matches, subject=str(root.id))
    await inv.check_end_reads(app, order, perennial.RunEndKind.CANCELLED, cancelled_by_parent, subject=str(order.id))
    order_events = await inv.history(app, order)
    quote_applied_at = effect_time(scenario.url, 'quote', dispatch_id)
    wake_ups = inv.events_of(order_events, perennial.WakeUpEndedEvent)
    assert wake_ups, 'fulfil has no ended wake-up'
    assert wake_ups[0].ended_at >= quote_applied_at, (
        f'the first wake-up of fulfil ended at {wake_ups[0].ended_at}, before its inline step applied its effect '
        f'at {quote_applied_at}: the thread wake-up was interrupted'
    )
    assert wake_ups[-1].ended_how is perennial.WakeUpEndCode.WORKFLOW_RUN_ENDED, wake_ups[-1]
    assert wake_ups[-1].ended_at >= quote_applied_at, (
        f'the last wake-up of fulfil ended at {wake_ups[-1].ended_at}, before its inline step effect at {quote_applied_at}'
    )
    assert root_ending_at <= quote_applied_at <= end_event_time(order_events), (root_ending_at, quote_applied_at)
    steps = await inv.steps(app, order)
    assert {s.kind for s in steps} == {perennial.StepKind.INLINE_TASK}, (
        f'fulfil recorded a call after the stop was accepted (a cancel or a deadline takes effect at its next recorded '
        f'call): {steps}'
    )
    inline_step = steps[0]
    assert isinstance(inline_step, perennial.StepEnded), inline_step
    assert wake_ups[-1].ended_at >= inline_step.recorded_at, (
        f'the last wake-up of fulfil ended at {wake_ups[-1].ended_at}, before its inline step ended at {inline_step.recorded_at}'
    )
    applied = {e.effect for e in ledger.effects(scenario.url)}
    assert applied == {'quote'}, f'effects of a stopped dispatch: {applied}'
    assert not ledger.repeats(scenario.url), 'an effect was applied twice'
    starts = ledger.body_starts(scenario.url)
    assert [s for s in starts if s.body == 'quote'] and len([s for s in starts if s.body == 'quote']) == 1, starts
    assert not [s for s in starts if s.body in {'seal', 'ship', 'summary'}], f'work after the stop: {starts}'
    pack_keys = [s.key for s in starts if s.body == 'pack']
    assert len(pack_keys) == len(set(pack_keys)), f'a cancelled pack body was started twice: {pack_keys}'
    await inv.check_signals_once(app, order, [])
    await inv.check_no_stuck_run(app)


async def run_stopped_dispatch(
    scenario: Scenario, dispatch_id: str, *, by_cancel: bool
) -> list[tuple[datetime, Any]]:
    """The cancel event (`by_cancel`) or the deadline event of MIX-03, with every check that both share. Gives the
    history of the root."""
    prog = stops.program()
    worker = scenario.workers.start(STOPS_LOCATOR, name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)
        options: dict[str, Any] = {} if by_cancel else {'deadline': DISPATCH_DEADLINE}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
        root, order = await dispatch_at_the_quote(scenario, app, dispatch_id, **options)
        root_ending_at, root_end, order_end = await stop_dispatch_while_thread_wake_up_runs(
            scenario, app, root, order, dispatch_id, by_cancel=by_cancel
        )

        def cancelled_by_operator(waited: object) -> bool:  # SAFETY: the outcome of `app.wait`, of the kind of the run; the function narrows it by `isinstance`
            return (
                isinstance(waited, perennial.NotCompleted) and isinstance(waited.reason, perennial.Cancelled)
                and waited.reason.code is perennial.CancelCause.CANCELLED_BY_OPERATOR
            )

        def deadline_passed(waited: object) -> bool:  # SAFETY: the outcome of `app.wait`, of the kind of the run; the function narrows it by `isinstance`
            return (
                isinstance(waited, perennial.NotCompleted) and isinstance(waited.reason, perennial.DeadlinePassed)
                and waited.reason.code is perennial.DeadlineCause.WORKFLOW_RUN_DEADLINE_PASSED
            )

        end_kind = perennial.RunEndKind.CANCELLED if by_cancel else perennial.RunEndKind.DEADLINE_PASSED
        await check_stopped_dispatch(
            app, scenario, root, order, dispatch_id, end_kind, cancelled_by_operator if by_cancel else deadline_passed,
            root_ending_at, root_end, order_end,
        )
        return await inv.history(app, root)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_mix_03_a_cancel_of_the_root_waits_for_the_inline_step_of_the_thread_wake_up(scenario: Scenario) -> None:
    await run_stopped_dispatch(scenario, 'd-cancel', by_cancel=True)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_mix_03_a_deadline_of_the_root_waits_for_the_inline_step_of_the_thread_wake_up(scenario: Scenario) -> None:
    await run_stopped_dispatch(scenario, 'd-deadline', by_cancel=False)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_mix_03_a_run_ending_by_its_deadline_has_no_idle_wake_ups(scenario: Scenario) -> None:
    events = await run_stopped_dispatch(scenario, 'd-idle', by_cancel=False)
    idle = [
        e for e in inv.events_of(events, perennial.WakeUpEndedEvent)
        if e.steps_recorded == 0 and e.ended_how in WAITING_WAKE_UP_ENDS
    ]
    assert idle == [], f'{len(idle)} wake-ups of the root recorded nothing and suspended'


@dataclass(frozen=True)
class BlockedDispatchRun:
    """What the blocked-loop event of MIX-03 left behind, read after the run ended."""

    culprit_first_attempt: perennial.AttemptEnded
    neighbour_first_attempt: perennial.AttemptEnded
    pack_order_wake_up_losses: list[perennial.WakeUpEndCode]


async def run_blocked_dispatch_event(scenario: Scenario, dispatch_id: str) -> BlockedDispatchRun:
    """The blocked-loop event: the step `seal` of the child graph holds its seat in the shared child at a gate; the
    culprit then blocks that child's loop, the loop of the wake-up seat of `pack_order`, while `fulfil` waits on that
    graph. Checks what holds whether or not Perennial names the culprit."""
    prog = stops.program()
    worker = scenario.workers.start(STOPS_LOCATOR, name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)
        root, order = await dispatch_at_the_quote(scenario, app, dispatch_id, hold_seal=True)
        ledger.open_gate(scenario.url, stops.QUOTE_GATE)
        for item in DISPATCH_ITEMS:
            await wait_body_starts(scenario.url, 'pack', f'{dispatch_id}:{item}', 1)
        ledger.open_gate(scenario.url, stops.PACK_GATE)
        await wait_body_starts(scenario.url, 'seal', dispatch_id, 1)  # the neighbour holds its seat in the shared child
        culprit = await send_task(app, prog.blocker, stops.BlockIn(order_id=dispatch_id, seconds=BLOCK_SECONDS))
        await wait_body_starts(scenario.url, 'block', dispatch_id, 1)
        await wait_body_starts(scenario.url, 'seal', dispatch_id, 2)  # the neighbour was lost, its retry stands at the gate
        ledger.open_gate(scenario.url, stops.SEAL_GATE)
        await wait_for_approval(app, order)
        await approve(app, order, dispatch_id)
        end = await app.wait(root, max_wait=LOOP_BLOCK_BOUND)
        culprit_end = await app.wait(culprit, max_wait=LOOP_BLOCK_BOUND)

        graph = await check_completed_dispatch(app, scenario, root, order, dispatch_id, end)
        assert culprit_end == perennial.Completed(stops.Blocked(order_id=dispatch_id)), culprit_end
        _graph, runs = await pack_runs(app, order)
        seal_run = prog.seal_box.ref(await wait_until(
            lambda: inv.step_run_id(app, graph, 'seal', prog.seal_box), bound=STEP_BOUND, what='node seal'
        ))
        inv.check_effects_once(scenario.url, expected_stops_effects(dispatch_id) | {'block': {dispatch_id}})
        inv.check_body_starts(
            scenario.url,
            {
                ('quote', dispatch_id): 1, ('pack', f'{dispatch_id}:a'): 1, ('pack', f'{dispatch_id}:b'): 1,
                ('seal', dispatch_id): 2, ('ship', dispatch_id): 1, ('summary', dispatch_id): 1,
                ('block', dispatch_id): 2,
            },
        )
        for item, run in runs.items():
            assert len(await inv.attempts(app, run)) == 1, f'pack {item} of another mode lost an attempt'
        assert lost_wake_up_codes(await inv.history(app, order)) == [], 'a wake-up of the thread durable was lost'
        assert lost_wake_up_codes(await inv.history(app, root)) == [], 'a wake-up of the graph was lost'
        culprit_attempts = await inv.attempts(app, culprit)
        seal_attempts = await inv.attempts(app, seal_run)
        for name, attempts in (('culprit', culprit_attempts), ('seal', seal_attempts)):
            assert len(attempts) == 2, f'{name}: {attempts}'
            assert isinstance(attempts[0], perennial.AttemptEnded), attempts[0]
            assert isinstance(attempts[1], perennial.AttemptEnded), attempts[1]
            assert isinstance(attempts[1].end, perennial.AttemptCompleted), attempts[1]
        assert isinstance(culprit_attempts[0], perennial.AttemptEnded) and isinstance(seal_attempts[0], perennial.AttemptEnded)
        return BlockedDispatchRun(
            culprit_first_attempt=culprit_attempts[0], neighbour_first_attempt=seal_attempts[0],
            pack_order_wake_up_losses=lost_wake_up_codes(await inv.history(app, graph)),
        )


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_mix_03_a_blocked_shared_loop_costs_only_its_own_child_and_the_thread_durable_goes_on(
    scenario: Scenario,
) -> None:
    found = await run_blocked_dispatch_event(scenario, 'd-block')
    culprit_end = found.culprit_first_attempt.end
    assert isinstance(culprit_end, perennial.AttemptEndedByEngine), found.culprit_first_attempt
    assert culprit_end.code is perennial.BuiltInCode.TASK_BLOCKED_EVENT_LOOP, culprit_end
    neighbour_end = found.neighbour_first_attempt.end
    assert isinstance(neighbour_end, perennial.AttemptEndedByEngine), found.neighbour_first_attempt
    assert neighbour_end.code is perennial.BuiltInCode.NEIGHBOUR_BLOCKED_LOOP, neighbour_end
    # Whether the wake-up of pack_order was in that child when the worker saw the block depends on timing: if it was,
    # it was lost as a neighbour, once, and the child graph went on.
    assert set(found.pack_order_wake_up_losses) <= {perennial.WakeUpEndCode.KILLED_AS_NEIGHBOUR_OF_BLOCKED_LOOP}, found.pack_order_wake_up_losses
    assert len(found.pack_order_wake_up_losses) <= 1, found.pack_order_wake_up_losses


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_mix_03_a_blocked_shared_loop_names_the_culprit_and_the_neighbour(scenario: Scenario) -> None:
    found = await run_blocked_dispatch_event(scenario, 'd-name')
    culprit_end = found.culprit_first_attempt.end
    assert isinstance(culprit_end, perennial.AttemptEndedByEngine), found.culprit_first_attempt
    assert culprit_end.code is perennial.BuiltInCode.TASK_BLOCKED_EVENT_LOOP, found.culprit_first_attempt
    neighbour_end = found.neighbour_first_attempt.end
    assert isinstance(neighbour_end, perennial.AttemptEndedByEngine), found.neighbour_first_attempt
    assert neighbour_end.code is perennial.BuiltInCode.NEIGHBOUR_BLOCKED_LOOP, found.neighbour_first_attempt
