# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario CTL-04: fraud review. Task cancel scopes on task runs that a durable function made (a step, sent tasks and
an end hook run), on each seat kind: refused on a step, refused while running under `ONLY_IF_NOT_RUNNING`, a stop
request that a body sees (`STOP_IF_RUNNING`), a body that ignores it and is killed after its grace or is left alone,
and a hook run cancelled before any worker claims it."""

from __future__ import annotations

import os
import time
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final

import pytest

import horsies
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import open_app, wait_for_workers, wait_until
from tests.e2e.scenarios.helpers_a import check_attempts_match_ledger, check_fresh_app_reads
from tests.e2e.scenarios.helpers_f import STEP_BOUND, child_ref, sent_ref, start_workflow, wait_body_started, wait_end
from tests.e2e.scenarios.programs.common import Mode
from tests.e2e.scenarios.programs.gated import Done, Label
from tests.e2e.scenarios.programs.reviews import ARCHIVE_QUEUE_NAME, KILL_GRACE, Reviewed, program

MODE_PARAMS: Final = [pytest.param(mode, id=mode.value) for mode in Mode]
CASE: Final = 'R1'
OPERATOR_CANCEL: Final = horsies.CancelCause.TASK_RUN_CANCELLED_BY_OPERATOR


def is_operator_cancel(outcome: object) -> bool:  # SAFETY: `outcome` is the outcome of `app.wait`, of any run kind; the function narrows it by `isinstance`
    return (
        isinstance(outcome, horsies.NotCompleted)
        and isinstance(outcome.reason, horsies.Cancelled)
        and outcome.reason.code is OPERATOR_CANCEL
    )


async def wait_cancelled(app: horsies.AsyncHorsies, run: horsies.AnyRunRef, *, subject: str) -> None:
    """The task run ended cancelled by the operator; `app.wait` and `app.state` agree."""
    await wait_end(app, run)
    await inv.check_end_reads(app, run, horsies.RunEndKind.CANCELLED, is_operator_cancel, subject=subject)


async def check_one_cancelled_attempt(app: horsies.AsyncHorsies, run: horsies.AnyTaskRunRef, *, subject: str) -> None:
    """history_matches_effects: one attempt, ended by the operator's cancel."""
    facts = await inv.attempts(app, run)
    # guarantee: C15
    assert len(facts) == 1, f'{subject}: {len(facts)} attempts: {facts}'
    attempt = facts[0]
    # guarantee: C16
    assert isinstance(attempt, horsies.AttemptEnded), f'{subject}: {attempt}'
    # guarantee: C18
    assert isinstance(attempt.end, horsies.AttemptCancelled), f'{subject}: {attempt.end}'
    # guarantee: E8
    assert attempt.end.cause is OPERATOR_CANCEL, f'{subject}: {attempt.end}'


@dataclass(frozen=True)
class _ProcessExists:
    pass


@dataclass(frozen=True)
class _ProcessMissing:
    cause: str


def _probe_process(pid: int) -> _ProcessExists | _ProcessMissing:
    try:
        os.kill(pid, 0)
    except ProcessLookupError as missing:
        return _ProcessMissing(cause=str(missing))
    return _ProcessExists()


def process_alive(pid: int) -> bool:
    return isinstance(_probe_process(pid), _ProcessExists)


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODE_PARAMS)
async def test_ctl_04_task_cancel_scopes_on_runs_that_a_durable_function_made(scenario: Scenario, mode: Mode) -> None:
    prog = program(mode)
    entry = 'blocking_app' if mode.blocking else 'app'
    scenario.workers.start(f'tests.e2e.scenarios.programs.reviews:{entry}_{mode.value}', name='w1')
    isolated = mode is Mode.ISOLATED
    async with open_app(prog.definitions, scenario.url) as app:
        await wait_for_workers(app, 1)
        url = scenario.url
        paused = await app.queues.pause(ARCHIVE_QUEUE_NAME, reason='the hook run stays unclaimed')
        assert isinstance(paused, horsies.Applied), paused
        root = await start_workflow(app, prog.review_case, Label(label=CASE))
        stages = ['score', 'notify', *(['hold_killed', 'hold_left'] if isolated else [])]
        for stage in stages:
            await wait_body_started(url, stage, {CASE}, what=f'{stage} standing at its gate')
        score_ref = await child_ref(app, root, prog.score_step, prog.score)
        notify_ref = await sent_ref(app, root, 1, prog.notify_analyst)

        # 1. A step of a run cannot be cancelled as a task run; nothing changes.
        refused_step = await app.cancel(score_ref, scope=horsies.CancelScope.STOP_IF_RUNNING, reason='step')
        # guarantee: P9
        assert isinstance(refused_step, horsies.NotApplied), refused_step
        assert isinstance(refused_step.reason, horsies.TaskRunIsStepOfWorkflowRun), refused_step
        assert refused_step.reason.workflow_run == root.id, refused_step
        score_attempts = await inv.attempts(app, score_ref)
        assert len(score_attempts) == 1 and isinstance(score_attempts[0], horsies.AttemptOpen), score_attempts

        # 2. A running sent task: ONLY_IF_NOT_RUNNING is refused; STOP_IF_RUNNING reaches the body, which returns the
        # stop request that it saw.
        refused_running = await app.cancel(notify_ref, scope=horsies.CancelScope.ONLY_IF_NOT_RUNNING, reason='running')
        assert isinstance(refused_running, horsies.NotApplied), refused_running
        assert isinstance(refused_running.reason, horsies.CancelRefusedTaskRunning), refused_running
        stopped = await app.cancel(notify_ref, scope=horsies.CancelScope.STOP_IF_RUNNING, reason='stop')
        assert isinstance(stopped, horsies.Applied), stopped
        await wait_cancelled(app, notify_ref, subject='notify_analyst')
        await check_one_cancelled_attempt(app, notify_ref, subject='notify_analyst')

        # 3. Isolated seats: a body that ignores the stop request is killed after its grace. The other sent task
        # (`hold_left`) is not touched by any of these commands and runs on.
        extra_reads: list[tuple[Any, object]] = []
        extra_task_runs: dict[tuple[str, str], Any] = {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
        if isolated and prog.hold_killed is not None and prog.hold_left is not None:
            killed_ref = await sent_ref(app, root, 2, prog.hold_killed)
            killed_pid = ledger.body_starts(url, 'hold_killed')[0].pid
            requested_at = time.monotonic()
            applied = await app.cancel(killed_ref, scope=horsies.CancelScope.STOP_IF_RUNNING, reason='stop')
            assert isinstance(applied, horsies.Applied), applied
            await wait_cancelled(app, killed_ref, subject='hold_killed')
            assert time.monotonic() - requested_at >= KILL_GRACE.total_seconds(), 'killed before its grace'
            # guarantee: X12
            assert not process_alive(killed_pid), f'the child process {killed_pid} of hold_killed still runs'
            ledger.open_gate(url, f'hold_killed:{CASE}')
            await check_one_cancelled_attempt(app, killed_ref, subject='hold_killed')
            ledger.open_gate(url, f'hold_left:{CASE}')
            left_ref = await sent_ref(app, root, 3, prog.hold_left)
            left_end = await wait_end(app, left_ref)
            assert left_end == horsies.Completed(Done(stage='hold_left', label=CASE)), left_end
            extra_reads.append((left_ref, left_end))
            extra_task_runs[('hold_killed', CASE)] = killed_ref
            extra_task_runs[('hold_left', CASE)] = left_ref

        # 4. The parent completes after its step; the hook run waits on the paused queue: cancelled before any claim.
        ledger.open_gate(url, f'score:{CASE}')
        end = await wait_end(app, root)
        assert end == horsies.Completed(Reviewed(label=CASE)), end
        await inv.check_workflow_end(app, root, horsies.RunEndKind.COMPLETED, end)

        async def hook_run() -> horsies.TaskRunId | horsies.WorkflowRunId | None:
            found = await app.end_hooks(root)
            if isinstance(found, horsies.Found) and len(found.value.runs) == 1:
                return found.value.runs[0]
            return None

        hook_id = await wait_until(hook_run, bound=STEP_BOUND, what='the end hook run')
        assert isinstance(hook_id, horsies.TaskRunId), hook_id
        archive_ref = prog.archive_case.ref(hook_id)
        waiting = await app.state(archive_ref)
        assert isinstance(waiting, horsies.Found) and isinstance(waiting.value.state, horsies.TaskRunOpen), waiting
        assert waiting.value.state.code is horsies.TaskRunStateCode.WAITING, waiting
        hook_cancel = await app.cancel(archive_ref, scope=horsies.CancelScope.ONLY_IF_NOT_RUNNING, reason='hook')
        assert isinstance(hook_cancel, horsies.Applied), hook_cancel
        await wait_cancelled(app, archive_ref, subject='archive_case')
        assert await inv.attempts(app, archive_ref) == (), 'the cancelled hook run has an attempt'
        await inv.check_origin(app, archive_ref, horsies.EndHookOf(run_id=root.id, step=None))

        # lineage, effects_once, outcome_everywhere (fresh app), no_stuck_run.
        await inv.check_origin(app, root, horsies.SentByCaller())
        await inv.check_origin(app, notify_ref, horsies.SentByRun(run_id=root.id, step=1))
        fresh_reads: list[tuple[Any, object]] = [(root, end), *extra_reads]
        for ref in (notify_ref, archive_ref):
            waited = await app.wait(ref, max_wait=timedelta(0))
            assert isinstance(waited, horsies.NotCompleted) and isinstance(waited.reason, horsies.Cancelled), waited
            fresh_reads.append((ref, waited))
        task_runs: dict[tuple[str, str], Any] = {('score', CASE): score_ref} | extra_task_runs  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
        await check_attempts_match_ledger(app, url, task_runs)
        score_final = await inv.attempts(app, score_ref)
        assert len(score_final) == 1 and isinstance(score_final[0].end, horsies.AttemptCompleted), score_final
        await check_fresh_app_reads(prog.definitions, url, fresh_reads)
        effects: dict[str, set[str]] = {
            'score': {CASE}, 'saw_stop': {f'{CASE}:{horsies.StopCause.TASK_RUN_CANCEL.value}'},
        }
        starts: dict[tuple[str, str], int] = {('score', CASE): 1, ('notify', CASE): 1}
        if isolated:
            effects['hold_left'] = {CASE}
            starts[('hold_killed', CASE)] = 1
            starts[('hold_left', CASE)] = 1
        inv.check_effects_once(url, effects)
        inv.check_body_starts(url, starts)
        await inv.check_completed_iff_effect(app, url, root, prog.score_step, prog.score, effect='score', key=CASE)
        await inv.check_no_stuck_run(app)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_ctl_04_a_claimed_task_cancelled_before_its_begin_ends_cancelled_with_no_attempt(
    scenario: Scenario,
) -> None:
    from tests.e2e.scenarios.programs import parked_step as ps

    prog = ps.program()
    worker = scenario.workers.start('tests.e2e.scenarios.programs.parked_step:app_prefetch', name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await wait_for_workers(app, 1)
        blocker = await app.send(prog.blocker, ps.ClaimIn(key='b'))
        assert isinstance(blocker, horsies.Sent), blocker
        await wait_body_started(scenario.url, 'blocker', {'b'}, what='blocker holding the only isolated seat')
        victim = await app.send(prog.step, ps.ClaimIn(key='victim'))
        assert isinstance(victim, horsies.Sent), victim

        async def victim_claimed() -> bool | None:
            state = await app.state(victim.run)
            if (
                isinstance(state, horsies.Found)
                and isinstance(state.value.state, horsies.TaskRunOpen)
                and state.value.state.code is horsies.TaskRunStateCode.CLAIMED
            ):
                return True
            return None

        await wait_until(victim_claimed, bound=STEP_BOUND, what='victim claimed ahead behind blocker')
        claimed = await inv.attempts(app, victim.run)
        assert len(claimed) == 1 and isinstance(claimed[0], horsies.AttemptOpen) and claimed[0].began_at is None, claimed
        cancelled = await app.cancel(victim.run, scope=horsies.CancelScope.ONLY_IF_NOT_RUNNING, reason='cancel claimed')
        # guarantee: C15
        assert isinstance(cancelled, horsies.Applied), cancelled
        await wait_cancelled(app, victim.run, subject='victim')
        attempts = await inv.attempts(app, victim.run)
        # guarantee: C15
        assert len(attempts) == 0, attempts
        ledger.open_gate(scenario.url, ps.BLOCKER_GATE)
        assert await wait_end(app, blocker.run) == horsies.Completed(ps.StepDone(key='b'))
        assert not any(s.body == 'step' and s.key == 'victim' for s in ledger.body_starts(scenario.url))
        worker.terminate()


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_ctl_04_bug_a_leave_to_body_task_is_not_killed_after_its_grace(scenario: Scenario) -> None:
    mode = Mode.ISOLATED
    prog = program(mode)
    assert prog.hold_killed is not None and prog.hold_left is not None
    scenario.workers.start('tests.e2e.scenarios.programs.reviews:app_isolated', name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await wait_for_workers(app, 1)
        url = scenario.url
        paused = await app.queues.pause(ARCHIVE_QUEUE_NAME, reason='the hook run stays unclaimed')
        assert isinstance(paused, horsies.Applied), paused
        root = await start_workflow(app, prog.review_case, Label(label=CASE))
        for stage in ('score', 'notify', 'hold_killed', 'hold_left'):
            await wait_body_started(url, stage, {CASE}, what=f'{stage} standing at its gate')
        killed_ref = await sent_ref(app, root, 2, prog.hold_killed)
        left_ref = await sent_ref(app, root, 3, prog.hold_left)
        left_pid = ledger.body_starts(url, 'hold_left')[0].pid
        for ref in (killed_ref, left_ref):
            applied = await app.cancel(ref, scope=horsies.CancelScope.STOP_IF_RUNNING, reason='stop')
            assert isinstance(applied, horsies.Applied), applied
        await wait_cancelled(app, killed_ref, subject='hold_killed')
        # The grace of hold_killed (2 s) is longer than the grace of hold_left (1 s): LEAVE_TO_BODY has no kill.
        left_state = await app.state(left_ref)
        assert isinstance(left_state, horsies.Found) and isinstance(left_state.value.state, horsies.TaskRunOpen), (
            f'hold_left ended or was killed after its grace: {left_state}'
        )
        assert process_alive(left_pid), f'the child process {left_pid} of hold_left was killed'
        ledger.open_gate(url, f'hold_left:{CASE}')
        await wait_cancelled(app, left_ref, subject='hold_left')
        for gate in (f'hold_killed:{CASE}', f'score:{CASE}', f'notify:{CASE}'):
            ledger.open_gate(url, gate)
