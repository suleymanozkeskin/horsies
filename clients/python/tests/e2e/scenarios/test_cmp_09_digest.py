# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario CMP-09 (composition): runs that runs make and never wait for. A durable run sends and starts, a task body
sends and starts, and none of them waits; a worker kill replays the durable run and makes no second run of any of them."""

from __future__ import annotations

import uuid
from datetime import timedelta
from typing import Any, Final

import psycopg
import pytest

import perennial
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import open_app, wait_until, when_range_open
from tests.e2e.scenarios.helpers_a import RECOVERY_BOUND, check_fresh_app_reads, live_worker_id
from tests.e2e.scenarios.helpers_e import STEP_BOUND, child_run, wait_body_keys, wait_effect_keys
from tests.e2e.scenarios.helpers_f import sent_ref
from tests.e2e.scenarios.programs.common import Mode
from tests.e2e.scenarios.programs.digest import (
    DIGEST_GATE,
    EMAIL3_GATE,
    EMAILS,
    Archived,
    CleanedUp,
    DigestIn,
    Digested,
    Emailed,
    Program,
    program,
)

MODES: Final = [pytest.param(mode, id=mode.value) for mode in Mode]
DAY: Final = 'd1'
END_BOUND: Final = RECOVERY_BOUND + timedelta(seconds=30)
"""From the kill to the end of the digest: recovery of the lost wake-up and the retry of the step."""
EMAIL_KEYS: Final = {f'{DAY}:{number}' for number in range(1, EMAILS + 1)}
"""The business keys of the three emails (the specification: three sends, numbered from 1)."""
SEND_STEPS: Final = tuple(range(1, EMAILS + 1))
ROLLUP_STEP: Final = EMAILS + 1
MARK_STEP: Final = EMAILS + 2


def root_wake_up_open_at_kill(url: str, run_id: uuid.UUID) -> bool:
    """Whether the root's wake-up was running (open) in the database when the worker was killed."""
    with psycopg.connect(url, autocommit=True) as connection:
        row = connection.execute(
            'SELECT wake_up_state FROM perennial.perennial_workflow_runs WHERE id = %s', (run_id,)
        ).fetchone()
    # guarantee: D16p
    assert row is not None, f'no workflow run row for {run_id}'
    state = row[0]
    # guarantee: D19p
    assert isinstance(state, int), f'wake_up_state of {run_id} is {state!r}, expected 1 (idle) or 2 (running)'
    # guarantee: T08p
    assert state in (1, 2), f'wake_up_state of {run_id} is {state}, expected 1 (idle) or 2 (running)'
    return state == 2


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODES)
async def test_cmp_09_runs_that_runs_make_and_never_wait_for_survive_a_kill_and_a_replay(
    scenario: Scenario, mode: Mode
) -> None:
    prog: Program = program(mode)
    locator = f'tests.e2e.scenarios.programs.digest:app_{mode.value}'
    first = scenario.workers.start(locator, name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        killed_worker = await live_worker_id(app, first.pid)
        started = await when_range_open(lambda: app.start(prog.nightly_digest, DigestIn(day=DAY)))
        # guarantee: C18
        assert isinstance(started, perennial.Started), started
        root = started.run

        # Kill place: the three emails, the archive and the cleanup are done, the rollup ended, and the inline step
        # stands at its gate in the wake-up of the digest (which never waited for any of them).
        await wait_effect_keys(scenario.url, 'email', EMAIL_KEYS)
        await wait_effect_keys(scenario.url, 'archive', {DAY})
        await wait_effect_keys(scenario.url, 'cleanup', {DAY})
        await wait_body_keys(scenario.url, 'mark_sent', {DAY})
        rollup = await sent_ref(app, root, ROLLUP_STEP, prog.rollup)

        async def rollup_ended() -> object | None:
            waited = await app.wait(rollup, max_wait=timedelta(0))
            return None if isinstance(waited, perennial.StillOpen) else waited

        rollup_end = await wait_until(rollup_ended, bound=STEP_BOUND, what='the rollup ended')
        # guarantee: E7
        assert isinstance(await app.wait(root, max_wait=timedelta(0)), perennial.StillOpen)
        first.kill_tree()
        # SAFETY: the SQL helper takes the raw UUID of the root workflow run id
        root_wake_up_open = root_wake_up_open_at_kill(scenario.url, root.id._uuid)  # pyright: ignore[reportPrivateUsage]

        second = scenario.workers.start(locator, name='w2')
        await live_worker_id(app, second.pid)
        ledger.open_gate(scenario.url, DIGEST_GATE)
        end = await app.wait(root, max_wait=END_BOUND)
        assert end == perennial.Completed(Digested(day=DAY)), end
        await inv.check_workflow_end(app, root, perennial.RunEndKind.COMPLETED, end)

        # The replay made no second run: three sends and one keyed start stand in the journal, and one run per key exists.
        steps = await inv.steps(app, root)
        # guarantee: D02p
        assert [(s.number, s.kind) for s in steps] == [
            (1, perennial.StepKind.SEND), (2, perennial.StepKind.SEND), (3, perennial.StepKind.SEND),
            (ROLLUP_STEP, perennial.StepKind.START), (MARK_STEP, perennial.StepKind.TASK),
        ], steps
        rollups = await inv.every_workflow_run(app, prog.rollup)
        assert [r.run_id for r in rollups] == [rollup.id], rollups

        # The three emails ended COMPLETED, each read through the step of the digest; the rollup failed by its node.
        emails: dict[int, Any] = {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
        reads: list[tuple[Any, object]] = [(root, end)]
        for number in SEND_STEPS:
            email = prog.send_email.ref(inv.task_run_id_of_step(steps[number - 1]))
            emails[number] = email
            done = await app.wait(email, max_wait=timedelta(0))
            assert done == perennial.Completed(Emailed(day=DAY, number=number)), f'email {number}: {done}'
            email_state = await app.state(email)
            assert isinstance(email_state, perennial.Found) and email_state.value.state == perennial.RunEnded(
                end=perennial.RunEndKind.COMPLETED
            ), (number, email_state)
            email_attempts = await inv.attempts(app, email)
            assert len(email_attempts) == 1 and isinstance(email_attempts[0], perennial.AttemptEnded), (number, email_attempts)
            assert isinstance(email_attempts[0].end, perennial.AttemptCompleted), (number, email_attempts[0])
            await inv.check_origin(app, email, perennial.SentByRun(run_id=root.id, step=number))
            reads.append((email, done))
        assert isinstance(rollup_end, perennial.NotCompleted) and isinstance(rollup_end.reason, perennial.EndJoinNotMet), rollup_end
        await inv.check_end_reads(
            app, rollup, perennial.RunEndKind.FAILED,
            lambda o: isinstance(o, perennial.NotCompleted) and isinstance(o.reason, perennial.EndJoinNotMet), subject='rollup',
        )
        await inv.check_origin(app, rollup, perennial.SentByRun(run_id=root.id, step=ROLLUP_STEP))
        await inv.check_origin(app, root, perennial.SentByCaller())
        await check_fresh_app_reads(prog.definitions, scenario.url, reads)

        # The defect of the aggregate body: a wait through an app that it kept is refused, and the attempt ends with the
        # unhandled exception that names the defect; the sends and starts that came before it stand.
        aggregate_run = await child_run(app, rollup, 'aggregate', prog.aggregate_task, what='the run of aggregate')
        aggregate_attempts = await inv.attempts(app, aggregate_run)
        assert len(aggregate_attempts) == 1, aggregate_attempts
        attempt = aggregate_attempts[0]
        assert isinstance(attempt, perennial.AttemptEnded) and isinstance(attempt.end, perennial.AttemptEndedByEngine), attempt
        assert attempt.end.code is perennial.BuiltInCode.UNHANDLED_EXCEPTION, attempt
        node = await app.step(rollup, 'aggregate', prog.aggregate_task)
        assert isinstance(node, perennial.Found), node
        failure = node.value.outcome
        assert isinstance(failure, perennial.NotCompleted) and isinstance(failure.reason, perennial.BuiltInFailure), failure
        detail = failure.reason.detail
        assert detail is not None and 'PerennialDefect' in detail, detail

        # The archive task run that the aggregate body sent ended COMPLETED, with its origin on the aggregate run.
        archive_starts = [s for s in ledger.detailed_body_starts(scenario.url) if s.start.body == 'archive']
        assert len(archive_starts) == 1 and archive_starts[0].task_run_id is not None, archive_starts
        parsed_archive = perennial.TaskRunId.parse(archive_starts[0].task_run_id)
        assert isinstance(parsed_archive, perennial.Ok), parsed_archive
        archive = prog.archive_task.ref(parsed_archive.value)
        archive_end = await app.wait(archive, max_wait=timedelta(0))
        assert archive_end == perennial.Completed(Archived(day=DAY)), archive_end
        archive_state = await app.state(archive)
        assert isinstance(archive_state, perennial.Found) and archive_state.value.state == perennial.RunEnded(
            end=perennial.RunEndKind.COMPLETED
        ), archive_state
        await inv.check_origin(app, archive, perennial.SentByRun(run_id=aggregate_run.id, step=None))
        archive_attempts = await inv.attempts(app, archive)
        assert len(archive_attempts) == 1 and isinstance(archive_attempts[0], perennial.AttemptEnded), archive_attempts
        assert isinstance(archive_attempts[0].end, perennial.AttemptCompleted), archive_attempts[0]
        reads.append((archive, archive_end))

        # Lineage of the runs that a task body made: their origin is the aggregate attempt's run, with no step; their
        # root origin is the caller that started the digest.
        cleanups = await inv.every_workflow_run(app, prog.cleanup)
        assert len(cleanups) == 1, cleanups
        cleanup_run = cleanups[0].run_id
        assert isinstance(cleanup_run, perennial.WorkflowRunId), cleanups
        cleanup = prog.cleanup.ref(cleanup_run)
        cleanup_end = await app.wait(cleanup, max_wait=timedelta(0))
        assert cleanup_end == perennial.Completed(CleanedUp(day=DAY)), cleanup_end
        cleanup_state = await app.state(cleanup)
        assert isinstance(cleanup_state, perennial.Found) and cleanup_state.value.state == perennial.RunEnded(
            end=perennial.RunEndKind.COMPLETED
        ), cleanup_state
        cleanup_steps = await inv.steps(app, cleanup)
        assert len(cleanup_steps) == 1 and isinstance(cleanup_steps[0], perennial.StepEnded), cleanup_steps
        await inv.check_origin(app, cleanup, perennial.SentByRun(run_id=aggregate_run.id, step=None))
        reads.append((archive, archive_end))
        reads.append((cleanup, cleanup_end))
        reads.append((rollup, rollup_end))
        await check_fresh_app_reads(prog.definitions, scenario.url, reads)
        origin = repr(perennial.SentByRun(run_id=aggregate_run.id, step=None))
        # A send or a start from a body makes a new run tree, so each of these runs is the root of its own tree: the root
        # origin of the archive is its own origin, and the root origin of the aggregate node is the origin of its rollup.
        node_origin = repr(perennial.SentByRun(run_id=rollup.id, step=1))
        rollup_origin = repr(perennial.SentByRun(run_id=root.id, step=ROLLUP_STEP))

        # effects_once and bodies_bounded: one apply of each effect; the step of mark_sent started twice (the kill ended its
        # first attempt) and applied once; no email, archive or cleanup ran a second time.
        inv.check_effects_once(
            scenario.url,
            {
                'email': EMAIL_KEYS, 'archive': {DAY}, 'cleanup': {DAY}, 'mark_sent': {DAY},
                'archive_origin': {f'{DAY}|{origin}'}, 'archive_root_origin': {f'{DAY}|{origin}'},
                'aggregate_origin': {f'{DAY}|{node_origin}'}, 'aggregate_root_origin': {f'{DAY}|{rollup_origin}'},
            },
        )
        starts: dict[tuple[str, str], int] = {('email', key): 1 for key in EMAIL_KEYS}
        starts.update({('aggregate', DAY): 1, ('archive', DAY): 1, ('cleanup', DAY): 1, ('mark_sent', DAY): 2})
        inv.check_body_starts(scenario.url, starts)
        inv.check_tokens_grow(scenario.url, 'mark_sent')

        # crash_traceable: the wake-up that the kill ended reads WORKER_LOST on the killed worker; the step lost
        # one attempt on it and completed on the retry.
        mark_run = child_run_ref(await inv.step_run_id(app, root, MARK_STEP, prog.mark_sent), prog.mark_sent)
        lost = inv.check_lost_then_retried(await inv.attempts(app, mark_run), worker=killed_worker, subject='mark_sent')
        assert lost == 1, f'mark_sent lost {lost} attempts'
        # At the kill the mark_sent body stands at gate digest. The root's wake-up is still open when it lingers on the
        # step, or has suspended when the linger ended or a seat was needed: the database read right after the kill
        # names which, and the kill loses that wake-up (WORKER_LOST) only when it was open.
        lost_wake_ups = await inv.check_lost_wake_ups(app, root, killed_worker, require_loss=False)
        expected_lost_wake_ups = 1 if root_wake_up_open else 0
        assert lost_wake_ups == expected_lost_wake_ups, (
            f'{mode.value}: the root wake-up was {"open" if root_wake_up_open else "suspended"} at the kill; '
            f'expected {expected_lost_wake_ups} lost wake-up(s) of the root, got {lost_wake_ups}'
        )
        await inv.check_no_stuck_run(app)


def child_run_ref[In, T, E](
    run_id: perennial.TaskRunId | None, definition: perennial.Task[In, T, E]
) -> perennial.TaskRunRef[In, T, E]:
    """The ref of the run that a step made (the step must have made it)."""
    assert run_id is not None, f'the step of {definition} made no run'
    return definition.ref(run_id)


async def no_open_run(app: perennial.AsyncPerennial) -> bool | None:
    """True when no run is open, else None. The workflow runs are read first: only an open one can still send a task run."""
    for run_filter in (perennial.RunFilter.open_workflow_runs(), perennial.RunFilter.open_task_runs()):
        found = await app.ops.list_runs(run_filter, page_size=inv.PAGE_SIZE)
        assert isinstance(found, perennial.Found), found
        if found.value.items:
            return None
    return True


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODES)
async def test_cmp_09_a_sent_run_is_untouched_when_the_sender_returns(scenario: Scenario, mode: Mode) -> None:
    prog: Program = program(mode)
    day = 'email3_held'
    locator = f'tests.e2e.scenarios.programs.digest:app_{mode.value}'
    worker = scenario.workers.start(locator, name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)
        started = await when_range_open(lambda: app.start(prog.nightly_digest, DigestIn(day=day)))
        assert isinstance(started, perennial.Started), started
        root = started.run
        email_keys = {f'{day}:{n}' for n in SEND_STEPS}
        await wait_body_keys(scenario.url, 'email', email_keys)
        await wait_body_keys(scenario.url, 'mark_sent', {day})
        ledger.open_gate(scenario.url, DIGEST_GATE)
        end = await app.wait(root, max_wait=STEP_BOUND)
        assert end == perennial.Completed(Digested(day=day)), end
        await inv.check_workflow_end(app, root, perennial.RunEndKind.COMPLETED, end)

        email3 = await sent_ref(app, root, EMAILS, prog.send_email)
        email3_state = await app.state(email3)
        # guarantee: D16p
        assert (
            isinstance(email3_state, perennial.Found)
            and isinstance(email3_state.value.state, perennial.TaskRunOpen)
            and email3_state.value.state.code is perennial.TaskRunStateCode.RUNNING
        ), email3_state
        # guarantee: D16p
        assert isinstance(await app.wait(email3, max_wait=timedelta(0)), perennial.StillOpen)
        open_attempts = await inv.attempts(app, email3)
        # guarantee: D16p
        assert len(open_attempts) == 1 and isinstance(open_attempts[0], perennial.AttemptOpen), open_attempts

        ledger.open_gate(scenario.url, EMAIL3_GATE)
        done = await app.wait(email3, max_wait=STEP_BOUND)
        # guarantee: D16p
        assert done == perennial.Completed(Emailed(day=day, number=EMAILS)), done
        # guarantee: D16p
        assert {e.key for e in ledger.effects(scenario.url) if e.effect == 'email3_stop'} == {f'{day}|none'}, ledger.effects(scenario.url)
        attempts = await inv.attempts(app, email3)
        assert len(attempts) == 1 and isinstance(attempts[0], perennial.AttemptEnded), attempts
        assert isinstance(attempts[0].end, perennial.AttemptCompleted), attempts[0]
        # The gate held the other emails of the day too: they end on their own.
        for number in SEND_STEPS:
            email = await sent_ref(app, root, number, prog.send_email)
            emailed = await app.wait(email, max_wait=STEP_BOUND)
            assert emailed == perennial.Completed(Emailed(day=day, number=number)), emailed
        # The digest did not wait for its rollup, and the rollup starts a clean-up and sends an archive that nobody waits
        # for: each ends alone.
        await wait_until(
            lambda: no_open_run(app), bound=STEP_BOUND, what='the rollup, its clean-up and its archive ended'
        )
        await inv.check_no_stuck_run(app)
