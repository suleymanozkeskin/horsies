# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportPrivateUsage=false
"""Reads and commands of graph runs on the test runtime: steps that have not ended, steps after a cancel, the end
times that a cancel and a deadline set, runs that do not exist, a database that does not answer, a wait whose
listener cannot connect, and commands that meet a peer that holds a row lock."""

from __future__ import annotations

import asyncio
import time
from datetime import datetime, timedelta, timezone
from typing import Any

import psycopg
import pytest

import perennial

import perennial.sets
from tests.flow_support import Num, node_of, open_runtime, run_idle, run_state_of, start_graph
from tests.give_up_bounds import CLOSED_PORT_GIVE_UP
from tests.ss_support import unknown_task_run_ref, unknown_workflow_run_ref, uuid_of
from tests.task_support import WEEK, shared_graph, shared_task

HOLD = perennial.Queue('ss2_hold', priority=40)
UNREACHABLE_URL = 'postgresql://postgres@127.0.0.1:1/perennial_closed?connect_timeout=1'


@shared_task('ss2_held', queue=HOLD, retention=WEEK)
async def _held(attempt: perennial.AsyncAttempt, value: Num) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(value.n)


@shared_graph('ss2_chain', check_input=Num(n=1), deadline=timedelta(hours=3), retention=WEEK)
def _chain(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    first = g.task('first', _held, data)
    second = g.task('second', _held, Num(first.value()), waits_for=perennial.AllOf(first))
    return g.end(output=second, completes_when=perennial.AllOf(second))


@shared_graph('ss2_slow', check_input=Num(n=1), deadline=timedelta(hours=3), retention=WEEK)
def _slow(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    pause = g.sleep('pause', timedelta(hours=1))
    only = g.task('only', _held, data, waits_for=perennial.AllOf(pause))
    return g.end(output=only, completes_when=perennial.AllOf(only))


@shared_graph('ss2_short_deadline', check_input=Num(n=1), deadline=timedelta(hours=1), retention=WEEK)
def _short_deadline(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    pause = g.sleep('pause', timedelta(minutes=50))
    only = g.task('only', _held, data, waits_for=perennial.AllOf(pause))
    return g.end(output=only, completes_when=perennial.AllOf(only))


@shared_graph('ss2_parent', check_input=Num(n=1), deadline=timedelta(hours=3), retention=WEEK)
def _parent(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    child = g.child('child', _slow, data)
    after = g.task('after', _held, Num(child.value()), waits_for=perennial.AllOf(child))
    return g.end(output=after, completes_when=perennial.AllOf(after))


DEFINITIONS = perennial.Definitions(tasks=(_held,), workflows=(_chain, _slow, _short_deadline, _parent))


async def _open(db_url: str) -> perennial.TestRuntime:
    return await open_runtime(DEFINITIONS, db_url)


async def _idle_graph[T](
    runtime: perennial.TestRuntime, graph: perennial.Graph[Num, T], value: Num
) -> perennial.GraphRunRef[Num, T]:
    run = await start_graph(runtime, graph, value)
    await run_idle(runtime)
    return run


async def _child_ref[In, T](
    runtime: perennial.TestRuntime, run: perennial.GraphRunRef[object, object], definition: perennial.Graph[In, T]
) -> perennial.GraphRunRef[perennial.EncodedValue, perennial.EncodedValue]:
    step = await node_of(runtime, run, 'child', definition)
    assert isinstance(step.facts, perennial.StepOpen | perennial.StepEnded), step.facts
    assert isinstance(step.facts.run, perennial.StepHasRun), step.facts
    assert isinstance(step.facts.run.run_id, perennial.WorkflowRunId), step.facts
    found = await runtime.app.workflow_run(step.facts.run.run_id)
    assert isinstance(found, perennial.Found) and isinstance(found.value, perennial.GraphRunRef), found
    return found.value


async def _ended_at_of_wait(runtime: perennial.TestRuntime, run: perennial.GraphRunRef[object, object]) -> datetime:
    end = await runtime.app.wait(run, max_wait=timedelta(seconds=5))
    assert isinstance(end, perennial.NotCompleted), end
    reason = end.reason
    assert isinstance(reason, perennial.Cancelled | perennial.DeadlinePassed), end
    return reason.ended_at


async def _step_rows(db_url: str, run: perennial.AnyWorkflowRunRef | perennial.WorkflowRunId) -> list[tuple[int, bool]]:
    """`(step_seq, ended_at is set)` of every step row of one workflow run, read from the test database."""
    async with await psycopg.AsyncConnection.connect(db_url) as conn:
        cursor = await conn.execute(
            'SELECT step_seq, ended_at IS NOT NULL FROM perennial.perennial_workflow_run_steps '
            'WHERE workflow_run_id = %s ORDER BY step_seq',
            (uuid_of(run),),
        )
        return [(int(seq), bool(ended)) for seq, ended in await cursor.fetchall()]


# --- steps that have not ended ----------------------------------------------------------------------------------


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_root_node_that_waits_in_its_queue_is_started_with_its_task_run_and_the_node_after_it_is_pending_with_no_run_and_neither_has_an_outcome(
    db_url: str,
) -> None:
    runtime = await _open(db_url)
    async with runtime:
        assert isinstance(await runtime.app.queues.pause('ss2_hold', reason='hold the nodes'), perennial.Applied)
        run = await _idle_graph(runtime, _chain, Num(n=2))
        steps = await runtime.app.steps(run, page_size=10)
        first = await node_of(runtime, run, 'first', _held)
        second = await node_of(runtime, run, 'second', _held)
    assert isinstance(steps, perennial.Found), steps
    first_open, second_open = steps.value.items
    assert [first_open.node, second_open.node] == ['first', 'second']
    assert isinstance(first_open, perennial.StepOpen) and first_open.state is perennial.StepStateCode.STARTED
    assert isinstance(first_open.run, perennial.StepHasRun) and isinstance(first_open.run.run_id, perennial.TaskRunId)
    assert isinstance(second_open, perennial.StepOpen) and second_open.state is perennial.StepStateCode.PENDING
    assert isinstance(second_open.run, perennial.StepRunNotMadeYet)
    assert isinstance(first.outcome, perennial.SubjectNotEnded), first.outcome
    assert isinstance(second.outcome, perennial.SubjectNotEnded), second.outcome


@pytest.mark.integration
@pytest.mark.asyncio
async def test_the_step_of_a_child_node_names_a_workflow_run_and_the_step_of_a_sleep_names_no_run(db_url: str) -> None:
    runtime = await _open(db_url)
    async with runtime:
        assert isinstance(await runtime.app.queues.pause('ss2_hold', reason='hold the nodes'), perennial.Applied)
        run = await _idle_graph(runtime, _parent, Num(n=1))
        child_step = await node_of(runtime, run, 'child', _slow)
        child_ref = await _child_ref(runtime, run, _slow)
        steps_of_the_child = await runtime.app.steps(child_ref, page_size=10)
    assert isinstance(child_step.facts, perennial.StepOpen) and child_step.facts.kind is perennial.StepKind.CHILD
    assert isinstance(child_step.facts.run, perennial.StepHasRun)
    assert isinstance(child_step.facts.run.run_id, perennial.WorkflowRunId)
    assert isinstance(steps_of_the_child, perennial.Found), steps_of_the_child
    pause = steps_of_the_child.value.items[0]
    assert isinstance(pause, perennial.StepOpen) and (pause.node, pause.kind) == ('pause', perennial.StepKind.SLEEP), pause
    assert isinstance(pause.run, perennial.StepHasNoRun), pause


# --- runs that do not exist --------------------------------------------------------------------------------------


@pytest.mark.integration
@pytest.mark.asyncio
async def test_every_read_and_command_of_a_graph_run_that_does_not_exist_is_refused_as_run_not_found_and_never_retried(
    db_url: str,
) -> None:
    runtime = await _open(db_url)
    async with runtime:
        ref = unknown_workflow_run_ref()
        reads = {
            'state': await runtime.app.state(ref),
            'steps': await runtime.app.steps(ref, page_size=3),
            'step': await runtime.app.step(ref, 'first', _held),
            'history': await runtime.app.history(ref, page_size=3),
            'input': await runtime.app.input(ref),
            'wait': await runtime.app.wait(ref, max_wait=timedelta(seconds=1)),
            'workflow_run': await runtime.app.workflow_run(ref._id),
        }
        commands = {
            'cancel': await runtime.app.cancel(
                ref, running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS, reason='absent'
            ),
            'pause': await runtime.app.pause(ref, reason='absent'),
            'resume': await runtime.app.resume(ref, reason='absent'),
        }
    for name, outcome in reads.items():
        assert isinstance(outcome, perennial.NotRead), (name, outcome)
        assert isinstance(outcome.reason, perennial.RunNotFound), (name, outcome)
        assert outcome.reason.retry is perennial.RetryCondition.NEVER, name
    for name, outcome in commands.items():
        assert isinstance(outcome, perennial.NotApplied), (name, outcome)
        assert isinstance(outcome.reason, perennial.RunNotFound), (name, outcome)
        assert outcome.reason.retry is perennial.RetryCondition.NEVER, name
        assert outcome.reason.subject.target == ref._id, name


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_task_run_id_that_no_task_run_has_and_that_was_made_two_days_ago_is_run_not_found_and_one_made_now_may_still_commit(
    db_url: str,
) -> None:
    runtime = await _open(db_url)
    async with runtime:
        old = await runtime.app.state(unknown_task_run_ref(born=datetime.now(timezone.utc) - timedelta(days=2)))
        new = await runtime.app.state(unknown_task_run_ref(born=datetime.now(timezone.utc)))
    assert isinstance(old, perennial.NotRead) and isinstance(old.reason, perennial.RunNotFound), old
    assert isinstance(new, perennial.NotRead) and isinstance(new.reason, perennial.RunNotFoundMayStillCommit), new


def test_the_same_text_that_is_not_a_run_id_gives_the_same_refusal_each_time() -> None:
    first = perennial.WorkflowRunId.parse('not-a-uuid')
    second = perennial.WorkflowRunId.parse('not-a-uuid')
    assert isinstance(first, perennial.Err) and isinstance(second, perennial.Err)
    assert first == second
    assert isinstance(first.error, perennial.InvalidCall)
    assert first.error.code is perennial.InvalidCallCode.TEXT_FORM_MALFORMED


# --- a database that does not answer ----------------------------------------------------------------------------


async def _answers_of_an_app_with_no_database(run: Any) -> dict[str, Any]:  # SAFETY: the answers of the calls on an app with no database, by call name: outcomes of different classes
    created = perennial.AsyncPerennial.create(
        DEFINITIONS, database=perennial.Database(url=UNREACHABLE_URL), give_up_after=CLOSED_PORT_GIVE_UP
    )
    assert isinstance(created, perennial.Ok), created
    async with created.value as app:
        return {
            'state': await app.state(run),
            'step': await app.step(run, 'only', _held),
            'steps': await app.steps(run, page_size=3),
            'input': await app.input(run),
            'wait': await app.wait(run, max_wait=timedelta(seconds=2)),
            'cancel': await app.cancel(run, running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS, reason='x'),
            'pause': await app.pause(run, reason='x'),
            'resume': await app.resume(run, reason='x'),
        }


@pytest.mark.integration
@pytest.mark.asyncio
async def test_reads_and_commands_through_an_app_whose_database_does_not_answer_are_refused_as_unreachable_that_can_be_tried_later_and_the_run_stays_active(
    db_url: str,
) -> None:
    runtime = await _open(db_url)
    async with runtime:
        run = await _idle_graph(runtime, _slow, Num(n=1))
        answers = await _answers_of_an_app_with_no_database(run)
        state_after = await run_state_of(runtime, run)
    for name, outcome in answers.items():
        assert isinstance(outcome, perennial.NotRead | perennial.NotApplied), (name, outcome)
        reason = outcome.reason
        assert isinstance(reason, perennial.TransientError), (name, outcome)
        assert reason.code is perennial.TransientCode.DATABASE_UNREACHABLE, name
        assert reason.retry is perennial.RetryCondition.LATER, name
    assert state_after == perennial.WorkflowRunOpen(perennial.WorkflowRunStateCode.ACTIVE)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_read_through_an_app_whose_database_does_not_answer_names_the_run_in_the_subject_of_its_reason(
    db_url: str,
) -> None:
    runtime = await _open(db_url)
    async with runtime:
        run = await _idle_graph(runtime, _slow, Num(n=1))
        answers = await _answers_of_an_app_with_no_database(run)
    for name in ('state', 'step', 'steps', 'wait', 'cancel'):
        outcome = answers[name]
        assert isinstance(outcome, perennial.NotRead | perennial.NotApplied), (name, outcome)
        assert outcome.reason.subject.target == run.id, (name, outcome.reason.subject)


async def _task_answers_of_an_app_with_no_database(run: Any) -> dict[str, Any]:  # SAFETY: the answers of the calls on an app with no database, by call name: outcomes of different classes
    created = perennial.AsyncPerennial.create(
        DEFINITIONS, database=perennial.Database(url=UNREACHABLE_URL), give_up_after=CLOSED_PORT_GIVE_UP
    )
    assert isinstance(created, perennial.Ok), created
    async with created.value as app:
        return {
            'state': await app.state(run),
            'attempts': await app.attempts(run),
            'wait': await app.wait(run, max_wait=timedelta(seconds=2)),
            'cancel': await app.cancel(run, scope=perennial.CancelScope.STOP_IF_RUNNING, reason='x'),
        }


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_cancel_and_the_reads_of_a_task_run_through_an_app_whose_database_does_not_answer_are_unreachable_that_can_be_tried_later_and_the_task_stays_waiting(
    db_url: str,
) -> None:
    runtime = await _open(db_url)
    async with runtime:
        assert isinstance(await runtime.app.queues.pause('ss2_hold', reason='hold'), perennial.Applied)
        sent = await runtime.app.send(_held, Num(n=1))
        assert isinstance(sent, perennial.Sent), sent
        answers = await _task_answers_of_an_app_with_no_database(sent.run)
        state = await runtime.app.state(sent.run)
    for name, outcome in answers.items():
        assert isinstance(outcome, perennial.NotRead | perennial.NotApplied), (name, outcome)
        assert isinstance(outcome.reason, perennial.TransientError), (name, outcome)
        assert outcome.reason.code is perennial.TransientCode.DATABASE_UNREACHABLE, name
        assert outcome.reason.retry is perennial.RetryCondition.LATER, name
    assert isinstance(state, perennial.Found), state
    assert state.value.state == perennial.TaskRunOpen(perennial.TaskRunStateCode.WAITING)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_cancel_of_a_task_run_through_an_app_whose_database_does_not_answer_names_the_task_run_in_the_subject(
    db_url: str,
) -> None:
    runtime = await _open(db_url)
    async with runtime:
        assert isinstance(await runtime.app.queues.pause('ss2_hold', reason='hold'), perennial.Applied)
        sent = await runtime.app.send(_held, Num(n=1))
        assert isinstance(sent, perennial.Sent), sent
        answers = await _task_answers_of_an_app_with_no_database(sent.run)
    for name in ('state', 'cancel'):
        outcome = answers[name]
        assert isinstance(outcome, perennial.NotRead | perennial.NotApplied), (name, outcome)
        assert outcome.reason.subject.target == sent.run.id, (name, outcome.reason.subject)


# --- a wait whose listener cannot connect ----------------------------------------------------------------------


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_wait_whose_listener_cannot_connect_polls_the_run_and_answers_its_value_when_the_run_ends_during_the_wait(
    db_url: str,
) -> None:
    runtime = await _open(db_url)
    async with runtime:
        run = await _idle_graph(runtime, _slow, Num(n=7))
        assert isinstance(await runtime.app.queues.state('ss2_hold'), perennial.Found)
        database = perennial.Database(url=db_url, pooler_session_url=UNREACHABLE_URL)
        created = perennial.AsyncPerennial.create(DEFINITIONS, database=database)
        assert isinstance(created, perennial.Ok), created

        async def finish_the_run() -> None:
            await asyncio.sleep(1)
            await runtime.clock.advance(timedelta(hours=2))
            await run_idle(runtime)

        async with created.value as app:
            finisher = asyncio.ensure_future(finish_the_run())
            started = time.monotonic()
            end = await app.wait(run, max_wait=timedelta(seconds=30))
            waited = time.monotonic() - started
            await finisher
    assert end == perennial.Completed(7)
    assert waited < 25


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_wait_whose_listener_cannot_connect_for_a_run_that_stays_active_lasts_the_whole_bound_and_answers_still_open(
    db_url: str,
) -> None:
    runtime = await _open(db_url)
    async with runtime:
        run = await _idle_graph(runtime, _slow, Num(n=1))
        database = perennial.Database(url=db_url, pooler_session_url=UNREACHABLE_URL)
        created = perennial.AsyncPerennial.create(DEFINITIONS, database=database)
        assert isinstance(created, perennial.Ok), created
        async with created.value as app:
            started = time.monotonic()
            end = await app.wait(run, max_wait=timedelta(seconds=2))
            waited = time.monotonic() - started
    assert end == perennial.StillOpen(perennial.WorkflowRunStateCode.ACTIVE)
    assert 1.8 <= waited < 10


# --- end times and the steps that a cancel or a deadline closes -------------------------------------------------


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_cancel_of_a_graph_leaves_no_open_step_ends_the_started_task_run_cancelled_and_skips_the_node_that_did_not_start(
    db_url: str,
) -> None:
    runtime = await _open(db_url)
    async with runtime:
        assert isinstance(await runtime.app.queues.pause('ss2_hold', reason='hold the nodes'), perennial.Applied)
        run = await _idle_graph(runtime, _chain, Num(n=2))
        first_before = await node_of(runtime, run, 'first', _held)
        cancelled = await runtime.app.cancel(
            run, running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS, reason='cancel the graph'
        )
        await run_idle(runtime)
        steps = await runtime.app.steps(run, page_size=10)
        assert isinstance(first_before.facts, perennial.StepOpen) and isinstance(first_before.facts.run, perennial.StepHasRun)
        first_run = first_before.facts.run.run_id
        assert isinstance(first_run, perennial.TaskRunId)
        task_state = await runtime.app.state(perennial.TaskRunRef.of_id(first_run))
        rows = await _step_rows(db_url, run)
    assert isinstance(cancelled, perennial.Applied), cancelled
    assert isinstance(steps, perennial.Found), steps
    first, second = steps.value.items
    assert isinstance(first, perennial.StepEnded) and first.end is perennial.RunEndKind.CANCELLED
    assert isinstance(second, perennial.StepSkipped)
    assert isinstance(task_state, perennial.Found), task_state
    assert task_state.value.state == perennial.RunEnded(perennial.RunEndKind.CANCELLED)
    assert rows == [(1, True), (2, True)]


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_cancel_of_a_parent_sets_an_end_time_on_the_parent_and_on_its_child_and_the_skipped_step_has_an_end_time(
    db_url: str,
) -> None:
    runtime = await _open(db_url)
    async with runtime:
        run = await _idle_graph(runtime, _parent, Num(n=1))
        child_ref = await _child_ref(runtime, run, _slow)
        before = datetime.now(timezone.utc)
        cancelled = await runtime.app.cancel(
            run, running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS, reason='cancel the parent'
        )
        await run_idle(runtime)
        after = datetime.now(timezone.utc)
        parent_ended_at = await _ended_at_of_wait(runtime, run)
        child_ended_at = await _ended_at_of_wait(runtime, child_ref)
        parent_rows = await _step_rows(db_url, run)
        child_rows = await _step_rows(db_url, child_ref._id)
    assert isinstance(cancelled, perennial.Applied), cancelled
    for ended_at in (parent_ended_at, child_ended_at):
        assert before - timedelta(seconds=1) <= ended_at <= after + timedelta(seconds=1), ended_at
    assert all(ended for _, ended in parent_rows), parent_rows
    assert all(ended for _, ended in child_rows), child_rows


@pytest.mark.integration
@pytest.mark.asyncio
async def test_the_deadline_of_a_paused_graph_skips_the_step_that_did_not_start_and_that_step_has_an_end_time(
    db_url: str,
) -> None:
    runtime = await _open(db_url)
    async with runtime:
        run = await _idle_graph(runtime, _short_deadline, Num(n=1))
        paused = await runtime.app.pause(run, reason='hold')
        await run_idle(runtime)
        await runtime.clock.advance(timedelta(hours=2))
        await run_idle(runtime)
        state = await run_state_of(runtime, run)
        end = await runtime.app.wait(run, max_wait=timedelta(seconds=5))
        steps = await runtime.app.steps(run, page_size=10)
        rows = await _step_rows(db_url, run)
    assert isinstance(paused, perennial.Applied), paused
    assert state == perennial.RunEnded(perennial.RunEndKind.DEADLINE_PASSED)
    assert isinstance(end, perennial.NotCompleted) and isinstance(end.reason, perennial.DeadlinePassed), end
    assert isinstance(steps, perennial.Found), steps
    assert isinstance(steps.value.items[-1], perennial.StepSkipped), steps
    assert all(ended for _, ended in rows), rows


# --- commands that meet a peer that holds a row lock -----------------------------------------------------------


async def _cancel_that_waits_for_a_peer_that_locks_the_run_row_and_then_its_step_rows(
    db_url: str,
    runtime: perennial.TestRuntime,
    command_target: perennial.AnyWorkflowRunRef,
    lock_target: perennial.AnyWorkflowRunRef,
) -> perennial.sets.WorkflowCommandOutcome:
    """The peer locks the run row of `lock_target` and then its step rows, as a completion does. The cancel of
    `command_target` waits for that run row, and it must finish after the peer commits."""
    async with await psycopg.AsyncConnection.connect(db_url) as peer:
        await peer.execute(
            'SELECT 1 FROM perennial.perennial_workflow_runs WHERE id = %s FOR UPDATE', (uuid_of(lock_target),)
        )
        cancel = asyncio.ensure_future(
            runtime.app.cancel(
                command_target, running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS, reason='cancel under a lock'
            )
        )
        await asyncio.sleep(1.0)
        assert not cancel.done(), 'the cancel must wait for the run row that the peer holds'
        await peer.execute(
            'SELECT 1 FROM perennial.perennial_workflow_run_steps WHERE workflow_run_id = %s FOR UPDATE',
            (uuid_of(lock_target),),
        )
        await peer.commit()
    return await asyncio.wait_for(cancel, timeout=30)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_cancel_that_waits_for_a_run_row_that_a_peer_holds_finishes_after_the_peer_locks_the_step_rows_and_the_run_is_cancelled(
    db_url: str,
) -> None:
    runtime = await _open(db_url)
    async with runtime:
        run = await _idle_graph(runtime, _slow, Num(n=1))
        cancelled = await _cancel_that_waits_for_a_peer_that_locks_the_run_row_and_then_its_step_rows(
            db_url, runtime, run, run
        )
        await run_idle(runtime)
        state = await run_state_of(runtime, run)
    assert isinstance(cancelled, perennial.Applied), cancelled
    assert state == perennial.RunEnded(perennial.RunEndKind.CANCELLED)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_the_cancel_of_a_parent_answers_at_once_and_the_pass_that_cancels_its_child_waits_for_a_peer_that_holds_the_child_row_and_finishes_after_the_peer_locks_the_child_steps(
    db_url: str,
) -> None:
    runtime = await _open(db_url)
    async with runtime:
        run = await _idle_graph(runtime, _parent, Num(n=1))
        child_ref = await _child_ref(runtime, run, _slow)
        async with await psycopg.AsyncConnection.connect(db_url) as peer:
            await peer.execute(
                'SELECT 1 FROM perennial.perennial_workflow_runs WHERE id = %s FOR UPDATE', (uuid_of(child_ref),)
            )
            cancelled = await asyncio.wait_for(
                runtime.app.cancel(
                    run, running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS, reason='cancel the parent'
                ),
                timeout=20,
            )
            pass_of_the_engine = asyncio.ensure_future(run_idle(runtime))
            await asyncio.sleep(1.0)
            assert not pass_of_the_engine.done(), 'the pass must wait for the child row that the peer holds'
            await peer.execute(
                'SELECT 1 FROM perennial.perennial_workflow_run_steps WHERE workflow_run_id = %s FOR UPDATE',
                (uuid_of(child_ref),),
            )
            await peer.commit()
        await asyncio.wait_for(pass_of_the_engine, timeout=30)
        parent_state = await run_state_of(runtime, run)
        child_state = await run_state_of(runtime, child_ref)
    assert isinstance(cancelled, perennial.Applied), cancelled
    assert parent_state == perennial.RunEnded(perennial.RunEndKind.CANCELLED)
    assert child_state == perennial.RunEnded(perennial.RunEndKind.CANCELLED)
