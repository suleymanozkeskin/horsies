"""A signal to a run whose record retention dropped, an end request or a version move of a graph run, a read or a wait by
a ref of the other workflow form, a signal by such a ref, and a rerun by a ref of another definition: each call answers with the reason of its
contract, in a caller transaction, in a database step, from the app and from a durable body."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta
from typing import Never

import psycopg
import pytest

import horsies

import horsies.sets
from tests.task_support import TEST_TIMEOUT, WEEK, shared_graph, shared_task

DAY = timedelta(days=1)
ONE_DAY = horsies.Retention.days(1)
# The test runtime drops no partition: its purge removes the record of an ended run after the retention. The purge leaves
# a record to the drop of its partition when that drop is at most one partition away, as it always is with a retention of
# one day.
PURGED_AFTER = WEEK
ECHO_NAME = 'other_runs_echo'
RECEIVER_NAME = 'other_runs_receiver'
GRAPH_NAME = 'other_runs_graph'
THE_GRAPH = horsies.NamedTarget(kind=horsies.NameKind.WORKFLOW, name=GRAPH_NAME)
STATUS = horsies.PublishedValue('status', str)


@horsies.signal('other_runs.go', buffer_limit=4)
@dataclass(frozen=True)
class _Go(horsies.Signal[Never]):
    tag: str


@shared_task(ECHO_NAME, retention=ONE_DAY)
async def _echo(attempt: horsies.AsyncAttempt, value: int) -> horsies.TaskResult[int]:
    _ = attempt
    return horsies.Ok(value)


@shared_task('other_runs_other_task', retention=ONE_DAY)
async def _other_task(attempt: horsies.AsyncAttempt, value: int) -> horsies.TaskResult[int]:
    _ = attempt
    return horsies.Ok(value)


@horsies.durable_function(
    RECEIVER_NAME,
    version=1,
    execution=horsies.Execution.SHARED,
    deadline=DAY,
    retention=PURGED_AFTER,
    signals=(_Go,),
)
async def _receiver(ctx: horsies.AsyncWorkflowContext, value: int) -> horsies.WorkflowResult[int]:
    _taken = await ctx.wait(_Go.arrival(), until=timedelta(hours=12))
    return horsies.Ok(value)


@shared_graph(GRAPH_NAME, check_input=1, retention=ONE_DAY)
def _graph(g: horsies.GraphBuilder, value: int) -> horsies.GraphEnd[int]:
    node = g.task('node', _echo, value)
    return g.end(output=node, completes_when=horsies.AllOf(node))


@horsies.database_step_task('other_runs_signal_in_step', timeout=TEST_TIMEOUT, retry=horsies.Retry.none())
async def _signal_in_step(tx: horsies.AsyncCallerTransaction, receiver: str) -> horsies.DatabaseStepResult[str]:
    """Signals the run of its input in the step's transaction, and gives the text of the held call."""
    match await tx.after_commit.signal(_receiver.ref(_run_id(receiver)), _Go(tag='late')):
        case horsies.SignalHeld(call=call):
            return horsies.Ok(call.to_text())
        case refused:
            return horsies.Ok(f'the signal was refused: {refused}')


@horsies.durable_function(
    'other_runs_signals_in_step', version=1, execution=horsies.Execution.SHARED, deadline=DAY, retention=ONE_DAY
)
async def _signals_in_step(ctx: horsies.AsyncWorkflowContext, receiver: str) -> horsies.WorkflowResult[str]:
    match await ctx.run_database_step(_signal_in_step, receiver):
        case horsies.Completed(value=text):
            return horsies.Ok(text)
        case failure:
            return failure


@horsies.durable_function(
    'other_runs_asker', version=1, execution=horsies.Execution.SHARED, deadline=DAY, retention=ONE_DAY
)
async def _asker(ctx: horsies.AsyncWorkflowContext, run: str) -> horsies.WorkflowResult[list[str]]:
    """Asks the run of its input to end and to move to version 2, signals it, and gives the definition that each answer
    found."""
    ref = horsies.DurableRunRef.of_id(_run_id(run))
    ended = await ctx.request_end(ref, window=DAY, reason='stop')
    moved = await ctx.move_to_version(ref, version=2, reason='next')
    signaled = await ctx.signal(ref, _Go(tag='other form'))
    return horsies.Ok([_found_by(ended), _found_by(moved), _found_by_signal(signaled)])


DEFINITIONS = horsies.Definitions(
    tasks=(_echo, _other_task, _signal_in_step), workflows=(_receiver, _graph, _signals_in_step, _asker)
)


def _run_id(text: str) -> horsies.WorkflowRunId:
    parsed = horsies.WorkflowRunId.parse(text)
    assert isinstance(parsed, horsies.Ok), parsed
    return parsed.value


def _found_by(outcome: horsies.sets.RecordedRequestEndOutcome | horsies.sets.RecordedVersionMoveOutcome) -> str:
    """The definition that a refused command found, or the whole outcome."""
    match outcome:
        case horsies.NotApplied(reason=horsies.RunOfAnotherDefinition(found=found)):
            return found.name
        case _:
            return repr(outcome)


# SAFETY: the outcome of a signal: of the app, of a held call or of a durable body. One arm names the only one that holds a definition.
def _found_by_signal(outcome: object) -> str:
    """The definition that a refused signal found, or the whole outcome."""
    match outcome:
        case horsies.NotSignaled(reason=horsies.RunOfAnotherDefinition(found=found)):
            return found.name
        case _:
            return repr(outcome)


async def _open(db_url: str) -> horsies.TestRuntime:
    created = await horsies.TestRuntime.create(DEFINITIONS, url=db_url)
    assert isinstance(created, horsies.Ok), created
    return created.value


async def _idle(rt: horsies.TestRuntime) -> None:
    result = await rt.run_until_idle(max_items=500)
    assert isinstance(result, horsies.Ok), result


async def _dropped_run(rt: horsies.TestRuntime) -> horsies.DurableRunRef[int, int, Never]:
    """A run of `_receiver` that ended, and whose record retention dropped."""
    started = await rt.app.start(_receiver, 1)
    assert isinstance(started, horsies.Started), started
    cancelled = await rt.app.cancel(
        started.run, running_steps=horsies.RunningSteps.STOP_RUNNING_STEPS, reason='not needed'
    )
    assert isinstance(cancelled, horsies.Applied), cancelled
    await _idle(rt)
    assert isinstance(await rt.clock.advance(timedelta(days=60)), horsies.Ok)
    await _idle(rt)
    state = await rt.app.state(started.run)
    assert isinstance(state, horsies.NotRead) and isinstance(state.reason, horsies.RunDroppedByRetention), state
    return started.run


async def _graph_run(rt: horsies.TestRuntime) -> horsies.WorkflowRunId:
    started = await rt.app.start(_graph, 1)
    assert isinstance(started, horsies.Started), started
    return started.run.id


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_signal_in_a_caller_transaction_to_a_dropped_run_is_held_and_its_answer_names_the_drop(
    db_url: str,
) -> None:
    async with await _open(db_url) as rt:
        run = await _dropped_run(rt)
        async with await psycopg.AsyncConnection.connect(db_url) as connection:
            async with connection.transaction():
                held = await rt.app.transaction(connection).after_commit.signal(run, _Go(tag='late'))
        assert isinstance(held, horsies.SignalHeld), held
        await _idle(rt)
        answer = await rt.app.held_answer(held.call)
    assert isinstance(answer, horsies.NotSignaled), answer
    assert isinstance(answer.reason, horsies.RunDroppedByRetention), answer


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_signal_in_a_database_step_to_a_dropped_run_is_held_and_its_answer_names_the_drop(db_url: str) -> None:
    async with await _open(db_url) as rt:
        run = await _dropped_run(rt)
        sender = await rt.app.start(_signals_in_step, run.id.to_text())
        assert isinstance(sender, horsies.Started), sender
        await _idle(rt)
        end = await rt.app.wait(sender.run, max_wait=timedelta(seconds=5))
        assert isinstance(end, horsies.Completed), end
        parsed = horsies.HeldCall.parse(end.value)
        assert isinstance(parsed, horsies.Ok) and isinstance(parsed.value, horsies.HeldSignal), end
        await _idle(rt)
        answer = await rt.app.held_answer(parsed.value)
    assert isinstance(answer, horsies.NotSignaled), answer
    assert isinstance(answer.reason, horsies.RunDroppedByRetention), answer


@pytest.mark.integration
@pytest.mark.asyncio
async def test_an_end_request_and_a_version_move_of_a_graph_run_answer_the_graph_that_the_run_is_of(
    db_url: str,
) -> None:
    async with await _open(db_url) as rt:
        ref = horsies.DurableRunRef.of_id(await _graph_run(rt))
        ended = await rt.app.request_end(ref, window=DAY, reason='stop')
        moved = await rt.app.move_to_version(ref, version=2, reason='next')
    assert isinstance(ended, horsies.NotApplied) and isinstance(ended.reason, horsies.RunOfAnotherDefinition), ended
    assert ended.reason.found == THE_GRAPH, ended
    assert isinstance(moved, horsies.NotApplied) and isinstance(moved.reason, horsies.RunOfAnotherDefinition), moved
    assert moved.reason.found == THE_GRAPH, moved


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_durable_body_that_asks_a_graph_run_to_end_or_to_move_or_signals_it_gets_the_graph_that_the_run_is_of(
    db_url: str,
) -> None:
    async with await _open(db_url) as rt:
        graph = await _graph_run(rt)
        asker = await rt.app.start(_asker, graph.to_text())
        assert isinstance(asker, horsies.Started), asker
        await _idle(rt)
        end = await rt.app.wait(asker.run, max_wait=timedelta(seconds=5))
    assert isinstance(end, horsies.Completed), end
    assert end.value == [GRAPH_NAME, GRAPH_NAME, GRAPH_NAME], end


@dataclass(frozen=True)
class _Read:
    """What a read answered. `definition`: the one that a refused read found, `None` for each other answer."""

    definition: str | None
    answer: str


# SAFETY: the outcome of any read or wait of the app. One arm names the only one that holds a definition.
def _read(outcome: object) -> _Read:
    answer = str(outcome)
    match outcome:
        case horsies.NotRead(reason=horsies.RunOfAnotherDefinition(found=found)):
            return _Read(found.name, answer)
        case _:
            return _Read(None, answer)


async def _reads_of_either_form(
    app: horsies.AsyncHorsies, run: horsies.AnyWorkflowRunRef, token: horsies.ChangeToken
) -> dict[str, _Read]:
    """What each read and each wait that takes a run of either form answers."""
    now = timedelta(0)
    return {
        'state': _read(await app.state(run)),
        'input': _read(await app.input(run)),
        'published': _read(await app.published(run, STATUS)),
        'end_hooks': _read(await app.end_hooks(run)),
        'history': _read(await app.history(run, page_size=10)),
        'wait': _read(await app.wait(run, max_wait=now)),
        'wait_change': _read(await app.wait_change(run, max_wait=now)),
        'wait_change after a token': _read(await app.wait_change(run, after=token, max_wait=now)),
        'wait_published': _read(await app.wait_published(run, STATUS, max_wait=now)),
        'wait_published after a token': _read(await app.wait_published(run, STATUS, after=token, max_wait=now)),
    }


async def _each_read_of_a_durable_ref(
    app: horsies.AsyncHorsies, run: horsies.AnyDurableRunRef, token: horsies.ChangeToken
) -> dict[str, _Read]:
    return {
        **await _reads_of_either_form(app, run, token),
        'steps': _read(await app.steps(run, page_size=10)),
        'step': _read(await app.step(run, 1, _echo)),
        'end_hooks of a step': _read(await app.end_hooks(run, step=1)),
    }


async def _each_read_of_a_graph_ref(
    app: horsies.AsyncHorsies, run: horsies.GraphRunRef[object, object], token: horsies.ChangeToken
) -> dict[str, _Read]:
    return {
        **await _reads_of_either_form(app, run, token),
        'steps': _read(await app.steps(run, page_size=10)),
        'step': _read(await app.step(run, 'node', _echo)),
        'end_hooks of a node': _read(await app.end_hooks(run, step='node')),
    }


async def _state_token(app: horsies.AsyncHorsies, run: horsies.AnyWorkflowRunRef) -> horsies.ChangeToken:
    seen = await app.wait_change(run, max_wait=timedelta(0))
    assert isinstance(seen, horsies.Seen), seen
    return seen.token


@pytest.mark.integration
@pytest.mark.asyncio
async def test_each_read_and_wait_by_a_ref_of_the_other_form_answers_the_workflow_of_the_run(db_url: str) -> None:
    async with await _open(db_url) as rt:
        receiver = await rt.app.start(_receiver, 1)
        graph = await rt.app.start(_graph, 1)
        assert isinstance(receiver, horsies.Started) and isinstance(graph, horsies.Started), (receiver, graph)
        await _idle(rt)
        receiver_id, graph_id = receiver.run.id, graph.run.id
        of_receiver = await _state_token(rt.app, receiver.run)
        of_graph = await _state_token(rt.app, graph.run)
        graph_ref, durable_ref = horsies.GraphRunRef.of_id, horsies.DurableRunRef.of_id
        receiver_as_graph = await _each_read_of_a_graph_ref(rt.app, graph_ref(receiver_id), of_receiver)
        graph_as_durable = await _each_read_of_a_durable_ref(rt.app, durable_ref(graph_id), of_graph)
        receiver_by_id = await _each_read_of_a_durable_ref(rt.app, durable_ref(receiver_id), of_receiver)
        graph_by_id = await _each_read_of_a_graph_ref(rt.app, graph_ref(graph_id), of_graph)
    for reads, found in [
        (receiver_as_graph, RECEIVER_NAME),
        (graph_as_durable, GRAPH_NAME),
        (receiver_by_id, None),
        (graph_by_id, None),
    ]:
        assert len(reads) == 13
        for call, read in reads.items():
            assert read.definition == found, f'{call}: {read.answer}'


# SAFETY: the outcome of any command of the app. One arm names the only one that holds a definition.
def _definition_that_a_command_found(outcome: object) -> str | None:
    match outcome:
        case horsies.NotApplied(reason=horsies.RunOfAnotherDefinition(found=found)):
            return found.name
        case _:
            return None


@pytest.mark.integration
@pytest.mark.asyncio
async def test_each_command_by_a_ref_of_the_other_form_answers_the_workflow_of_the_run_and_changes_nothing(db_url: str) -> None:
    stop, why = horsies.RunningSteps.STOP_RUNNING_STEPS, 'by another form'
    async with await _open(db_url) as rt:
        receiver = await rt.app.start(_receiver, 1)
        graph = await rt.app.start(_graph, 1)
        assert isinstance(receiver, horsies.Started) and isinstance(graph, horsies.Started), (receiver, graph)
        as_graph = horsies.GraphRunRef.of_id(receiver.run.id)
        as_durable = horsies.DurableRunRef.of_id(graph.run.id)
        of_the_receiver: list[object] = [
            await rt.app.pause(as_graph, reason=why),
            await rt.app.resume(as_graph, reason=why),
            await rt.app.fail(as_graph, running_steps=stop, reason=why),
            await rt.app.cancel(as_graph, running_steps=stop, reason=why),
        ]
        of_the_graph: list[object] = [
            await rt.app.pause(as_durable, reason=why),
            await rt.app.request_end(as_durable, window=timedelta(minutes=1), reason=why),
            await rt.app.move_to_version(as_durable, version=2, reason=why),
            await rt.app.cancel(as_durable, running_steps=stop, reason=why),
        ]
        paused = await rt.app.pause(horsies.DurableRunRef.of_id(receiver.run.id), reason='by its own form')
    assert [_definition_that_a_command_found(outcome) for outcome in of_the_receiver] == [RECEIVER_NAME] * 4, of_the_receiver
    assert [_definition_that_a_command_found(outcome) for outcome in of_the_graph] == [GRAPH_NAME] * 4, of_the_graph
    assert isinstance(paused, horsies.Applied), paused


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_signal_by_a_ref_of_the_other_form_answers_the_workflow_of_the_run_and_sends_nothing(db_url: str) -> None:
    async with await _open(db_url) as rt:
        started = await rt.app.start(_receiver, 1)
        assert isinstance(started, horsies.Started), started
        await _idle(rt)
        other_form = horsies.GraphRunRef.of_id(started.run.id)
        now = await rt.app.signal(other_form, _Go(tag='now'))
        async with await psycopg.AsyncConnection.connect(db_url) as connection:
            async with connection.transaction():
                held = await rt.app.transaction(connection).after_commit.signal(other_form, _Go(tag='held'))
        assert isinstance(held, horsies.SignalHeld), held
        await _idle(rt)
        later = await rt.app.held_answer(held.call)
        waits = await rt.app.wait(started.run, max_wait=timedelta(0))
        own_form = await rt.app.signal(horsies.DurableRunRef.of_id(started.run.id), _Go(tag='own'))
    assert _found_by_signal(now) == RECEIVER_NAME, now
    assert _found_by_signal(later) == RECEIVER_NAME, later
    assert isinstance(waits, horsies.StillOpen), waits
    assert isinstance(own_form, horsies.Signaled), own_form


async def _cancelled_runs(rt: horsies.TestRuntime) -> tuple[horsies.TaskRunId, horsies.WorkflowRunId]:
    """A run of `_echo` and a run of `_receiver` that were cancelled, so a rerun takes them."""
    sent = await rt.app.send(_echo, 1)
    started = await rt.app.start(_receiver, 1)
    assert isinstance(sent, horsies.Sent) and isinstance(started, horsies.Started), (sent, started)
    for cancelled in (
        await rt.app.cancel(sent.run, scope=horsies.CancelScope.STOP_IF_RUNNING, reason='not needed'),
        await rt.app.cancel(
            started.run, running_steps=horsies.RunningSteps.STOP_RUNNING_STEPS, reason='not needed'
        ),
    ):
        assert isinstance(cancelled, horsies.Applied), cancelled
    await _idle(rt)
    return sent.run.id, started.run.id


# SAFETY: the outcome of any rerun: of a task run or a workflow run, by the app or in a transaction, with or without a key.
def _source_found(outcome: object) -> str | None:
    """The definition that a refused rerun found; `None` for each other answer."""
    match outcome:
        case horsies.NotRerun(reason=horsies.RunOfAnotherDefinition(found=found)):
            return found.name
        case _:
            return None


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_rerun_by_a_ref_of_another_definition_answers_the_definition_of_the_run(db_url: str) -> None:
    async with await _open(db_url) as rt:
        task_run, workflow_run = await _cancelled_runs(rt)
        task, workflow = _other_task.ref(task_run), _asker.ref(workflow_run)
        key = horsies.Once('again', keep=DAY)
        of_task: list[object] = [
            await rt.app.rerun(task, reason='again'),
            await rt.app.rerun_keyed(task, reason='again', key=key),
        ]
        of_workflow: list[object] = [
            await rt.app.rerun(workflow, reason='again'),
            await rt.app.rerun_keyed(workflow, reason='again', key=key),
        ]
        async with await psycopg.AsyncConnection.connect(db_url) as connection:
            async with connection.transaction():
                transaction = rt.app.transaction(connection)
                of_task.append(await transaction.now.rerun(task, reason='again'))
                of_task.append(await transaction.after_commit.rerun_keyed(task, reason='again', key=key))
                of_workflow.append(await transaction.now.rerun(workflow, reason='again'))
                of_workflow.append(await transaction.after_commit.rerun_keyed(workflow, reason='again', key=key))
        same_task = await rt.app.rerun(_echo.ref(task_run), reason='again')
        same_workflow = await rt.app.rerun(_receiver.ref(workflow_run), reason='again')
    for outcomes, found in [(of_task, ECHO_NAME), (of_workflow, RECEIVER_NAME)]:
        for outcome in outcomes:
            assert _source_found(outcome) == found, outcome
    assert isinstance(same_task, horsies.Rerun), same_task
    assert isinstance(same_workflow, horsies.Rerun), same_workflow


# From the call to this time are about 240 years: the due time is in the year 2266, and the latest time that every client
# reads is in 2255.
_TOO_LATE = timedelta(days=240 * 365)
_LATE = timedelta(days=200 * 365)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_delay_that_ends_after_the_latest_readable_time_is_refused_and_a_shorter_one_is_taken(db_url: str) -> None:
    async with await _open(db_url) as rt:
        sent = await rt.app.send(_echo, 1, delay=_TOO_LATE)
        batch = await rt.app.send_batch(_echo, [horsies.SendItem(1), horsies.SendItem(2, delay=_TOO_LATE)])
        started = await rt.app.start(_receiver, 1, delay=_TOO_LATE)
        late = await rt.app.send(_echo, 1, delay=_LATE)
        # Each time is readable, and the two lengths together end after the latest readable one.
        send_start_by = await rt.app.send(_echo, 1, delay=_LATE, start_by=horsies.FirstAttempt(_LATE))
        start_deadline = await rt.app.start(_receiver, 1, delay=_LATE, deadline=_LATE)
    for refused, field in (
        (sent, 'delay'),
        (batch, 'delay'),
        (started, 'delay'),
        (send_start_by, 'start_by'),
        (start_deadline, 'deadline'),
    ):
        assert isinstance(refused, (horsies.NotSent, horsies.NotStarted)), refused
        reason = refused.reason
        if isinstance(reason, horsies.BatchItemRefused):
            assert (refused, reason.item) == (batch, 1), refused
            reason = reason.cause
        assert isinstance(reason, horsies.InvalidCall), refused
        assert reason.code is horsies.InvalidCallCode.DUE_TIME_OVER_MAXIMUM, refused
        assert field in reason.field, refused
    assert isinstance(late, horsies.Sent), late
