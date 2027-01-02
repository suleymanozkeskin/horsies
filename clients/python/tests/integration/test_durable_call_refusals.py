"""The refusals of the calls of a durable body: each one is the typed answer of its call, before anything is written,
and a refusal that the body never looks at ends the run as one that the core gives does."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Never, cast

import pytest

import perennial

import perennial.sets
import perennial._core as _core
from perennial._catalog.defaults import STORED_VALUE_MAXIMUM
from tests.flow_support import FLOW_TASKS, FlowError, Num, ok_task, open_runtime, run_idle, run_state_of, task_run_count
from tests.task_support import WEEK

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

BAD_TEXT = 'bad \ud800 text'
"""A text with a lone surrogate: UTF-8 cannot encode it."""

NO_ZONE = datetime(2030, 1, 1, 12, 0, 0)
"""A datetime that names no time zone."""

LONG_AGO = datetime(2020, 1, 1, tzinfo=UTC)

HOUR = timedelta(hours=1)
MINUTE = timedelta(minutes=1)
LONG_KEY = perennial.Once('refusals_long', keep=timedelta.max)
"""A key whose window has more microseconds than the wire can carry."""


def _some_quarantine() -> perennial.QuarantineId:
    """The id of a quarantine that no run of the test has: the call under test is refused before it is used."""
    parsed = perennial.QuarantineId.parse(_core.format_quarantine_id(1))
    assert isinstance(parsed, perennial.Ok), parsed
    return parsed.value


@perennial.signal('refusals_go', buffer_limit=8)
@dataclass(frozen=True)
class Go(perennial.Signal[str]):
    n: int


@perennial.signal('refusals_other', buffer_limit=8)
@dataclass(frozen=True)
class Other(perennial.Signal):
    n: int


@dataclass(frozen=True)
class Undecorated(perennial.Signal):
    n: int


STAGE = perennial.PublishedValue('stage', int)


@perennial.durable_function(
    'refusals_target', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.after(HOUR), retention=WEEK, signals=(Go,)
)
async def target(ctx: perennial.AsyncWorkflowContext, value: int) -> perennial.WorkflowResult[int]:
    """Waits for a signal that no test sends, so it stays open for the commands."""
    match await ctx.wait(Go.arrival(), until=timedelta(minutes=30)):
        case perennial.SignalReceived() | perennial.TimeReached():
            return perennial.Ok(value)


@dataclass(frozen=True)
class Ask:
    call: str
    run: perennial.WorkflowRunId


def _refusal_text(outcome: perennial.sets.AnyOutcome) -> str:
    """`<outcome> <code> <field>` for a call that was refused as invalid, else the text of the outcome."""
    match outcome:
        case (
            perennial.NotApplied(reason=perennial.InvalidCall(code=perennial.InvalidCallCode() as code, field=str() as field))
            | perennial.NotSent(reason=perennial.InvalidCall(code=perennial.InvalidCallCode() as code, field=str() as field))
            | perennial.NotStarted(reason=perennial.InvalidCall(code=perennial.InvalidCallCode() as code, field=str() as field))
            | perennial.NotSignaled(reason=perennial.InvalidCall(code=perennial.InvalidCallCode() as code, field=str() as field))
            | perennial.NotSignaledOrStarted(
                reason=perennial.InvalidCall(code=perennial.InvalidCallCode() as code, field=str() as field)
            )
        ):
            return f'{type(outcome).__name__} {code.value} {field}'
        case _:
            return repr(outcome)


@perennial.durable_function(
    'refusals_commands', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.after(HOUR), retention=WEEK, other_targets=(target,)
)
async def commands(ctx: perennial.AsyncWorkflowContext, ask: Ask) -> perennial.WorkflowResult[str]:
    run = target.ref(ask.run)
    match ask.call:
        case 'cancel_task':
            sent = await ctx.send(ok_task, Num(n=1))
            assert isinstance(sent, perennial.Sent), sent
            return perennial.Ok(
                _refusal_text(await ctx.cancel(sent.run, scope=perennial.CancelScope.STOP_IF_RUNNING, reason=BAD_TEXT))
            )
        case 'cancel_workflow':
            answer: perennial.sets.AnyOutcome = await ctx.cancel(
                run, running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS, reason=BAD_TEXT
            )
        case 'pause':
            answer = await ctx.pause(run, reason=BAD_TEXT)
        case 'resume':
            answer = await ctx.resume(run, reason=BAD_TEXT)
        case 'unblock':
            answer = await ctx.unblock(run, quarantine=_some_quarantine(), reason=BAD_TEXT)
        case 'fail':
            answer = await ctx.fail(run, running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS, reason=BAD_TEXT)
        case 'request_end':
            answer = await ctx.request_end(run, window=MINUTE, reason=BAD_TEXT)
        case _:
            answer = await ctx.move_to_version(run, version=1, reason=BAD_TEXT)
    return perennial.Ok(_refusal_text(answer))


@perennial.durable_function(
    'refusals_commands_blocking',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(HOUR),
    retention=WEEK,
    other_targets=(target,),
)
def commands_blocking(ctx: perennial.WorkflowContext, ask: Ask) -> perennial.WorkflowResult[str]:
    run = target.ref(ask.run)
    match ask.call:
        case 'cancel_task':
            sent = ctx.send(ok_task, Num(n=1))
            assert isinstance(sent, perennial.Sent), sent
            return perennial.Ok(
                _refusal_text(ctx.cancel(sent.run, scope=perennial.CancelScope.STOP_IF_RUNNING, reason=BAD_TEXT))
            )
        case 'cancel_workflow':
            answer: perennial.sets.AnyOutcome = ctx.cancel(run, running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS, reason=BAD_TEXT)
        case 'pause':
            answer = ctx.pause(run, reason=BAD_TEXT)
        case 'resume':
            answer = ctx.resume(run, reason=BAD_TEXT)
        case 'unblock':
            answer = ctx.unblock(run, quarantine=_some_quarantine(), reason=BAD_TEXT)
        case 'fail':
            answer = ctx.fail(run, running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS, reason=BAD_TEXT)
        case 'request_end':
            answer = ctx.request_end(run, window=MINUTE, reason=BAD_TEXT)
        case _:
            answer = ctx.move_to_version(run, version=1, reason=BAD_TEXT)
    return perennial.Ok(_refusal_text(answer))


COMMANDS = ('cancel_task', 'cancel_workflow', 'pause', 'resume', 'unblock', 'fail', 'request_end', 'move_to_version')


async def _open_target(runtime: perennial.TestRuntime) -> perennial.DurableRunRef[int, int, Never]:
    started = await runtime.app.start(target, 1)
    assert isinstance(started, perennial.Started), started
    await run_idle(runtime)
    return started.run


async def _ended_with(
    runtime: perennial.TestRuntime, body: perennial.DurableFunction[Ask, str, Never], ask: Ask
) -> perennial.sets.DurableWaitOutcome[str, Never]:
    started = await runtime.app.start(body, ask)
    assert isinstance(started, perennial.Started), started
    await run_idle(runtime)
    return await runtime.app.wait(started.run, max_wait=timedelta(seconds=5))


@pytest.mark.parametrize('call', COMMANDS)
@pytest.mark.parametrize('body', [commands, commands_blocking], ids=['async', 'blocking'])
async def test_a_command_of_a_durable_body_refuses_a_reason_that_utf8_cannot_encode(
    db_url: str, body: perennial.DurableFunction[Ask, str, Never], call: str
) -> None:
    runtime = await open_runtime(
        perennial.Definitions(tasks=FLOW_TASKS, workflows=(target, commands, commands_blocking)), db_url
    )
    async with runtime:
        run = await _open_target(runtime)
        ended = await _ended_with(runtime, body, Ask(call=call, run=run.id))
        state = await run_state_of(runtime, run)
    assert ended == perennial.Completed('NotApplied TEXT_NOT_UTF8 reason')
    assert isinstance(state, perennial.WorkflowRunOpen), state


# --- what the call of the app refuses, the call of a durable body refuses too


@perennial.durable_function(
    'refusals_inputs',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(HOUR),
    retention=WEEK,
    other_targets=(target,),
)
async def inputs(ctx: perennial.AsyncWorkflowContext, ask: Ask) -> perennial.WorkflowResult[str]:
    run = target.ref(ask.run)
    # SAFETY: the test gives values that do not fit the declared type, which an untyped caller can do.
    wrong_num, wrong_int = cast('Num', {'text': 'no number'}), cast('int', 'no number')
    once = perennial.Once('refusals', keep=MINUTE)
    match ask.call:
        case 'send_input':
            answer: perennial.sets.AnyOutcome = await ctx.send(ok_task, wrong_num)
        case 'start_input':
            answer = await ctx.start(target, wrong_int)
        case 'signal_payload':
            answer = await ctx.signal(run, Go(n=wrong_int))
        case 'signal_or_start_input':
            answer = await ctx.signal_or_start(target, wrong_int, Go(n=1), key=once)
        case 'signal_or_start_payload':
            answer = await ctx.signal_or_start(target, 1, Go(n=wrong_int), key=once)
        case 'send_delay':
            answer = await ctx.send(ok_task, Num(n=1), delay=NO_ZONE)
        case 'send_start_by':
            answer = await ctx.send(ok_task, Num(n=1), start_by=perennial.FirstAttempt(NO_ZONE))
        case 'start_delay':
            answer = await ctx.start(target, 1, delay=NO_ZONE)
        case 'send_long_delay':
            answer = await ctx.send(ok_task, Num(n=1), delay=timedelta.max)
        case 'start_long_deadline':
            answer = await ctx.start(target, 1, deadline=timedelta.max)
        case 'send_long_key':
            answer = await ctx.send_keyed(ok_task, Num(n=1), key=LONG_KEY)
        case 'start_long_key':
            answer = await ctx.start_keyed(target, 1, key=LONG_KEY)
        case 'signal_or_start_long_key':
            answer = await ctx.signal_or_start(target, 1, Go(n=1), key=LONG_KEY)
        case 'signal_undecorated':
            answer = await ctx.signal(run, Undecorated(n=1))
        case 'signal_undeclared':
            answer = await ctx.signal(run, Other(n=1))
        case _:
            first = await ctx.signal_or_start(target, 1, Go(n=1), key=once)
            assert isinstance(first, (perennial.StartedWithSignal, perennial.SignaledOpenRun)), first
            answer = await ctx.signal_or_start(target, 1, Other(n=1), key=once)
    return perennial.Ok(_refusal_text(answer))


@pytest.mark.parametrize(
    ('call', 'expected'),
    [
        ('send_input', 'NotSent INPUT_REFUSED input'),
        ('start_input', 'NotStarted INPUT_REFUSED input'),
        ('signal_payload', 'NotSignaled PAYLOAD_REFUSED payload'),
        ('signal_or_start_input', 'NotSignaledOrStarted INPUT_REFUSED input'),
        ('signal_or_start_payload', 'NotSignaledOrStarted PAYLOAD_REFUSED payload'),
        ('send_delay', 'NotSent TIME_ZONE_MISSING delay'),
        ('send_start_by', 'NotSent TIME_ZONE_MISSING start_by'),
        ('start_delay', 'NotStarted TIME_ZONE_MISSING delay'),
        ('send_long_delay', 'NotSent DURATION_OUT_OF_RANGE delay'),
        ('start_long_deadline', 'NotStarted DURATION_OUT_OF_RANGE deadline'),
        ('send_long_key', 'NotSent DURATION_OUT_OF_RANGE key.keep'),
        ('start_long_key', 'NotStarted DURATION_OUT_OF_RANGE key.keep'),
        ('signal_or_start_long_key', 'NotSignaledOrStarted DURATION_OUT_OF_RANGE key.keep'),
        ('signal_undecorated', 'NotSignaled SIGNAL_NOT_DECLARED payload'),
        ('signal_undeclared', 'NotSignaled SIGNAL_NOT_DECLARED payload'),
        ('signal_or_start_undeclared', 'NotSignaledOrStarted SIGNAL_NOT_DECLARED payload'),
    ],
)
async def test_a_call_of_a_durable_body_answers_a_value_or_a_time_that_does_not_fit_as_the_app_does(
    db_url: str, call: str, expected: str
) -> None:
    runtime = await open_runtime(perennial.Definitions(tasks=FLOW_TASKS, workflows=(target, inputs)), db_url)
    async with runtime:
        run = await _open_target(runtime)
        ended = await _ended_with(runtime, inputs, Ask(call=call, run=run.id))
        sent_tasks = await task_run_count(db_url)
    assert ended == perennial.Completed(expected)
    assert sent_tasks == 0


@perennial.signal('refusals_question', buffer_limit=8)
@dataclass(frozen=True)
class Question(perennial.Signal[int]):
    text: str


@perennial.durable_function(
    'refusals_wrong_values',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(HOUR),
    retention=WEEK,
    other_targets=(ok_task, target),
    signals=(Question,),
    published=(STAGE,),
)
async def wrong_values(ctx: perennial.AsyncWorkflowContext, call: str) -> perennial.WorkflowResult[int]:
    # SAFETY: the test gives values that do not fit the declared type, which an untyped caller can do.
    wrong_num, wrong_int = cast('Num', {'text': 'no number'}), cast('int', 'no number')
    match call:
        case 'run_step':
            perennial.ignore(await ctx.run_step(ok_task, wrong_num))
        case 'start_step':
            _ = await ctx.start_step(ok_task, wrong_num)
        case 'run_child':
            perennial.ignore(await ctx.run_child(target, wrong_int))
        case 'publish':
            await ctx.publish(STAGE, wrong_int)
        case 'reply':
            match await ctx.wait(Question.arrival(), until=MINUTE):
                case perennial.SignalReceived() as received:
                    await ctx.reply(received, wrong_int)
                case perennial.TimeReached():
                    pass
        case 'new_segment':
            # SAFETY: the test gives a value that does not fit the declared type, which an untyped caller can do.
            match ctx.new_segment(wrong_values, cast('str', 5)):
                case perennial.Ok(segment):
                    return segment
                case perennial.Err(refused):
                    raise AssertionError(refused)
        case _:
            return perennial.Ok(wrong_int)
    return perennial.Ok(0)


@pytest.mark.parametrize(
    ('call', 'subject', 'what'),
    [
        ('run_step', 'ctx.run_step', 'the step input cannot be encoded'),
        ('start_step', 'ctx.start_step', 'the step input cannot be encoded'),
        ('run_child', 'ctx.run_child', 'the step input cannot be encoded'),
        ('publish', 'ctx.publish', 'the value cannot be encoded'),
        ('reply', 'ctx.reply', 'the reply value cannot be encoded'),
        ('new_segment', 'ctx.new_segment', 'the carried input cannot be encoded'),
    ],
)
async def test_a_value_of_a_durable_body_that_does_not_fit_its_declared_type_is_a_defect_before_it_is_stored(
    db_url: str, call: str, subject: str, what: str
) -> None:
    runtime = await open_runtime(perennial.Definitions(tasks=FLOW_TASKS, workflows=(target, wrong_values)), db_url)
    async with runtime:
        started = await runtime.app.start(wrong_values, call)
        assert isinstance(started, perennial.Started), started
        await run_idle(runtime)
        if call == 'reply':
            asked = await runtime.app.signal(started.run, Question(text='how many?'))
            assert isinstance(asked, perennial.Signaled), asked
            await run_idle(runtime)
        state = await run_state_of(runtime, started.run)
        sent_tasks = await task_run_count(db_url)
    assert isinstance(state, perennial.WorkflowRunQuarantined), state
    assert state.quarantine.reason is perennial.QuarantineReason.WORKFLOW_CODE_RAISED, state
    assert subject in state.quarantine.detail and what in state.quarantine.detail, state
    assert sent_tasks == 0


async def test_a_returned_value_of_another_type_holds_the_run_with_the_reason_of_the_return(db_url: str) -> None:
    runtime = await open_runtime(perennial.Definitions(tasks=FLOW_TASKS, workflows=(target, wrong_values)), db_url)
    async with runtime:
        started = await runtime.app.start(wrong_values, 'return')
        assert isinstance(started, perennial.Started), started
        await run_idle(runtime)
        state = await run_state_of(runtime, started.run)
    assert isinstance(state, perennial.WorkflowRunQuarantined), state
    assert state.quarantine.reason is perennial.QuarantineReason.RETURN_TYPE_MISMATCH, state
    assert state.quarantine.detail.startswith('the return value cannot be stored: '), state


# --- a refusal that the body never looks at


@perennial.durable_function(
    'refusals_not_looked_at',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(HOUR),
    retention=WEEK,
    other_targets=(target,),
)
async def not_looked_at(ctx: perennial.AsyncWorkflowContext, ask: Ask) -> perennial.WorkflowResult[str]:
    """Makes a call that is refused before it leaves the client, and ends as if it had worked."""
    run = target.ref(ask.run)
    bad_key = perennial.Once(BAD_TEXT, keep=MINUTE)
    match ask.call:
        case 'send_keyed':
            answer: perennial.sets.AnyOutcome = await ctx.send_keyed(ok_task, Num(n=1), key=bad_key)
        case 'start_keyed':
            answer = await ctx.start_keyed(target, 1, key=bad_key)
        case 'signal':
            answer = await ctx.signal(run, Go(n=1), match_key=BAD_TEXT)
        case 'signal_or_start':
            answer = await ctx.signal_or_start(target, 1, Go(n=1), key=bad_key)
        case _:
            answer = await ctx.pause(run, reason=BAD_TEXT)
    return perennial.Ok(type(answer).__name__)


@pytest.mark.parametrize(
    ('call', 'named_call', 'outcome'),
    [
        ('send_keyed', 'SEND', 'NotSent'),
        ('start_keyed', 'START', 'NotStarted'),
        ('signal', 'SIGNAL', 'NotSignaled'),
        ('signal_or_start', 'SIGNAL_OR_START', 'NotSignaledOrStarted'),
        ('pause', 'PAUSE_WORKFLOW_RUN', 'NotApplied'),
    ],
)
async def test_a_refusal_of_a_durable_call_that_nobody_looks_at_ends_the_run_as_unhandled(
    db_url: str, call: str, named_call: str, outcome: str
) -> None:
    runtime = await open_runtime(perennial.Definitions(tasks=FLOW_TASKS, workflows=(target, not_looked_at)), db_url)
    async with runtime:
        run = await _open_target(runtime)
        ended = await _ended_with(runtime, not_looked_at, Ask(call=call, run=run.id))
    assert isinstance(ended, perennial.NotCompleted), ended
    assert isinstance(ended.reason, perennial.BuiltInFailure), ended
    assert ended.reason.code is perennial.BuiltInCode.UNHANDLED_FAILED_OUTCOME, ended
    assert named_call in (ended.reason.detail or '') and outcome in (ended.reason.detail or ''), ended


# --- two calls at the same time


@perennial.durable_function(
    'refusals_two_at_once', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.after(HOUR), retention=WEEK
)
async def two_at_once(ctx: perennial.AsyncWorkflowContext, count: int) -> perennial.WorkflowResult[int]:
    """Makes two calls at the same time, catches what they raise, and ends as if both had answered."""
    together = asyncio.gather  # a name of its own: the check refuses a call of `asyncio.gather`
    answers = await together(ctx.now(), ctx.new_id(), return_exceptions=True)
    return perennial.Ok(count + sum(isinstance(answer, perennial.PerennialDefect) for answer in answers))


async def test_two_calls_of_a_body_at_the_same_time_hold_the_run_also_when_the_body_catches_the_refusal(
    db_url: str,
) -> None:
    runtime = await open_runtime(perennial.Definitions(tasks=FLOW_TASKS, workflows=(two_at_once,)), db_url)
    async with runtime:
        started = await runtime.app.start(two_at_once, 0)
        assert isinstance(started, perennial.Started), started
        await run_idle(runtime)
        state = await run_state_of(runtime, started.run)
    assert isinstance(state, perennial.WorkflowRunQuarantined), state
    assert state.quarantine.reason is perennial.QuarantineReason.WORKFLOW_CODE_RAISED, state.quarantine
    assert 'while another context call runs' in state.quarantine.detail, state.quarantine


# --- a refused call whose answer holds no refusal


@perennial.durable_function(
    'refusals_hidden', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.after(HOUR), retention=WEEK, other_targets=(ok_task,)
)
async def hides_a_refusal(ctx: perennial.AsyncWorkflowContext, call: str) -> perennial.WorkflowResult[str]:
    """Makes a call that the engine refuses, catches what it raises, and ends as if the call had worked."""
    try:
        match call:
            case 'start_step':
                _ = await ctx.start_step(ok_task, Num(n=1), start_by=perennial.FirstAttempt(timedelta(0)))
            case _:
                await ctx.sleep(timedelta(0))
    except perennial.PerennialDefect:  # kein-slop: ignore[no-swallowed-failure] -- the test reads what the run makes of a defect that its body hides
        return perennial.Ok('hidden')
    return perennial.Ok('answered')


@pytest.mark.parametrize(
    ('call', 'code'), [('start_step', 'DEADLINE_NOT_AFTER_DUE_TIME'), ('sleep', 'DURATION_OUT_OF_RANGE')]
)
async def test_a_body_that_catches_the_defect_of_a_refused_call_and_returns_is_quarantined_with_the_call(
    db_url: str, call: str, code: str
) -> None:
    runtime = await open_runtime(perennial.Definitions(tasks=FLOW_TASKS, workflows=(hides_a_refusal,)), db_url)
    async with runtime:
        started = await runtime.app.start(hides_a_refusal, call)
        assert isinstance(started, perennial.Started), started
        await run_idle(runtime)
        state = await run_state_of(runtime, started.run)
        sent_tasks = await task_run_count(db_url)
    assert isinstance(state, perennial.WorkflowRunQuarantined), state
    assert state.quarantine.reason is perennial.QuarantineReason.WORKFLOW_CODE_RAISED, state.quarantine
    assert f'ctx.{call} is refused: ' in state.quarantine.detail and f'({code})' in state.quarantine.detail, state.quarantine
    assert sent_tasks == 0


# --- a step whose deadline passed before its start

_LATE_ENDS_SEEN: list[str] = []
"""The end of the late step in each wake-up of `runs_a_late_step`."""


def _end_text(end: perennial.sets.StepOutcome[int, FlowError]) -> str:
    match end:
        case perennial.NotCompleted(reason=perennial.DeadlinePassed() as passed):
            return f'{passed.code.value} {passed.ended_at.isoformat()}'
        case _:
            return repr(end)


@perennial.durable_function(
    'refusals_late_step', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.after(HOUR), retention=WEEK, other_targets=(ok_task,)
)
async def runs_a_late_step(ctx: perennial.AsyncWorkflowContext, call: str) -> perennial.WorkflowResult[str]:
    """Makes a step whose deadline is a time in the past, reads its end, and sleeps, so that a second wake-up replays it."""
    late = perennial.FirstAttempt(LONG_AGO)
    match call:
        case 'run_step':
            end = await ctx.run_step(ok_task, Num(n=1), start_by=late)
        case _:
            (end,) = await ctx.wait_all(await ctx.start_step(ok_task, Num(n=1), start_by=late))
    text = _end_text(end)
    _LATE_ENDS_SEEN.append(text)
    await ctx.sleep(MINUTE)
    return perennial.Ok(text)


@pytest.mark.parametrize('call', ['run_step', 'start_step'])
async def test_a_step_whose_deadline_passed_before_its_start_ends_with_the_deadline_at_each_replay(db_url: str, call: str) -> None:
    _LATE_ENDS_SEEN.clear()
    runtime = await open_runtime(perennial.Definitions(tasks=FLOW_TASKS, workflows=(runs_a_late_step,)), db_url)
    async with runtime:
        started = await runtime.app.start(runs_a_late_step, call)
        assert isinstance(started, perennial.Started), started
        await run_idle(runtime)
        assert isinstance(await runtime.clock.advance(2 * MINUTE), perennial.Ok)
        await run_idle(runtime)
        ended = await runtime.app.wait(started.run, max_wait=timedelta(seconds=5))
        sent_tasks = await task_run_count(db_url)
    assert isinstance(ended, perennial.Completed), (ended, _LATE_ENDS_SEEN)
    assert ended.value.startswith('DEADLINE_PASSED_BEFORE_ATTEMPT '), ended
    assert len(_LATE_ENDS_SEEN) >= 2 and set(_LATE_ENDS_SEEN) == {ended.value}, _LATE_ENDS_SEEN
    assert sent_tasks == 0


# --- commands that change nothing


@perennial.durable_function(
    'refusals_held_version',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(HOUR),
    retention=WEEK,
    other_targets=(target,),
)
async def held_version(ctx: perennial.AsyncWorkflowContext, run: perennial.WorkflowRunId) -> perennial.WorkflowResult[str]:
    match await ctx.move_to_version(target.ref(run), version=1, reason='it is there already'):
        case perennial.VersionMoveRecorded(version=version):
            return perennial.Ok(f'version {version}')
        case other:
            return perennial.Ok(repr(other))


async def test_a_move_of_a_durable_body_to_the_version_that_the_run_holds_answers_that_version(db_url: str) -> None:
    runtime = await open_runtime(perennial.Definitions(tasks=FLOW_TASKS, workflows=(target, held_version)), db_url)
    async with runtime:
        run = await _open_target(runtime)
        by_app = await runtime.app.move_to_version(run, version=1, reason='it is there already')
        started = await runtime.app.start(held_version, run.id)
        assert isinstance(started, perennial.Started), started
        await run_idle(runtime)
        ended = await runtime.app.wait(started.run, max_wait=timedelta(seconds=5))
    assert by_app == perennial.VersionMoveRecorded(version=1)
    assert ended == perennial.Completed('version 1')


# --- an input that is too large to store

_ONE_MIB = 1024 * 1024

TOO_LARGE: dict[str, list[str]] = {
    'above_the_limit': ['x' * 70_000],
    'above_the_maximum': ['x' * _ONE_MIB] * (STORED_VALUE_MAXIMUM // _ONE_MIB),
}
"""An input above the stored value limit that `LARGE_INPUTS` declares, and one above the largest stored value. The second holds
many references to one text, so it takes 1 MiB; the quotes and the commas of its JSON put it above the maximum."""

child_ids: list[perennial.WorkflowRunId] = []
"""The id of the refused child at each wake-up of `gives_large_inputs`."""


@perennial.task('refusals_large_task', execution=perennial.Execution.SHARED, timeout=MINUTE, retention=WEEK)
async def takes_texts(attempt: perennial.AsyncAttempt, value: list[str]) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(len(value))


@perennial.database_step_task('refusals_large_database_step', timeout=MINUTE, retry=perennial.Retry.none())
async def database_step_takes_texts(tx: perennial.AsyncCallerTransaction, value: list[str]) -> perennial.DatabaseStepResult[int]:
    _ = tx
    return perennial.Ok(len(value))


@perennial.durable_function(
    'refusals_large_child', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.after(HOUR), retention=WEEK
)
async def child_takes_texts(ctx: perennial.AsyncWorkflowContext, value: list[str]) -> perennial.WorkflowResult[int]:
    _ = ctx
    return perennial.Ok(len(value))


def _step_end_text(end: perennial.sets.StepOutcome[int, Never] | perennial.sets.ChildOutcome[int, Never]) -> str:
    match end:
        case perennial.NotCompleted(reason=perennial.BuiltInFailure(code=code)):
            return code.value
        case other:
            return repr(other)


@dataclass(frozen=True)
class LargeAsk:
    call: str
    size: str
    texts: list[str]


@perennial.durable_function(
    'refusals_large_inputs',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(HOUR),
    retention=WEEK,
    other_targets=(takes_texts, database_step_takes_texts, child_takes_texts),
)
async def gives_large_inputs(ctx: perennial.AsyncWorkflowContext, ask: LargeAsk) -> perennial.WorkflowResult[str]:
    """Gives an input that is too large to one call. The sleep makes a second wake-up, which replays the refusal."""
    texts = TOO_LARGE[ask.size]
    match ask.call:
        case 'run_step':
            text = _step_end_text(await ctx.run_step(takes_texts, texts))
        case 'start_step':
            step = await ctx.start_step(takes_texts, texts)
            await ctx.sleep(MINUTE)
            text = _step_end_text((await ctx.wait_all(step))[0])
        case 'start_steps':
            steps = await ctx.start_steps(takes_texts, [perennial.StepItem(['small']), perennial.StepItem(texts)])
            await ctx.sleep(MINUTE)
            small, large = await ctx.wait_all_list(steps)
            assert small == perennial.Completed(1), small
            text = _step_end_text(large)
        case 'run_inline_step':
            text = _step_end_text(await ctx.run_inline_step(takes_texts, texts))
        case 'run_database_step':
            text = _step_end_text(await ctx.run_database_step(database_step_takes_texts, texts))
        case 'run_child':
            text = _step_end_text(await ctx.run_child(child_takes_texts, texts))
        case 'start_child':
            child = await ctx.start_child(child_takes_texts, texts, when_parent_ends=perennial.ChildAtParentEnd.CANCEL)
            child_ids.append(child.run.id)
            await ctx.sleep(MINUTE)
            text = _step_end_text((await ctx.wait_all(child))[0])
        case _:
            match ctx.new_segment(gives_large_inputs, LargeAsk(ask.call, ask.size, texts)):
                case perennial.Ok(value=segment):
                    return segment
                case perennial.Err(error=perennial.InvalidCall(code=code)):
                    return perennial.Ok(code.value)
                case perennial.Err(error=refused):
                    return perennial.Ok(repr(refused))
    await ctx.sleep(MINUTE)
    return perennial.Ok(text)


LARGE_INPUTS = perennial.Definitions(
    tasks=(takes_texts, database_step_takes_texts),
    workflows=(child_takes_texts, gives_large_inputs),
    cluster=perennial.Cluster(stored_value_limit=perennial.StoredValueLimit.at_most_bytes(65_536)),
)


@pytest.mark.parametrize('size', list(TOO_LARGE))
@pytest.mark.parametrize(
    ('call', 'code'),
    [
        ('run_step', 'STEP_INPUT_REFUSED'),
        ('start_step', 'STEP_INPUT_REFUSED'),
        ('start_steps', 'STEP_INPUT_REFUSED'),
        ('run_inline_step', 'STEP_INPUT_REFUSED'),
        ('run_database_step', 'STEP_INPUT_REFUSED'),
        ('run_child', 'STEP_INPUT_REFUSED'),
        ('start_child', 'STEP_INPUT_REFUSED'),
        ('new_segment', 'VALUE_TOO_LARGE'),
    ],
)
async def test_an_input_that_is_too_large_is_an_answer_of_the_call_and_the_run_goes_on(
    db_url: str, call: str, code: str, size: str
) -> None:
    child_ids.clear()
    runtime = await open_runtime(LARGE_INPUTS, db_url)
    async with runtime:
        started = await runtime.app.start(gives_large_inputs, LargeAsk(call, size, []))
        assert isinstance(started, perennial.Started), started
        for _ in range(3):
            await run_idle(runtime)
            await runtime.clock.advance(MINUTE)
        await run_idle(runtime)
        ended = await runtime.app.wait(started.run, max_wait=timedelta(seconds=5))
    assert ended == perennial.Completed(code)
    if call == 'start_child':
        assert len(child_ids) >= 2 and len(set(child_ids)) == 1, child_ids
