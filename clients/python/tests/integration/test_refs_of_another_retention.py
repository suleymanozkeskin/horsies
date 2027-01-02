"""The calls of a durable body on a run whose retention is not the retention of its definition: a run whose start or send
named another retention, and a child run, which lives in the retention class of its root. The core finds each of them by
its id."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta
from typing import Never

import pytest

import perennial

import perennial.sets
from tests.flow_support import open_runtime, run_idle

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

DAY = timedelta(days=1)
SHORT = timedelta(seconds=5)
WEEK_KEPT = perennial.Retention.days(7)
MONTH_KEPT = perennial.Retention.days(30)
SAME_KEY = perennial.Once('retention_key', keep=DAY)


@perennial.signal('retention_go', buffer_limit=4)
@dataclass(frozen=True)
class Go(perennial.Signal[str]):
    text: str


@perennial.task('retention_echo', execution=perennial.Execution.SHARED, timeout=timedelta(seconds=30), retention=WEEK_KEPT)
async def echo(attempt: perennial.AsyncAttempt, value: int) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(value)


@perennial.task('retention_kept', execution=perennial.Execution.SHARED, timeout=timedelta(seconds=30), retention=MONTH_KEPT)
async def echo_kept(attempt: perennial.AsyncAttempt, value: int) -> perennial.TaskResult[int]:
    """A task of the other retention, so the database has that retention class for task runs."""
    _ = attempt
    return perennial.Ok(value)


@perennial.durable_function(
    'retention_target',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.NO_DEADLINE,
    retention=WEEK_KEPT,
    signals=(Go,),
)
async def target(ctx: perennial.AsyncWorkflowContext, value: int) -> perennial.WorkflowResult[str]:
    """Waits for the signal, replies, and completes with the text of the signal."""
    _ = value
    match await ctx.wait(Go.arrival(), until=DAY):
        case perennial.SignalReceived() as received:
            await ctx.reply(received, f'ack {received.payload.text}')
            return perennial.Ok(received.payload.text)
        case perennial.TimeReached():
            return perennial.Ok('no signal')


@perennial.durable_function(
    'retention_starts',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.NO_DEADLINE,
    retention=MONTH_KEPT,
    other_targets=(target,),
)
async def starts_with_another_retention(ctx: perennial.AsyncWorkflowContext, value: int) -> perennial.WorkflowResult[str]:
    """Reads, signals and awaits the run that it started."""
    started = await ctx.start(target, value, retention=MONTH_KEPT)
    assert isinstance(started, perennial.Started), started
    return perennial.Ok(await _read_signal_and_wait(ctx, started.run))


async def _read_signal_and_wait(
    ctx: perennial.AsyncWorkflowContext, run: perennial.DurableRunRef[int, str, Never]
) -> str:
    """`state signaled ended`, or the first answer that is another one."""
    state = await ctx.state(run)
    if isinstance(state, perennial.NotRead):
        return f'state: {state!r}'
    signaled = await ctx.signal(run, Go(text='hello'))
    if not isinstance(signaled, perennial.Signaled):
        return f'signal: {signaled!r}'
    match await ctx.wait(perennial.ChangeOf.end(run), until=DAY):
        case perennial.Completed('hello'):
            return 'state signaled ended'
        case perennial.TimeReached():
            return 'end: no end came'
        case other:
            perennial.ignore(other)
            return f'end: {other!r}'


@perennial.durable_function(
    'retention_reads_by_definition',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.NO_DEADLINE,
    retention=MONTH_KEPT,
    other_targets=(target,),
)
async def reads_by_definition(
    ctx: perennial.AsyncWorkflowContext, run: perennial.WorkflowRunId
) -> perennial.WorkflowResult[str]:
    """Reads, signals and awaits the run of its input through a ref of the definition."""
    return perennial.Ok(await _read_signal_and_wait(ctx, target.ref(run)))


@perennial.durable_function(
    'retention_sends',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.NO_DEADLINE,
    retention=MONTH_KEPT,
    other_targets=(echo,),
)
async def sends_with_another_retention(ctx: perennial.AsyncWorkflowContext, how: str) -> perennial.WorkflowResult[str]:
    """Reads and awaits the task run that it sent, or the run that its key already names."""
    if how == 'new_run':
        sent = await ctx.send(echo, 5, retention=MONTH_KEPT)
    else:
        sent = await ctx.send_keyed(echo, 5, key=SAME_KEY)
    if not isinstance(sent, (perennial.Sent, perennial.KeyConflict)):
        return perennial.Ok(f'send: {sent!r}')
    state = await ctx.state(sent.run)
    if isinstance(state, perennial.NotRead):
        return perennial.Ok(f'state: {state!r}')
    match await ctx.wait(perennial.ChangeOf.end(sent.run), until=DAY):
        case perennial.Completed(5):
            return perennial.Ok('state ended')
        case perennial.TimeReached():
            return perennial.Ok('end: no end came')
        case other:
            perennial.ignore(other)
            return perennial.Ok(f'end: {other!r}')


@perennial.durable_function(
    'retention_parent', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.NO_DEADLINE, retention=MONTH_KEPT
)
async def signals_its_child(ctx: perennial.AsyncWorkflowContext, value: int) -> perennial.WorkflowResult[str]:
    """Signals the child through its run ref, and waits for the child."""
    child = await ctx.start_child(target, value, when_parent_ends=perennial.ChildAtParentEnd.CANCEL)
    signaled = await ctx.signal(child.run, Go(text='to the child'))
    if not isinstance(signaled, perennial.Signaled):
        return perennial.Ok(f'signal: {signaled!r}')
    (ended,) = await ctx.wait_all(child)
    match ended:
        case perennial.Completed(text):
            return perennial.Ok(f'signaled {text}')
        case other:
            perennial.ignore(other)
            return perennial.Ok(f'child: {other!r}')


DEFINITIONS = perennial.Definitions(
    tasks=(echo, echo_kept),
    workflows=(target, starts_with_another_retention, reads_by_definition, sends_with_another_retention, signals_its_child),
)


async def _output_of[In](
    runtime: perennial.TestRuntime, body: perennial.DurableFunction[In, str, Never], value: In
) -> perennial.sets.DurableWaitOutcome[str, Never]:
    started = await runtime.app.start(body, value)
    assert isinstance(started, perennial.Started), started
    await run_idle(runtime)
    return await runtime.app.wait(started.run, max_wait=SHORT)


async def test_a_durable_body_reads_signals_and_awaits_a_run_that_it_started_with_another_retention(db_url: str) -> None:
    async with await open_runtime(DEFINITIONS, db_url) as runtime:
        assert await _output_of(runtime, starts_with_another_retention, 1) == perennial.Completed('state signaled ended')


async def test_a_ref_of_the_definition_reaches_a_run_that_a_caller_started_with_another_retention(db_url: str) -> None:
    async with await open_runtime(DEFINITIONS, db_url) as runtime:
        started = await runtime.app.start(target, 1, retention=MONTH_KEPT)
        assert isinstance(started, perennial.Started), started
        await run_idle(runtime)
        assert await _output_of(runtime, reads_by_definition, started.run.id) == perennial.Completed('state signaled ended')


async def test_a_durable_body_reads_and_awaits_a_task_run_that_it_sent_with_another_retention(db_url: str) -> None:
    async with await open_runtime(DEFINITIONS, db_url) as runtime:
        assert await _output_of(runtime, sends_with_another_retention, 'new_run') == perennial.Completed('state ended')


async def test_a_durable_body_reaches_the_run_of_a_key_that_a_caller_sent_with_another_retention(db_url: str) -> None:
    async with await open_runtime(DEFINITIONS, db_url) as runtime:
        sent = await runtime.app.send_keyed(echo, 5, key=SAME_KEY, retention=MONTH_KEPT)
        assert isinstance(sent, perennial.Sent), sent
        await run_idle(runtime)
        assert await _output_of(runtime, sends_with_another_retention, 'run_of_the_key') == perennial.Completed('state ended')


async def test_a_signal_to_a_child_whose_definition_names_another_retention_than_its_parent_arrives(db_url: str) -> None:
    async with await open_runtime(DEFINITIONS, db_url) as runtime:
        assert await _output_of(runtime, signals_its_child, 1) == perennial.Completed('signaled to the child')
