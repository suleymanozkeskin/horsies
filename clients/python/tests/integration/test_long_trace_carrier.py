"""A trace never stops a call: a carrier above the 4,096 bytes that a row stores is left out, and the call goes on with
no trace."""

from __future__ import annotations

from collections.abc import Generator
from contextlib import contextmanager
from datetime import timedelta

import pytest
from opentelemetry import baggage, context, trace

import perennial
from tests.task_support import WEEK, shared_task


@contextmanager
def _span_with_a_long_baggage() -> Generator[None]:
    """A valid span whose propagated headers have more than 6,000 bytes: a W3C baggage header may hold 8,192, and one
    entry of it 4,096."""
    span = trace.NonRecordingSpan(
        trace.SpanContext(
            trace_id=0x4BF92F3577B34DA6A3CE929D0E0E4736,
            span_id=0x00F067AA0BA902B7,
            is_remote=True,
            trace_flags=trace.TraceFlags(trace.TraceFlags.SAMPLED),
        )
    )
    carried = trace.set_span_in_context(span)
    for name in ('tenant', 'region'):
        carried = baggage.set_baggage(name, 'x' * 3_000, carried)
    token = context.attach(carried)
    try:
        yield
    finally:
        context.detach(token)


@shared_task('long_trace_echo', retention=WEEK)
async def _echo(attempt: perennial.AsyncAttempt, value: str) -> perennial.TaskResult[str]:
    _ = attempt
    return perennial.Ok(value)


@perennial.durable_function(
    'long_trace_sender',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(days=1)),
    retention=WEEK,
)
async def _sender(ctx: perennial.AsyncWorkflowContext, value: str) -> perennial.WorkflowResult[str]:
    """Sends a task and starts a run inside the span, and gives the kinds of the two answers."""
    with _span_with_a_long_baggage():
        sent = await ctx.send(_echo, value)
        started = await ctx.start(_leaf, value)
    return perennial.Ok(f'{type(sent).__name__} {type(started).__name__}')


@perennial.durable_function(
    'long_trace_leaf',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(days=1)),
    retention=WEEK,
)
async def _leaf(ctx: perennial.AsyncWorkflowContext, value: str) -> perennial.WorkflowResult[str]:
    _ = ctx
    return perennial.Ok(value)


async def _open(db_url: str) -> perennial.TestRuntime:
    created = await perennial.TestRuntime.create(
        perennial.Definitions(tasks=(_echo,), workflows=(_sender, _leaf)), url=db_url
    )
    assert isinstance(created, perennial.Ok), created
    return created.value


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_send_and_a_start_in_a_span_with_a_long_baggage_go_on_with_no_trace(db_url: str) -> None:
    async with await _open(db_url) as rt:
        with _span_with_a_long_baggage():
            sent = await rt.app.send(_echo, 'x')
            started = await rt.app.start(_leaf, 'x')
        assert isinstance(sent, perennial.Sent), sent
        assert isinstance(started, perennial.Started), started
        task = await rt.app.state(sent.run)
        assert isinstance(task, perennial.Found), task
        assert task.value.trace_id is None
        workflow = await rt.app.state(started.run)
        assert isinstance(workflow, perennial.Found), workflow
        assert workflow.value.trace_id is None


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_recorded_send_and_start_in_a_span_with_a_long_baggage_go_on(db_url: str) -> None:
    async with await _open(db_url) as rt:
        started = await rt.app.start(_sender, 'x')
        assert isinstance(started, perennial.Started), started
        idle = await rt.run_until_idle(max_items=500)
        assert isinstance(idle, perennial.Ok), idle
        ended = await rt.app.wait(started.run, max_wait=timedelta(seconds=5))
        assert isinstance(ended, perennial.Completed), ended
        assert ended.value == 'Sent Started'
