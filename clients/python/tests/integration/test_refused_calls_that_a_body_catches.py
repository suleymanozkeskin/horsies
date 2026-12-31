"""A durable body that catches what a refused `ctx` call raises. The client refuses these calls before the core gets them, so
only the engine of the wake-up can end the run. Needs the test database (PERENNIAL_TEST_DATABASE_URL)."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Final, Never, cast
from uuid import uuid4

import pytest

import perennial
from tests.flow_support import FLOW_TASKS, Num, ok_task, open_runtime, run_idle, run_state_of
from tests.task_support import WEEK

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

HOUR: Final = timedelta(hours=1)
MINUTE: Final = timedelta(minutes=1)
NO_ZONE: Final = datetime(2100, 1, 1)


@dataclass(frozen=True)
class Undeclared(perennial.Signal[Never]):
    """A signal class with no `@perennial.signal`."""

    note: str


# SAFETY: each value is an argument that the type of the call refuses, as a program with no type check gives it.
WRONG_TIME: Final = cast('timedelta', 5)
WRONG_MEMBER: Final = cast('perennial.Pending[int]', 5)
WRONG_START_BY: Final = cast('perennial.StartBy', 5)
WRONG_HOOKS: Final = cast('tuple[perennial.EndHook, ...]', 5)
WRONG_VALUE_NAME: Final = cast('perennial.PublishedValue[int]', 5)
WRONG_SIGNAL: Final = cast('perennial.SignalReceived[perennial.Signal[str]]', 5)
WRONG_SCOPE: Final = cast('perennial.CancelScope', 'STOP')
WRONG_RUNNING_STEPS: Final = cast('perennial.RunningSteps', 'STOP')
WRONG_PATCH: Final = cast('perennial.Patch', 5)
KEY: Final = perennial.Once.forever('refused')
ONE_MEMBER: Final = perennial.Named('only', perennial.EndRequest.arrival())


def ok_task_ref() -> perennial.AnyTaskRunRef:
    return ok_task.ref(perennial.TaskRunId(uuid4()))


def flow_ref() -> perennial.AnyWorkflowRunRef:
    return hides_async.ref(perennial.WorkflowRunId(uuid4()))


def call_async(method: object, *args: object, **kwargs: object) -> Awaitable[object]:
    """Calls `method` with arguments that its type does not take."""
    # SAFETY: the test gives the async methods of the context.
    return cast('Callable[..., Awaitable[object]]', method)(*args, **kwargs)


def call_blocking(method: object, *args: object, **kwargs: object) -> object:
    """Calls `method` with arguments that its type does not take."""
    # SAFETY: the test gives the blocking methods of the context.
    return cast('Callable[..., object]', method)(*args, **kwargs)


ASYNC_CALLS: Final[dict[str, Callable[[perennial.AsyncWorkflowContext], Awaitable[object]]]] = {
    'sleep, no time zone': lambda ctx: ctx.sleep(NO_ZONE),
    'sleep, a number': lambda ctx: ctx.sleep(WRONG_TIME),
    'wait, no time zone': lambda ctx: ctx.wait(perennial.EndRequest.arrival(), until=NO_ZONE),
    'wait, an undeclared signal': lambda ctx: ctx.wait(Undeclared.arrival(), until=MINUTE),
    'wait_first, one member': lambda ctx: call_async(ctx.wait_first, ONE_MEMBER, until=MINUTE),
    'wait_first_list, a number as a member': lambda ctx: ctx.wait_first_list([WRONG_MEMBER], until=MINUTE),
    'wait_all, a number as a member': lambda ctx: ctx.wait_all(WRONG_MEMBER),
    'stop_steps, no step': lambda ctx: ctx.stop_steps(WRONG_MEMBER),
    'run_step, start_by of another type': lambda ctx: ctx.run_step(ok_task, Num(n=1), start_by=WRONG_START_BY),
    'start_step, end_hooks of another type': lambda ctx: ctx.start_step(ok_task, Num(n=1), end_hooks=WRONG_HOOKS),
    'publish, a value of another type': lambda ctx: ctx.publish(WRONG_VALUE_NAME, 1),
    'reply, no signal': lambda ctx: ctx.reply(WRONG_SIGNAL, 'text'),
    'cancel, no scope': lambda ctx: call_async(ctx.cancel, ok_task_ref(), reason='test'),
    'cancel, a scope of another type': lambda ctx: ctx.cancel(ok_task_ref(), scope=WRONG_SCOPE, reason='test'),
    'cancel, running_steps of another type': lambda ctx: ctx.cancel(flow_ref(), running_steps=WRONG_RUNNING_STEPS, reason='test'),
    'fail, running_steps of another type': lambda ctx: ctx.fail(flow_ref(), running_steps=WRONG_RUNNING_STEPS, reason='test'),
    'pause, no run': lambda ctx: call_async(ctx.pause, 5, reason='test'),
    'request_end, a window of another type': lambda ctx: ctx.request_end(flow_ref(), window=WRONG_TIME, reason='test'),
    'run_child, a deadline of another type': lambda ctx: ctx.run_child(hides_blocking, 'none', deadline=WRONG_TIME),
    'start_child, a deadline of another type': lambda ctx: ctx.start_child(
        hides_blocking, 'none', when_parent_ends=perennial.ChildAtParentEnd.CANCEL, deadline=WRONG_TIME
    ),
    'start, a deadline of another type': lambda ctx: ctx.start(hides_blocking, 'none', deadline=WRONG_TIME),
    'start_keyed, a deadline of another type': lambda ctx: ctx.start_keyed(hides_blocking, 'none', key=KEY, deadline=WRONG_TIME),
    'send_keyed, a start_by of another type': lambda ctx: ctx.send_keyed(ok_task, Num(n=1), key=KEY, start_by=WRONG_START_BY),
    'signal, an undeclared signal': lambda ctx: ctx.signal(flow_ref(), Undeclared(note='text')),
    'signal_or_start, an undeclared signal': lambda ctx: ctx.signal_or_start(
        hides_blocking, 'none', Undeclared(note='text'), key=KEY
    ),
    'wait_all_list, a number as a member': lambda ctx: ctx.wait_all_list([WRONG_MEMBER]),
    'patch_applies, no patch': lambda ctx: ctx.patch_applies(WRONG_PATCH),
    'state, no run': lambda ctx: call_async(ctx.state, 5),
    'published, no run': lambda ctx: call_async(ctx.published, 5, WRONG_VALUE_NAME),
}

BLOCKING_CALLS: Final[dict[str, Callable[[perennial.WorkflowContext], object]]] = {
    'sleep, no time zone': lambda ctx: ctx.sleep(NO_ZONE),
    'wait_first, one member': lambda ctx: call_blocking(ctx.wait_first, ONE_MEMBER, until=MINUTE),
    'wait_all, a number as a member': lambda ctx: ctx.wait_all(WRONG_MEMBER),
    'run_step, start_by of another type': lambda ctx: ctx.run_step(ok_task, Num(n=1), start_by=WRONG_START_BY),
    'cancel, no scope': lambda ctx: call_blocking(ctx.cancel, ok_task_ref(), reason='test'),
    'fail, running_steps of another type': lambda ctx: ctx.fail(flow_ref(), running_steps=WRONG_RUNNING_STEPS, reason='test'),
    'start_keyed, a deadline of another type': lambda ctx: ctx.start_keyed(hides_blocking, 'none', key=KEY, deadline=WRONG_TIME),
    'signal, an undeclared signal': lambda ctx: ctx.signal(flow_ref(), Undeclared(note='text')),
    'wait_all_list, a number as a member': lambda ctx: ctx.wait_all_list([WRONG_MEMBER]),
    'patch_applies, no patch': lambda ctx: ctx.patch_applies(WRONG_PATCH),
}


@perennial.durable_function(
    'refused_calls_async', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.after(HOUR), retention=WEEK, other_targets=(ok_task,)
)
async def hides_async(ctx: perennial.AsyncWorkflowContext, call: str) -> perennial.WorkflowResult[str]:
    try:
        _ = await ASYNC_CALLS[call](ctx)
    except Exception:  # kein-slop: ignore[no-swallowed-failure] -- the test reads what the run makes of an error that its body hides
        return perennial.Ok('hidden')
    return perennial.Ok('answered')


@perennial.durable_function(
    'refused_calls_blocking', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.after(HOUR), retention=WEEK, other_targets=(ok_task,)
)
def hides_blocking(ctx: perennial.WorkflowContext, call: str) -> perennial.WorkflowResult[str]:
    try:
        _ = BLOCKING_CALLS[call](ctx)
    except Exception:  # kein-slop: ignore[no-swallowed-failure] -- the test reads what the run makes of an error that its body hides
        return perennial.Ok('hidden')
    return perennial.Ok('answered')


@pytest.mark.parametrize(
    ('body', 'call'),
    [pytest.param(hides_async, call, id=f'async: {call}') for call in ASYNC_CALLS]
    + [pytest.param(hides_blocking, call, id=f'blocking: {call}') for call in BLOCKING_CALLS],
)
async def test_a_refused_call_that_the_body_catches_quarantines_the_run_and_the_detail_names_the_call(
    db_url: str, body: perennial.DurableFunction[str, str, Never], call: str
) -> None:
    runtime = await open_runtime(perennial.Definitions(tasks=FLOW_TASKS, workflows=(hides_async, hides_blocking)), db_url)
    async with runtime:
        started = await runtime.app.start(body, call)
        assert isinstance(started, perennial.Started), started
        await run_idle(runtime)
        state = await run_state_of(runtime, started.run)
    assert isinstance(state, perennial.WorkflowRunQuarantined), state
    assert state.quarantine.reason is perennial.QuarantineReason.WORKFLOW_CODE_RAISED, state.quarantine
    assert f'ctx.{call.split(",")[0]}: ' in state.quarantine.detail, state.quarantine


LATER_CALLS_SEEN: Final[list[bool]] = []
"""Whether each later call of `calls_again` raised the error of the first refused call."""


@perennial.durable_function(
    'refused_calls_again',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(HOUR),
    retention=WEEK,
    other_targets=(ok_task,),
)
async def calls_again(ctx: perennial.AsyncWorkflowContext, call: str) -> perennial.WorkflowResult[str]:
    first: Exception | None = None
    for attempted in (ctx.sleep(NO_ZONE), ctx.patch_applies(WRONG_PATCH), ctx.sleep(MINUTE), ctx.new_id()):
        try:
            _ = await attempted
        except Exception as raised:
            first = first or raised
            LATER_CALLS_SEEN.append(raised is first)
    return perennial.Ok(call)


async def test_each_later_call_of_the_body_raises_the_error_of_the_first_refused_call(db_url: str) -> None:
    LATER_CALLS_SEEN.clear()
    runtime = await open_runtime(perennial.Definitions(tasks=FLOW_TASKS, workflows=(calls_again,)), db_url)
    async with runtime:
        started = await runtime.app.start(calls_again, 'again')
        assert isinstance(started, perennial.Started), started
        await run_idle(runtime)
        state = await run_state_of(runtime, started.run)
    assert LATER_CALLS_SEEN == [True, True, True, True]
    assert isinstance(state, perennial.WorkflowRunQuarantined), state
    assert 'ctx.sleep: ' in state.quarantine.detail, state.quarantine


def raises_a_value_error() -> str:
    raise ValueError('of the app')


@perennial.durable_function(
    'refused_calls_record',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(HOUR),
    retention=WEEK,
)
async def handles_the_error_of_compute(ctx: perennial.AsyncWorkflowContext, call: str) -> perennial.WorkflowResult[str]:
    try:
        _ = await ctx.record(raises_a_value_error)
    except ValueError as raised:
        return perennial.Ok(f'{call}: {raised}')
    return perennial.Ok('answered')


async def test_a_body_can_handle_the_exception_of_its_own_function_in_record(db_url: str) -> None:
    runtime = await open_runtime(perennial.Definitions(tasks=(), workflows=(handles_the_error_of_compute,)), db_url)
    async with runtime:
        started = await runtime.app.start(handles_the_error_of_compute, 'handled')
        assert isinstance(started, perennial.Started), started
        await run_idle(runtime)
        ended = await runtime.app.wait(started.run, max_wait=MINUTE)
    assert isinstance(ended, perennial.Completed), ended
    assert ended.value == 'handled: of the app'
