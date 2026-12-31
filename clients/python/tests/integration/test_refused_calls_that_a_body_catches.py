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

HOUR: Final = timedelta(hours=1)
MINUTE: Final = timedelta(minutes=1)
NO_ZONE: Final = datetime(2100, 1, 1)


@dataclass(frozen=True)
class Undeclared(perennial.Signal[Never]):
    """A signal class with no `@perennial.signal`."""

    note: str


def untyped(value: object) -> Never:
    """An argument that the type of the call refuses, as a program with no type check gives it."""
    # SAFETY: the test gives the call an argument that its type does not take.
    return cast('Never', value)


def ok_task_ref() -> object:
    return ok_task.ref(perennial.TaskRunId._from_uuid(uuid4()))


ASYNC_CALLS: Final[dict[str, Callable[[perennial.AsyncWorkflowContext], Awaitable[object]]]] = {
    'sleep, no time zone': lambda ctx: ctx.sleep(NO_ZONE),
    'sleep, a number': lambda ctx: ctx.sleep(untyped(5)),
    'wait, no time zone': lambda ctx: ctx.wait(perennial.EndRequest.arrival(), until=NO_ZONE),
    'wait, an undeclared signal': lambda ctx: ctx.wait(Undeclared.arrival(), until=MINUTE),
    'wait_first, one member': lambda ctx: ctx.wait_first(untyped(perennial.Named('only', perennial.EndRequest.arrival())), until=MINUTE),
    'wait_first_list, a number as a member': lambda ctx: ctx.wait_first_list([untyped(5)], until=MINUTE),
    'wait_all, a number as a member': lambda ctx: ctx.wait_all(untyped(5)),
    'stop_steps, no step': lambda ctx: ctx.stop_steps(untyped(5)),
    'run_step, start_by of another type': lambda ctx: ctx.run_step(ok_task, Num(n=1), start_by=untyped(5)),
    'start_step, end_hooks of another type': lambda ctx: ctx.start_step(ok_task, Num(n=1), end_hooks=untyped(5)),
    'publish, a value of another type': lambda ctx: ctx.publish(untyped(5), 1),
    'reply, no signal': lambda ctx: ctx.reply(untyped(5), 'text'),
    'cancel, no scope': lambda ctx: untyped(ctx.cancel)(ok_task_ref(), reason='test'),
}

BLOCKING_CALLS: Final[dict[str, Callable[[perennial.WorkflowContext], object]]] = {
    'sleep, no time zone': lambda ctx: ctx.sleep(NO_ZONE),
    'wait_first, one member': lambda ctx: ctx.wait_first(untyped(perennial.Named('only', perennial.EndRequest.arrival())), until=MINUTE),
    'wait_all, a number as a member': lambda ctx: ctx.wait_all(untyped(5)),
    'run_step, start_by of another type': lambda ctx: ctx.run_step(ok_task, Num(n=1), start_by=untyped(5)),
    'cancel, no scope': lambda ctx: untyped(ctx.cancel)(ok_task_ref(), reason='test'),
}


@perennial.durable_function(
    'refused_calls_async', version=1, execution=perennial.Execution.SHARED, deadline=HOUR, retention=WEEK, other_targets=(ok_task,)
)
async def hides_async(ctx: perennial.AsyncWorkflowContext, call: str) -> perennial.WorkflowResult[str]:
    try:
        _ = await ASYNC_CALLS[call](ctx)
    except Exception:  # kein-slop: ignore[no-swallowed-failure] -- the test reads what the run makes of an error that its body hides
        return perennial.Ok('hidden')
    return perennial.Ok('answered')


@perennial.durable_function(
    'refused_calls_blocking', version=1, execution=perennial.Execution.SHARED, deadline=HOUR, retention=WEEK, other_targets=(ok_task,)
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
