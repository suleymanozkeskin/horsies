"""A member end or a timer, and a signal, that one wake-up of a durable function finds together.

- `child_vs_signal` starts the child function `child` (one gated step) and waits for the first of the child and a `Nudge`;
  when the child wins, it waits for a `Nudge` again, so it reads a signal that the first wait left in the buffer.
- `step_vs_signal` does the same with the gated step `step` in place of the child.
- `all_vs_signal` starts the gated step `step` and waits for all of its steps, or early for a `Nudge`; then it goes on as
  `step_vs_signal`.
- `timer_vs_signal` waits for a `Nudge` until its input time. The buffer of `Nudge` holds one signal.

`app` is the worker app, with shared async seats.
"""

from __future__ import annotations

import functools
from dataclasses import dataclass
from datetime import timedelta
from enum import Enum
from typing import Any, Final

import horsies
from tests.e2e.scenarios.programs.common import Mode, mixed_worker, worker_app
from tests.e2e.scenarios.programs.gated import Done, Label, gated_task

WORKFLOW_DEADLINE: Final = timedelta(minutes=15)
WAIT_WINDOW: Final = timedelta(minutes=5)
"""The until bound of the first wait: far above the scenario, so only the member or the signal ends it."""
BUFFERED_NUDGE_WINDOW: Final = timedelta(seconds=5)
"""The until bound of the second wait. The signal is in the buffer before it opens, so it ends at once; only a signal
that the first wait lost lets it reach the bound."""
GATE_PREFIX: Final = 'win_step'


@horsies.signal('win_nudge', buffer_limit=1)
@dataclass(frozen=True)
class Nudge(horsies.Signal):
    value: str


@dataclass(frozen=True)
class TimerIn:
    label: str
    timeout_ms: int


class Winner(Enum):
    MEMBER = 'MEMBER'
    SIGNAL = 'SIGNAL'
    TIMER = 'TIMER'


@dataclass(frozen=True)
class WindowOut:
    """What ended the first wait, and the text of the signal that each wait took."""

    winner: Winner
    first_nudge: str | None
    second_nudge: str | None


TIMED_OUT: Final = WindowOut(winner=Winner.TIMER, first_nudge=None, second_nudge=None)


def ended_by_signal(text: str) -> WindowOut:
    return WindowOut(winner=Winner.SIGNAL, first_nudge=text, second_nudge=None)


def ended_by_member(left: str | None) -> WindowOut:
    """`left`: the text of the signal that the first wait left in the buffer."""
    return WindowOut(winner=Winner.MEMBER, first_nudge=None, second_nudge=left)


@dataclass(frozen=True)
class Program:
    definitions: horsies.Definitions
    step: horsies.Task[Label, Done, Any]
    child: horsies.DurableFunction[Label, Done, Any]
    child_vs_signal: horsies.DurableFunction[Label, WindowOut, Any]
    step_vs_signal: horsies.DurableFunction[Label, WindowOut, Any]
    all_vs_signal: horsies.DurableFunction[Label, WindowOut, Any]
    timer_vs_signal: horsies.DurableFunction[TimerIn, WindowOut, Any]


@functools.cache
def program() -> Program:
    mode = Mode.SHARED_ASYNC
    step = gated_task('win_step', GATE_PREFIX, mode)

    @horsies.durable_function('win_child', version=1, execution=mode.execution, deadline=WORKFLOW_DEADLINE)
    async def child(ctx: horsies.AsyncWorkflowContext, value: Label) -> horsies.WorkflowResult[Done]:
        match await ctx.run_step(step, value):
            case horsies.Completed(done):
                return horsies.Ok(done)
            case horsies.NotCompleted() as failure:
                return failure

    async def left_in_the_buffer(ctx: horsies.AsyncWorkflowContext) -> str | None:
        """The second wait, after a member end won the first: the text of the signal that the first wait left."""
        match await ctx.wait(Nudge.arrival(), until=BUFFERED_NUDGE_WINDOW):
            case horsies.SignalReceived(payload=nudge):
                return nudge.value
            case horsies.TimeReached():
                return None

    @horsies.durable_function(
        'win_child_vs_signal', version=1, execution=mode.execution, deadline=WORKFLOW_DEADLINE, signals=(Nudge,)
    )
    async def child_vs_signal(ctx: horsies.AsyncWorkflowContext, value: Label) -> horsies.WorkflowResult[WindowOut]:
        pending = await ctx.start_child(child, value, when_parent_ends=horsies.ChildAtParentEnd.CANCEL)
        match await ctx.wait_first(
            horsies.Named('ended', pending), horsies.Named('nudge', Nudge.arrival()), until=WAIT_WINDOW
        ):
            case horsies.First('ended', _):
                return horsies.Ok(ended_by_member(await left_in_the_buffer(ctx)))
            case horsies.First('nudge', nudged):
                return horsies.Ok(ended_by_signal(nudged.payload.value))
            case horsies.TimeReached():
                return horsies.Ok(TIMED_OUT)

    @horsies.durable_function(
        'win_step_vs_signal', version=1, execution=mode.execution, deadline=WORKFLOW_DEADLINE, signals=(Nudge,)
    )
    async def step_vs_signal(ctx: horsies.AsyncWorkflowContext, value: Label) -> horsies.WorkflowResult[WindowOut]:
        pending = await ctx.start_step(step, value)
        match await ctx.wait_first(
            horsies.Named('ended', pending), horsies.Named('nudge', Nudge.arrival()), until=WAIT_WINDOW
        ):
            case horsies.First('ended', _):
                return horsies.Ok(ended_by_member(await left_in_the_buffer(ctx)))
            case horsies.First('nudge', nudged):
                return horsies.Ok(ended_by_signal(nudged.payload.value))
            case horsies.TimeReached():
                return horsies.Ok(TIMED_OUT)

    @horsies.durable_function(
        'win_all_vs_signal', version=1, execution=mode.execution, deadline=WORKFLOW_DEADLINE, signals=(Nudge,)
    )
    async def all_vs_signal(ctx: horsies.AsyncWorkflowContext, value: Label) -> horsies.WorkflowResult[WindowOut]:
        pending = await ctx.start_step(step, value)
        match await ctx.wait_all(pending, on_signal=(Nudge.arrival(),), until=WAIT_WINDOW):
            case (_,):
                return horsies.Ok(ended_by_member(await left_in_the_buffer(ctx)))
            case horsies.SignalReceived(payload=nudge):
                return horsies.Ok(ended_by_signal(nudge.value))
            case horsies.TimeReached():
                return horsies.Ok(TIMED_OUT)

    @horsies.durable_function(
        'win_timer_vs_signal', version=1, execution=mode.execution, deadline=WORKFLOW_DEADLINE, signals=(Nudge,)
    )
    async def timer_vs_signal(ctx: horsies.AsyncWorkflowContext, value: TimerIn) -> horsies.WorkflowResult[WindowOut]:
        match await ctx.wait(Nudge.arrival(), until=timedelta(milliseconds=value.timeout_ms)):
            case horsies.SignalReceived(payload=nudge):
                return horsies.Ok(ended_by_signal(nudge.value))
            case horsies.TimeReached():
                return horsies.Ok(TIMED_OUT)

    definitions = horsies.Definitions(
        tasks=(step,), workflows=(child, child_vs_signal, step_vs_signal, all_vs_signal, timer_vs_signal)
    )
    return Program(
        definitions=definitions,
        step=step,
        child=child,
        child_vs_signal=child_vs_signal,
        step_vs_signal=step_vs_signal,
        all_vs_signal=all_vs_signal,
        timer_vs_signal=timer_vs_signal,
    )


def __getattr__(name: str) -> horsies.AsyncHorsies:
    if name == 'app':
        return worker_app(program().definitions, mixed_worker('win', isolated=1, shared_seats=6))
    raise AttributeError(name)
