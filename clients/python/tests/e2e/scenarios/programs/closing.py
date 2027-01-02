# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""A shared child that closes while a neighbour still runs on it, and a durable run whose wake-ups need a seat then.

- `hold` (gate `hold:<label>`): the neighbour. It stands at its gate until the harness opens it, and ends at its
  first stop request.
- `stubborn` (gate `stubborn:<label>`, shared async only): a body that never looks at its stop request. A cancel of
  it reaches the child; after the cancel grace the child sends the second cancel, drops the body, and the worker
  closes the child (a task needed a second cancel).
- `quick` (gate `quick:<label>`, opened before the send): it returns at once. On the shared thread worker every
  child recycles after one finished occupant, so the end of `quick` closes its child at the task limit.
- `timer_flow(Label)`: a durable function that sleeps one second and returns `Done`: two wake-ups, the second one
  by its timer.

Each worker has one shared child of the mode, so the closed child is the only child of the pool until its slot boots
a replacement. `app_<mode>` is the worker app of the mode (a blocking app for the thread seats).
"""

from __future__ import annotations

import functools
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final

import perennial
from tests.e2e.scenarios.programs import common
from tests.e2e.scenarios.programs.common import Mode, blocking_worker_app, worker_app
from tests.e2e.scenarios.programs.gated import Done, Label, gated_task

SEATS_PER_PROCESS: Final = 4
"""Seats of the one shared child: the neighbour, the stopped or quick body, and the wake-ups of the timer flow."""

TIMER: Final = timedelta(seconds=1)

RECYCLE_AFTER_ONE: Final = 1
"""The shared thread worker recycles a child after one finished occupant: the end of `quick` closes the child."""


@dataclass(frozen=True)
class Program:
    mode: Mode
    definitions: perennial.Definitions
    hold: perennial.Task[Label, Done, Any]
    stubborn: perennial.Task[Label, Done, Any]
    quick: perennial.Task[Label, Done, Any]
    timer_flow: perennial.DurableFunction[Label, Done, Any]


@functools.cache
def program(mode: Mode) -> Program:
    hold = gated_task('closing_hold', 'hold', mode)
    stubborn = gated_task('closing_stubborn', 'stubborn', mode, cooperative=False)
    quick = gated_task('closing_quick', 'quick', mode)
    execution = mode.execution

    if mode.blocking:

        @perennial.durable_function('closing_timer_flow', version=1, execution=execution, deadline=perennial.RunDeadline.NO_DEADLINE)
        def timer_flow(ctx: perennial.WorkflowContext, value: Label) -> perennial.WorkflowResult[Done, Any]:
            ctx.sleep(TIMER)
            return perennial.Ok(Done(stage='timer', label=value.label))

    else:

        @perennial.durable_function('closing_timer_flow', version=1, execution=execution, deadline=perennial.RunDeadline.NO_DEADLINE)
        async def timer_flow(ctx: perennial.AsyncWorkflowContext, value: Label) -> perennial.WorkflowResult[Done, Any]:
            await ctx.sleep(TIMER)
            return perennial.Ok(Done(stage='timer', label=value.label))

    definitions = perennial.Definitions(tasks=(hold, stubborn, quick), workflows=(timer_flow,))
    return Program(
        mode=mode, definitions=definitions, hold=hold, stubborn=stubborn, quick=quick, timer_flow=timer_flow,
    )


def _worker(mode: Mode) -> perennial.Worker:
    shared_async: perennial.SharedAsyncProcesses | None = None
    shared_thread: perennial.SharedThreadProcesses | None = None
    match mode:
        case Mode.SHARED_ASYNC:
            shared_async = perennial.SharedAsyncProcesses(
                count=1, seats_per_process=SEATS_PER_PROCESS, max_drain_time=common.MAX_DRAIN_TIME,
            )
        case Mode.SHARED_THREAD:
            shared_thread = perennial.SharedThreadProcesses(
                count=1, seats_per_process=SEATS_PER_PROCESS, max_drain_time=common.MAX_DRAIN_TIME,
                recycle_after_count=RECYCLE_AFTER_ONE,
            )
        case Mode.ISOLATED:
            raise AssertionError('an isolated child holds one occupant: it never closes beside a neighbour')
    return perennial.Worker(
        f'closing-{mode.value}',
        shared_async=shared_async,
        shared_thread=shared_thread,
        workflows=perennial.WorkflowPolicy(wake_up_crash_limit=common.WAKE_UP_CRASH_LIMIT),
        claim_lease=common.CLAIM_LEASE,
        beat_interval=common.BEAT_INTERVAL,
        self_stop_after=common.SELF_STOP_AFTER,
        liveness_margin=common.LIVENESS_MARGIN,
        shutdown_wait_limit=common.SHUTDOWN_WAIT_LIMIT,
    )


def __getattr__(name: str) -> perennial.AsyncPerennial | perennial.Perennial:
    if name == f'app_{Mode.SHARED_ASYNC.value}':
        return worker_app(program(Mode.SHARED_ASYNC).definitions, _worker(Mode.SHARED_ASYNC))
    if name == f'app_{Mode.SHARED_THREAD.value}':
        return blocking_worker_app(program(Mode.SHARED_THREAD).definitions, _worker(Mode.SHARED_THREAD))
    raise AttributeError(name)
