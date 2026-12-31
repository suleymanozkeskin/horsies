"""Scenario DUR-01: a courier desk waits for events outside its run, each wait with an `until` bound.

Durable `desk(DeskIn)` waits twice: first with `SHORT_BOUND`, then with `FAR_BOUND`, and returns the answer of each wait as
text. `awaited` names the event of the first wait:
- SIGNAL: the signal `Call`;
- END_REQUEST: the end request of the run. The open step `stand` is a second member of each wait; its body stands at the
  gate `stand:END_REQUEST` until the run stops it at its return;
- PUBLISHED_VALUE: a value of `POSITION` of the task `courier`, which the desk sends. The courier stands at the gate
  `courier` before it publishes.

Nothing comes before the test sends it or opens the gate, so only its bound can end the first wait. The second wait is for
the same event, but the PUBLISHED_VALUE desk waits for the signal `Call`: a worker looks for the changes of other runs
only in its recovery turn (every 30 s, `check_interval_micros` of `core/model/src/core/config/recovery.rs`), and that delay says
nothing about a bound.

The task `tick` does nothing: the test sends it while the first waits run, because its notice starts a claim pass of the
worker. It runs on a shared async seat in every mode, so it takes no isolated process and no thread seat from the desks.

`app_<mode>` is the worker app of the mode (locator `tests.e2e.scenarios.programs.wait_bounds:app_<mode>`);
`app_long_linger_<mode>` is the same app on a worker whose wake-ups linger for `LONG_LINGER`.
"""

from __future__ import annotations

import functools
from dataclasses import dataclass
from datetime import timedelta
from enum import Enum
from typing import Final, LiteralString, Never

import perennial
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import (
    BEAT_INTERVAL,
    BODY_TIMEOUT,
    CLAIM_LEASE,
    GATED_BODY_TIMEOUT,
    LIVENESS_MARGIN,
    MAX_DRAIN_TIME,
    SELF_STOP_AFTER,
    SHUTDOWN_WAIT_LIMIT,
    WAKE_UP_CRASH_LIMIT,
    Mode,
    worker_app,
)
from tests.e2e.scenarios.programs.gated import Done, Label, gated_task

SHORT_BOUND: Final = timedelta(seconds=3)
"""The bound of the first wait. It is above `DEFAULT_LINGER`, so on the worker of `app_<mode>` the wake-up of the desk
with an open step ends before the bound."""
DEFAULT_LINGER: Final = timedelta(seconds=2)
"""The linger time of a worker that names none (`DEFAULT_WAKE_UP_LINGER_MICROS` of `core/model/src/core/defaults.rs`)."""
LONG_LINGER: Final = timedelta(seconds=20)
"""A linger time (0 to 60 s by the configuration) that is far above the first bound and the time to the next claim."""
FAR_BOUND: Final = timedelta(minutes=10)
"""The bound of the second wait: far above the time that the test takes to send the event."""
WORKFLOW_DEADLINE: Final = timedelta(minutes=15)
COURIER_GATE: Final = 'courier'
SIGNAL_BUFFER: Final = 1
ISOLATED_PROCESSES: Final = 6
SEATS_PER_SHARED_PROCESS: Final = 6
"""A seat for each body that can run at once: three desks, the courier, the open step and a tick."""

POSITION: Final = perennial.PublishedValue('dur01_courier_position', int)


class Awaited(Enum):
    """The event outside its run that a desk waits for."""

    SIGNAL = 'SIGNAL'
    END_REQUEST = 'END_REQUEST'
    PUBLISHED_VALUE = 'PUBLISHED_VALUE'


@perennial.signal('dur01_call', buffer_limit=SIGNAL_BUFFER)
@dataclass(frozen=True)
class Call(perennial.Signal):
    note: str


@dataclass(frozen=True)
class DeskIn:
    awaited: Awaited


@dataclass(frozen=True)
class DeskOut:
    awaited: Awaited
    first_wait: str
    second_wait: str


@dataclass(frozen=True)
class CourierIn:
    desk: str


@dataclass(frozen=True)
class Delivered:
    desk: str


def answer_of[A](first: perennial.First[LiteralString, A] | perennial.TimeReached) -> A | perennial.TimeReached:
    """The answer of the member that came first, without its name."""
    return first if isinstance(first, perennial.TimeReached) else first.answer


def describe(answer: object) -> str:  # SAFETY: `answer` is the answer of a wait of any member kind; the function matches its class before it reads it
    """The text of a wait's answer that `DeskOut` carries."""
    match answer:
        case perennial.TimeReached():
            return 'TIME_REACHED'
        case perennial.SignalReceived(payload=Call(note=note)):
            return f'CALL {note}'
        case perennial.EndRequested():
            return 'END_REQUESTED'
        case _:
            return f'OTHER {answer!r}'


@dataclass(frozen=True)
class Program:
    mode: Mode
    definitions: perennial.Definitions
    desk: perennial.DurableFunction[DeskIn, DeskOut, Never]
    stand: perennial.Task[Label, Done, Never]
    courier: perennial.Task[CourierIn, Delivered, Never]


@perennial.task('dur01_tick', execution=perennial.Execution.SHARED, timeout=BODY_TIMEOUT)
async def tick(attempt: perennial.AsyncAttempt, value: Label) -> perennial.TaskResult[Label]:
    return perennial.Ok(value)


def _courier(mode: Mode) -> perennial.Task[CourierIn, Delivered, Never]:
    if mode.blocking:

        @perennial.task('dur01_courier', execution=mode.execution, timeout=GATED_BODY_TIMEOUT, published=(POSITION,))
        def courier(attempt: perennial.Attempt, value: CourierIn) -> perennial.TaskResult[Delivered]:
            closed = ledger.wait_gate(COURIER_GATE)
            if closed is not None:
                raise RuntimeError(f'courier {value.desk}: the gate {closed.gate} was never opened')
            attempt.publish(POSITION, 1)
            return perennial.Ok(Delivered(desk=value.desk))

        return courier

    @perennial.task('dur01_courier', execution=mode.execution, timeout=GATED_BODY_TIMEOUT, published=(POSITION,))
    async def async_courier(attempt: perennial.AsyncAttempt, value: CourierIn) -> perennial.TaskResult[Delivered]:
        closed = await ledger.wait_gate_async(COURIER_GATE)
        if closed is not None:
            raise RuntimeError(f'courier {value.desk}: the gate {closed.gate} was never opened')
        await attempt.publish(POSITION, 1)
        return perennial.Ok(Delivered(desk=value.desk))

    return async_courier


@functools.cache
def program(mode: Mode) -> Program:
    stand = gated_task('dur01_stand', 'stand', mode)
    courier = _courier(mode)

    if mode.blocking:

        @perennial.durable_function(
            'dur01_desk', version=1, execution=mode.execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), signals=(Call,),
            other_targets=(courier,),
        )
        def desk(ctx: perennial.WorkflowContext, value: DeskIn) -> perennial.WorkflowResult[DeskOut]:
            match value.awaited:
                case Awaited.SIGNAL:
                    first = describe(ctx.wait(Call.arrival(), until=SHORT_BOUND))
                    second = describe(ctx.wait(Call.arrival(), until=FAR_BOUND))
                case Awaited.END_REQUEST:
                    open_step = ctx.start_step(stand, Label(label=value.awaited.value))
                    first = describe(answer_of(ctx.wait_first(
                        perennial.Named('end_request', perennial.EndRequest.arrival()), perennial.Named('step', open_step), until=SHORT_BOUND
                    )))
                    second = describe(answer_of(ctx.wait_first(
                        perennial.Named('end_request', perennial.EndRequest.arrival()), perennial.Named('step', open_step), until=FAR_BOUND
                    )))
                case Awaited.PUBLISHED_VALUE:
                    match ctx.send(courier, CourierIn(desk=value.awaited.value)):
                        case perennial.Sent(sent):
                            pass
                        case refused:
                            raise AssertionError(f'send refused: {refused}')
                    first = describe(ctx.wait(perennial.ChangeOf.published(sent, POSITION), until=SHORT_BOUND))
                    second = describe(ctx.wait(Call.arrival(), until=FAR_BOUND))
            return perennial.Ok(DeskOut(awaited=value.awaited, first_wait=first, second_wait=second))

    else:

        @perennial.durable_function(
            'dur01_desk', version=1, execution=mode.execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), signals=(Call,),
            other_targets=(courier,),
        )
        async def desk(ctx: perennial.AsyncWorkflowContext, value: DeskIn) -> perennial.WorkflowResult[DeskOut]:
            match value.awaited:
                case Awaited.SIGNAL:
                    first = describe(await ctx.wait(Call.arrival(), until=SHORT_BOUND))
                    second = describe(await ctx.wait(Call.arrival(), until=FAR_BOUND))
                case Awaited.END_REQUEST:
                    open_step = await ctx.start_step(stand, Label(label=value.awaited.value))
                    first = describe(answer_of(await ctx.wait_first(
                        perennial.Named('end_request', perennial.EndRequest.arrival()), perennial.Named('step', open_step), until=SHORT_BOUND
                    )))
                    second = describe(answer_of(await ctx.wait_first(
                        perennial.Named('end_request', perennial.EndRequest.arrival()), perennial.Named('step', open_step), until=FAR_BOUND
                    )))
                case Awaited.PUBLISHED_VALUE:
                    match await ctx.send(courier, CourierIn(desk=value.awaited.value)):
                        case perennial.Sent(sent):
                            pass
                        case refused:
                            raise AssertionError(f'send refused: {refused}')
                    first = describe(await ctx.wait(perennial.ChangeOf.published(sent, POSITION), until=SHORT_BOUND))
                    second = describe(await ctx.wait(Call.arrival(), until=FAR_BOUND))
            return perennial.Ok(DeskOut(awaited=value.awaited, first_wait=first, second_wait=second))

    definitions = perennial.Definitions(tasks=(stand, courier, tick), workflows=(desk,))
    return Program(mode=mode, definitions=definitions, desk=desk, stand=stand, courier=courier)


def _app(mode: Mode, linger: timedelta) -> perennial.AsyncPerennial:
    worker = perennial.Worker(
        f'dur01-bounds-{mode.value}',
        isolated=perennial.IsolatedProcesses(count=ISOLATED_PROCESSES),
        shared_async=perennial.SharedAsyncProcesses(count=1, seats_per_process=SEATS_PER_SHARED_PROCESS, max_drain_time=MAX_DRAIN_TIME),
        shared_thread=perennial.SharedThreadProcesses(count=1, seats_per_process=SEATS_PER_SHARED_PROCESS, max_drain_time=MAX_DRAIN_TIME),
        workflows=perennial.WorkflowPolicy(wake_up_crash_limit=WAKE_UP_CRASH_LIMIT, linger=linger),
        claim_lease=CLAIM_LEASE,
        beat_interval=BEAT_INTERVAL,
        self_stop_after=SELF_STOP_AFTER,
        liveness_margin=LIVENESS_MARGIN,
        shutdown_wait_limit=SHUTDOWN_WAIT_LIMIT,
    )
    return worker_app(program(mode).definitions, worker)


def __getattr__(name: str) -> perennial.AsyncPerennial:
    """`app_<mode>` and `app_long_linger_<mode>`: the async worker apps of a mode (isolated, shared_async, shared_thread)."""
    for mode in Mode:
        if name == f'app_{mode.value}':
            return _app(mode, DEFAULT_LINGER)
        if name == f'app_long_linger_{mode.value}':
            return _app(mode, LONG_LINGER)
    raise AttributeError(name)
