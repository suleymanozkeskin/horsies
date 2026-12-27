"""Scenario DUR-03, the other members of a first wait: they are stopped, or they go on.

Durable `race(RaceIn)` starts the step `slow`, then waits with `wait_first` for `slow` or the signal `Decided`, with the
`others` of its input. After the wait it runs the step `follow`, and returns the answer of the wait as text.

- `slow` stands at the gate `slow:<label>` and then applies its effect. When it is asked to stop at the gate, it applies the
  effect `saw_stop` with the key `<label>:<cause>`, stands at the gate `wind_down:<label>`, and ends without its own effect.
  So the time between its stop request and its end is as long as the scenario needs it.
- `follow` stands at the gate `follow:<label>`. Its start shows that the body went on after the wait. It retries a process
  loss, and `slow` does too: only the stop keeps a lost attempt of `slow` from a retry.

`app_<mode>` is the worker app of the mode (locator `tests.e2e.scenarios.programs.raced_waits:app_<mode>`).
"""

from __future__ import annotations

import functools
from dataclasses import dataclass
from datetime import timedelta
from enum import Enum
from typing import Final, Literal, Never

import horsies

import horsies.sets
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import (
    GATED_BODY_TIMEOUT,
    LOSS_CODES,
    RETRY_DELAY,
    Mode,
    facts_of,
    mixed_worker,
    worker_app,
)
from tests.e2e.scenarios.programs.gated import Done, Label, gate_name, gated_task

SLOW: Final = 'slow'
FOLLOW: Final = 'follow'
SAW_STOP: Final = 'saw_stop'
WIND_DOWN: Final = 'wind_down'

SHORT_WINDOW: Final = timedelta(seconds=10)
"""The bound of a wait that its time must end: long enough for the claim and the start of `slow` before it."""
FAR_WINDOW: Final = timedelta(minutes=10)
"""The bound of a wait that the signal must end: far above the run time of the scenario."""
WIND_DOWN_GRACE: Final = timedelta(seconds=60)
"""The cancel grace of `slow` on an async or an isolated seat: above the time that a scenario holds its wind-down, so that
the body ends by itself. A thread seat takes no grace."""
WORKFLOW_DEADLINE: Final = timedelta(minutes=15)
ISOLATED_PROCESSES: Final = 4
SEATS_PER_SHARED_PROCESS: Final = 8


class EndsBy(Enum):
    """What ends the wait of `race`."""

    SIGNAL = 'SIGNAL'
    TIME = 'TIME'

    @property
    def window(self) -> timedelta:
        match self:
            case EndsBy.SIGNAL:
                return FAR_WINDOW
            case EndsBy.TIME:
                return SHORT_WINDOW


@horsies.signal('dur03_decided', buffer_limit=1)
@dataclass(frozen=True)
class Decided(horsies.Signal):
    choice: str


@dataclass(frozen=True)
class RaceIn:
    label: str
    ends_by: EndsBy
    unfinished: horsies.Unfinished


@dataclass(frozen=True)
class Raced:
    answer: str


type RaceAnswer = (
    horsies.First[Literal['slow'], horsies.sets.StepOutcome[Done, Never]]
    | horsies.First[Literal['decided'], horsies.SignalReceived[Decided]]
    | horsies.TimeReached
)


def _answer_text(answer: RaceAnswer) -> str:
    match answer:
        case horsies.First('slow', outcome):
            return f'SLOW {outcome!r}'
        case horsies.First('decided', received):
            return f'SIGNAL {received.payload.choice}'
        case horsies.TimeReached():
            return 'TIME'


def _never_opened(stage: str, label: str, closed: ledger.GateTimedOut) -> RuntimeError:
    return RuntimeError(f'{stage} {label}: the gate {closed.gate} was never opened')


def _stop_request(attempt: horsies.Attempt | horsies.AsyncAttempt) -> horsies.StopRequested:
    match attempt.stop_request():
        case horsies.StopRequested() as request:
            return request
        case horsies.NoStopRequest():
            raise RuntimeError('the gate answered a stop, and the attempt has no stop request')


def _slow_task(mode: Mode, retry: horsies.Retry) -> horsies.Task[Label, Done, Never]:
    execution = mode.execution
    if mode.blocking:

        @horsies.task('dur03_slow', execution=execution, timeout=GATED_BODY_TIMEOUT, retry=retry)
        def slow(attempt: horsies.Attempt, value: Label) -> horsies.TaskResult[Done]:
            facts = facts_of(attempt)
            ledger.record_start(SLOW, value.label, facts)
            match ledger.wait_gate_or_stop(
                gate_name(SLOW, value.label), lambda: isinstance(attempt.stop_request(), horsies.StopRequested)
            ):
                case ledger.GateStopped():
                    request = _stop_request(attempt)
                    ledger.apply_effect(SAW_STOP, f'{value.label}:{request.cause.value}', facts)
                    closed = ledger.wait_gate(gate_name(WIND_DOWN, value.label))
                    if closed is not None:
                        raise _never_opened(WIND_DOWN, value.label, closed)
                    return request
                case ledger.GateTimedOut() as closed:
                    raise _never_opened(SLOW, value.label, closed)
                case None:
                    ledger.apply_effect(SLOW, value.label, facts)
                    return horsies.Ok(Done(stage=SLOW, label=value.label))

        return slow

    @horsies.task('dur03_slow', execution=execution, timeout=GATED_BODY_TIMEOUT, retry=retry, cancel_grace=WIND_DOWN_GRACE)
    async def async_slow(attempt: horsies.AsyncAttempt, value: Label) -> horsies.TaskResult[Done]:
        facts = facts_of(attempt)
        await ledger.record_start_async(SLOW, value.label, facts)
        match await ledger.wait_gate_or_stop_async(
            gate_name(SLOW, value.label), lambda: isinstance(attempt.stop_request(), horsies.StopRequested)
        ):
            case ledger.GateStopped():
                request = _stop_request(attempt)
                await ledger.apply_effect_async(SAW_STOP, f'{value.label}:{request.cause.value}', facts)
                closed = await ledger.wait_gate_async(gate_name(WIND_DOWN, value.label))
                if closed is not None:
                    raise _never_opened(WIND_DOWN, value.label, closed)
                return request
            case ledger.GateTimedOut() as closed:
                raise _never_opened(SLOW, value.label, closed)
            case None:
                await ledger.apply_effect_async(SLOW, value.label, facts)
                return horsies.Ok(Done(stage=SLOW, label=value.label))

    return async_slow


@dataclass(frozen=True)
class Program:
    definitions: horsies.Definitions
    race: horsies.DurableFunction[RaceIn, Raced, Never]
    slow: horsies.Task[Label, Done, Never]
    follow: horsies.Task[Label, Done, Never]


@functools.cache
def program(mode: Mode) -> Program:
    retry = horsies.Retry.fixed(max_attempts=2, delay=RETRY_DELAY, on=LOSS_CODES)
    slow = _slow_task(mode, retry)
    follow = gated_task('dur03_follow', FOLLOW, mode, retry=retry)

    if mode.blocking:

        @horsies.durable_function(
            'dur03_race', version=1, execution=mode.execution, deadline=WORKFLOW_DEADLINE, signals=(Decided,)
        )
        def race(ctx: horsies.WorkflowContext, value: RaceIn) -> horsies.WorkflowResult[Raced]:
            step = ctx.start_step(slow, Label(label=value.label))
            answer = ctx.wait_first(
                horsies.Named('slow', step),
                horsies.Named('decided', Decided.arrival()),
                until=value.ends_by.window,
                unfinished=value.unfinished,
            )
            match ctx.run_step(follow, Label(label=value.label)):
                case horsies.Completed():
                    return horsies.Ok(Raced(answer=_answer_text(answer)))
                case horsies.NotCompleted() as failure:
                    return failure

    else:

        @horsies.durable_function(
            'dur03_race', version=1, execution=mode.execution, deadline=WORKFLOW_DEADLINE, signals=(Decided,)
        )
        async def race(ctx: horsies.AsyncWorkflowContext, value: RaceIn) -> horsies.WorkflowResult[Raced]:
            step = await ctx.start_step(slow, Label(label=value.label))
            answer = await ctx.wait_first(
                horsies.Named('slow', step),
                horsies.Named('decided', Decided.arrival()),
                until=value.ends_by.window,
                unfinished=value.unfinished,
            )
            match await ctx.run_step(follow, Label(label=value.label)):
                case horsies.Completed():
                    return horsies.Ok(Raced(answer=_answer_text(answer)))
                case horsies.NotCompleted() as failure:
                    return failure

    definitions = horsies.Definitions(tasks=(slow, follow), workflows=(race,))
    return Program(definitions=definitions, race=race, slow=slow, follow=follow)


def __getattr__(name: str) -> horsies.AsyncHorsies:
    """`app_<mode>`: the async worker app of a mode (isolated, shared_async, shared_thread)."""
    for mode in Mode:
        if name == f'app_{mode.value}':
            worker = mixed_worker(
                f'dur03-raced-{mode.value}', isolated=ISOLATED_PROCESSES, shared_seats=SEATS_PER_SHARED_PROCESS
            )
            return worker_app(program(mode).definitions, worker)
    raise AttributeError(name)
