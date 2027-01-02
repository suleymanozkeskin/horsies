# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario SIG-06: a durable function whose only call waits for one signal. Its wake-up lingers for `SHORT_LINGER` and then
suspends, so a scenario can lock a row before the suspend and send the signal against it.

`app_<mode>` is the worker app of one mode, with two seats and the default liveness.
"""

from __future__ import annotations

import functools
from dataclasses import dataclass
from datetime import timedelta
from typing import Final, Never

import perennial
from tests.e2e.scenarios.programs.common import Mode, worker_app
from tests.e2e.scenarios.programs.linger_and_suspend import SHORT_LINGER, two_seat_worker

SIGNAL_WINDOW: Final = timedelta(hours=1)
"""Far above the length of the scenario, so the time bound of the wait starts no wake-up."""


@perennial.signal('sig06_go', buffer_limit=2)
@dataclass(frozen=True)
class Go(perennial.Signal):
    text: str


@dataclass(frozen=True)
class WaitIn:
    run: str


@dataclass(frozen=True)
class Taken:
    text: str


@dataclass(frozen=True)
class Program:
    definitions: perennial.Definitions
    waits_for_go: perennial.DurableFunction[WaitIn, Taken, Never]


@functools.cache
def program(mode: Mode) -> Program:
    if mode.blocking:

        @perennial.durable_function('sig06_waits_for_go', version=1, execution=mode.execution, deadline=perennial.RunDeadline.NO_DEADLINE, signals=(Go,))
        def waits_for_go(ctx: perennial.WorkflowContext, value: WaitIn) -> perennial.WorkflowResult[Taken]:
            match ctx.wait(Go.arrival(), until=SIGNAL_WINDOW):
                case perennial.SignalReceived(payload=go):
                    return perennial.Ok(Taken(text=go.text))
                case perennial.TimeReached():
                    raise RuntimeError(f'{value.run}: no signal within {SIGNAL_WINDOW}')
    else:

        @perennial.durable_function('sig06_waits_for_go', version=1, execution=mode.execution, deadline=perennial.RunDeadline.NO_DEADLINE, signals=(Go,))
        async def waits_for_go(ctx: perennial.AsyncWorkflowContext, value: WaitIn) -> perennial.WorkflowResult[Taken]:
            match await ctx.wait(Go.arrival(), until=SIGNAL_WINDOW):
                case perennial.SignalReceived(payload=go):
                    return perennial.Ok(Taken(text=go.text))
                case perennial.TimeReached():
                    raise RuntimeError(f'{value.run}: no signal within {SIGNAL_WINDOW}')

    return Program(definitions=perennial.Definitions(workflows=(waits_for_go,)), waits_for_go=waits_for_go)


def __getattr__(name: str) -> perennial.AsyncPerennial:
    for mode in Mode:
        if name == f'app_{mode.value}':
            return worker_app(program(mode).definitions, two_seat_worker(mode, SHORT_LINGER))
    raise AttributeError(name)
