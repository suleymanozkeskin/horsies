"""A durable function whose code fails when a signal arrives, so the test decides when its run is quarantined.

`fault_on_signal(Label)` waits for the signal `Fail` and raises.

`app_shared_async` is the worker app (locator `tests.e2e.scenarios.programs.fault_on_signal:app_shared_async`).
"""

from __future__ import annotations

import functools
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final

import horsies
from tests.e2e.scenarios.programs.common import Mode, mixed_worker, worker_app

SIGNAL_WINDOW: Final = timedelta(minutes=5)
"""The bound of the wait for `Fail`: far above the scenario, so only the signal ends it."""
WORKFLOW_DEADLINE: Final = timedelta(minutes=10)
"""Far above the scenario: no run ends at its deadline."""
ISOLATED_PROCESSES: Final = 1
"""The smallest count of the worker profile: no work of the program is isolated."""
SEATS_PER_SHARED_PROCESS: Final = 4
"""Room for the wake-ups of the one open run."""


@horsies.signal('surface_fail', buffer_limit=1)
@dataclass(frozen=True)
class Fail(horsies.Signal):
    note: str


@dataclass(frozen=True)
class Label:
    label: str


@dataclass(frozen=True)
class Program:
    definitions: horsies.Definitions
    fault_on_signal: horsies.DurableFunction[Label, Label, Any]


@functools.cache
def program() -> Program:
    @horsies.durable_function(
        'surface_fault_on_signal', version=1, execution=Mode.SHARED_ASYNC.execution, deadline=WORKFLOW_DEADLINE,
        signals=(Fail,),
    )
    async def fault_on_signal(ctx: horsies.AsyncWorkflowContext, value: Label) -> horsies.WorkflowResult[Label]:
        match await ctx.wait(Fail.arrival(), until=SIGNAL_WINDOW):
            case horsies.SignalReceived():
                raise RuntimeError(f'fault_on_signal {value.label}: deliberate fault')
            case horsies.TimeReached():
                return horsies.Ok(value)

    return Program(definitions=horsies.Definitions(workflows=(fault_on_signal,)), fault_on_signal=fault_on_signal)


def __getattr__(name: str) -> horsies.AsyncHorsies:
    if name == f'app_{Mode.SHARED_ASYNC.value}':
        worker = mixed_worker('surface-fault-on-signal', isolated=ISOLATED_PROCESSES, shared_seats=SEATS_PER_SHARED_PROCESS)
        return worker_app(program().definitions, worker)
    raise AttributeError(name)
