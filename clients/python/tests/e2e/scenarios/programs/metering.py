# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario SIG-02: usage metering.

Durable `meter_session(MeterIn)` takes `Usage` signals and adds their units until a `Close` signal, then runs the step
`bill` and returns the total. Graph `session_graph(MeterIn)` takes one `Usage` at a signal-wait node and records it in
the task `record`. Both are started by `signal_or_start` with the key `cust-<customer>`.

`program(mode)` builds the definitions on one seat mode; `app_<mode>` is the worker app (isolated or shared async).
"""

from __future__ import annotations

import functools
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final

import perennial
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import BODY_TIMEOUT, Mode, facts_of, mixed_worker, worker_app

WORKFLOW_DEADLINE: Final = timedelta(minutes=15)
SIGNAL_WINDOW: Final = timedelta(minutes=5)
"""The until bound of each wait of a session: far above the scenario, so only a signal ends a wait."""
USAGE_BUFFER: Final = 16
"""The buffer of the signal `Usage`: above the eight concurrent callers of the scenario."""
EVENTS_PER_SESSION: Final = 32
"""The most signals that a session takes before it gives up: above the eight of the scenario."""
KEEP: Final = timedelta(seconds=30)
"""How long the key of a customer outlives the end of its run."""


@perennial.signal('sig02_usage', buffer_limit=USAGE_BUFFER)
@dataclass(frozen=True)
class Usage(perennial.Signal):
    units: int


@perennial.signal('sig02_close', buffer_limit=2)
@dataclass(frozen=True)
class Close(perennial.Signal):
    reason: str


@dataclass(frozen=True)
class MeterIn:
    customer: str


@dataclass(frozen=True)
class Metered:
    customer: str
    total: int


@dataclass(frozen=True)
class BillIn:
    customer: str
    total: int


@dataclass(frozen=True)
class RecordIn:
    usage: Usage


@dataclass(frozen=True)
class Billed:
    customer: str


class SessionAbandoned(perennial.Error, code='SESSION_ABANDONED'):
    customer: str


@dataclass(frozen=True)
class Program:
    mode: Mode
    definitions: perennial.Definitions
    meter_session: perennial.DurableFunction[MeterIn, Metered, SessionAbandoned]
    session_graph: perennial.Graph[MeterIn, Billed]
    bill: perennial.Task[BillIn, Billed, Any]
    record: perennial.Task[RecordIn, Billed, Any]


@functools.cache
def program(mode: Mode) -> Program:
    execution = mode.execution

    @perennial.task('sig02_bill', execution=execution, timeout=BODY_TIMEOUT)
    async def bill(attempt: perennial.AsyncAttempt, value: BillIn) -> perennial.TaskResult[Billed]:
        await ledger.record_start_async('bill', value.customer, facts_of(attempt))
        await ledger.apply_effect_async('bill', value.customer, facts_of(attempt))
        return perennial.Ok(Billed(customer=value.customer))

    @perennial.task('sig02_record', execution=execution, timeout=BODY_TIMEOUT)
    async def record(attempt: perennial.AsyncAttempt, value: RecordIn) -> perennial.TaskResult[Billed]:
        await ledger.record_start_async('record', 'g1', facts_of(attempt))
        await ledger.apply_effect_async('record', 'g1', facts_of(attempt))
        return perennial.Ok(Billed(customer=f'units-{value.usage.units}'))

    @perennial.durable_function(
        'sig02_meter_session', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), signals=(Usage, Close)
    )
    async def meter_session(
        ctx: perennial.AsyncWorkflowContext, value: MeterIn
    ) -> perennial.WorkflowResult[Metered, SessionAbandoned]:
        total = 0
        for _ in range(EVENTS_PER_SESSION):
            match await ctx.wait_first(
                perennial.Named('usage', Usage.arrival()), perennial.Named('close', Close.arrival()), until=SIGNAL_WINDOW
            ):
                case perennial.First('usage', used):
                    total += used.payload.units
                case perennial.First('close', _):
                    match await ctx.run_step(bill, BillIn(customer=value.customer, total=total)):
                        case perennial.Completed():
                            return perennial.Ok(Metered(customer=value.customer, total=total))
                        case perennial.NotCompleted() as failure:
                            return failure
                case perennial.TimeReached():
                    return perennial.Err(SessionAbandoned(customer=value.customer))
        return perennial.Err(SessionAbandoned(customer=value.customer))

    @perennial.graph(
        'sig02_session_graph', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
        check_inputs=(MeterIn(customer='check'),), signals=(Usage,),
    )
    def session_graph(g: perennial.GraphBuilder, value: MeterIn) -> perennial.GraphEnd[Billed]:
        take = g.signal_wait('take', Usage, until=SIGNAL_WINDOW)
        recorded = g.task('record', record, RecordIn(usage=take.value()), waits_for=perennial.AllOf(take))
        return g.end(output=recorded, completes_when=perennial.AllOf(recorded))

    definitions = perennial.Definitions(tasks=(bill, record), workflows=(meter_session, session_graph))
    return Program(
        mode=mode, definitions=definitions, meter_session=meter_session, session_graph=session_graph, bill=bill,
        record=record,
    )


def _app(mode: Mode) -> perennial.AsyncPerennial:
    worker = mixed_worker(f'sig02-{mode.value}', isolated=6, shared_seats=8)
    return worker_app(program(mode).definitions, worker)


def __getattr__(name: str) -> perennial.AsyncPerennial:
    for mode in (Mode.ISOLATED, Mode.SHARED_ASYNC):
        if name == f'app_{mode.value}':
            return _app(mode)
    raise AttributeError(name)
