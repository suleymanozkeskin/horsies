# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario LIM-01: vendor API quotas.

One run limit `lim01_vendor` (one open run, `WhenFull.REFUSE`) names the task `call_vendor` and the durable function
`vendor_session`. A call_vendor run holds the only place at the gate `vendor`. While it holds the place, every way of
making a run meets the full limit: a caller send, a caller start, a durable that steps and runs a child, a graph with
a child node, and a send delayed past its arrival. A batch that meets the limit on its second item writes nothing,
not even its first item (checked while the place is free). A refused call of a durable is recorded; the replay after
a worker kill, with the place free again, reads the same refusal.

`app_<mode>` is the worker app of the mode (locator `tests.e2e.scenarios.programs.limits:app_<mode>`).
"""

from __future__ import annotations

import functools
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final

import horsies
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import (
    GATED_BODY_TIMEOUT,
    Mode,
    facts_of,
    mixed_worker,
    worker_app,
)

LIMIT_NAME: Final = 'lim01_vendor'
LIMIT_MAX_OPEN: Final = 1
VENDOR_GATE: Final = 'vendor'
WORKFLOW_DEADLINE: Final = timedelta(minutes=10)
RESUME_WINDOW: Final = timedelta(minutes=5)
"""The until bound of the wait for the Resume signal: far above the scenario's run time, so only the signal ends it."""
ISOLATED_PROCESSES: Final = 2
SEATS_PER_SHARED_PROCESS: Final = 4

LIMIT: Final = horsies.RunLimit(LIMIT_NAME, initial_max_open=LIMIT_MAX_OPEN, when_full=horsies.WhenFull.REFUSE)


@dataclass(frozen=True)
class CallIn:
    ref: str
    hold: bool
    """True: the body waits at the gate `vendor` before it applies its effect."""


@dataclass(frozen=True)
class SessionIn:
    ref: str


@dataclass(frozen=True)
class SessionOut:
    ref: str


@dataclass(frozen=True)
class OrchestrateIn:
    ref: str


@dataclass(frozen=True)
class Refusals:
    """What the orchestrating durable read from its two refused calls."""

    step_code: str
    child_code: str


@horsies.signal('lim01_resume', buffer_limit=1)
@dataclass(frozen=True)
class Resume(horsies.Signal):
    note: str


@dataclass(frozen=True)
class Program:
    mode: Mode
    definitions: horsies.Definitions
    call_vendor: horsies.Task[CallIn, str, Any]
    vendor_session: horsies.DurableFunction[SessionIn, SessionOut, Any]
    orchestrate: horsies.DurableFunction[OrchestrateIn, Refusals, Any]
    vendor_graph: horsies.Graph[SessionIn, SessionOut]
    two_steps: horsies.DurableFunction[SessionIn, str, Any]


def code_of(outcome: object) -> str:  # SAFETY: `outcome` is a value of any type (an outcome, a read or a record of the scenario); the function checks its type before it reads it
    """The code of a refused call, or COMPLETED when the call was not refused."""
    match outcome:
        case horsies.NotCompleted(reason=reason):
            return str(reason.code)
        case horsies.Completed():
            return 'COMPLETED'
        case _:
            return f'UNEXPECTED {type(outcome).__name__}'


@functools.cache
def program(mode: Mode) -> Program:
    execution = mode.execution

    @horsies.task('lim01_call_vendor', execution=execution, timeout=GATED_BODY_TIMEOUT, run_limit=LIMIT)
    async def call_vendor(attempt: horsies.AsyncAttempt, value: CallIn) -> horsies.TaskResult[str]:
        await ledger.record_start_async('vendor', value.ref, facts_of(attempt))
        if value.hold:
            closed = await ledger.wait_gate_async(VENDOR_GATE)
            if closed is not None:
                raise RuntimeError(f'vendor {value.ref}: the gate {closed.gate} was never opened')
        await ledger.apply_effect_async('vendor', value.ref, facts_of(attempt))
        return horsies.Ok(value.ref)

    @horsies.durable_function(
        'lim01_vendor_session', version=1, execution=execution, deadline=WORKFLOW_DEADLINE, run_limit=LIMIT
    )
    async def vendor_session(ctx: horsies.AsyncWorkflowContext, value: SessionIn) -> horsies.WorkflowResult[SessionOut]:
        _ = ctx
        return horsies.Ok(SessionOut(ref=value.ref))

    @horsies.durable_function(
        'lim01_orchestrate', version=1, execution=execution, deadline=WORKFLOW_DEADLINE, signals=(Resume,),
        other_targets=(call_vendor, vendor_session),
    )
    async def orchestrate(ctx: horsies.AsyncWorkflowContext, value: OrchestrateIn) -> horsies.WorkflowResult[Refusals]:
        step = await ctx.run_step(call_vendor, CallIn(ref=f'{value.ref}-step', hold=False))
        child = await ctx.run_child(vendor_session, SessionIn(ref=f'{value.ref}-child'))
        refusals = Refusals(step_code=code_of(step), child_code=code_of(child))
        match await ctx.wait_first(Resume.arrival(), until=RESUME_WINDOW):
            case horsies.First(horsies.SignalReceived()):
                return horsies.Ok(refusals)
            case horsies.TimeReached():
                return horsies.Ok(Refusals(step_code='RESUME_NEVER_CAME', child_code='RESUME_NEVER_CAME'))

    @horsies.durable_function(
        'lim01_two_steps', version=1, execution=execution, deadline=WORKFLOW_DEADLINE, other_targets=(call_vendor,),
    )
    async def two_steps(ctx: horsies.AsyncWorkflowContext, value: SessionIn) -> horsies.WorkflowResult[str]:
        # The first step takes the only place and keeps it at the gate, so the full limit refuses the second step.
        first = await ctx.start_step(call_vendor, CallIn(ref=f'{value.ref}-first', hold=True))
        second = await ctx.run_step(call_vendor, CallIn(ref=f'{value.ref}-second', hold=False))
        _ = await ctx.wait_all_list([first])
        return horsies.Ok(code_of(second))

    @horsies.graph(
        'lim01_vendor_graph', version=1, execution=execution, deadline=WORKFLOW_DEADLINE,
        check_inputs=(SessionIn(ref='check'),),
    )
    def vendor_graph(g: horsies.GraphBuilder, value: SessionIn) -> horsies.GraphEnd[SessionOut]:
        session = g.child('session', vendor_session, value)
        return g.end(output=session, completes_when=horsies.AllOf(session))

    definitions = horsies.Definitions(tasks=(call_vendor,), workflows=(vendor_session, orchestrate, vendor_graph, two_steps))
    return Program(
        mode=mode, definitions=definitions, call_vendor=call_vendor, vendor_session=vendor_session,
        orchestrate=orchestrate, vendor_graph=vendor_graph, two_steps=two_steps,
    )


def _app(mode: Mode) -> horsies.AsyncHorsies:
    worker = mixed_worker(f'lim01-{mode.value}', isolated=ISOLATED_PROCESSES, shared_seats=SEATS_PER_SHARED_PROCESS)
    return worker_app(program(mode).definitions, worker)


def __getattr__(name: str) -> horsies.AsyncHorsies:
    """`app_<mode>`: the async worker app. Modes: isolated, shared_async."""
    for mode in (Mode.ISOLATED, Mode.SHARED_ASYNC):
        if name == f'app_{mode.value}':
            return _app(mode)
    raise AttributeError(name)
