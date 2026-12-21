"""Scenario LIM-04: one run limit key for every path that makes a run.

One run limit `lim04_tenant` (`WhenFull.WAIT`, one open run per key, key = the field `tenant`) names the task `work`.
`work` stands at the gate `work:<ref>` before its effect, so the harness frees one place at a time.

- `step_flow` (a durable function, no limit) runs `work` as a step.
- `send_flow` (a durable function, no limit) records a send of `work` and ends.
- `keyed_graph` (a graph, no limit) runs the unlimited task `prepare`, then `work` as its second node: the keyed node
  starts in a slice after the build.

`app_<mode>` is the worker app of the mode (locator `tests.e2e.scenarios.programs.one_key:app_<mode>`; modes isolated
and shared_async).
"""

from __future__ import annotations

import functools
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final

import horsies
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import BODY_TIMEOUT, GATED_BODY_TIMEOUT, Mode, facts_of, mixed_worker, worker_app

TENANT_NAME: Final = 'lim04_tenant'
WORKFLOW_DEADLINE: Final = timedelta(minutes=10)
ISOLATED_PROCESSES: Final = 6
"""Isolated seats: the gated runs of one key run one at a time; the flows and the graph wake up beside them."""
SEATS_PER_SHARED_PROCESS: Final = 8

TENANT: Final = horsies.RunLimit(TENANT_NAME, initial_max_open=1, when_full=horsies.WhenFull.WAIT)


def work_gate(ref: str) -> str:
    """The gate that the run `ref` of `work` waits at."""
    return f'work:{ref}'


@dataclass(frozen=True)
class WorkIn:
    tenant: str
    ref: str


@dataclass(frozen=True)
class Worked:
    ref: str


@dataclass(frozen=True)
class Prepared:
    ref: str


@dataclass(frozen=True)
class FlowOut:
    ref: str


@dataclass(frozen=True)
class Program:
    mode: Mode
    definitions: horsies.Definitions
    work: horsies.Task[WorkIn, Worked, Any]
    prepare: horsies.Task[WorkIn, Prepared, Any]
    step_flow: horsies.DurableFunction[WorkIn, FlowOut, Any]
    send_flow: horsies.DurableFunction[WorkIn, FlowOut, Any]
    keyed_graph: horsies.Graph[WorkIn, Worked]


@functools.cache
def program(mode: Mode) -> Program:
    assert not mode.blocking, 'LIM-04 runs on async seats only (isolated and shared_async)'
    execution = mode.execution

    def _tenant_of(value: WorkIn) -> str:
        return value.tenant

    @horsies.task(
        'lim04_work', execution=execution, timeout=GATED_BODY_TIMEOUT,
        run_limit=TENANT.per_key(_tenant_of, field='tenant'),
    )
    async def work(attempt: horsies.AsyncAttempt, value: WorkIn) -> horsies.TaskResult[Worked]:
        await ledger.record_start_async('work', value.ref, facts_of(attempt))
        closed = await ledger.wait_gate_async(work_gate(value.ref))
        if closed is not None:
            raise RuntimeError(f'work {value.ref}: the gate {closed.gate} was never opened')
        await ledger.apply_effect_async('work', value.ref, facts_of(attempt))
        return horsies.Ok(Worked(ref=value.ref))

    @horsies.task('lim04_prepare', execution=execution, timeout=BODY_TIMEOUT)
    async def prepare(attempt: horsies.AsyncAttempt, value: WorkIn) -> horsies.TaskResult[Prepared]:
        await ledger.record_start_async('prepare', value.ref, facts_of(attempt))
        await ledger.apply_effect_async('prepare', value.ref, facts_of(attempt))
        return horsies.Ok(Prepared(ref=value.ref))

    @horsies.durable_function('lim04_step_flow', version=1, execution=execution, deadline=WORKFLOW_DEADLINE)
    async def step_flow(ctx: horsies.AsyncWorkflowContext, value: WorkIn) -> horsies.WorkflowResult[FlowOut]:
        match await ctx.run_step(work, value):
            case horsies.Completed(done):
                return horsies.Ok(FlowOut(ref=done.ref))
            case horsies.NotCompleted() as failed:
                return failed

    @horsies.durable_function('lim04_send_flow', version=1, execution=execution, deadline=WORKFLOW_DEADLINE)
    async def send_flow(ctx: horsies.AsyncWorkflowContext, value: WorkIn) -> horsies.WorkflowResult[FlowOut]:
        sent = await ctx.send(work, value)
        if not isinstance(sent, horsies.Sent):
            raise RuntimeError(f'the recorded send of {value.ref} was not sent: {sent}')
        return horsies.Ok(FlowOut(ref=value.ref))

    @horsies.graph(
        'lim04_keyed_graph', version=1, execution=execution, deadline=WORKFLOW_DEADLINE,
        check_inputs=(WorkIn(tenant='check', ref='check'),),
    )
    def keyed_graph(g: horsies.GraphBuilder, value: WorkIn) -> horsies.GraphEnd[Worked]:
        first = g.task('prepare', prepare, value)
        keyed = g.task('work', work, value, waits_for=horsies.AllOf(first))
        return g.end(output=keyed, completes_when=horsies.AllOf(keyed))

    definitions = horsies.Definitions(tasks=(work, prepare), workflows=(step_flow, send_flow, keyed_graph))
    return Program(
        mode=mode, definitions=definitions, work=work, prepare=prepare, step_flow=step_flow, send_flow=send_flow,
        keyed_graph=keyed_graph,
    )


def _app(mode: Mode) -> horsies.AsyncHorsies:
    worker = mixed_worker(f'lim04-{mode.value}', isolated=ISOLATED_PROCESSES, shared_seats=SEATS_PER_SHARED_PROCESS)
    return worker_app(program(mode).definitions, worker)


def __getattr__(name: str) -> horsies.AsyncHorsies:
    """`app_<mode>`: the async worker app. Modes: isolated, shared_async."""
    for mode in (Mode.ISOLATED, Mode.SHARED_ASYNC):
        if name == f'app_{mode.value}':
            return _app(mode)
    raise AttributeError(name)
