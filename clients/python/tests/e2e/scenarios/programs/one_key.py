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

import perennial
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import BODY_TIMEOUT, GATED_BODY_TIMEOUT, Mode, facts_of, mixed_worker, worker_app

TENANT_NAME: Final = 'lim04_tenant'
WORKFLOW_DEADLINE: Final = timedelta(minutes=10)
ISOLATED_PROCESSES: Final = 6
"""Isolated seats: the gated runs of one key run one at a time; the flows and the graph wake up beside them."""
SEATS_PER_SHARED_PROCESS: Final = 8

TENANT: Final = perennial.RunLimit(TENANT_NAME, initial_max_open=1, when_full=perennial.WhenFull.WAIT)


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
    definitions: perennial.Definitions
    work: perennial.Task[WorkIn, Worked, Any]
    prepare: perennial.Task[WorkIn, Prepared, Any]
    step_flow: perennial.DurableFunction[WorkIn, FlowOut, Any]
    send_flow: perennial.DurableFunction[WorkIn, FlowOut, Any]
    keyed_graph: perennial.Graph[WorkIn, Worked]


@functools.cache
def program(mode: Mode) -> Program:
    assert not mode.blocking, 'LIM-04 runs on async seats only (isolated and shared_async)'
    execution = mode.execution

    @perennial.task(
        'lim04_work', execution=execution, timeout=GATED_BODY_TIMEOUT,
        run_limit=TENANT.per_key(field='tenant'),
    )
    async def work(attempt: perennial.AsyncAttempt, value: WorkIn) -> perennial.TaskResult[Worked]:
        await ledger.record_start_async('work', value.ref, facts_of(attempt))
        closed = await ledger.wait_gate_async(work_gate(value.ref))
        if closed is not None:
            raise RuntimeError(f'work {value.ref}: the gate {closed.gate} was never opened')
        await ledger.apply_effect_async('work', value.ref, facts_of(attempt))
        return perennial.Ok(Worked(ref=value.ref))

    @perennial.task('lim04_prepare', execution=execution, timeout=BODY_TIMEOUT)
    async def prepare(attempt: perennial.AsyncAttempt, value: WorkIn) -> perennial.TaskResult[Prepared]:
        await ledger.record_start_async('prepare', value.ref, facts_of(attempt))
        await ledger.apply_effect_async('prepare', value.ref, facts_of(attempt))
        return perennial.Ok(Prepared(ref=value.ref))

    @perennial.durable_function('lim04_step_flow', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE))
    async def step_flow(ctx: perennial.AsyncWorkflowContext, value: WorkIn) -> perennial.WorkflowResult[FlowOut]:
        match await ctx.run_step(work, value):
            case perennial.Completed(done):
                return perennial.Ok(FlowOut(ref=done.ref))
            case perennial.NotCompleted() as failed:
                return failed

    @perennial.durable_function('lim04_send_flow', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE))
    async def send_flow(ctx: perennial.AsyncWorkflowContext, value: WorkIn) -> perennial.WorkflowResult[FlowOut]:
        sent = await ctx.send(work, value)
        if not isinstance(sent, perennial.Sent):
            raise RuntimeError(f'the recorded send of {value.ref} was not sent: {sent}')
        return perennial.Ok(FlowOut(ref=value.ref))

    @perennial.graph(
        'lim04_keyed_graph', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
        check_inputs=(WorkIn(tenant='check', ref='check'),),
    )
    def keyed_graph(g: perennial.GraphBuilder, value: WorkIn) -> perennial.GraphEnd[Worked]:
        first = g.task('prepare', prepare, value)
        keyed = g.task('work', work, value, waits_for=perennial.AllOf(first))
        return g.end(output=keyed, completes_when=perennial.AllOf(keyed))

    definitions = perennial.Definitions(tasks=(work, prepare), workflows=(step_flow, send_flow, keyed_graph))
    return Program(
        mode=mode, definitions=definitions, work=work, prepare=prepare, step_flow=step_flow, send_flow=send_flow,
        keyed_graph=keyed_graph,
    )


def _app(mode: Mode) -> perennial.AsyncPerennial:
    worker = mixed_worker(f'lim04-{mode.value}', isolated=ISOLATED_PROCESSES, shared_seats=SEATS_PER_SHARED_PROCESS)
    return worker_app(program(mode).definitions, worker)


def __getattr__(name: str) -> perennial.AsyncPerennial:
    """`app_<mode>`: the async worker app. Modes: isolated, shared_async."""
    for mode in (Mode.ISOLATED, Mode.SHARED_ASYNC):
        if name == f'app_{mode.value}':
            return _app(mode)
    raise AttributeError(name)
