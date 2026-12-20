# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario CTL-07: the refund desk, reruns of a task, a graph and a durable function.

- Task `refund_task(Label)` declines (declared error `RefundDeclined`) until it has started `FAILING_STARTS` times for
  its label (the ledger counts the starts), then refunds.
- Graph `refund_batch(Label)` has the node `pay` (the task `refund_node`), which declines on its first two starts for
  the label and pays on later starts.
- Durable `refund_flow(Label)` runs the step `flow_step` (it stands at the gate `flow:<label>`; a stop request ends it).
Every body records `attempt.origin` and `attempt.root_origin` (as text) in the ledger effect `origin`.

`app_shared_async` is the worker app (locator `tests.e2e.scenarios.programs.refunds:app_shared_async`).
"""

from __future__ import annotations

import asyncio
import functools
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final

import horsies
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import BODY_TIMEOUT, Mode, facts_of, mixed_worker, worker_app
from tests.e2e.scenarios.programs.gated import Done, Label, gated_task
from tests import environment

FAILING_STARTS: Final = 2
"""The task declines on its first two starts: the source and the rerun fail, the rerun of the rerun refunds."""
WORKFLOW_DEADLINE: Final = timedelta(minutes=15)


class RefundDeclined(horsies.Error, code='REFUND_DECLINED'):
    label: str


@dataclass(frozen=True)
class Refunded:
    label: str


def _starts_before(body: str, label: str) -> int:
    return len([s for s in ledger.body_starts(environment.required_variable(ledger.DATABASE_URL_VARIABLE), body) if s.key == label])


@dataclass(frozen=True)
class Program:
    definitions: horsies.Definitions
    refund_task: horsies.Task[Label, Refunded, RefundDeclined]
    refund_node: horsies.Task[Label, Refunded, RefundDeclined]
    flow_step: horsies.Task[Label, Done, Any]
    refund_batch: horsies.Graph[Label, Refunded]
    refund_flow: horsies.DurableFunction[Label, Done, Any]


def _origins(attempt: horsies.AsyncAttempt) -> str:
    return f'{attempt.origin!r}|{attempt.root_origin!r}'


@functools.cache
def program() -> Program:
    execution = Mode.SHARED_ASYNC.execution

    @horsies.task('ctl07_refund_task', execution=execution, timeout=BODY_TIMEOUT)
    async def refund_task(attempt: horsies.AsyncAttempt, value: Label) -> horsies.TaskResult[Refunded, RefundDeclined]:
        before = await asyncio.to_thread(_starts_before, 'refund', value.label)
        await ledger.record_start_async('refund', value.label, facts_of(attempt))
        await ledger.apply_effect_async('origin', f'{value.label}:{before}:{_origins(attempt)}', facts_of(attempt))
        if before < FAILING_STARTS:
            return horsies.Err(RefundDeclined(label=value.label))
        await ledger.apply_effect_async('refund', value.label, facts_of(attempt))
        return horsies.Ok(Refunded(label=value.label))

    @horsies.task('ctl07_refund_node', execution=execution, timeout=BODY_TIMEOUT)
    async def refund_node(attempt: horsies.AsyncAttempt, value: Label) -> horsies.TaskResult[Refunded, RefundDeclined]:
        before = await asyncio.to_thread(_starts_before, 'pay', value.label)
        await ledger.record_start_async('pay', value.label, facts_of(attempt))
        await ledger.apply_effect_async('origin', f'{value.label}:{before}:{_origins(attempt)}', facts_of(attempt))
        if before < FAILING_STARTS:
            return horsies.Err(RefundDeclined(label=value.label))
        await ledger.apply_effect_async('refund', value.label, facts_of(attempt))
        return horsies.Ok(Refunded(label=value.label))

    flow_step = gated_task('ctl07_flow_step', 'flow', Mode.SHARED_ASYNC)

    @horsies.graph(
        'ctl07_refund_batch', version=1, execution=execution, deadline=WORKFLOW_DEADLINE,
        check_inputs=(Label(label='check'),),
    )
    def refund_batch(g: horsies.GraphBuilder, value: Label) -> horsies.GraphEnd[Refunded]:
        pay = g.task('pay', refund_node, value)
        return g.end(output=pay, completes_when=horsies.AllOf(pay))

    @horsies.durable_function('ctl07_refund_flow', version=1, execution=execution, deadline=WORKFLOW_DEADLINE)
    async def refund_flow(ctx: horsies.AsyncWorkflowContext, value: Label) -> horsies.WorkflowResult[Done, Any]:
        match await ctx.run_step(flow_step, value):
            case horsies.Completed(done):
                return horsies.Ok(done)
            case horsies.NotCompleted() as failure:
                return failure

    definitions = horsies.Definitions(
        tasks=(refund_task, refund_node, flow_step), workflows=(refund_batch, refund_flow)
    )
    return Program(
        definitions=definitions, refund_task=refund_task, refund_node=refund_node, flow_step=flow_step,
        refund_batch=refund_batch, refund_flow=refund_flow,
    )


def __getattr__(name: str) -> horsies.AsyncHorsies:
    if name == 'app_shared_async':
        worker = mixed_worker('ctl07', isolated=2, shared_seats=8)
        return worker_app(program().definitions, worker)
    raise AttributeError(name)
