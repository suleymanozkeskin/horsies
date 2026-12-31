# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario LIM-03: checkout keys.

The task `charge`, the graph `fulfil` (one node, the task `fulfil_node`) and the durable function `checkout` (one step,
the task `checkout_step`) are sent or started with `Once` keys. Each of the three task bodies records its start and
applies one effect keyed `<ref>:<task run id>`, so every run that is made applies one effect of its own. A body with
`hold` set waits at the gate `lim03_hold:<ref>` before its effect.

`app_shared_async` is the worker app (locator `tests.e2e.scenarios.programs.checkout:app_shared_async`).
"""

from __future__ import annotations

import functools
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final, Never

import perennial
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import BODY_TIMEOUT, Mode, facts_of, mixed_worker, worker_app

WORKFLOW_DEADLINE: Final = timedelta(minutes=10)
ISOLATED_PROCESSES: Final = 2
SEATS_PER_SHARED_PROCESS: Final = 8


def hold_gate(ref: str) -> str:
    return f'lim03_hold:{ref}'


@dataclass(frozen=True)
class OrderIn:
    ref: str
    hold: bool = False


@dataclass(frozen=True)
class Charged:
    ref: str


def effect_key(ref: str, task_run: perennial.TaskRunId) -> str:
    return f'{ref}:{task_run}'


@dataclass(frozen=True)
class Program:
    mode: Mode
    definitions: perennial.Definitions
    charge: perennial.Task[OrderIn, Charged, Any]
    fulfil_node: perennial.Task[OrderIn, Charged, Any]
    checkout_step: perennial.Task[OrderIn, Charged, Any]
    fulfil: perennial.Graph[OrderIn, Charged]
    checkout: perennial.DurableFunction[OrderIn, Charged, Any]


def _body(effect: str, execution: perennial.Execution, name: str) -> perennial.Task[OrderIn, Charged, Never]:
    @perennial.task(name, execution=execution, timeout=BODY_TIMEOUT)
    async def body(attempt: perennial.AsyncAttempt, value: OrderIn) -> perennial.TaskResult[Charged]:
        key = effect_key(value.ref, attempt.run_id)
        await ledger.record_start_async(effect, key, facts_of(attempt))
        if value.hold:
            closed = await ledger.wait_gate_async(hold_gate(value.ref))
            if closed is not None:
                raise RuntimeError(f'{name} {value.ref}: gate {closed.gate} timed out')
        await ledger.apply_effect_async(effect, key, facts_of(attempt))
        return perennial.Ok(Charged(ref=value.ref))

    return body


@functools.cache
def program(mode: Mode) -> Program:
    assert mode is Mode.SHARED_ASYNC, 'LIM-03 runs on shared_async'
    execution = mode.execution
    charge = _body('charge', execution, 'lim03_charge')
    fulfil_node = _body('fulfil', execution, 'lim03_fulfil_node')
    checkout_step = _body('checkout', execution, 'lim03_checkout_step')

    @perennial.graph(
        'lim03_fulfil', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), check_inputs=(OrderIn(ref='check'),)
    )
    def fulfil(g: perennial.GraphBuilder, value: OrderIn) -> perennial.GraphEnd[Charged]:
        pay = g.task('pay', fulfil_node, value)
        return g.end(output=pay, completes_when=perennial.AllOf(pay))

    @perennial.durable_function('lim03_checkout', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE))
    async def checkout(ctx: perennial.AsyncWorkflowContext, value: OrderIn) -> perennial.WorkflowResult[Charged]:
        match await ctx.run_step(checkout_step, value):
            case perennial.Completed(done):
                return perennial.Ok(done)
            case perennial.NotCompleted() as failed:
                return failed

    definitions = perennial.Definitions(tasks=(charge, fulfil_node, checkout_step), workflows=(fulfil, checkout))
    return Program(
        mode=mode, definitions=definitions, charge=charge, fulfil_node=fulfil_node, checkout_step=checkout_step,
        fulfil=fulfil, checkout=checkout,
    )


def _app(mode: Mode) -> perennial.AsyncPerennial:
    worker = mixed_worker('lim03-shared-async', isolated=ISOLATED_PROCESSES, shared_seats=SEATS_PER_SHARED_PROCESS)
    return worker_app(program(mode).definitions, worker)


def __getattr__(name: str) -> perennial.AsyncPerennial:
    if name == 'app_shared_async':
        return _app(Mode.SHARED_ASYNC)
    raise AttributeError(name)
