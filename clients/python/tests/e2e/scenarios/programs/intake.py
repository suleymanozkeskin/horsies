# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario TXN-01: order intake in the application's own transaction.

One order brings four runs, all made in the caller's transaction on the horsies database: the task `confirm_email`
(an unkeyed send, written in the transaction), the durable function `fulfil` (a held start) that waits for a `Paid`
signal (a held signal to the run that the same transaction starts) and then runs the step `ship`, the graph `invoice`
(a held start, one task node), and the task `send_receipt` (a keyed send, held). Every body applies one effect under
the order id.

`program()` builds the definitions on async seats; `app_shared_async` is the worker app (locator
`tests.e2e.scenarios.programs.intake:app_shared_async`).
"""

from __future__ import annotations

import functools
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final, Never

import horsies
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import BODY_TIMEOUT, Mode, facts_of, mixed_worker, worker_app

PAID_WINDOW: Final = timedelta(minutes=5)
"""The bound of the Paid wait: far above the scenario's run time, so only the signal ends the wait."""
WORKFLOW_DEADLINE: Final = timedelta(minutes=15)
ISOLATED_PROCESSES: Final = 2
SEATS_PER_SHARED_PROCESS: Final = 8


@dataclass(frozen=True)
class OrderRef:
    order_id: str


@dataclass(frozen=True)
class Done:
    effect: str
    order_id: str


@horsies.signal('paid', buffer_limit=2, match_key=horsies.MatchKey.REQUIRED)
@dataclass(frozen=True)
class Paid(horsies.Signal):
    amount_cents: int


@dataclass(frozen=True)
class Program:
    definitions: horsies.Definitions
    confirm_email: horsies.Task[OrderRef, Done, Any]
    send_receipt: horsies.Task[OrderRef, Done, Any]
    ship: horsies.Task[OrderRef, Done, Any]
    invoice_line: horsies.Task[OrderRef, Done, Any]
    fulfil: horsies.DurableFunction[OrderRef, Done, Any]
    invoice: horsies.Graph[OrderRef, Done]


def _effect_task(name: str, effect: str) -> horsies.Task[OrderRef, Done, Never]:
    @horsies.task(name, execution=horsies.Execution.SHARED, timeout=BODY_TIMEOUT)
    async def body(attempt: horsies.AsyncAttempt, value: OrderRef) -> horsies.TaskResult[Done]:
        await ledger.record_start_async(effect, value.order_id, facts_of(attempt))
        await ledger.apply_effect_async(effect, value.order_id, facts_of(attempt))
        return horsies.Ok(Done(effect=effect, order_id=value.order_id))

    return body


@functools.cache
def program() -> Program:
    confirm_email = _effect_task('txn01_confirm_email', 'confirm')
    send_receipt = _effect_task('txn01_send_receipt', 'receipt')
    ship = _effect_task('txn01_ship', 'fulfil')
    invoice_line = _effect_task('txn01_invoice_line', 'invoice')

    @horsies.durable_function(
        'txn01_fulfil', version=1, execution=horsies.Execution.SHARED, deadline=WORKFLOW_DEADLINE, signals=(Paid,),
    )
    async def fulfil(ctx: horsies.AsyncWorkflowContext, value: OrderRef) -> horsies.WorkflowResult[Done, Any]:
        match await ctx.wait_first(Paid.arrival(match_key=value.order_id), until=PAID_WINDOW):
            case horsies.First(horsies.SignalReceived()):
                pass
            case horsies.TimeReached():
                raise RuntimeError(f'{value.order_id}: no Paid signal within the bound')
        match await ctx.run_step(ship, value):
            case horsies.Completed(done):
                return horsies.Ok(done)
            case horsies.NotCompleted() as failure:
                return failure

    @horsies.graph(
        'txn01_invoice', version=1, execution=horsies.Execution.SHARED, deadline=WORKFLOW_DEADLINE,
        check_inputs=(OrderRef(order_id='check'),),
    )
    def invoice(g: horsies.GraphBuilder, value: OrderRef) -> horsies.GraphEnd[Done]:
        line = g.task('invoice_line', invoice_line, value)
        return g.end(output=line, completes_when=horsies.AllOf(line))

    definitions = horsies.Definitions(
        tasks=(confirm_email, send_receipt, ship, invoice_line), workflows=(fulfil, invoice)
    )
    return Program(
        definitions=definitions, confirm_email=confirm_email, send_receipt=send_receipt, ship=ship,
        invoice_line=invoice_line, fulfil=fulfil, invoice=invoice,
    )


def _app() -> horsies.AsyncHorsies:
    worker = mixed_worker('txn01', isolated=ISOLATED_PROCESSES, shared_seats=SEATS_PER_SHARED_PROCESS)
    return worker_app(program().definitions, worker)


def __getattr__(name: str) -> horsies.AsyncHorsies:
    if name == f'app_{Mode.SHARED_ASYNC.value}':
        return _app()
    raise AttributeError(name)
