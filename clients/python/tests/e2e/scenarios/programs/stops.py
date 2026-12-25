# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario MIX-03: a dispatch across the three seat kinds under stops.

The graph `dispatch` (wake-ups on isolated seats) has one child node, the durable function `fulfil` (a `def` body: its
wake-ups run on a thread seat), and a `report` task. `fulfil` runs the inline step `quote` in the seat of its own
wake-up (the step stands at a gate, so the thread wake-up is held), then runs the child graph `pack_order` (wake-ups on
async seats; one isolated `pack_item` task per item, each at a gate; an async `seal_box` step), waits for an `approved`
signal of its order, and ships through an async step. `blocker` is a shared async task whose first attempt blocks the
shared event loop (the blocked-loop event).
"""

from __future__ import annotations

import functools
import time
from dataclasses import dataclass
from datetime import timedelta
from typing import Final

import horsies

import horsies.sets
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import (
    BODY_TIMEOUT,
    GATED_BODY_TIMEOUT,
    LOSS_CODES,
    RETRY_DELAY,
    facts_of,
    mixed_worker,
    worker_app,
)

QUOTE_GATE: Final = 'quote'
PACK_GATE: Final = 'pack'
SEAL_GATE: Final = 'seal'
APPROVER: Final = 'ops'
APPROVAL_WINDOW: Final = timedelta(minutes=5)
"""The until bound of the approval wait: far above the scenario's run time, so only a signal ends the wait."""
WORKFLOW_DEADLINE: Final = timedelta(minutes=15)
"""The deadline of every definition: far above the scenario's run time; the deadline event starts its run with a
shorter one."""
QUOTE_CENTS: Final = 1_250
INLINE_HOLD_TIMEOUT: Final = timedelta(seconds=50)
"""The timeout of the inline step: `horsies check` needs it below the default wake-up time limit of 60 s, because the
step runs inside a wake-up. The scenario opens the gate of the step within seconds."""


@dataclass(frozen=True)
class Dispatch:
    dispatch_id: str
    items: tuple[str, ...]
    hold_seal: bool
    """True: the step `seal` stands at the gate `seal` (a neighbour that holds its seat in the shared child)."""


@dataclass(frozen=True)
class OrderIn:
    order_id: str
    items: tuple[str, ...]
    hold_seal: bool


@dataclass(frozen=True)
class QuoteIn:
    order_id: str


@dataclass(frozen=True)
class Quoted:
    order_id: str
    cents: int


@dataclass(frozen=True)
class PackIn:
    order_id: str
    items: tuple[str, ...]
    hold_seal: bool


@dataclass(frozen=True)
class PackItemIn:
    order_id: str
    item: str


@dataclass(frozen=True)
class PackedItem:
    order_id: str
    item: str


@dataclass(frozen=True)
class SealIn:
    order_id: str
    packed: tuple[PackedItem, ...]
    hold: bool


@dataclass(frozen=True)
class Packed:
    order_id: str
    items: tuple[str, ...]


@dataclass(frozen=True)
class ShipIn:
    order_id: str
    approver: str


@dataclass(frozen=True)
class Shipment:
    order_id: str
    approver: str


@dataclass(frozen=True)
class BlockIn:
    order_id: str
    seconds: float


@dataclass(frozen=True)
class Blocked:
    order_id: str


class ApprovalExpired(horsies.Error, code='APPROVAL_EXPIRED'):
    order_id: str


@dataclass(frozen=True)
class SummaryIn:
    dispatch_id: str
    outcome: horsies.sets.NodeOutcome[Shipment, ApprovalExpired]


@dataclass(frozen=True)
class Report:
    dispatch_id: str
    shipped: bool


@horsies.signal('mix03_approved', buffer_limit=4, match_key=horsies.MatchKey.REQUIRED)
@dataclass(frozen=True)
class Approved(horsies.Signal):
    approver: str


@dataclass(frozen=True)
class Program:
    definitions: horsies.Definitions
    dispatch: horsies.Graph[Dispatch, Report]
    fulfil: horsies.DurableFunction[OrderIn, Shipment, ApprovalExpired]
    pack_order: horsies.Graph[PackIn, Packed]
    hold_quote: horsies.Task[QuoteIn, Quoted, None]
    pack_item: horsies.Task[PackItemIn, PackedItem, None]
    seal_box: horsies.Task[SealIn, Packed, None]
    ship_order: horsies.Task[ShipIn, Shipment, None]
    summarize: horsies.Task[SummaryIn, Report, None]
    blocker: horsies.Task[BlockIn, Blocked, None]


@functools.cache
def program() -> Program:
    pack_retry = horsies.Retry.fixed(max_attempts=2, delay=RETRY_DELAY, on=LOSS_CODES)
    block_retry = horsies.Retry.fixed(
        max_attempts=2, delay=RETRY_DELAY, on=(horsies.BuiltInCode.TASK_BLOCKED_EVENT_LOOP, *LOSS_CODES)
    )
    seal_retry = horsies.Retry.fixed(max_attempts=2, delay=RETRY_DELAY, on=LOSS_CODES)

    @horsies.task('mix03_hold_quote', execution=horsies.Execution.SHARED, timeout=INLINE_HOLD_TIMEOUT)
    def hold_quote(attempt: horsies.Attempt, value: QuoteIn) -> horsies.TaskResult[Quoted]:
        ledger.record_start('quote', value.order_id, facts_of(attempt))
        closed = ledger.wait_gate(QUOTE_GATE)
        if closed is not None:
            raise RuntimeError(f'quote {value.order_id}: the gate {closed.gate} was never opened')
        ledger.apply_effect('quote', value.order_id, facts_of(attempt))
        return horsies.Ok(Quoted(order_id=value.order_id, cents=QUOTE_CENTS))

    @horsies.task('mix03_pack_item', execution=horsies.Execution.ISOLATED, timeout=GATED_BODY_TIMEOUT, retry=pack_retry)
    async def pack_item(attempt: horsies.AsyncAttempt, value: PackItemIn) -> horsies.TaskResult[PackedItem]:
        key = f'{value.order_id}:{value.item}'
        await ledger.record_start_async('pack', key, facts_of(attempt))
        closed = await ledger.wait_gate_async(PACK_GATE)
        if closed is not None:
            raise RuntimeError(f'pack {key}: the gate {closed.gate} was never opened')
        await ledger.apply_effect_async('pack', key, facts_of(attempt))
        return horsies.Ok(PackedItem(order_id=value.order_id, item=value.item))

    @horsies.task('mix03_seal_box', execution=horsies.Execution.SHARED, timeout=GATED_BODY_TIMEOUT, retry=seal_retry)
    async def seal_box(attempt: horsies.AsyncAttempt, value: SealIn) -> horsies.TaskResult[Packed]:
        await ledger.record_start_async('seal', value.order_id, facts_of(attempt))
        if value.hold:
            closed = await ledger.wait_gate_async(SEAL_GATE)
            if closed is not None:
                raise RuntimeError(f'seal {value.order_id}: the gate {closed.gate} was never opened')
        await ledger.apply_effect_async('seal', value.order_id, facts_of(attempt))
        return horsies.Ok(Packed(order_id=value.order_id, items=tuple(p.item for p in value.packed)))

    @horsies.task('mix03_ship_order', execution=horsies.Execution.SHARED, timeout=BODY_TIMEOUT)
    async def ship_order(attempt: horsies.AsyncAttempt, value: ShipIn) -> horsies.TaskResult[Shipment]:
        await ledger.record_start_async('ship', value.order_id, facts_of(attempt))
        await ledger.apply_effect_async('ship', value.order_id, facts_of(attempt))
        return horsies.Ok(Shipment(order_id=value.order_id, approver=value.approver))

    @horsies.task('mix03_summarize', execution=horsies.Execution.SHARED, timeout=BODY_TIMEOUT)
    async def summarize(attempt: horsies.AsyncAttempt, value: SummaryIn) -> horsies.TaskResult[Report]:
        await ledger.record_start_async('summary', value.dispatch_id, facts_of(attempt))
        await ledger.apply_effect_async('summary', value.dispatch_id, facts_of(attempt))
        return horsies.Ok(Report(dispatch_id=value.dispatch_id, shipped=isinstance(value.outcome, horsies.Completed)))

    @horsies.task('mix03_blocker', execution=horsies.Execution.SHARED, timeout=GATED_BODY_TIMEOUT, retry=block_retry)
    async def blocker(attempt: horsies.AsyncAttempt, value: BlockIn) -> horsies.TaskResult[Blocked]:
        await ledger.record_start_async('block', value.order_id, facts_of(attempt))
        if attempt.number == 1:
            time.sleep(value.seconds)  # blocks the event loop of the shared child on purpose  # noqa: ASYNC251 -- the program under test blocks the loop on purpose
        await ledger.apply_effect_async('block', value.order_id, facts_of(attempt))
        return horsies.Ok(Blocked(order_id=value.order_id))

    @horsies.graph(
        'mix03_pack_order', version=1, execution=horsies.Execution.SHARED, deadline=WORKFLOW_DEADLINE,
        check_inputs=(PackIn(order_id='check', items=('a', 'b'), hold_seal=False),),
    )
    def pack_order(g: horsies.GraphBuilder, value: PackIn) -> horsies.GraphEnd[Packed]:
        packs = [
            g.task(f'pack_{item}', pack_item, PackItemIn(order_id=value.order_id, item=item)) for item in value.items
        ]
        seal = g.task(
            'seal', seal_box, SealIn(order_id=value.order_id, packed=horsies.values_of(packs), hold=value.hold_seal),
            waits_for=horsies.AllOf(*packs),
        )
        return g.end(output=seal, completes_when=horsies.AllOf(seal))

    @horsies.durable_function(
        'mix03_fulfil', version=1, execution=horsies.Execution.SHARED, deadline=WORKFLOW_DEADLINE, signals=(Approved,),
    )
    def fulfil(ctx: horsies.WorkflowContext, value: OrderIn) -> horsies.WorkflowResult[Shipment, ApprovalExpired]:
        match ctx.run_inline_step(hold_quote, QuoteIn(order_id=value.order_id)):
            case horsies.Completed():
                pass
            case horsies.NotCompleted() as failure:
                return failure
        match ctx.run_child(pack_order, PackIn(order_id=value.order_id, items=value.items, hold_seal=value.hold_seal)):
            case horsies.Completed():
                pass
            case horsies.NotCompleted() as failure:
                return failure
        match ctx.wait_first(Approved.arrival(match_key=value.order_id), until=APPROVAL_WINDOW):
            case horsies.First(horsies.SignalReceived(payload=Approved(approver=approver))):
                pass
            case horsies.TimeReached():
                return horsies.Err(ApprovalExpired(order_id=value.order_id))
        match ctx.run_step(ship_order, ShipIn(order_id=value.order_id, approver=approver)):
            case horsies.Completed(shipment):
                return horsies.Ok(shipment)
            case horsies.NotCompleted() as failure:
                return failure

    @horsies.graph(
        'mix03_dispatch', version=1, execution=horsies.Execution.ISOLATED, deadline=WORKFLOW_DEADLINE,
        check_inputs=(Dispatch(dispatch_id='check', items=('a',), hold_seal=False),),
    )
    def dispatch(g: horsies.GraphBuilder, value: Dispatch) -> horsies.GraphEnd[Report]:
        order = g.child('order', fulfil, OrderIn(order_id=value.dispatch_id, items=value.items, hold_seal=value.hold_seal))
        report = g.task(
            'report', summarize,
            SummaryIn(dispatch_id=value.dispatch_id, outcome=order.outcome()),
            waits_for=horsies.AllOf(order.ended()),
        )
        return g.end(output=report, completes_when=horsies.AllOf(report))

    definitions = horsies.Definitions(
        tasks=(hold_quote, pack_item, seal_box, ship_order, summarize, blocker),
        workflows=(dispatch, fulfil, pack_order),
    )
    return Program(
        definitions=definitions, dispatch=dispatch, fulfil=fulfil, pack_order=pack_order, hold_quote=hold_quote,
        pack_item=pack_item, seal_box=seal_box, ship_order=ship_order, summarize=summarize, blocker=blocker,
    )


ISOLATED_PROCESSES: Final = 4
SEATS_PER_SHARED_PROCESS: Final = 8


def __getattr__(name: str) -> horsies.AsyncHorsies:
    """`app`: the worker app of the program (locator `tests.e2e.scenarios.programs.stops:app`)."""
    if name == 'app':
        worker = mixed_worker('mix03', isolated=ISOLATED_PROCESSES, shared_seats=SEATS_PER_SHARED_PROCESS)
        return worker_app(program().definitions, worker)
    raise AttributeError(name)
