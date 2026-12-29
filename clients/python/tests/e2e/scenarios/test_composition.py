# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Composition scenarios of the catalog (CMP-...), on live workers."""

from __future__ import annotations

from datetime import timedelta
from typing import Any, Final

import pytest

import perennial
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import (
    WORKER_BOOT_BOUND,
    open_app,
    wait_until,
    when_range_open,
)
from tests.e2e.scenarios.programs.common import DEATH_SPAN
from tests.e2e.scenarios.programs.fulfilment import (
    PACK_GATE,
    PLANS,
    Approved,
    Batch,
    BatchReport,
    ItemDamaged,
    Order,
    PackFailed,
    Packed,
    Plan,
    Program,
    Shipment,
    program,
)

REAPER_PASS_INTERVAL: Final = timedelta(seconds=30)
"""The default check_interval of a worker's recovery pass: a dead worker is declared at a pass, two reads of its beat
count `DEATH_SPAN` apart (bug B23: up to two passes after the kill until p4/worker-stopped-state lands)."""

RECOVERY_BOUND: Final = DEATH_SPAN + 2 * REAPER_PASS_INTERVAL + timedelta(seconds=30)
"""From a kill to the end of the recovery: the death span, two reaper passes, and the boot of the new worker."""

STEP_BOUND: Final = timedelta(seconds=60)
"""How long a gated step, a node or a wait may take to show its state on a loaded machine."""

PLAN_PARAMS: Final = [pytest.param(plan, id=plan.label) for plan in PLANS]

BATCH: Final = Batch(
    batch_id='b1:batch',
    orders=(
        Order(order_id='o1', items=('a', 'b', 'c'), damaged_item=None),
        Order(order_id='o2', items=('d', 'e'), damaged_item=None),
        Order(order_id='o3', items=('f', 'g', 'h'), damaged_item='g'),
    ),
)
APPROVER: Final = 'ops:approver'
GATED_BODIES_AT_KILL: Final = 3
"""Pack bodies that must stand at the gate before the kill: one more than any single order's, so the kill hits more
than one child graph."""


def expected_report(batch: Batch) -> BatchReport:
    """The specification of CMP-01: an order with a damaged item fails PACK_FAILED; every other order ships."""
    shipped = tuple(o.order_id for o in batch.orders if o.damaged_item is None)
    failed = tuple((o.order_id, 'PACK_FAILED') for o in batch.orders if o.damaged_item is not None)
    return BatchReport(batch_id=batch.batch_id, shipped=shipped, failed=failed)


def expected_effects(batch: Batch) -> dict[str, set[str]]:
    sound = [o for o in batch.orders if o.damaged_item is None]
    return {
        'price': {batch.batch_id},
        'reserve': {o.order_id for o in batch.orders},
        'pack': {f'{o.order_id}:{i}' for o in batch.orders for i in o.items if i != o.damaged_item},
        'seal': {o.order_id for o in sound},
        'ship': {o.order_id for o in sound},
        'summary': {batch.batch_id},
    }


async def worker_id_of(app: perennial.AsyncPerennial, pid: int) -> perennial.WorkerId:
    async def read() -> perennial.WorkerId | None:
        health = await app.ops.health()
        if not isinstance(health, perennial.Found):
            return None
        for facts in health.value.workers:
            if isinstance(facts, perennial.WorkerFacts) and facts.pid == pid and facts.state is perennial.WorkerStateCode.LIVE:
                return facts.id
        return None

    return await wait_until(read, bound=WORKER_BOOT_BOUND, what=f'the worker of pid {pid} live in ops.health()')


async def order_runs(app: perennial.AsyncPerennial, prog: Program, root: perennial.AnyWorkflowRunRef) -> dict[str, Any]:  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
    """The durable run of each order node, once every node has made its run."""
    found: dict[str, Any] = {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
    for order in BATCH.orders:

        async def read(node: str = f'order_{order.order_id}') -> perennial.WorkflowRunId | None:
            return await inv.step_run_id(app, root, node, prog.fulfil_order)

        run_id = await wait_until(read, bound=STEP_BOUND, what=f'the run of node order_{order.order_id}')
        found[order.order_id] = prog.fulfil_order.ref(run_id)
    return found


async def suspended_in_child_step(app: perennial.AsyncPerennial, run: perennial.AnyWorkflowRunRef) -> bool:
    """The run has started its child (step 2) and its last wake-up ended SUSPENDED."""
    steps = await inv.steps(app, run)
    child_open = any(getattr(s, 'number', None) == 2 and isinstance(s, perennial.StepOpen) for s in steps)
    wake_ups = inv.events_of(await inv.history(app, run), perennial.WakeUpEndedEvent)
    return child_open and bool(wake_ups) and wake_ups[-1].ended_how is perennial.WakeUpEndCode.SUSPENDED


async def wait_open(app: perennial.AsyncPerennial, run: perennial.AnyWorkflowRunRef) -> bool:
    """The run waits for its approval: its step 3 (WAIT_FOR_FIRST) is open."""
    return any(
        isinstance(s, perennial.StepOpen) and s.kind is perennial.StepKind.WAIT_FOR_FIRST for s in await inv.steps(app, run)
    )


async def signal(app: perennial.AsyncPerennial, run: perennial.AnyWorkflowRunRef, order_id: str) -> None:
    sent = await app.signal(run, Approved(approver=APPROVER), match_key=order_id)
    # guarantee: W2
    assert isinstance(sent, perennial.Signaled), f'signal to {order_id}: {sent}'


async def pack_task_runs(app: perennial.AsyncPerennial, prog: Program, orders: dict[str, Any]) -> dict[str, Any]:  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
    """The task run of every pack node of every order's child graph, by `<order>:<item>`."""
    runs: dict[str, Any] = {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
    for order in BATCH.orders:
        graph_id = await inv.step_run_id(app, orders[order.order_id], 2, prog.pack_order)
        # guarantee: W8
        assert graph_id is not None, f'{order.order_id} made no child graph'
        graph = prog.pack_order.ref(graph_id)
        for item in order.items:
            task_id = await inv.step_run_id(app, graph, f'pack_{item}', prog.pack_item)
            # guarantee: D01p
            assert task_id is not None, f'pack_{item} of {order.order_id} made no run'
            runs[f'{order.order_id}:{item}'] = prog.pack_item.ref(task_id)
    return runs


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('plan', PLAN_PARAMS)
async def test_cmp_01_a_graph_of_durable_orders_packing_through_child_graphs_survives_a_worker_kill(
    scenario: Scenario, plan: Plan
) -> None:
    prog = program(plan)
    locator = f'tests.e2e.scenarios.programs.fulfilment:app_{plan.label}'
    first = scenario.workers.start(locator, name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        killed_worker = await worker_id_of(app, first.pid)
        started = await when_range_open(lambda: app.start(prog.fulfil_batch, BATCH))
        assert isinstance(started, perennial.Started), started
        root = started.run
        orders = await order_runs(app, prog, root)

        async def ready_to_kill() -> bool | None:
            gated = len(ledger.body_starts(scenario.url, 'pack'))
            if gated < GATED_BODIES_AT_KILL:
                return None
            for run in orders.values():
                if not await suspended_in_child_step(app, run):
                    return None
            return True

        await wait_until(ready_to_kill, bound=STEP_BOUND, what='pack bodies at the gate and every order suspended')
        killed_pids = {p.pid for p in first.descendants()} | {first.pid}
        gated_before_kill = [s for s in ledger.body_starts(scenario.url, 'pack') if s.pid in killed_pids]
        # guarantee: G06p
        assert len(gated_before_kill) >= GATED_BODIES_AT_KILL, (
            f'{len(gated_before_kill)} pack bodies are in the killed tree, expected at least {GATED_BODIES_AT_KILL}: '
            f'{gated_before_kill}'
        )
        first.kill_tree()
        # A free seat of the first worker can start one more pack body between the read above and the kill. The read
        # after the kill holds every body that started in the killed tree.
        started_at_kill = {s.key for s in ledger.body_starts(scenario.url, 'pack') if s.pid in killed_pids}

        second = scenario.workers.start(locator, name='w2')
        await worker_id_of(app, second.pid)
        await signal(app, orders['o2'], 'o2')  # o2 waits in its child step: the signal is buffered
        ledger.open_gate(scenario.url, PACK_GATE)

        async def o1_waits() -> bool | None:
            return True if await wait_open(app, orders['o1']) else None

        await wait_until(o1_waits, bound=RECOVERY_BOUND, what='o1 waiting for its approval')
        await signal(app, orders['o1'], 'o1')  # o1 waits: the signal is delivered
        end = await app.wait(root, max_wait=RECOVERY_BOUND)

        # outcome_everywhere: the root, each order, and o3's child graph.
        # guarantee: G07p
        assert end == perennial.Completed(expected_report(BATCH)), end
        await inv.check_workflow_end(app, root, perennial.RunEndKind.COMPLETED, end)
        for order_id in ('o1', 'o2'):
            shipped = perennial.Completed(Shipment(order_id=order_id, approver=APPROVER))
            await inv.check_workflow_end(app, orders[order_id], perennial.RunEndKind.COMPLETED, shipped)
            node = await app.step(root, f'order_{order_id}', prog.fulfil_order)
            # guarantee: G17
            assert isinstance(node, perennial.Found) and node.value.outcome == shipped, node
        failed = PackFailed(order_id='o3')
        await inv.check_workflow_end(app, orders['o3'], perennial.RunEndKind.FAILED, failed)
        node = await app.step(root, 'order_o3', prog.fulfil_order)
        # guarantee: W1
        assert isinstance(node, perennial.Found) and node.value.outcome == failed, node
        pack_graphs: dict[str, Any] = {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
        for order in BATCH.orders:
            graph_id = await inv.step_run_id(app, orders[order.order_id], 2, prog.pack_order)
            # guarantee: RR1
            assert graph_id is not None, f'{order.order_id} made no child graph'
            pack_graphs[order.order_id] = prog.pack_order.ref(graph_id)
        for order in BATCH.orders:
            if order.damaged_item is not None:
                continue
            packed = perennial.Completed(Packed(order_id=order.order_id, items=order.items))
            await inv.check_workflow_end(app, pack_graphs[order.order_id], perennial.RunEndKind.COMPLETED, packed)
        o3_graph = pack_graphs['o3']
        await inv.check_end_reads(
            app, o3_graph, perennial.RunEndKind.FAILED,
            lambda o: isinstance(o, perennial.NotCompleted) and isinstance(o.reason, perennial.EndJoinNotMet)
            and o.reason.code is perennial.ReasonCode.END_JOIN_NOT_MET,
            subject='pack_order(o3)',
        )
        o3_event = await inv.end_event(app, o3_graph)
        # guarantee: RR4
        assert o3_event.cause is perennial.WorkflowFailureCause.END_JOIN_NOT_MET, o3_event
        pack_g = await app.step(o3_graph, 'pack_g', prog.pack_item)
        # guarantee: D62p
        assert isinstance(pack_g, perennial.Found) and pack_g.value.outcome == ItemDamaged(item='g'), pack_g
        # guarantee: D64p
        assert isinstance(pack_g.value.facts, perennial.StepEnded) and pack_g.value.facts.end is perennial.RunEndKind.FAILED, pack_g
        pack_g_attempts = await inv.attempts(app, prog.pack_item.ref(inv.task_run_id_of_step(pack_g.value.facts)))
        assert len(pack_g_attempts) == 1, pack_g_attempts
        assert isinstance(pack_g_attempts[0], perennial.AttemptEnded) and isinstance(
            pack_g_attempts[0].end, perennial.AttemptFailed
        ) and pack_g_attempts[0].end.error.code == 'ITEM_DAMAGED', pack_g_attempts[0]
        seal = await app.step(o3_graph, 'seal', prog.seal_box)
        assert isinstance(seal, perennial.Found) and isinstance(seal.value.facts, perennial.StepSkipped), seal
        price_ref = await inv.step_run_id(app, root, 'price', prog.price_batch)
        assert price_ref is not None
        price_attempts = await inv.attempts(app, prog.price_batch.ref(price_ref))
        assert len(price_attempts) == 2, price_attempts
        assert isinstance(price_attempts[0], perennial.AttemptEnded) and isinstance(price_attempts[0].end, perennial.AttemptFailed), price_attempts[0]
        assert price_attempts[0].end.error.code == 'PRICING_BUSY', price_attempts[0]
        assert isinstance(price_attempts[1], perennial.AttemptEnded) and isinstance(price_attempts[1].end, perennial.AttemptCompleted), price_attempts[1]

        # effects_once, bodies_bounded, no_overlap.
        inv.check_effects_once(scenario.url, expected_effects(BATCH))
        packs = await pack_task_runs(app, prog, orders)
        starts: dict[tuple[str, str], int] = {('price', BATCH.batch_id): 2, ('summary', BATCH.batch_id): 1}
        for order in BATCH.orders:
            starts[('reserve', order.order_id)] = 1
            if order.damaged_item is None:
                starts[('seal', order.order_id)] = 1
                starts[('ship', order.order_id)] = 1
        for key, run in packs.items():
            facts = await inv.attempts(app, run)
            damaged = key == f'o3:{next(o.damaged_item for o in BATCH.orders if o.damaged_item is not None)}'
            lost = inv.check_lost_then_retried(
                facts, worker=killed_worker, subject=f'pack {key}', last_completed=not damaged
            )
            started = key in started_at_kill
            # A claim of the killed worker whose body did not start yet is lost too, and its body starts once.
            assert lost == 1 or (lost == 0 and not started), (
                f'pack {key}: {lost} lost attempts, body started before the kill: {started}: {facts}'
            )
            starts[('pack', key)] = 1 + (1 if started else 0)
        inv.check_body_starts(scenario.url, starts)
        inv.check_tokens_grow(scenario.url, 'pack')

        # signals_once, crash_traceable for wake-ups, lineage, no_stuck_run.
        await inv.check_signals_once(
            app, orders['o1'], [(perennial.SignalDelivery.DELIVERED, inv.SignalResolution.CONSUMED)]
        )
        await inv.check_signals_once(
            app, orders['o2'], [(perennial.SignalDelivery.BUFFERED, inv.SignalResolution.CONSUMED)]
        )
        await inv.check_signals_once(app, orders['o3'], [])
        for run in (root, *orders.values()):
            await inv.check_lost_wake_ups(app, run, killed_worker, require_loss=False)
        for order_id, run in orders.items():
            node_step = await app.step(root, f'order_{order_id}', prog.fulfil_order)
            assert isinstance(node_step, perennial.Found), node_step
            await inv.check_origin(app, run, perennial.SentByRun(run_id=root.id, step=node_step.value.facts.number))
        await inv.check_no_stuck_run(app)
