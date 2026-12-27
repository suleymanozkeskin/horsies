# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario WRK-01: one CMP-01 batch program served by every worker entry, with interpreter options, on every seat kind."""

from __future__ import annotations

from collections import Counter
from datetime import timedelta
from typing import Any, Final

import pytest

import perennial
from tests.e2e.scenarios import helpers_k
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import WORKER_BOOT_BOUND, Entry, live_worker_id, open_app, wait_until, when_range_open
from tests.e2e.scenarios.helpers_a import (
    STEP_BOUND,
    check_attempts_match_ledger,
    check_fresh_app_reads,
    wait_for_end,
    wait_for_open_step,
)
from tests.e2e.scenarios.programs import worker_batch, worker_options_probe
from tests.e2e.scenarios.programs.common import Mode
from tests.e2e.scenarios.programs.fulfilment import (
    Approved,
    Batch,
    BatchReport,
    Order,
    PackFailed,
    Packed,
    Shipment,
)

MODE_PARAMS: Final = [pytest.param(mode, id=mode.value) for mode in Mode]
ENTRY_PARAMS: Final = [pytest.param(entry, id=entry.value) for entry in Entry]
OPTION_PARAMS: Final = [
    pytest.param((), id='plain'),
    pytest.param(('-X', 'dev', '-W', 'default'), id='options'),
]

BATCH: Final = Batch(
    batch_id='b1',
    orders=(
        Order(order_id='o1', items=('a', 'b', 'c'), damaged_item=None),
        Order(order_id='o2', items=('d', 'e'), damaged_item=None),
        Order(order_id='o3', items=('f', 'g', 'h'), damaged_item='g'),
    ),
)
APPROVER: Final = 'ops'
WORKER_CHILD_PROCESSES: Final = worker_batch.ISOLATED_PROCESSES + 2
"""Configured child processes of the mixed worker: isolated, shared async and shared thread groups."""
WORKER_SEATS: Final = (
    worker_batch.ISOLATED_PROCESSES,
    worker_batch.SEATS_PER_SHARED_PROCESS,
    worker_batch.SEATS_PER_SHARED_PROCESS,
)
"""Seats of the worker profile: isolated, shared async, shared thread."""


def expected_report(batch: Batch) -> BatchReport:
    """The specification of CMP-01: a damaged item fails PACK_FAILED; every other order ships."""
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


def expected_body_starts(batch: Batch) -> dict[tuple[str, str], int]:
    sound = [o for o in batch.orders if o.damaged_item is None]
    starts: dict[tuple[str, str], int] = {
        ('price', batch.batch_id): 2,
        ('summary', batch.batch_id): 1,
    }
    for order in batch.orders:
        starts[('reserve', order.order_id)] = 1
        for item in order.items:
            starts[('pack', f'{order.order_id}:{item}')] = 1
    for order in sound:
        starts[('seal', order.order_id)] = 1
        starts[('ship', order.order_id)] = 1
    return starts


async def order_runs(app: perennial.AsyncPerennial, prog: worker_batch.Program, root: perennial.AnyWorkflowRunRef) -> dict[str, Any]:  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
    found: dict[str, Any] = {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
    for order in BATCH.orders:
        async def read(node: str = f'order_{order.order_id}') -> perennial.WorkflowRunId | None:
            return await inv.step_run_id(app, root, node, prog.fulfil_order)

        run_id = await wait_until(read, bound=STEP_BOUND, what=f'the run of node order_{order.order_id}')
        found[order.order_id] = prog.fulfil_order.ref(run_id)
    return found


def locator_for(entry: Entry, mode: Mode) -> str:
    app_name = 'blocking_app' if entry is Entry.SERVE_BLOCKING else 'app'
    return f'tests.e2e.scenarios.programs.worker_batch:{app_name}_{mode.value}'


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('entry', ENTRY_PARAMS)
@pytest.mark.parametrize('mode', MODE_PARAMS)
@pytest.mark.parametrize('interpreter_options', OPTION_PARAMS)
async def test_wrk_01_every_worker_entry_serves_the_batch_with_interpreter_options_on_every_seat_kind(
    scenario: Scenario, entry: Entry, mode: Mode,
    interpreter_options: tuple[str, ...],
) -> None:
    prog = worker_batch.program(mode)
    helpers_k.install_process_table(scenario.url)
    worker = scenario.workers.start(
        locator_for(entry, mode), name=f'{entry.value}-{mode.value}', entry=entry,
        interpreter_options=interpreter_options,
    )
    async with open_app(prog.definitions, scenario.url) as app:
        worker_id = await live_worker_id(app, worker.pid)

        async def read_live_workers_with_children() -> list[perennial.WorkerFacts] | None:
            # The first snapshot of a worker declares its seats before any child process runs.
            health = await app.ops.health()
            # guarantee: X13
            assert isinstance(health, perennial.Found), health
            live = [
                facts for facts in health.value.workers
                if isinstance(facts, perennial.WorkerFacts) and facts.state is perennial.WorkerStateCode.LIVE
            ]
            # guarantee: L14
            assert len(live) == 1, health
            return live if live[0].child_process_count == WORKER_CHILD_PROCESSES else None

        live = await wait_until(
            read_live_workers_with_children, bound=WORKER_BOOT_BOUND,
            what=f'the live worker of pid {worker.pid} reporting {WORKER_CHILD_PROCESSES} child processes',
        )
        facts = live[0]
        # guarantee: D62p
        assert facts.pid == worker.pid and facts.id == worker_id, facts
        # guarantee: D64p
        assert facts.profile == f'wrk01-{mode.value}', facts
        assert (
            facts.seats_isolated, facts.seats_shared_async, facts.seats_shared_thread
        ) == WORKER_SEATS, facts
        assert facts.child_process_count == WORKER_CHILD_PROCESSES, facts
        direct_children = helpers_k.direct_child_pids(worker.pid)
        assert len(direct_children) == WORKER_CHILD_PROCESSES, direct_children

        started = await when_range_open(lambda: app.start(prog.fulfil_batch, BATCH))
        assert isinstance(started, perennial.Started), started
        root = started.run
        orders = await order_runs(app, prog, root)
        for order_id in ('o1', 'o2'):
            await wait_for_open_step(
                app, orders[order_id], perennial.StepKind.WAIT_FOR_FIRST, what=f'order {order_id} waiting for approval'
            )
            sent = await app.signal(orders[order_id], Approved(approver=APPROVER), match_key=order_id)
            assert isinstance(sent, perennial.Signaled), f'signal to {order_id}: {sent}'

        end = await wait_for_end(app, root, bound=STEP_BOUND)
        assert end == perennial.Completed(expected_report(BATCH)), end
        await inv.check_workflow_end(app, root, perennial.RunEndKind.COMPLETED, end)

        order_ends: dict[str, Any] = {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
        for order_id in ('o1', 'o2'):
            expected = perennial.Completed(Shipment(order_id=order_id, approver=APPROVER))
            order_end = await wait_for_end(app, orders[order_id], bound=STEP_BOUND)
            assert order_end == expected, (order_id, order_end)
            await inv.check_workflow_end(app, orders[order_id], perennial.RunEndKind.COMPLETED, order_end)
            node = await app.step(root, f'order_{order_id}', prog.fulfil_order)
            assert isinstance(node, perennial.Found) and node.value.outcome == expected, node
            order_ends[order_id] = order_end
        failed = PackFailed(order_id='o3')
        o3_end = await wait_for_end(app, orders['o3'], bound=STEP_BOUND)
        assert o3_end == failed, o3_end
        await inv.check_workflow_end(app, orders['o3'], perennial.RunEndKind.FAILED, o3_end)
        node = await app.step(root, 'order_o3', prog.fulfil_order)
        assert isinstance(node, perennial.Found) and node.value.outcome == failed, node
        order_ends['o3'] = o3_end

        child_graphs: dict[str, Any] = {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
        for order in BATCH.orders:
            graph_id = await inv.step_run_id(app, orders[order.order_id], 2, prog.pack_order)
            assert graph_id is not None, f'{order.order_id} made no child graph'
            graph = prog.pack_order.ref(graph_id)
            child_graphs[order.order_id] = graph
            if order.damaged_item is None:
                graph_end = await wait_for_end(app, graph, bound=timedelta(0))
                assert graph_end == perennial.Completed(
                    Packed(order_id=order.order_id, items=order.items)
                ), (order.order_id, graph_end)
                await inv.check_workflow_end(app, graph, perennial.RunEndKind.COMPLETED, graph_end)
            else:
                graph_end = await app.wait(graph, max_wait=timedelta(0))
                assert isinstance(graph_end, perennial.NotCompleted) and isinstance(
                    graph_end.reason, perennial.EndJoinNotMet
                ), (order.order_id, graph_end)
                await inv.check_end_reads(
                    app, graph, perennial.RunEndKind.FAILED,
                    lambda outcome: isinstance(outcome, perennial.NotCompleted)
                    and isinstance(outcome.reason, perennial.EndJoinNotMet),
                    subject=f'{order.order_id} pack_order',
                )

        await check_fresh_app_reads(
            prog.definitions,
            scenario.url,
            [
                (root, end),
                *[(orders[o], order_ends[o]) for o in order_ends],
                *[(child_graphs[o], await app.wait(child_graphs[o], max_wait=timedelta(0))) for o in child_graphs],
            ],
        )

        inv.check_effects_once(scenario.url, expected_effects(BATCH))
        inv.check_body_starts(scenario.url, expected_body_starts(BATCH))

        # history_matches_effects: every task run, by body and key.
        task_runs: dict[tuple[str, str], Any] = {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
        price_id = await inv.step_run_id(app, root, 'price', prog.price_batch)
        assert price_id is not None, 'price made no run'
        task_runs[('price', BATCH.batch_id)] = prog.price_batch.ref(price_id)
        summary_id = await inv.step_run_id(app, root, 'report', prog.summarize)
        assert summary_id is not None, 'report made no run'
        task_runs[('summary', BATCH.batch_id)] = prog.summarize.ref(summary_id)

        for order in BATCH.orders:
            order_run = orders[order.order_id]
            reserve_id = await inv.step_run_id(app, order_run, 1, prog.reserve_stock)
            assert reserve_id is not None, f'{order.order_id} reserve made no run'
            task_runs[('reserve', order.order_id)] = prog.reserve_stock.ref(reserve_id)
            graph = child_graphs[order.order_id]
            for item in order.items:
                pack_id = await inv.step_run_id(app, graph, f'pack_{item}', prog.pack_item)
                assert pack_id is not None, f'{order.order_id}:{item} pack made no run'
                task_runs[('pack', f'{order.order_id}:{item}')] = prog.pack_item.ref(pack_id)
            if order.damaged_item is None:
                seal_id = await inv.step_run_id(app, graph, 'seal', prog.seal_box)
                assert seal_id is not None, f'{order.order_id} seal made no run'
                task_runs[('seal', order.order_id)] = prog.seal_box.ref(seal_id)
                ship_id = await inv.step_run_id(app, order_run, 4, prog.ship_order)
                assert ship_id is not None, f'{order.order_id} ship made no run'
                task_runs[('ship', order.order_id)] = prog.ship_order.ref(ship_id)

        await check_attempts_match_ledger(app, scenario.url, task_runs)

        # signals_once, lineage and no_stuck_run.
        await inv.check_signals_once(app, orders['o1'], [(perennial.SignalDelivery.DELIVERED, inv.SignalResolution.CONSUMED)])
        await inv.check_signals_once(app, orders['o2'], [(perennial.SignalDelivery.DELIVERED, inv.SignalResolution.CONSUMED)])
        await inv.check_signals_once(app, orders['o3'], [])
        await inv.check_origin(app, root, perennial.SentByCaller())
        for order in BATCH.orders:
            node = await app.step(root, f'order_{order.order_id}', prog.fulfil_order)
            assert isinstance(node, perennial.Found), node
            await inv.check_origin(
                app, orders[order.order_id],
                perennial.SentByRun(run_id=root.id, step=node.value.facts.number),
            )
            await inv.check_origin(
                app, child_graphs[order.order_id],
                perennial.SentByRun(run_id=orders[order.order_id].id, step=2),
            )
        await inv.check_no_stuck_run(app)

        # Every task body ran in a direct child of the worker, and saw the interpreter options of the entry.
        process_facts = helpers_k.process_facts(scenario.url)
        counted = Counter((fact.body, fact.key) for fact in process_facts)
        assert counted == Counter(expected_body_starts(BATCH)), (counted, expected_body_starts(BATCH))
        expected_dev_mode = '-X' in interpreter_options
        expected_warning = '-W' in interpreter_options
        for fact in process_facts:
            assert fact.pid != worker.pid, fact
            assert fact.ppid == worker.pid, (fact, worker.pid)
            assert fact.pid in direct_children, (fact, direct_children)
            assert fact.dev_mode is expected_dev_mode, (fact, interpreter_options)
            if expected_warning:
                assert 'default' in fact.warnoptions, (fact, interpreter_options)
            else:
                assert 'default' not in fact.warnoptions, (fact, interpreter_options)

        # The worker stops cleanly with SIGTERM and leaves no child.
        exit_code = worker.terminate()
        assert exit_code == 0, (exit_code, worker.log_tail())
        assert worker.leaked_children() == []
        health_after = await app.ops.health()
        assert isinstance(health_after, perennial.Found), health_after
        assert {getattr(w, 'pid', None) for w in health_after.value.workers} <= {worker.pid}, health_after


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_wrk_01_repro_cli_children_keep_interpreter_options(scenario: Scenario) -> None:
    """Smallest reproduction: `perennial worker` with interpreter options must pass them to its child processes."""
    prog = worker_options_probe.program()
    worker = scenario.workers.start(
        'tests.e2e.scenarios.programs.worker_options_probe:app_shared_async',
        name='cli-options',
        entry=Entry.CLI,
        interpreter_options=('-X', 'dev', '-W', 'default'),
    )
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)
        sent = await when_range_open(
            lambda: app.send(prog.options_probe, worker_options_probe.ProbeIn(label='probe'))
        )
        assert isinstance(sent, perennial.Sent), sent
        end = await wait_for_end(app, sent.run, bound=STEP_BOUND)
        assert end == perennial.Completed(
            worker_options_probe.Facts(dev_mode=True, warning='default')
        ), end
        assert worker.terminate() == 0
        assert worker.leaked_children() == []
