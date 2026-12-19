# pyright: reportPrivateUsage=false, reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario OBS-03: the CMP-01 programme exports its attempt spans to a local collector, with no payload attribute;
the full run, wake-up and step trace tree with child links is a strict xfail for the missing client spans."""

from __future__ import annotations

import uuid
from collections import Counter
from dataclasses import dataclass
from typing import Any, Final

import pytest
from opentelemetry.sdk.trace import TracerProvider

import horsies
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import open_app, wait_for_workers, wait_until, when_range_open
from tests.e2e.scenarios.helpers_a import check_fresh_app_reads, wait_for_end
from tests.e2e.scenarios.helpers_obs import (
    CollectedSpan,
    check_no_payload_attributes,
    close_collector,
    start_collector,
    wait_for_spans,
)
from tests.e2e.scenarios.mix import STEP_BOUND
from tests.e2e.scenarios.programs import observed_fulfilment
from tests.e2e.scenarios.programs.fulfilment import (
    PACK_GATE,
    Approved,
    Batch,
    BatchReport,
    Order,
    Program,
)

APPROVER: Final = 'obs03approver7f3a'
BATCH: Final = Batch(
    batch_id='obs03batch7f3a',
    orders=(
        Order(order_id='obs03order1', items=('obs03itema', 'obs03itemb', 'obs03itemc'), damaged_item=None),
        Order(order_id='obs03order2', items=('obs03itemd', 'obs03iteme'), damaged_item=None),
        Order(order_id='obs03order3', items=('obs03itemf', 'obs03itemg', 'obs03itemh'), damaged_item='obs03itemg'),
    ),
)
APPROVED_ORDERS: Final = ('obs03order1', 'obs03order2')
SENTINELS: Final = (
    BATCH.batch_id,
    APPROVER,
    *(order.order_id for order in BATCH.orders),
    *(item for order in BATCH.orders for item in order.items),
)
EXPECTED_SPAN_COUNTS: Final = {
    'cmp01_price_batch': 2,
    'cmp01_reserve_stock': 3,
    'cmp01_pack_item': 8,
    'cmp01_seal_box': 2,
    'cmp01_ship_order': 2,
    'cmp01_summarize': 1,
}
EXPECTED_SPAN_COUNT: Final = sum(EXPECTED_SPAN_COUNTS.values())
ALLOWED_ATTRIBUTE_KEYS: Final = frozenset({
    'horsies.task.id',
    'horsies.task.name',
    'horsies.queue.name',
    'horsies.attempt',
    'horsies.worker.id',
    'horsies.execution',
    'horsies.workflow.id',
    'horsies.workflow.node_index',
    'horsies.workflow.root_id',
    'horsies.seat_end',
    'error.type',
    'horsies.attempt.end',
})
BUG_NO_TRACE_TREE: Final = (
    'the Python client exports only per-attempt task spans (horsies.task.*): it creates no workflow run, wake-up or '
    'step span, and the graph task runs of the CMP-01 programme store no trace carrier, so the collected spans do not '
    'form the catalog trace tree with child runs under their parent step (core/src/telemetry/otlp.rs exports attempt '
    'spans only; the core adds no workflow span of its own)'
)


def expected_report(batch: Batch) -> BatchReport:
    shipped = tuple(order.order_id for order in batch.orders if order.damaged_item is None)
    failed = tuple((order.order_id, 'PACK_FAILED') for order in batch.orders if order.damaged_item is not None)
    return BatchReport(batch_id=batch.batch_id, shipped=shipped, failed=failed)


def expected_effects(batch: Batch) -> dict[str, set[str]]:
    sound = [order for order in batch.orders if order.damaged_item is None]
    return {
        'price': {batch.batch_id},
        'reserve': {order.order_id for order in batch.orders},
        'pack': {f'{order.order_id}:{item}' for order in batch.orders for item in order.items if item != order.damaged_item},
        'seal': {order.order_id for order in sound},
        'ship': {order.order_id for order in sound},
        'summary': {batch.batch_id},
    }


async def wait_open(app: horsies.AsyncHorsies, run: Any) -> bool:
    return any(
        isinstance(step, horsies.StepOpen) and step.kind is horsies.StepKind.WAIT_FOR_FIRST
        for step in await inv.steps(app, run)
    )


async def wait_order_open(app: horsies.AsyncHorsies, run: Any, order_id: str) -> None:
    async def read() -> bool | None:
        return True if await wait_open(app, run) else None

    await wait_until(read, bound=STEP_BOUND, what=f'the approval wait of {order_id}')


async def order_runs(app: horsies.AsyncHorsies, prog: Program, root: Any) -> dict[str, Any]:
    found: dict[str, Any] = {}
    for order in BATCH.orders:

        async def read(order_id: str = order.order_id) -> Any | None:
            return await inv.step_run_id(app, root, f'order_{order_id}', prog.fulfil_order)

        run_id = await wait_until(read, bound=STEP_BOUND, what=f'the durable run of node order_{order.order_id}')
        found[order.order_id] = prog.fulfil_order.ref(run_id)
    return found


async def signal_order(app: horsies.AsyncHorsies, run: Any, order_id: str) -> None:
    sent = await app.signal(run, Approved(approver=APPROVER), match_key=order_id)
    assert isinstance(sent, horsies.Signaled), f'signal to {order_id}: {sent}'


@dataclass(frozen=True)
class RunResult:
    spans: tuple[CollectedSpan, ...]
    root_trace: str


async def run_scenario(scenario: Scenario) -> RunResult:
    prog = observed_fulfilment.program()
    server, collector = start_collector()
    try:
        locator = 'tests.e2e.scenarios.programs.observed_fulfilment:app_shared_async'
        worker = scenario.workers.start(
            locator, name='w1', env={observed_fulfilment.OTLP_ENDPOINT_VARIABLE: collector.endpoint}
        )
        async with open_app(prog.definitions, scenario.url) as app:
            await wait_for_workers(app, 1)
            ledger.open_gate(scenario.url, PACK_GATE)
            tracer = TracerProvider().get_tracer('obs03-test')
            with tracer.start_as_current_span('obs03-start') as sending:
                started = await when_range_open(lambda: app.start(prog.fulfil_batch, BATCH))
                assert isinstance(started, horsies.Started), started
                root = started.run
                root_trace = f'{sending.get_span_context().trace_id:032x}'
            state = await app.state(root)
            assert isinstance(state, horsies.Found), state
            assert state.value.trace_id is not None
            assert uuid.UUID(state.value.trace_id).int == int(root_trace, 16), (state.value.trace_id, root_trace)
            orders = await order_runs(app, prog, root)
            for order_id in APPROVED_ORDERS:
                await wait_order_open(app, orders[order_id], order_id)
                await signal_order(app, orders[order_id], order_id)
            end = await wait_for_end(app, root, bound=STEP_BOUND)
            assert end == horsies.Completed(expected_report(BATCH)), end
            await inv.check_workflow_end(app, root, horsies.RunEndKind.COMPLETED, end)
            await check_fresh_app_reads(prog.definitions, scenario.url, [(root, end)])
            inv.check_effects_once(scenario.url, expected_effects(BATCH))
            await inv.check_no_stuck_run(app)
            exit_code = worker.terminate()
            assert exit_code == 0, (exit_code, worker.log_tail())
            assert worker.leaked_children() == [], f'w1 left child processes: {worker.leaked_children()}'
            spans = await wait_for_spans(collector, EXPECTED_SPAN_COUNT, bound=STEP_BOUND)
        return RunResult(spans=tuple(spans), root_trace=root_trace)
    finally:
        close_collector(server)


def check_trace_tree(spans: tuple[CollectedSpan, ...], root_trace: str) -> None:
    tree = [span for span in spans if 'horsies.task.name' not in span.attributes]
    assert tree, (
        f'the collector has only {len(spans)} task attempt spans and no run span, wake-up span or step span; '
        f'span names: {sorted({span.name for span in spans})}'
    )
    strays = [span for span in spans if span.trace_id != root_trace]
    assert not strays, f'{len(strays)} spans are outside the trace of the root start, for example {strays[0].name}'
    tree_ids = {span.span_id for span in tree}
    attempts = [span for span in spans if 'horsies.task.name' in span.attributes]
    assert all(span.parent_span_id in tree_ids for span in attempts), 'an attempt span is not linked under a step span'
    roots = [span for span in tree if span.parent_span_id not in tree_ids]
    assert len(roots) == 1, f'{len(roots)} root spans in the tree, expected one run span'


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_obs_03_exports_attempt_spans_without_payloads(scenario: Scenario) -> None:
    result = await run_scenario(scenario)
    spans = result.spans
    assert len(spans) == EXPECTED_SPAN_COUNT, f'{len(spans)} spans, expected {EXPECTED_SPAN_COUNT}'
    names = Counter(str(span.attributes.get('horsies.task.name')) for span in spans)
    assert names == Counter(EXPECTED_SPAN_COUNTS), f'{names}, expected {EXPECTED_SPAN_COUNTS}'
    for span in spans:
        task_name = span.attributes['horsies.task.name']
        assert span.name == f'horsies.task.{task_name}', (span.name, task_name)
        assert len(span.trace_id) == 32 and set(span.trace_id) <= set('0123456789abcdef'), span.trace_id
        assert len(span.span_id) == 16 and set(span.span_id) <= set('0123456789abcdef'), span.span_id
        unknown = set(span.attributes) - ALLOWED_ATTRIBUTE_KEYS
        assert not unknown, f'{span.name}: unexpected attributes {sorted(unknown)}'
    check_no_payload_attributes(list(spans), SENTINELS)


@pytest.mark.xfail(strict=True, reason=BUG_NO_TRACE_TREE)
@pytest.mark.e2e
@pytest.mark.asyncio
async def test_obs_03_collector_has_one_trace_tree_of_run_wake_up_and_step_spans(scenario: Scenario) -> None:
    result = await run_scenario(scenario)
    check_trace_tree(result.spans, result.root_trace)
