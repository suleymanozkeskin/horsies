# pyright: reportPrivateUsage=false, reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario OBS-03: the CMP-01 programme exports its attempt spans to a local collector, with no payload attribute;
the full run, wake-up and step trace tree with child links."""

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


async def wait_open(app: horsies.AsyncHorsies, run: horsies.AnyWorkflowRunRef) -> bool:
    return any(
        isinstance(step, horsies.StepOpen) and step.kind is horsies.StepKind.WAIT_FOR_FIRST
        for step in await inv.steps(app, run)
    )


async def wait_order_open(app: horsies.AsyncHorsies, run: horsies.AnyWorkflowRunRef, order_id: str) -> None:
    async def read() -> bool | None:
        return True if await wait_open(app, run) else None

    await wait_until(read, bound=STEP_BOUND, what=f'the approval wait of {order_id}')


async def order_runs(app: horsies.AsyncHorsies, prog: Program, root: horsies.AnyWorkflowRunRef) -> dict[str, Any]:  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
    found: dict[str, Any] = {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
    for order in BATCH.orders:

        async def read(order_id: str = order.order_id) -> horsies.WorkflowRunId | None:
            return await inv.step_run_id(app, root, f'order_{order_id}', prog.fulfil_order)

        run_id = await wait_until(read, bound=STEP_BOUND, what=f'the durable run of node order_{order.order_id}')
        found[order.order_id] = prog.fulfil_order.ref(run_id)
    return found


async def signal_order(app: horsies.AsyncHorsies, run: horsies.AnyDurableRunRef, order_id: str) -> None:
    sent = await app.signal(run, Approved(approver=APPROVER), match_key=order_id)
    # guarantee: E09p
    assert isinstance(sent, horsies.Signaled), f'signal to {order_id}: {sent}'


@dataclass(frozen=True)
class RunResult:
    spans: tuple[CollectedSpan, ...]
    root_trace: str
    root_span_id: str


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
                # guarantee: O16
                assert isinstance(started, horsies.Started), started
                root = started.run
                root_trace = f'{sending.get_span_context().trace_id:032x}'
                root_span_id = f'{sending.get_span_context().span_id:016x}'
            state = await app.state(root)
            # guarantee: O5
            assert isinstance(state, horsies.Found), state
            # guarantee: E15
            assert state.value.trace_id is not None
            # guarantee: E14p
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
            async def all_spans_seen() -> bool | None:
                collected = collector.spans()
                attempts = [span for span in collected if 'horsies.task.name' in span.attributes]
                root_seen = any(
                    span.name.startswith('horsies.workflow.')
                    and span.attributes.get('horsies.workflow.id') == str(root.id._uuid)
                    for span in collected
                )
                return True if len(attempts) >= EXPECTED_SPAN_COUNT and root_seen else None

            await wait_until(all_spans_seen, bound=STEP_BOUND, what='all attempt spans and the root workflow run span')
            spans = collector.spans()
            exit_code = worker.terminate()
            assert exit_code == 0, (exit_code, worker.log_tail())
            assert worker.leaked_children() == [], f'w1 left child processes: {worker.leaked_children()}'
        return RunResult(spans=tuple(spans), root_trace=root_trace, root_span_id=root_span_id)
    finally:
        close_collector(server)


TREE_ATTRIBUTE_KEYS: Final = frozenset({
    'horsies.workflow.id',
    'horsies.workflow.name',
    'horsies.workflow.form',
    'horsies.workflow.version',
    'horsies.workflow.root_id',
    'horsies.workflow.depth',
    'horsies.workflow.origin',
    'horsies.workflow.end',
    'horsies.wake_up.generation',
    'horsies.worker.id',
    'horsies.wake_up.end',
    'horsies.wake_up.steps_recorded',
    'horsies.step.seq',
    'horsies.step.kind',
    'horsies.step.end',
    'horsies.workflow.node_index',
    'horsies.wait.kind',
    'horsies.wait.outcome',
    'error.type',
})


def check_trace_tree(result: RunResult) -> None:
    spans = result.spans
    tree = [span for span in spans if 'horsies.task.name' not in span.attributes]
    assert tree, (
        f'the collector has only task attempt spans; span names: {sorted({span.name for span in spans})}'
    )
    strays = [span for span in spans if span.trace_id != result.root_trace]
    assert not strays, f'{len(strays)} spans are outside the trace of the root start, for example {strays[0].name}'
    by_id = {span.span_id: span for span in tree}
    assert len(by_id) == len(tree), 'duplicate span ids in the tree'
    attempts = [span for span in spans if 'horsies.task.name' in span.attributes]
    run_spans = [span for span in tree if span.name.startswith('horsies.workflow.')]
    wake_spans = [span for span in tree if span.name.startswith('horsies.wake_up.')]
    step_spans = [span for span in tree if span.name.startswith('horsies.step.')]
    wait_spans = [span for span in tree if span.name.startswith('horsies.wait.')]
    assert run_spans and wake_spans and step_spans and wait_spans, (
        sorted({span.name for span in tree})
    )
    roots = [span for span in run_spans if span.parent_span_id not in by_id]
    assert len(roots) == 1, f'{len(roots)} root run spans, expected one'
    root = roots[0]
    assert root.name == 'horsies.workflow.cmp01_fulfil_batch', root.name
    assert root.parent_span_id == result.root_span_id, (root.parent_span_id, result.root_span_id)
    for span in tree:
        unknown = set(span.attributes) - TREE_ATTRIBUTE_KEYS
        assert not unknown, f'{span.name}: unexpected attributes {sorted(unknown)}'
    for span in run_spans:
        if span is not root:
            parent = by_id.get(span.parent_span_id)
            assert parent is not None and parent.name.startswith('horsies.step.'), (
                f'child run span {span.name} is not under a parent step span',
                span.parent_span_id,
            )
    for span in wake_spans:
        parent = by_id.get(span.parent_span_id)
        assert parent is not None and parent.name.startswith('horsies.workflow.'), (
            f'wake-up span {span.name} is not under a run span',
            span.parent_span_id,
        )
        assert parent.attributes['horsies.workflow.id'] == span.attributes['horsies.workflow.id']
    for span in step_spans + wait_spans:
        parent = by_id.get(span.parent_span_id)
        assert parent is not None and parent.name.startswith('horsies.wake_up.'), (
            f'step span {span.name} is not under a wake-up span',
            span.parent_span_id,
        )
        assert parent.attributes['horsies.workflow.id'] == span.attributes['horsies.workflow.id']
    for span in attempts:
        parent = by_id.get(span.parent_span_id)
        assert parent is not None and parent.name.startswith('horsies.step.'), (
            f'attempt span {span.name} is not under a step span',
            span.parent_span_id,
        )
        assert parent.attributes['horsies.workflow.id'] == span.attributes['horsies.workflow.id']
    # Both price attempts share the one price step span.
    price_attempts = [span for span in attempts if span.attributes['horsies.task.name'] == 'cmp01_price_batch']
    assert len(price_attempts) == 2
    assert len({span.parent_span_id for span in price_attempts}) == 1, 'the price retry moved to another step span'
    # The approved orders' waits carry the consumed signal event; their runs carry accepted and consumed.
    waits_with_signal = [span for span in wait_spans if any(e.name == 'horsies.signal.consumed' for e in span.events)]
    assert len(waits_with_signal) == 2, [span.name for span in waits_with_signal]
    runs_with_signal = [
        span
        for span in run_spans
        if any(e.name == 'horsies.signal.accepted' for e in span.events)
    ]
    assert len(runs_with_signal) == 2, [span.name for span in runs_with_signal]
    for span in runs_with_signal:
        names = sorted(e.name for e in span.events)
        assert names.count('horsies.signal.accepted') == 1, names
        assert names.count('horsies.signal.consumed') == 1, names
    # No duplicate attempt or wake-up span.
    attempt_keys = [
        (span.attributes['horsies.task.id'], span.attributes['horsies.attempt'], span.parent_span_id)
        for span in attempts
    ]
    assert len(set(attempt_keys)) == len(attempt_keys), 'duplicate attempt span'
    wake_keys = [
        (span.attributes['horsies.workflow.id'], span.attributes['horsies.wake_up.generation']) for span in wake_spans
    ]
    assert len(set(wake_keys)) == len(wake_keys), 'duplicate wake-up span'
    check_no_payload_attributes(list(spans), SENTINELS)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_obs_03_exports_attempt_spans_without_payloads(scenario: Scenario) -> None:
    result = await run_scenario(scenario)
    spans = [span for span in result.spans if 'horsies.task.name' in span.attributes]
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


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_obs_03_collector_has_one_trace_tree_of_run_wake_up_and_step_spans(scenario: Scenario) -> None:
    result = await run_scenario(scenario)
    check_trace_tree(result)
