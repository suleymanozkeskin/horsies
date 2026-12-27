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

import perennial
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import open_app, serving_worker_id, wait_for_workers, wait_until, when_range_open
from tests.e2e.scenarios.helpers_a import WAITING_WAKE_UP_ENDS, check_fresh_app_reads, wait_for_end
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
    UNIT_PRICE_CENTS,
    Approved,
    Batch,
    BatchReport,
    Order,
    OrderIn,
    Prices,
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
    'perennial.task.id',
    'perennial.task.name',
    'perennial.queue.name',
    'perennial.attempt',
    'perennial.worker.id',
    'perennial.execution',
    'perennial.workflow.id',
    'perennial.step.seq',
    'perennial.workflow.root_id',
    'perennial.seat_end',
    'error.type',
    'perennial.attempt.end',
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


async def wait_open(app: perennial.AsyncPerennial, run: perennial.AnyWorkflowRunRef) -> bool:
    return any(
        isinstance(step, perennial.StepOpen) and step.kind is perennial.StepKind.WAIT_FOR_FIRST
        for step in await inv.steps(app, run)
    )


async def wait_order_open(app: perennial.AsyncPerennial, run: perennial.AnyWorkflowRunRef, order_id: str) -> None:
    async def read() -> bool | None:
        return True if await wait_open(app, run) else None

    await wait_until(read, bound=STEP_BOUND, what=f'the approval wait of {order_id}')


async def order_runs(app: perennial.AsyncPerennial, prog: Program, root: perennial.AnyWorkflowRunRef) -> dict[str, Any]:  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
    found: dict[str, Any] = {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
    for order in BATCH.orders:

        async def read(order_id: str = order.order_id) -> perennial.WorkflowRunId | None:
            return await inv.step_run_id(app, root, f'order_{order_id}', prog.fulfil_order)

        run_id = await wait_until(read, bound=STEP_BOUND, what=f'the durable run of node order_{order.order_id}')
        found[order.order_id] = prog.fulfil_order.ref(run_id)
    return found


async def signal_order(app: perennial.AsyncPerennial, run: perennial.AnyDurableRunRef, order_id: str) -> None:
    sent = await app.signal(run, Approved(approver=APPROVER), match_key=order_id)
    # guarantee: E09p
    assert isinstance(sent, perennial.Signaled), f'signal to {order_id}: {sent}'


@dataclass(frozen=True)
class StepOfRun:
    """One step: the id text of its workflow run and its 1-based number."""

    run: str
    seq: int


@dataclass(frozen=True)
class StepsOfRuns:
    """Which step made each task run and each child run, by the id text of the run that the step made."""

    of_task_run: dict[str, StepOfRun]
    of_child_run: dict[str, StepOfRun]


async def steps_of_runs(app: perennial.AsyncPerennial, root: perennial.AnyWorkflowRunRef, refs: dict[str, perennial.AnyWorkflowRunRef]) -> StepsOfRuns:
    """Read every step of the root run and of each run below it (`refs`: the ref of each workflow run by its id text)."""
    of_task_run: dict[str, StepOfRun] = {}
    of_child_run: dict[str, StepOfRun] = {}
    unread: list[perennial.AnyWorkflowRunRef] = [root]
    # Ends: each run is made by one step, so it is read once.
    while unread:
        run = unread.pop()
        steps: list[perennial.StepFacts] = await inv.steps(app, run)
        for step in steps:
            made: perennial.TaskRunId | perennial.WorkflowRunId
            match step:
                case perennial.StepOpen() | perennial.StepEnded():
                    match step.run:
                        case perennial.StepHasRun(run_id=made_run):
                            made = made_run
                        case perennial.StepHasNoRun() | perennial.StepRunNotMadeYet():
                            continue
                case perennial.StepKeptRunning(child=child):
                    made = child
                case perennial.StepSkipped():
                    continue
            at = StepOfRun(run=run.id.to_text(), seq=step.number)
            match made:
                case perennial.TaskRunId():
                    of_task_run[made.to_text()] = at
                case perennial.WorkflowRunId():
                    of_child_run[made.to_text()] = at
                    unread.append(refs[made.to_text()])
    return StepsOfRuns(of_task_run=of_task_run, of_child_run=of_child_run)


async def suspended_generation(app: perennial.AsyncPerennial, run: perennial.AnyWorkflowRunRef, what: str) -> int:
    """The generation of the last wake-up of `run`, once it left the run waiting."""

    async def read() -> int | None:
        wake_ups = inv.events_of(await inv.history(app, run), perennial.WakeUpEndedEvent)
        if not wake_ups:
            return None
        last = max(wake_ups, key=lambda event: event.generation)
        return last.generation if last.ended_how in WAITING_WAKE_UP_ENDS else None

    return await wait_until(read, bound=STEP_BOUND, what=what)


async def opening_generation(app: perennial.AsyncPerennial, run: perennial.AnyWorkflowRunRef) -> int:
    """The generation of the wake-up of the ended `run` that opened its one wait for a signal: the wake-up during which
    the wait was recorded. It can stay on its seat while the wait is open, so the history has it only after its end."""
    (wait,) = [
        step
        for step in await inv.steps(app, run)
        if isinstance(step, perennial.StepEnded) and step.kind is perennial.StepKind.WAIT_FOR_FIRST
    ]
    (opener,) = [
        wake_up
        for wake_up in inv.events_of(await inv.history(app, run), perennial.WakeUpEndedEvent)
        if wake_up.began_at <= wait.recorded_at <= wake_up.ended_at
    ]
    return opener.generation


@dataclass(frozen=True)
class RunResult:
    spans: tuple[CollectedSpan, ...]
    root_trace: str
    root_span_id: str
    root_run: str
    """The id text of the root run."""
    worker: str
    """The id text of the one worker."""
    steps: StepsOfRuns
    wait_opened_in: dict[str, int]
    """Per order run that waited for a signal: the generation of the wake-up that opened that wait."""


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
            worker_id = await serving_worker_id(app, worker.pid)
            ledger.open_gate(scenario.url, PACK_GATE)
            tracer = TracerProvider().get_tracer('obs03-test')
            with tracer.start_as_current_span('obs03-start') as sending:
                started = await when_range_open(lambda: app.start(prog.fulfil_batch, BATCH))
                # guarantee: O16
                assert isinstance(started, perennial.Started), started
                root = started.run
                root_trace = f'{sending.get_span_context().trace_id:032x}'
                root_span_id = f'{sending.get_span_context().span_id:016x}'
            state = await app.state(root)
            # guarantee: O5
            assert isinstance(state, perennial.Found), state
            # guarantee: E15
            assert state.value.trace_id is not None
            # guarantee: E14p
            assert uuid.UUID(state.value.trace_id).int == int(root_trace, 16), (state.value.trace_id, root_trace)
            orders = await order_runs(app, prog, root)
            for order_id in APPROVED_ORDERS:
                await wait_order_open(app, orders[order_id], order_id)
                await signal_order(app, orders[order_id], order_id)
            end = await wait_for_end(app, root, bound=STEP_BOUND)
            assert end == perennial.Completed(expected_report(BATCH)), end
            wait_opened_in = {
                orders[order_id].id.to_text(): await opening_generation(app, orders[order_id])
                for order_id in APPROVED_ORDERS
            }
            await inv.check_workflow_end(app, root, perennial.RunEndKind.COMPLETED, end)
            await check_fresh_app_reads(prog.definitions, scenario.url, [(root, end)])
            inv.check_effects_once(scenario.url, expected_effects(BATCH))
            await inv.check_no_stuck_run(app)
            refs: dict[str, perennial.AnyWorkflowRunRef] = {ref.id.to_text(): ref for ref in orders.values()}
            for order in BATCH.orders:
                pack = await inv.step_run_id(app, orders[order.order_id], 2, prog.pack_order)
                assert isinstance(pack, perennial.WorkflowRunId), (order.order_id, pack)
                refs[pack.to_text()] = prog.pack_order.ref(pack)
            made_by = await steps_of_runs(app, root, refs)
            async def all_spans_seen() -> bool | None:
                collected = collector.spans()
                attempts = [span for span in collected if 'perennial.task.name' in span.attributes]
                root_seen = any(
                    span.name.startswith('perennial.workflow.')
                    and span.attributes.get('perennial.workflow.id') == root.id.to_text()
                    for span in collected
                )
                return True if len(attempts) >= EXPECTED_SPAN_COUNT and root_seen else None

            await wait_until(all_spans_seen, bound=STEP_BOUND, what='all attempt spans and the root workflow run span')
            spans = collector.spans()
            exit_code = worker.terminate()
            assert exit_code == 0, (exit_code, worker.log_tail())
            assert worker.leaked_children() == [], f'w1 left child processes: {worker.leaked_children()}'
        return RunResult(
            spans=tuple(spans),
            root_trace=root_trace,
            root_span_id=root_span_id,
            root_run=root.id.to_text(),
            worker=worker_id.to_text(),
            steps=made_by,
            wait_opened_in=wait_opened_in,
        )
    finally:
        close_collector(server)


TREE_ATTRIBUTE_KEYS: Final = frozenset({
    'perennial.workflow.id',
    'perennial.workflow.name',
    'perennial.workflow.form',
    'perennial.workflow.version',
    'perennial.workflow.root_id',
    'perennial.workflow.depth',
    'perennial.workflow.origin',
    'perennial.workflow.end',
    'perennial.wake_up.generation',
    'perennial.worker.id',
    'perennial.wake_up.end',
    'perennial.wake_up.steps_recorded',
    'perennial.step.seq',
    'perennial.step.kind',
    'perennial.step.end',
    'perennial.wait.kind',
    'perennial.wait.outcome',
    'error.type',
})


def check_trace_tree(result: RunResult) -> None:
    spans = result.spans
    tree = [span for span in spans if 'perennial.task.name' not in span.attributes]
    assert tree, (
        f'the collector has only task attempt spans; span names: {sorted({span.name for span in spans})}'
    )
    strays = [span for span in spans if span.trace_id != result.root_trace]
    assert not strays, f'{len(strays)} spans are outside the trace of the root start, for example {strays[0].name}'
    by_id = {span.span_id: span for span in tree}
    assert len(by_id) == len(tree), 'duplicate span ids in the tree'
    attempts = [span for span in spans if 'perennial.task.name' in span.attributes]
    run_spans = [span for span in tree if span.name.startswith('perennial.workflow.')]
    wake_spans = [span for span in tree if span.name.startswith('perennial.wake_up.')]
    step_spans = [span for span in tree if span.name.startswith('perennial.step.')]
    wait_spans = [span for span in tree if span.name.startswith('perennial.wait.')]
    assert run_spans and wake_spans and step_spans and wait_spans, (
        sorted({span.name for span in tree})
    )
    roots = [span for span in run_spans if span.parent_span_id not in by_id]
    assert len(roots) == 1, f'{len(roots)} root run spans, expected one'
    root = roots[0]
    assert root.name == 'perennial.workflow.cmp01_fulfil_batch', root.name
    assert root.parent_span_id == result.root_span_id, (root.parent_span_id, result.root_span_id)
    for span in tree:
        unknown = set(span.attributes) - TREE_ATTRIBUTE_KEYS
        assert not unknown, f'{span.name}: unexpected attributes {sorted(unknown)}'
    for span in run_spans:
        if span is not root:
            parent = by_id.get(span.parent_span_id)
            assert parent is not None and parent.name.startswith('perennial.step.'), (
                f'child run span {span.name} is not under a parent step span',
                span.parent_span_id,
            )
    for span in wake_spans:
        parent = by_id.get(span.parent_span_id)
        assert parent is not None and parent.name.startswith('perennial.workflow.'), (
            f'wake-up span {span.name} is not under a run span',
            span.parent_span_id,
        )
        assert parent.attributes['perennial.workflow.id'] == span.attributes['perennial.workflow.id']
    for span in step_spans + wait_spans:
        parent = by_id.get(span.parent_span_id)
        assert parent is not None and parent.name.startswith('perennial.wake_up.'), (
            f'step span {span.name} is not under a wake-up span',
            span.parent_span_id,
        )
        assert parent.attributes['perennial.workflow.id'] == span.attributes['perennial.workflow.id']
    for span in attempts:
        parent = by_id.get(span.parent_span_id)
        assert parent is not None and parent.name.startswith('perennial.step.'), (
            f'attempt span {span.name} is not under a step span',
            span.parent_span_id,
        )
        assert parent.attributes['perennial.workflow.id'] == span.attributes['perennial.workflow.id']
    # Every id on a span is in the API text form, as `to_text()` of the id gives it.
    for span in result.spans:
        if 'perennial.workflow.root_id' in span.attributes:
            # guarantee: E09p
            assert span.attributes['perennial.workflow.root_id'] == result.root_run, (span.name, span.attributes)
        if 'perennial.worker.id' in span.attributes:
            # guarantee: E09p
            assert span.attributes['perennial.worker.id'] == result.worker, (span.name, span.attributes)
    # An attempt is under the span of its own step, and a child run under the step span that started it.
    for span in attempts:
        step_span = by_id[span.parent_span_id]
        made_by = result.steps.of_task_run[str(span.attributes['perennial.task.id'])]
        # guarantee: E09p
        assert (step_span.attributes['perennial.workflow.id'], step_span.attributes['perennial.step.seq']) == (made_by.run, made_by.seq), (
            span.name, step_span.attributes, made_by
        )
        # guarantee: E09p
        assert span.attributes.get('perennial.step.seq') == step_span.attributes['perennial.step.seq'], (
            'step number of the attempt span', span.name, step_span.attributes, span.attributes
        )
    for span in run_spans:
        if span is root:
            continue
        step_span = by_id[span.parent_span_id]
        made_by = result.steps.of_child_run[str(span.attributes['perennial.workflow.id'])]
        # guarantee: E09p
        assert (step_span.attributes['perennial.workflow.id'], step_span.attributes['perennial.step.seq']) == (made_by.run, made_by.seq), (
            span.name, step_span.attributes, made_by
        )
    # A wait span stands under the wake-up span that opened it, also when a later wake-up consumed the signal.
    for span in wait_spans:
        if not any(event.name == 'perennial.signal.consumed' for event in span.events):
            continue
        opener = by_id[span.parent_span_id]
        opened_in = result.wait_opened_in[str(opener.attributes['perennial.workflow.id'])]
        # guarantee: E09p
        assert opener.attributes['perennial.wake_up.generation'] == opened_in, (span.name, opener.attributes, opened_in)
    # Both price attempts share the one price step span.
    price_attempts = [span for span in attempts if span.attributes['perennial.task.name'] == 'cmp01_price_batch']
    assert len(price_attempts) == 2
    assert len({span.parent_span_id for span in price_attempts}) == 1, 'the price retry moved to another step span'
    # The approved orders' waits carry the consumed signal event; their runs carry accepted and consumed.
    waits_with_signal = [span for span in wait_spans if any(e.name == 'perennial.signal.consumed' for e in span.events)]
    assert len(waits_with_signal) == 2, [span.name for span in waits_with_signal]
    runs_with_signal = [
        span
        for span in run_spans
        if any(e.name == 'perennial.signal.accepted' for e in span.events)
    ]
    assert len(runs_with_signal) == 2, [span.name for span in runs_with_signal]
    for span in runs_with_signal:
        names = sorted(e.name for e in span.events)
        assert names.count('perennial.signal.accepted') == 1, names
        assert names.count('perennial.signal.consumed') == 1, names
    # No duplicate attempt or wake-up span.
    attempt_keys = [
        (span.attributes['perennial.task.id'], span.attributes['perennial.attempt'], span.parent_span_id)
        for span in attempts
    ]
    assert len(set(attempt_keys)) == len(attempt_keys), 'duplicate attempt span'
    wake_keys = [
        (span.attributes['perennial.workflow.id'], span.attributes['perennial.wake_up.generation']) for span in wake_spans
    ]
    assert len(set(wake_keys)) == len(wake_keys), 'duplicate wake-up span'
    check_no_payload_attributes(list(spans), SENTINELS)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_obs_03_exports_attempt_spans_without_payloads(scenario: Scenario) -> None:
    result = await run_scenario(scenario)
    spans = [span for span in result.spans if 'perennial.task.name' in span.attributes]
    assert len(spans) == EXPECTED_SPAN_COUNT, f'{len(spans)} spans, expected {EXPECTED_SPAN_COUNT}'
    names = Counter(str(span.attributes.get('perennial.task.name')) for span in spans)
    assert names == Counter(EXPECTED_SPAN_COUNTS), f'{names}, expected {EXPECTED_SPAN_COUNTS}'
    for span in spans:
        task_name = span.attributes['perennial.task.name']
        assert span.name == f'perennial.task.{task_name}', (span.name, task_name)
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


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_obs_03_a_wake_up_on_a_second_worker_is_under_the_span_of_the_same_run(scenario: Scenario) -> None:
    prog = observed_fulfilment.program()
    order = Order(order_id='obs03moved', items=('obs03itemz',), damaged_item=None)
    order_in = OrderIn(order=order, prices=Prices(batch_id='obs03moved', unit_cents=UNIT_PRICE_CENTS))
    server, collector = start_collector()
    try:
        locator = 'tests.e2e.scenarios.programs.observed_fulfilment:app_shared_async'
        env = {observed_fulfilment.OTLP_ENDPOINT_VARIABLE: collector.endpoint}
        first = scenario.workers.start(locator, name='w1', env=env)
        async with open_app(prog.definitions, scenario.url) as app:
            await serving_worker_id(app, first.pid)
            ledger.open_gate(scenario.url, PACK_GATE)
            tracer = TracerProvider().get_tracer('obs03-test')
            with tracer.start_as_current_span('obs03-move') as sending:
                started = await when_range_open(lambda: app.start(prog.fulfil_order, order_in))
                assert isinstance(started, perennial.Started), started
                run = started.run
                root_trace = f'{sending.get_span_context().trace_id:032x}'
                root_span_id = f'{sending.get_span_context().span_id:016x}'
            # The first worker suspends the run at its wait and stops; only then does the signal arrive, so the second
            # worker runs the wake-up that consumes it, and it has the run span only from what the run stores.
            await wait_order_open(app, run, order.order_id)
            _ = await suspended_generation(app, run, 'the order suspended at its approval wait')
            second = scenario.workers.start(locator, name='w2', env=env)
            second_id = await serving_worker_id(app, second.pid)
            exit_code = first.terminate()
            assert exit_code == 0, (exit_code, first.log_tail())
            await signal_order(app, run, order.order_id)
            end = await wait_for_end(app, run, bound=STEP_BOUND)
            assert isinstance(end, perennial.Completed), end

            run_text = run.id.to_text()

            def of_the_run(prefix: str) -> list[CollectedSpan]:
                return [
                    span
                    for span in collector.spans()
                    if span.name.startswith(prefix) and span.attributes.get('perennial.workflow.id') == run_text
                ]

            async def both_seen() -> bool | None:
                moved = [s for s in of_the_run('perennial.wake_up.') if s.attributes.get('perennial.worker.id') == second_id.to_text()]
                return True if moved and of_the_run('perennial.workflow.') else None

            await wait_until(both_seen, bound=STEP_BOUND, what='the run span and a wake-up span of the second worker')
            (run_span,) = of_the_run('perennial.workflow.')
            moved = [s for s in of_the_run('perennial.wake_up.') if s.attributes.get('perennial.worker.id') == second_id.to_text()]
            # guarantee: E09p
            assert (run_span.trace_id, run_span.parent_span_id) == (root_trace, root_span_id), run_span
            for span in moved:
                # guarantee: E09p
                assert (span.trace_id, span.parent_span_id) == (root_trace, run_span.span_id), (span, run_span)
            assert second.terminate() == 0, second.log_tail()
    finally:
        close_collector(server)
