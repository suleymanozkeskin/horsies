"""Scenario OBS-01: the worker metrics endpoint compared with the history of one composed CMP-01 run, and the series of
open waits, signals and end hooks compared with one run that takes one of two signals."""

from __future__ import annotations

import asyncio
import re
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path
from typing import Final

import psycopg
import pytest
from opentelemetry import metrics as otel_metrics
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader, NumberDataPoint

import perennial
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import open_app, wait_until, when_range_open
from tests.e2e.scenarios.helpers_a import STEP_BOUND, live_worker_id, wait_for_end, wait_for_open_step
from tests.e2e.scenarios.programs import observed_metrics
from tests.e2e.scenarios.programs.fulfilment import (
    PACK_GATE,
    UNIT_PRICE_CENTS,
    Approved,
    Batch,
    BatchReport,
    Order,
    OrderIn,
    PackFailed,
    Prices,
    program,
)
from tests.e2e.scenarios.test_composition import wait_open
from tests.e2e.test_telemetry_and_health_live import HttpAnswered, free_port, http_get
from tests.integration.test_pt_web_shell import asgi_get

LOCATOR: Final = 'tests.e2e.scenarios.programs.observed_metrics:app_shared_async'
RECEIVER_LOCATOR: Final = 'tests.e2e.scenarios.programs.observed_metrics:app_isolated'
APPROVER: Final = 'obs01metricsapprover'
ORDER_ID: Final = 'o1'
BATCH: Final = Batch(batch_id='obs01m-batch', orders=(Order(order_id=ORDER_ID, items=('a',), damaged_item=None),))
REPORT: Final = BatchReport(batch_id=BATCH.batch_id, shipped=(ORDER_ID,), failed=())
CATALOG: Final = Path(__file__).resolve().parents[5] / 'core/telemetry/src/telemetry/catalog_snapshot.txt'
CATALOG_LABEL_RE: Final = re.compile(r'  label ([a-z_]+) \([^)]*\): (.*)')
ID_RE: Final = re.compile(r'(?:tr|wr|wk)_[A-Za-z0-9_-]{8,}|[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}')
LABEL_RE: Final = re.compile(r'([A-Za-z_][A-Za-z0-9_]*)="((?:[^"\\]|\\.)*)"')


def parse_metrics(text: str) -> dict[str, list[tuple[dict[str, str], float]]]:
    series: dict[str, list[tuple[dict[str, str], float]]] = {}
    for line in text.splitlines():
        if not line or line.startswith('#'):
            continue
        name_part, _, value_text = line.rpartition(' ')
        if not name_part:
            continue
        value = float(value_text)
        labels: dict[str, str] = {}
        if '{' in name_part:
            name, rest = name_part.split('{', 1)
            labels = dict(LABEL_RE.findall(rest.rstrip('}')))
        else:
            name = name_part
        series.setdefault(name, []).append((labels, value))
    return series


@dataclass(frozen=True)
class CatalogMetric:
    """One metric of the catalog: its labels, and the values of each label whose list in the catalog is closed."""

    labels: frozenset[str]
    closed_values: dict[str, frozenset[str]]


def metric_catalog() -> dict[str, CatalogMetric]:
    """The metrics of `core/telemetry/src/telemetry/catalog_snapshot.txt`, by their Prometheus name."""
    catalog: dict[str, CatalogMetric] = {}
    name = ''
    for line in CATALOG.read_text(encoding='utf-8').splitlines():
        if line.startswith('  prometheus: '):
            name = line.removeprefix('  prometheus: ')
            catalog[name] = CatalogMetric(labels=frozenset(), closed_values={})
            continue
        matched = CATALOG_LABEL_RE.fullmatch(line)
        if matched is None:
            continue
        label, listed = matched.group(1), matched.group(2)
        closed = dict(catalog[name].closed_values)
        if listed.startswith('"') and 'declared' not in listed:
            closed[label] = frozenset(re.findall(r'"([^"]*)"', listed))
        catalog[name] = CatalogMetric(labels=catalog[name].labels | {label}, closed_values=closed)
    return catalog


def family_of(served: str, catalog: dict[str, CatalogMetric]) -> str:
    """The catalog name of a served series: a histogram serves `_bucket`, `_sum` and `_count` series."""
    for suffix in ('_bucket', '_sum', '_count'):
        base = served.removesuffix(suffix)
        if base != served and base in catalog:
            return base
    return served


def producer_counts(reader: InMemoryMetricReader, name: str) -> list[tuple[dict[str, str], int | float]]:
    """The points of one counter that this process recorded, as (attributes, value)."""
    data = reader.get_metrics_data()
    points: list[tuple[dict[str, str], int | float]] = []
    if data is None:
        return points
    for resource in data.resource_metrics:
        for scope in resource.scope_metrics:
            for metric in scope.metrics:
                if metric.name != name:
                    continue
                for point in metric.data.data_points:
                    assert isinstance(point, NumberDataPoint), point
                    points.append(({key: str(value) for key, value in (point.attributes or {}).items()}, point.value))
    return points


def metric_total(series: dict[str, list[tuple[dict[str, str], float]]], name: str, **wanted: str) -> float:
    return sum(
        value
        for labels, value in series.get(name, [])
        if all(labels.get(key) == expected for key, expected in wanted.items())
    )


async def scrape(port: int) -> dict[str, list[tuple[dict[str, str], float]]]:
    async def read() -> dict[str, list[tuple[dict[str, str], float]]] | None:
        answer = await asyncio.to_thread(http_get, port, '/metrics')
        if not isinstance(answer, HttpAnswered) or answer.status != 200:
            return None
        parsed = parse_metrics(answer.body.decode())
        return parsed if 'perennial_worker_info' in parsed else None

    parsed = await wait_until(read, bound=STEP_BOUND, what='the worker metrics endpoint serving')
    assert parsed is not None
    return parsed


async def approval_open(app: perennial.AsyncPerennial, run: perennial.AnyWorkflowRunRef) -> bool | None:
    """True once the order waits for its approval; `None` before that, so that `wait_until` reads again."""
    return True if await wait_open(app, run) else None


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_obs_01_the_worker_metrics_match_the_history_of_a_composed_run(
    scenario: Scenario, monkeypatch: pytest.MonkeyPatch
) -> None:
    # This process is the producer of the scenario: its own meter records the start call below.
    producer_reader = InMemoryMetricReader()
    provider = MeterProvider(metric_readers=[producer_reader])
    monkeypatch.setattr(otel_metrics, 'get_meter_provider', lambda: provider)
    monkeypatch.setattr(otel_metrics, 'get_meter', provider.get_meter)
    prog = program(observed_metrics.PLAN)
    url = scenario.url
    port = free_port()
    worker = scenario.workers.start(LOCATOR, name='w1', env={observed_metrics.METRICS_PORT_VARIABLE: str(port)})
    async with open_app(prog.definitions, url) as app:
        await live_worker_id(app, worker.pid)
        ledger.open_gate(url, PACK_GATE)
        started = await when_range_open(lambda: app.start(prog.fulfil_batch, BATCH))
        assert isinstance(started, perennial.Started), started
        root = started.run
        # guarantee: E10p
        assert producer_counts(producer_reader, 'perennial.workflow.started') == [
            ({'perennial.workflow.name': 'cmp01_fulfil_batch', 'perennial.result': 'ok'}, 1)
        ]

        async def order_run() -> perennial.AnyDurableRunRef | None:
            run_id = await inv.step_run_id(app, root, f'order_{ORDER_ID}', prog.fulfil_order)
            return None if run_id is None else prog.fulfil_order.ref(run_id)

        order = await wait_until(order_run, bound=STEP_BOUND, what='the order durable run')
        await wait_until(lambda: approval_open(app, order), bound=STEP_BOUND, what='the approval wait open')
        sent = await app.signal(order, Approved(approver=APPROVER), match_key=ORDER_ID)
        assert isinstance(sent, perennial.Signaled), sent
        end = await wait_for_end(app, root, bound=STEP_BOUND + timedelta(seconds=10))
        assert end == perennial.Completed(REPORT), end

        # Wait for the feed sequencer and the metrics endpoint to reflect every ended run.
        async def counters_ready() -> bool | None:
            parsed = await scrape(port)
            ready = (
                metric_total(parsed, 'perennial_runs_ended_total') >= 9
                and metric_total(parsed, 'perennial_feed_pending_groups') == 0
            )
            return True if ready else None

        await wait_until(counters_ready, bound=STEP_BOUND, what='the metrics counters of the run')
        metrics = await scrape(port)

        # Task attempts: price failed once with PRICING_BUSY and completed once; the five other task bodies completed.
        # guarantee: E10p
        assert metric_total(metrics, 'perennial_task_attempts_total', task='cmp01_price_batch', outcome='FAILED', error_code='PRICING_BUSY') == 1, metrics.get('perennial_task_attempts_total')
        # guarantee: E10p
        assert metric_total(metrics, 'perennial_task_attempts_total', task='cmp01_price_batch', outcome='COMPLETED') == 1, metrics.get('perennial_task_attempts_total')
        for task_name, count in (
            ('cmp01_reserve_stock', 1), ('cmp01_pack_item', 1), ('cmp01_seal_box', 1), ('cmp01_ship_order', 1),
            ('cmp01_summarize', 1),
        ):
            # guarantee: E10p
            assert metric_total(metrics, 'perennial_task_attempts_total', task=task_name, outcome='COMPLETED') == count, (task_name, metrics.get('perennial_task_attempts_total'))
        # guarantee: E10p
        assert metric_total(metrics, 'perennial_task_retries_total', task='cmp01_price_batch', error_code='PRICING_BUSY') == 1, metrics.get('perennial_task_retries_total')

        # Runs ended: three workflow runs (root, order, pack) and six task runs, all COMPLETED.
        # guarantee: E10p
        assert metric_total(metrics, 'perennial_runs_ended_total', family='workflow', end='COMPLETED') == 3, metrics.get('perennial_runs_ended_total')
        # guarantee: E10p
        assert metric_total(metrics, 'perennial_runs_ended_total', family='task', end='COMPLETED') == 6, metrics.get('perennial_runs_ended_total')

        # Wake-up, step and feed counters equal the rows that the history holds.
        with psycopg.connect(url, autocommit=True) as connection:
            wake_ups = connection.execute(
                'SELECT count(*), coalesce(sum(steps_recorded), 0) FROM perennial.perennial_workflow_run_wake_ups'
            ).fetchone()
            feed_events = connection.execute('SELECT count(*) FROM perennial.perennial_feed_events').fetchone()
        assert wake_ups is not None and feed_events is not None
        # guarantee: E10p
        assert metric_total(metrics, 'perennial_workflow_wake_ups_total') == wake_ups[0], (metric_total(metrics, 'perennial_workflow_wake_ups_total'), wake_ups[0])
        # guarantee: E10p
        assert 0 < metric_total(metrics, 'perennial_workflow_steps_recorded_total') <= wake_ups[1], (metric_total(metrics, 'perennial_workflow_steps_recorded_total'), wake_ups[1])
        # guarantee: E10p
        assert metric_total(metrics, 'perennial_workflow_wake_up_duration_seconds_count') >= 1, metrics.get('perennial_workflow_wake_up_duration_seconds_count')
        # guarantee: E10p
        assert metric_total(metrics, 'perennial_feed_events_total') == feed_events[0], (metric_total(metrics, 'perennial_feed_events_total'), feed_events[0])
        # guarantee: E10p
        assert metric_total(metrics, 'perennial_workflow_quarantines_total') == 0, metrics.get('perennial_workflow_quarantines_total')
        # guarantee: E10p
        assert metric_total(metrics, 'perennial_workflow_hooks_not_started_total') == 0, metrics.get('perennial_workflow_hooks_not_started_total')
        # guarantee: E10p
        assert metric_total(metrics, 'perennial_feed_pending_groups') == 0, metrics.get('perennial_feed_pending_groups')
        # guarantee: E10p
        assert metric_total(metrics, 'perennial_retention_pinned_ranges') == 0, metrics.get('perennial_retention_pinned_ranges')
        # guarantee: E10p
        assert metric_total(metrics, 'perennial_worker_info') == 1, metrics.get('perennial_worker_info')
        # The task duration and wake-up duration histograms have samples for the ended runs.
        # guarantee: E10p
        assert metric_total(metrics, 'perennial_task_run_duration_seconds_count', task='cmp01_summarize') == 1, metrics.get('perennial_task_run_duration_seconds_count')

        # One catalog: every served metric and label is in it, and a closed label has only its listed values.
        catalog = metric_catalog()
        task_names = {
            'cmp01_price_batch', 'cmp01_reserve_stock', 'cmp01_pack_item', 'cmp01_seal_box', 'cmp01_ship_order',
            'cmp01_summarize', '(unregistered)',
        }
        for served, points in metrics.items():
            family = family_of(served, catalog)
            # guarantee: O14
            assert family in catalog, f'{served} is not in the metric catalog'
            known = catalog[family]
            for labels, _value in points:
                extra = set(labels) - known.labels - ({'le'} if served.endswith('_bucket') else set())
                # guarantee: O14
                assert not extra, f'{served}: labels {extra} are not labels of {family} in the catalog'
                for label, value in labels.items():
                    # Labels are names, never ids.
                    # guarantee: O14
                    assert ID_RE.search(value) is None, f'{served}: the label {label} holds an id: {value}'
                    if label in known.closed_values:
                        # guarantee: O14
                        assert value in known.closed_values[label], f'{served}: {label}={value!r} is not a listed value'
                    if label == 'task':
                        # guarantee: O14
                        assert value in task_names, f'{served}: task={value!r} is not a task name of the program'

        exit_code = worker.terminate()
        assert exit_code == 0, (exit_code, worker.log_tail())
        assert worker.leaked_children() == [], f'w1 left child processes: {worker.leaked_children()}'


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_obs_01_ended_runs_are_counted_by_their_end(scenario: Scenario) -> None:
    prog = program(observed_metrics.PLAN)
    url = scenario.url
    port = free_port()
    worker = scenario.workers.start(LOCATOR, name='w1', env={observed_metrics.METRICS_PORT_VARIABLE: str(port)})
    async with open_app(prog.definitions, url) as app:
        await live_worker_id(app, worker.pid)
        ledger.open_gate(url, PACK_GATE)
        prices = Prices(batch_id=BATCH.batch_id, unit_cents=UNIT_PRICE_CENTS)

        # A damaged item fails the pack graph, and the order returns its error: two workflow runs end FAILED.
        damaged = Order(order_id='damaged', items=('a', 'b'), damaged_item='b')
        failed = await when_range_open(lambda: app.start(prog.fulfil_order, OrderIn(order=damaged, prices=prices)))
        assert isinstance(failed, perennial.Started), failed
        failed_end = await wait_for_end(app, failed.run, bound=STEP_BOUND)
        assert failed_end == PackFailed(order_id='damaged'), failed_end

        # The second order is cancelled while it waits for its approval: its pack graph has completed, so only the
        # order itself ends CANCELLED.
        sound = Order(order_id='cancelled', items=('a',), damaged_item=None)
        waiting = await app.start(prog.fulfil_order, OrderIn(order=sound, prices=prices))
        assert isinstance(waiting, perennial.Started), waiting
        await wait_until(lambda: approval_open(app, waiting.run), bound=STEP_BOUND, what='the approval wait open')
        cancelled = await app.cancel(waiting.run, running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS, reason='e10p')
        assert isinstance(cancelled, perennial.Applied), cancelled
        cancelled_end = await wait_for_end(app, waiting.run, bound=STEP_BOUND)
        assert isinstance(cancelled_end, perennial.NotCompleted), cancelled_end

        async def all_counted() -> dict[str, list[tuple[dict[str, str], float]]] | None:
            parsed = await scrape(port)
            counted = (
                metric_total(parsed, 'perennial_runs_ended_total', family='workflow') >= 4
                and metric_total(parsed, 'perennial_feed_pending_groups') == 0
            )
            return parsed if counted else None

        metrics = await wait_until(all_counted, bound=STEP_BOUND, what='the four ended workflow runs counted')
        for end, count in (('FAILED', 2), ('CANCELLED', 1), ('COMPLETED', 1)):
            # guarantee: E10p
            assert metric_total(metrics, 'perennial_runs_ended_total', family='workflow', end=end) == count, (end, metrics.get('perennial_runs_ended_total'))


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_obs_01_the_metrics_count_the_open_waits_the_signals_and_the_end_hooks_of_a_run(scenario: Scenario) -> None:
    prog = observed_metrics.receiver_program()
    url = scenario.url
    port = free_port()
    worker = scenario.workers.start(
        RECEIVER_LOCATOR, name='w1', env={observed_metrics.METRICS_PORT_VARIABLE: str(port)}
    )
    async with open_app(prog.definitions, url) as app:
        await live_worker_id(app, worker.pid)
        web = app.ops.web_ui(access=perennial.WebAccess.open_to_every_caller(hosts=['localhost']), allow_commands=False)

        async def open_waits() -> dict[str, float]:
            """The open waits by kind that the metrics route of the web UI gives. The route reads the database at the
            first request, and then at most once in 15 seconds."""
            status, _, body = await asgi_get(web, '/metrics')
            assert status == 200, (status, body[:500])
            samples = parse_metrics(body.decode()).get('perennial_workflow_open_waits', [])
            return {labels['kind']: value for labels, value in samples}

        no_wait = {'SLEEP': 0, 'SIGNAL_WAIT': 0, 'WAIT_FOR_FIRST': 0, 'WAIT_FOR_ALL': 0, 'STOP_STEPS': 0}
        started = await when_range_open(lambda: app.start(prog.receiver, observed_metrics.ReceiverIn(awaited='second')))
        assert isinstance(started, perennial.Started), started
        run = started.run
        await wait_for_open_step(app, run, perennial.StepKind.WAIT_FOR_FIRST, what='the wait for a letter open')
        # guarantee: E10p
        assert await open_waits() == {**no_wait, 'WAIT_FOR_FIRST': 1}

        # No wait of the run takes the first letter; the second one ends the run.
        for match_key in ('first', 'second'):
            sent = await app.signal(run, observed_metrics.Letter(text=match_key), match_key=match_key)
            assert isinstance(sent, perennial.Signaled), (match_key, sent)
        end = await wait_for_end(app, run, bound=STEP_BOUND)
        assert end == perennial.Completed(observed_metrics.ReceiverOut(text='second')), end

        # The run and the task run of its end hook.
        async def counters_ready() -> bool | None:
            parsed = await scrape(port)
            ready = (
                metric_total(parsed, 'perennial_runs_ended_total') >= 2
                and metric_total(parsed, 'perennial_feed_pending_groups') == 0
            )
            return True if ready else None

        await wait_until(counters_ready, bound=STEP_BOUND, what='the metrics counters of the run and its end hook')
        metrics = await scrape(port)
        signals = metrics.get('perennial_workflow_signals_total')
        # guarantee: E10p
        assert metric_total(metrics, 'perennial_workflow_signals_total', outcome='CONSUMED') == 1, signals
        # guarantee: E10p
        assert metric_total(metrics, 'perennial_workflow_signals_total', outcome='NOT_CONSUMED_AT_END') == 1, signals
        hooks = metrics.get('perennial_workflow_hooks_started_total')
        # guarantee: E10p
        assert metric_total(metrics, 'perennial_workflow_hooks_started_total', family='task') == 1, hooks
        # guarantee: E10p
        assert metric_total(metrics, 'perennial_workflow_hooks_started_total', family='workflow') == 0, hooks
        # guarantee: E10p
        assert metric_total(metrics, 'perennial_workflow_hooks_not_started_total') == 0, metrics.get('perennial_workflow_hooks_not_started_total')

        async def no_wait_open() -> bool | None:
            return True if await open_waits() == no_wait else None

        await wait_until(no_wait_open, bound=STEP_BOUND, what='the metrics route giving no open wait of any kind')
        # guarantee: E10p
        assert await open_waits() == no_wait

        exit_code = worker.terminate()
        assert exit_code == 0, (exit_code, worker.log_tail())
        assert worker.leaked_children() == [], f'w1 left child processes: {worker.leaked_children()}'
