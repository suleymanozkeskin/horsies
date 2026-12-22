"""Scenario OBS-01: the worker metrics endpoint compared with the history of one composed CMP-01 run, and the series of
open waits, signals and end hooks compared with one run that takes one of two signals."""

from __future__ import annotations

import asyncio
import re
from datetime import timedelta
from typing import Final

import psycopg
import pytest

import horsies
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import open_app, wait_until, when_range_open
from tests.e2e.scenarios.helpers_a import STEP_BOUND, live_worker_id, wait_for_end, wait_for_open_step
from tests.e2e.scenarios.programs import observed_metrics
from tests.e2e.scenarios.programs.fulfilment import (
    PACK_GATE,
    Approved,
    Batch,
    BatchReport,
    Order,
    program,
)
from tests.e2e.test_telemetry_and_health_live import HttpAnswered, _free_port, _http_get
from tests.integration.test_pt_web_shell import _asgi_get

LOCATOR: Final = 'tests.e2e.scenarios.programs.observed_metrics:app_shared_async'
RECEIVER_LOCATOR: Final = 'tests.e2e.scenarios.programs.observed_metrics:app_isolated'
APPROVER: Final = 'obs01metricsapprover'
ORDER_ID: Final = 'o1'
BATCH: Final = Batch(batch_id='obs01m-batch', orders=(Order(order_id=ORDER_ID, items=('a',), damaged_item=None),))
REPORT: Final = BatchReport(batch_id=BATCH.batch_id, shipped=(ORDER_ID,), failed=())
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


def metric_total(series: dict[str, list[tuple[dict[str, str], float]]], name: str, **wanted: str) -> float:
    return sum(
        value
        for labels, value in series.get(name, [])
        if all(labels.get(key) == expected for key, expected in wanted.items())
    )


async def scrape(port: int) -> dict[str, list[tuple[dict[str, str], float]]]:
    async def read() -> dict[str, list[tuple[dict[str, str], float]]] | None:
        answer = await asyncio.to_thread(_http_get, port, '/metrics')
        if not isinstance(answer, HttpAnswered) or answer.status != 200:
            return None
        parsed = parse_metrics(answer.body.decode())
        return parsed if 'horsies_worker_info' in parsed else None

    parsed = await wait_until(read, bound=STEP_BOUND, what='the worker metrics endpoint serving')
    assert parsed is not None
    return parsed


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_obs_01_the_worker_metrics_match_the_history_of_a_composed_run(scenario: Scenario) -> None:
    prog = program(observed_metrics.PLAN)
    url = scenario.url
    port = _free_port()
    worker = scenario.workers.start(LOCATOR, name='w1', env={observed_metrics.METRICS_PORT_VARIABLE: str(port)})
    async with open_app(prog.definitions, url) as app:
        await live_worker_id(app, worker.pid)
        ledger.open_gate(url, PACK_GATE)
        started = await when_range_open(lambda: app.start(prog.fulfil_batch, BATCH))
        assert isinstance(started, horsies.Started), started
        root = started.run

        async def order_run() -> horsies.AnyDurableRunRef | None:
            run_id = await inv.step_run_id(app, root, f'order_{ORDER_ID}', prog.fulfil_order)
            return None if run_id is None else prog.fulfil_order.ref(run_id)

        order = await wait_until(order_run, bound=STEP_BOUND, what='the order durable run')
        await wait_for_open_step(app, order, horsies.StepKind.WAIT_FOR_FIRST, what='the approval wait open')
        sent = await app.signal(order, Approved(approver=APPROVER), match_key=ORDER_ID)
        assert isinstance(sent, horsies.Signaled), sent
        end = await wait_for_end(app, root, bound=STEP_BOUND + timedelta(seconds=10))
        assert end == horsies.Completed(REPORT), end

        # Wait for the feed sequencer and the metrics endpoint to reflect every ended run.
        async def counters_ready() -> bool | None:
            parsed = await scrape(port)
            ready = (
                metric_total(parsed, 'horsies_runs_ended_total') >= 9
                and metric_total(parsed, 'horsies_feed_pending_groups') == 0
            )
            return True if ready else None

        await wait_until(counters_ready, bound=STEP_BOUND, what='the metrics counters of the run')
        metrics = await scrape(port)

        # Task attempts: price failed once with PRICING_BUSY and completed once; the five other task bodies completed.
        # guarantee: E10p
        assert metric_total(metrics, 'horsies_task_attempts_total', task='cmp01_price_batch', outcome='FAILED', error_code='PRICING_BUSY') == 1, metrics.get('horsies_task_attempts_total')
        # guarantee: E10p
        assert metric_total(metrics, 'horsies_task_attempts_total', task='cmp01_price_batch', outcome='COMPLETED') == 1, metrics.get('horsies_task_attempts_total')
        for task_name, count in (
            ('cmp01_reserve_stock', 1), ('cmp01_pack_item', 1), ('cmp01_seal_box', 1), ('cmp01_ship_order', 1),
            ('cmp01_summarize', 1),
        ):
            # guarantee: E10p
            assert metric_total(metrics, 'horsies_task_attempts_total', task=task_name, outcome='COMPLETED') == count, (task_name, metrics.get('horsies_task_attempts_total'))
        # guarantee: E10p
        assert metric_total(metrics, 'horsies_task_retries_total', task='cmp01_price_batch', error_code='PRICING_BUSY') == 1, metrics.get('horsies_task_retries_total')

        # Runs ended: three workflow runs (root, order, pack) and six task runs, all COMPLETED.
        # guarantee: E10p
        assert metric_total(metrics, 'horsies_runs_ended_total', family='workflow', end='COMPLETED') == 3, metrics.get('horsies_runs_ended_total')
        # guarantee: E10p
        assert metric_total(metrics, 'horsies_runs_ended_total', family='task', end='COMPLETED') == 6, metrics.get('horsies_runs_ended_total')

        # Wake-up, step and feed counters equal the rows that the history holds.
        with psycopg.connect(url, autocommit=True) as connection:
            wake_ups = connection.execute(
                'SELECT count(*), coalesce(sum(steps_recorded), 0) FROM horsies.horsies_workflow_run_wake_ups'
            ).fetchone()
            feed_events = connection.execute('SELECT count(*) FROM horsies.horsies_feed_events').fetchone()
        assert wake_ups is not None and feed_events is not None
        # guarantee: E10p
        assert metric_total(metrics, 'horsies_workflow_wake_ups_total') == wake_ups[0], (metric_total(metrics, 'horsies_workflow_wake_ups_total'), wake_ups[0])
        # guarantee: E10p
        assert 0 < metric_total(metrics, 'horsies_workflow_steps_recorded_total') <= wake_ups[1], (metric_total(metrics, 'horsies_workflow_steps_recorded_total'), wake_ups[1])
        # guarantee: E10p
        assert metric_total(metrics, 'horsies_workflow_wake_up_duration_seconds_count') >= 1, metrics.get('horsies_workflow_wake_up_duration_seconds_count')
        # guarantee: E10p
        assert metric_total(metrics, 'horsies_feed_events_total') == feed_events[0], (metric_total(metrics, 'horsies_feed_events_total'), feed_events[0])
        # guarantee: E10p
        assert metric_total(metrics, 'horsies_workflow_quarantines_total') == 0, metrics.get('horsies_workflow_quarantines_total')
        # guarantee: E10p
        assert metric_total(metrics, 'horsies_workflow_hooks_not_started_total') == 0, metrics.get('horsies_workflow_hooks_not_started_total')
        # guarantee: E10p
        assert metric_total(metrics, 'horsies_feed_pending_groups') == 0, metrics.get('horsies_feed_pending_groups')
        # guarantee: E10p
        assert metric_total(metrics, 'horsies_retention_pinned_ranges') == 0, metrics.get('horsies_retention_pinned_ranges')
        # guarantee: E10p
        assert metric_total(metrics, 'horsies_worker_info') == 1, metrics.get('horsies_worker_info')
        # The task duration and wake-up duration histograms have samples for the ended runs.
        # guarantee: E10p
        assert metric_total(metrics, 'horsies_task_run_duration_seconds_count', task='cmp01_summarize') == 1, metrics.get('horsies_task_run_duration_seconds_count')

        exit_code = worker.terminate()
        assert exit_code == 0, (exit_code, worker.log_tail())
        assert worker.leaked_children() == [], f'w1 left child processes: {worker.leaked_children()}'


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_obs_01_the_metrics_count_the_open_waits_the_signals_and_the_end_hooks_of_a_run(scenario: Scenario) -> None:
    prog = observed_metrics.receiver_program()
    url = scenario.url
    port = _free_port()
    worker = scenario.workers.start(
        RECEIVER_LOCATOR, name='w1', env={observed_metrics.METRICS_PORT_VARIABLE: str(port)}
    )
    async with open_app(prog.definitions, url) as app:
        await live_worker_id(app, worker.pid)
        web = app.ops.web_ui(allow_commands=False)

        async def open_waits() -> dict[str, float]:
            """The open waits by kind that the metrics route of the web UI gives. The route reads the database at the
            first request, and then at most once in 15 seconds."""
            status, _, body = await _asgi_get(web, '/metrics')
            assert status == 200, (status, body[:500])
            samples = parse_metrics(body.decode()).get('horsies_workflow_open_waits', [])
            return {labels['kind']: value for labels, value in samples}

        no_wait = {'SLEEP': 0, 'SIGNAL_WAIT': 0, 'WAIT_FOR_FIRST': 0, 'WAIT_FOR_ALL': 0, 'STOP_STEPS': 0}
        started = await when_range_open(lambda: app.start(prog.receiver, observed_metrics.ReceiverIn(awaited='second')))
        assert isinstance(started, horsies.Started), started
        run = started.run
        await wait_for_open_step(app, run, horsies.StepKind.WAIT_FOR_FIRST, what='the wait for a letter open')
        # guarantee: E10p
        assert await open_waits() == {**no_wait, 'WAIT_FOR_FIRST': 1}

        # No wait of the run takes the first letter; the second one ends the run.
        for match_key in ('first', 'second'):
            sent = await app.signal(run, observed_metrics.Letter(text=match_key), match_key=match_key)
            assert isinstance(sent, horsies.Signaled), (match_key, sent)
        end = await wait_for_end(app, run, bound=STEP_BOUND)
        assert end == horsies.Completed(observed_metrics.ReceiverOut(text='second')), end

        # The run and the task run of its end hook.
        async def counters_ready() -> bool | None:
            parsed = await scrape(port)
            ready = (
                metric_total(parsed, 'horsies_runs_ended_total') >= 2
                and metric_total(parsed, 'horsies_feed_pending_groups') == 0
            )
            return True if ready else None

        await wait_until(counters_ready, bound=STEP_BOUND, what='the metrics counters of the run and its end hook')
        metrics = await scrape(port)
        signals = metrics.get('horsies_workflow_signals_total')
        # guarantee: E10p
        assert metric_total(metrics, 'horsies_workflow_signals_total', outcome='CONSUMED') == 1, signals
        # guarantee: E10p
        assert metric_total(metrics, 'horsies_workflow_signals_total', outcome='NOT_CONSUMED_AT_END') == 1, signals
        hooks = metrics.get('horsies_workflow_hooks_started_total')
        # guarantee: E10p
        assert metric_total(metrics, 'horsies_workflow_hooks_started_total', family='task') == 1, hooks
        # guarantee: E10p
        assert metric_total(metrics, 'horsies_workflow_hooks_started_total', family='workflow') == 0, hooks
        # guarantee: E10p
        assert metric_total(metrics, 'horsies_workflow_hooks_not_started_total') == 0, metrics.get('horsies_workflow_hooks_not_started_total')

        async def no_wait_open() -> bool | None:
            return True if await open_waits() == no_wait else None

        await wait_until(no_wait_open, bound=STEP_BOUND, what='the metrics route giving no open wait of any kind')
        # guarantee: E10p
        assert await open_waits() == no_wait

        exit_code = worker.terminate()
        assert exit_code == 0, (exit_code, worker.log_tail())
        assert worker.leaked_children() == [], f'w1 left child processes: {worker.leaked_children()}'
