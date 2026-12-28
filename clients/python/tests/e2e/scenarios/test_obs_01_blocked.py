"""Scenario OBS-01: the metric series of a quarantined run and of a refused fire."""

from __future__ import annotations

from typing import Final

import pytest

import perennial
from tests.e2e.scenarios.helpers_feed import feed_since, watch_feed
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import open_app, wait_until, when_range_open
from tests.e2e.scenarios.helpers_a import STEP_BOUND, live_worker_id
from tests.e2e.scenarios.helpers_g import history_of
from tests.e2e.scenarios.helpers_h import wait_quarantined
from tests.e2e.scenarios.programs import observed_blocked
from tests.e2e.scenarios.test_obs_01_metrics import metric_total, scrape
from tests.e2e.test_telemetry_and_health_live import free_port

LOCATOR: Final = 'tests.e2e.scenarios.programs.observed_blocked:app_shared_async'


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_obs_01_a_quarantine_and_a_refused_fire_are_counted_with_their_reason(scenario: Scenario) -> None:
    prog = observed_blocked.program()
    url = scenario.url
    port = free_port()
    worker = scenario.workers.start(LOCATOR, name='w1', env={observed_blocked.METRICS_PORT_VARIABLE: str(port)})
    async with open_app(prog.definitions, url) as app:
        await live_worker_id(app, worker.pid)
        feed_start = await watch_feed(app, 'obs01blocked')

        started = await when_range_open(lambda: app.start(prog.broken, observed_blocked.Label(label='obs01')))
        assert isinstance(started, perennial.Started), started
        quarantine = await wait_quarantined(app, started.run, what='the raising run quarantined')
        assert quarantine.reason is perennial.QuarantineReason.WORKFLOW_CODE_RAISED, quarantine

        # The first fire takes the one place and stands at its gate; the later fires are refused.
        async def two_refused() -> bool | None:
            refused = [e for e in await history_of(app, observed_blocked.SCHEDULE) if isinstance(e, perennial.FireRefused)]
            return True if sum(e.code is perennial.FireRefusalCode.RUN_LIMIT_FULL for e in refused) >= 2 else None

        await wait_until(two_refused, bound=STEP_BOUND, what='two fires refused at the full limit')
        paused = await app.schedules.pause(observed_blocked.SCHEDULE, reason='obs01: stop the fires')
        assert isinstance(paused, perennial.Applied), paused
        ledger.open_gate(url, observed_blocked.HELD_GATE)
        refused = sum(
            isinstance(entry, perennial.FireRefused) and entry.code is perennial.FireRefusalCode.RUN_LIMIT_FULL
            for entry in await history_of(app, observed_blocked.SCHEDULE)
        )

        async def both_counted() -> dict[str, list[tuple[dict[str, str], float]]] | None:
            parsed = await scrape(port)
            counted = (
                metric_total(parsed, 'perennial_workflow_quarantines_total') >= 1
                and metric_total(parsed, 'perennial_schedule_fires_refused_total', cause='RUN_LIMIT_FULL') >= refused
            )
            return parsed if counted else None

        metrics = await wait_until(both_counted, bound=STEP_BOUND, what='the quarantine and the refusals counted')
        # guarantee: E10p
        assert metric_total(metrics, 'perennial_workflow_quarantines_total', reason='WORKFLOW_CODE_RAISED') == 1, metrics.get('perennial_workflow_quarantines_total')
        # guarantee: E10p
        assert metric_total(
            metrics, 'perennial_schedule_fires_refused_total', schedule=observed_blocked.SCHEDULE, cause='RUN_LIMIT_FULL'
        ) == refused, (refused, metrics.get('perennial_schedule_fires_refused_total'))

        fed = await feed_since(app, 'obs01blocked', feed_start)
        refusals = [e for e in fed if isinstance(e, perennial.ScheduleFireRefusedEvent)]
        # guarantee: E11p
        assert [e.schedule for e in refusals if e.fire.code is perennial.FireRefusalCode.RUN_LIMIT_FULL] == [observed_blocked.SCHEDULE] * refused, (refused, refusals)
        held_back = [(e.run_id, e.reason) for e in fed if isinstance(e, perennial.WorkflowRunQuarantinedEvent)]
        # guarantee: E11p
        assert held_back == [(started.run.id, perennial.QuarantineReason.WORKFLOW_CODE_RAISED)], held_back

        cancelled = await app.cancel(started.run, running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS, reason='obs01 end')
        assert isinstance(cancelled, perennial.Applied), cancelled
