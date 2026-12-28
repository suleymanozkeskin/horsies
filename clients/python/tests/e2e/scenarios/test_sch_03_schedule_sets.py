"""Scenario SCH-03 (schedules): two services with two schedule sets on one database, and a worker that lists schedules
and has no `scheduler=`."""

from __future__ import annotations

import asyncio
import os
import subprocess
import sys
from datetime import timedelta
from typing import Final

import psycopg
import pytest

import perennial
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import PYTHON_ROOT, exit_code_of_start, open_app, serving_worker_id, wait_until, when_range_open
from tests.e2e.scenarios.helpers_a import STEP_BOUND
from tests.e2e.scenarios.helpers_g import fires_of, history_of, pass_database_time, wait_fires
from tests.e2e.scenarios.programs.schedule_sets import (
    BILLING_SET,
    EVERY,
    INVOICES,
    REPORTS_SET,
    WEEKLY,
    Tick,
    no_set,
    tick,
)

PROGRAM: Final = 'tests.e2e.scenarios.programs.schedule_sets'
DEPLOYMENT_PROBLEM_EXIT_CODE: Final = 3
EXIT_OK: Final = 0
EXIT_FINDINGS: Final = 7
CHECK_BOUND: Final = timedelta(seconds=60)
FINDING_LINE: Final = (
    '[FINDING] WORKER_HAS_NO_SCHEDULER (worker profile sch03-worker): the schedule set billing lists 1 schedule(s), and '
    'the app has no scheduler: they do not fire on this worker'
)
QUIET_SPAN: Final = 5 * EVERY + timedelta(seconds=1)
"""Five fire times and one more second: a scheduler that checks each second fires in this time."""

BILLING_ROW: Final = (BILLING_SET, INVOICES)
REPORTS_ROW: Final = (REPORTS_SET, WEEKLY)


def _stored_schedules(url: str) -> list[tuple[str, str]]:
    """The set and the name of each stored code schedule."""
    with psycopg.connect(url, autocommit=True) as connection:
        rows = connection.execute(
            'SELECT d.schedule_set, n.name FROM perennial.perennial_schedule_definitions d '
            'JOIN perennial.perennial_schedule_names n USING (schedule_name_id) ORDER BY 1, 2'
        ).fetchall()
    return [(str(schedule_set), str(name)) for schedule_set, name in rows]


async def _wait_stored(url: str, expected: list[tuple[str, str]]) -> None:
    async def read() -> bool | None:
        return True if _stored_schedules(url) == expected else None

    await wait_until(read, bound=STEP_BOUND, what=f'the stored schedules {expected}')


async def _run_check(url: str, locator: str) -> subprocess.CompletedProcess[str]:
    """`perennial check <locator>` as a process."""
    return await asyncio.to_thread(
        subprocess.run,
        [sys.executable, '-m', 'perennial.core.cli', 'check', locator],
        env=os.environ | {'DATABASE_URL': url, 'PYTHONPATH': str(PYTHON_ROOT), 'PYTHONDONTWRITEBYTECODE': '1'},
        cwd=str(PYTHON_ROOT),
        capture_output=True,
        text=True,
        timeout=CHECK_BOUND.total_seconds(),
        check=False,
    )


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_sch_03_a_service_changes_only_the_schedules_of_its_own_set(scenario: Scenario) -> None:
    url, workers = scenario.url, scenario.workers
    async with open_app(no_set(), url) as app:
        # Two services start one after the other. The second one keeps the schedule of the first one.
        billing = workers.start(f'{PROGRAM}:app_billing', name='billing')
        await serving_worker_id(app, billing.pid)
        assert _stored_schedules(url) == [BILLING_ROW]
        reports = workers.start(f'{PROGRAM}:app_reports', name='reports')
        await serving_worker_id(app, reports.pid)
        assert _stored_schedules(url) == [BILLING_ROW, REPORTS_ROW]
        await wait_fires(app, WEEKLY, 1)

        # An old build of the first service starts late, writes its own list and stops. The list of the live worker of
        # the set comes back with no restart, although the worker of the other service is newer.
        old_billing = workers.start(f'{PROGRAM}:app_billing_empty', name='old-billing')
        await serving_worker_id(app, old_billing.pid)
        assert _stored_schedules(url) == [REPORTS_ROW]
        assert old_billing.terminate() == 0, old_billing.log_tail()
        await _wait_stored(url, [BILLING_ROW, REPORTS_ROW])
        await wait_fires(app, INVOICES, len(await fires_of(app, INVOICES)) + 1)

        # The schedule of the first service still fires when only the worker of the second one runs.
        assert billing.terminate() == 0, billing.log_tail()
        fired = len(await fires_of(app, INVOICES))
        await wait_fires(app, INVOICES, fired + 1)

        # A set that lists a name of the other set: the worker does not start, and writes nothing.
        refused = workers.start(f'{PROGRAM}:app_reports_takes_invoices', name='takes-invoices')
        assert await exit_code_of_start(refused) == DEPLOYMENT_PROBLEM_EXIT_CODE, refused.log_tail()
        lines = refused.log_tail().splitlines()
        assert any(line.startswith('worker refused (SCHEDULE_NAME_OWNED_BY_OTHER_SET)') for line in lines), lines
        assert _stored_schedules(url) == [BILLING_ROW, REPORTS_ROW]

        # Definitions with no set delete nothing.
        without_set = workers.start(f'{PROGRAM}:app_no_set', name='no-set')
        await serving_worker_id(app, without_set.pid)
        assert _stored_schedules(url) == [BILLING_ROW, REPORTS_ROW]
        assert without_set.terminate() == 0, without_set.log_tail()

        # The empty set removes the schedules of its own name only.
        emptied = workers.start(f'{PROGRAM}:app_billing_empty', name='billing-empty')
        await serving_worker_id(app, emptied.pid)
        assert _stored_schedules(url) == [REPORTS_ROW]
        removed = await app.schedules.state(INVOICES)
        assert isinstance(removed, perennial.NotRead), removed
        assert isinstance(removed.reason, perennial.ScheduleWasRemoved), removed
        fired = len(await fires_of(app, WEEKLY))
        await wait_fires(app, WEEKLY, fired + 1)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_sch_03_a_worker_that_lists_schedules_and_has_no_scheduler_is_a_finding_and_fires_none(
    scenario: Scenario,
) -> None:
    url, workers = scenario.url, scenario.workers
    checked = await _run_check(url, f'{PROGRAM}:app_billing_no_scheduler')
    assert checked.returncode == EXIT_FINDINGS, checked.stderr
    assert [line for line in checked.stderr.splitlines() if line.startswith('[')] == [FINDING_LINE]
    with_scheduler = await _run_check(url, f'{PROGRAM}:app_billing')
    assert (with_scheduler.returncode, with_scheduler.stderr) == (EXIT_OK, '')

    async with open_app(no_set(), url) as app:
        # The worker starts, stores its schedule and serves tasks. It names the finding one time, and no child does.
        no_scheduler = workers.start(f'{PROGRAM}:app_billing_no_scheduler', name='no-scheduler')
        await serving_worker_id(app, no_scheduler.pid)
        assert _stored_schedules(url) == [BILLING_ROW]
        sent = await when_range_open(lambda: app.send(tick, Tick(label='sent')))
        assert isinstance(sent, perennial.Sent), sent
        assert await app.wait(sent.run, max_wait=STEP_BOUND) == perennial.Completed('sent')
        assert no_scheduler.log_tail().count(FINDING_LINE) == 1, no_scheduler.log_tail()

        # The schedule is due each second, and nothing fires it.
        await pass_database_time(app, QUIET_SPAN, 'the time of five fires passes')
        assert await history_of(app, INVOICES) == []

        # Another worker of the same definitions has a scheduler, and fires it.
        billing = workers.start(f'{PROGRAM}:app_billing', name='billing')
        await serving_worker_id(app, billing.pid)
        await wait_fires(app, INVOICES, 1)
        assert 'WORKER_HAS_NO_SCHEDULER' not in billing.log_tail(), billing.log_tail()
