"""Scenario SCH-03: the schedule sets of two services on one database, and a worker that lists schedules and has no
scheduler.

Every build has the task `sch03_tick` and the same worker. The builds differ in their schedule set, and in the option
`scheduler=`: every build has it, other than `app_billing_no_scheduler` and `app_no_set`.

- `app_billing`: the set `billing` with `sch03_invoices`.
- `app_billing_no_scheduler`: the set of `app_billing`.
- `app_reports`: the set `reports` with `sch03_weekly`.
- `app_no_set`: no set.
- `app_billing_empty`: the set `billing` with no schedule.
- `app_reports_takes_invoices`: the set `reports` with `sch03_weekly` and with `sch03_invoices`, a name of `billing`.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta
from typing import Final
from zoneinfo import ZoneInfo

import perennial
from tests.e2e.scenarios.helpers_g import worker_app_with_scheduler
from tests.e2e.scenarios.programs.common import BODY_TIMEOUT, mixed_worker, worker_app

EVERY: Final = timedelta(seconds=1)
"""The interval of both schedules: the shortest one that a schedule takes."""

BILLING_SET: Final = 'billing'
REPORTS_SET: Final = 'reports'
INVOICES: Final = 'sch03_invoices'
WEEKLY: Final = 'sch03_weekly'


@dataclass(frozen=True)
class Tick:
    label: str


@perennial.task('sch03_tick', execution=perennial.Execution.SHARED, timeout=BODY_TIMEOUT)
async def tick(attempt: perennial.AsyncAttempt, value: Tick) -> perennial.TaskResult[str]:
    _ = attempt
    return perennial.Ok(value.label)


def _schedule(name: str) -> perennial.Schedule:
    return perennial.Schedule(
        name, tick, Tick(label=name), pattern=perennial.SchedulePattern.interval(EVERY), timezone=ZoneInfo('UTC'), catch_up=1
    )


def _of_set(name: str, *schedules: str) -> perennial.Definitions:
    listed = tuple(_schedule(schedule) for schedule in schedules)
    return perennial.Definitions(tasks=(tick,), schedules=perennial.ScheduleSet(name, listed))


def no_set() -> perennial.Definitions:
    return perennial.Definitions(tasks=(tick,))


def __getattr__(name: str) -> perennial.AsyncPerennial:
    worker = mixed_worker('sch03-worker', isolated=1, shared_seats=2)
    match name:
        case 'app_billing_no_scheduler':
            return worker_app(_of_set(BILLING_SET, INVOICES), worker)
        case 'app_no_set':
            return worker_app(no_set(), worker)
        case 'app_billing':
            definitions = _of_set(BILLING_SET, INVOICES)
        case 'app_reports':
            definitions = _of_set(REPORTS_SET, WEEKLY)
        case 'app_billing_empty':
            definitions = _of_set(BILLING_SET)
        case 'app_reports_takes_invoices':
            definitions = _of_set(REPORTS_SET, WEEKLY, INVOICES)
        case _:
            raise AttributeError(name)
    return worker_app_with_scheduler(definitions, worker)
