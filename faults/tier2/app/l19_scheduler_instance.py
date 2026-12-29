"""Worker application for Tier 2 Fault Row L19 (``schedule-slot-once/clock``).

Defines two distinct 5-second interval schedules that target the L19 echo tasks. The
redesigned worker owns the scheduler: starting this app as ``worker-l19`` both registers
the code schedules and fires them on the database clock.
"""

from __future__ import annotations

from datetime import timedelta
from typing import Final
from zoneinfo import ZoneInfo

import perennial

from faults.tier1.app import instance
from faults.tier1.app.config import build_app_config
from faults.tier2.harness.faketime import L19_SCHEDULE_INTERVAL_S

L19_SCHEDULE_LATEST_NAME: Final = 'l19_clock_latest'
L19_SCHEDULE_CATCHUP_NAME: Final = 'l19_clock_catchup'
L19_SCHEDULE_LATEST_TASK: Final = 'fault_l9_echo_9a'
L19_SCHEDULE_CATCHUP_TASK: Final = 'fault_l9_echo_9b'
L19_SCHEDULE_CHECK_INTERVAL_S: Final = 1
L19_SCHEDULE_MAX_CATCHUP_RUNS: Final = 20


def build_l19_definitions() -> perennial.Definitions:
    """Definitions with the two echo tasks and their two code schedules."""
    task_latest = instance.fault_l9_echo_9a
    task_catchup = instance.fault_l9_echo_9b
    schedules = (
        perennial.Schedule(
            L19_SCHEDULE_LATEST_NAME,
            task_latest,
            {'label': L19_SCHEDULE_LATEST_NAME},
            pattern=perennial.SchedulePattern.interval(timedelta(seconds=L19_SCHEDULE_INTERVAL_S)),
            timezone=ZoneInfo('UTC'),
            catch_up=1,
        ),
        perennial.Schedule(
            L19_SCHEDULE_CATCHUP_NAME,
            task_catchup,
            {'label': L19_SCHEDULE_CATCHUP_NAME},
            pattern=perennial.SchedulePattern.interval(timedelta(seconds=L19_SCHEDULE_INTERVAL_S)),
            timezone=ZoneInfo('UTC'),
            catch_up=L19_SCHEDULE_MAX_CATCHUP_RUNS,
        ),
    )
    return perennial.Definitions(tasks=(task_latest, task_catchup), schedules=perennial.ScheduleSet('test', schedules))


def build_l19_scheduler_app() -> perennial.AsyncPerennial:
    """Build the redesigned worker app that carries the two L19 recurring schedules."""
    cfg = build_app_config()
    created = perennial.AsyncPerennial.create(
        build_l19_definitions(),
        database=cfg.database,
        worker=cfg.worker,
        telemetry=cfg.telemetry,
        scheduler=perennial.Scheduler(check_interval=timedelta(seconds=L19_SCHEDULE_CHECK_INTERVAL_S)),
    )
    if not isinstance(created, perennial.Ok):
        raise RuntimeError(f'l19 scheduler app create refused: {created.error}')
    return created.value


app = build_l19_scheduler_app()
