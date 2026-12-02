"""Scheduler application for Tier 2 Fault Row L19 (``schedule-slot-once/clock``).

Configures two distinct 5-second interval schedules pointing at existing worker tasks
(``fault_l9_echo_9a`` for latest-only and ``fault_l9_echo_9b`` for catch-up) so every scheduled
task row in ``horsies_tasks`` / ``horsies_task_history`` is unambiguously attributable to its
schedule even if a defect wrote a non-deterministic task ID.
"""

from __future__ import annotations

from datetime import timedelta
from typing import Final

from horsies import (
    Horsies,
    IntervalSchedule,
    Ok,
    Result,
    ScheduleConfig,
    TaskError,
    TaskSchedule,
)

from faults.tier1.app.config import build_app_config
from faults.tier2.harness.faketime import L19_SCHEDULE_INTERVAL_S

L19_SCHEDULE_LATEST_NAME: Final = 'l19_clock_latest'
L19_SCHEDULE_CATCHUP_NAME: Final = 'l19_clock_catchup'
L19_SCHEDULE_LATEST_TASK: Final = 'fault_l9_echo_9a'
L19_SCHEDULE_CATCHUP_TASK: Final = 'fault_l9_echo_9b'
L19_SCHEDULE_CHECK_INTERVAL_S: Final = 1
L19_SCHEDULE_MAX_CATCHUP_RUNS: Final = 20


def build_l19_scheduler_app() -> Horsies:
    """Build the ``Horsies`` app carrying the two L19 recurring schedules."""
    base = build_app_config()
    schedule_cfg = ScheduleConfig(
        enabled=True,
        check_interval_seconds=L19_SCHEDULE_CHECK_INTERVAL_S,
        schedules=[
            TaskSchedule(
                name=L19_SCHEDULE_LATEST_NAME,
                task_name=L19_SCHEDULE_LATEST_TASK,
                pattern=IntervalSchedule(every=timedelta(seconds=L19_SCHEDULE_INTERVAL_S)),
                kwargs={'label': L19_SCHEDULE_LATEST_NAME},
                catch_up_missed=False,
            ),
            TaskSchedule(
                name=L19_SCHEDULE_CATCHUP_NAME,
                task_name=L19_SCHEDULE_CATCHUP_TASK,
                pattern=IntervalSchedule(every=timedelta(seconds=L19_SCHEDULE_INTERVAL_S)),
                kwargs={'label': L19_SCHEDULE_CATCHUP_NAME},
                catch_up_missed=True,
                max_catch_up_runs=L19_SCHEDULE_MAX_CATCHUP_RUNS,
            ),
        ],
    )
    cfg = base.model_copy(update={'schedule': schedule_cfg})
    sched_app = Horsies(cfg)

    @sched_app.task(name=L19_SCHEDULE_LATEST_TASK)
    def _l19_latest_task(*, label: str) -> Result[str, TaskError]:
        return Ok(label)

    @sched_app.task(name=L19_SCHEDULE_CATCHUP_TASK)
    def _l19_catchup_task(*, label: str) -> Result[str, TaskError]:
        return Ok(label)

    return sched_app


app = build_l19_scheduler_app()
