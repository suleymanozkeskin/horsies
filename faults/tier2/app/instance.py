"""Tier 2 worker applications on the redesigned API.

The Tier 2 workers run the Tier 1 fault tasks plus the L19 code schedules. Every worker
of the app declares the same code schedules, so a worker of the same app never removes
the schedules that another worker of the app registered. Only ``scheduler_app`` enables
the in-process scheduler.
"""

from __future__ import annotations

import os
import time
from datetime import timedelta
from typing import Any, Final
from zoneinfo import ZoneInfo

import horsies

from faults.tier1.app import instance as tier1_instance
from faults.tier1.app.config import build_app_config
from faults.tier2.harness.faketime import L19_SCHEDULE_INTERVAL_S

L19_SCHEDULE_LATEST_NAME: Final = 'l19_clock_latest'
L19_SCHEDULE_CATCHUP_NAME: Final = 'l19_clock_catchup'
L19_SCHEDULE_LATEST_TASK: Final = 'fault_l9_echo_9a'
L19_SCHEDULE_CATCHUP_TASK: Final = 'fault_l9_echo_9b'
L19_SCHEDULE_CHECK_INTERVAL_S: Final = 1
L19_SCHEDULE_MAX_CATCHUP_RUNS: Final = 20


def build_l19_schedules() -> tuple[horsies.Schedule, ...]:
    """The two L19 interval schedules, targeting the Tier 1 echo tasks."""
    task_latest = tier1_instance.fault_l9_echo_9a
    task_catchup = tier1_instance.fault_l9_echo_9b
    return (
        horsies.Schedule(
            L19_SCHEDULE_LATEST_NAME,
            task_latest,
            {'label': L19_SCHEDULE_LATEST_NAME},
            pattern=horsies.SchedulePattern.interval(timedelta(seconds=L19_SCHEDULE_INTERVAL_S)),
            timezone=ZoneInfo('UTC'),
            catch_up=1,
        ),
        horsies.Schedule(
            L19_SCHEDULE_CATCHUP_NAME,
            task_catchup,
            {'label': L19_SCHEDULE_CATCHUP_NAME},
            pattern=horsies.SchedulePattern.interval(timedelta(seconds=L19_SCHEDULE_INTERVAL_S)),
            timezone=ZoneInfo('UTC'),
            catch_up=L19_SCHEDULE_MAX_CATCHUP_RUNS,
        ),
    )


@horsies.task(
    'l46_marker',
    execution=horsies.Execution.SHARED,
    timeout=timedelta(seconds=30),
)
async def l46_marker(attempt: horsies.AsyncAttempt, payload: dict[str, Any]) -> horsies.TaskResult[str]:
    _ = attempt
    """Append one body-run line to the shared fault directory, then return the label."""
    from pathlib import Path

    shared = Path(os.environ.get('FAULT_SHARED_DIR', '/fault-shared'))
    run_dir = shared / str(payload['run_id'])
    run_dir.mkdir(parents=True, exist_ok=True)
    path = run_dir / 'l46_body_runs.log'
    with path.open('a', encoding='utf-8') as fh:
        fh.write(f"{os.getpid()} {payload['label']}\n")
    return horsies.Ok(str(payload['label']))


@horsies.task(
    'l8_retryable_echo',
    execution=horsies.Execution.ISOLATED,
    timeout=timedelta(seconds=30),
    retry=horsies.Retry.fixed(
        max_attempts=2,
        delay=timedelta(seconds=1),
        on=(
            horsies.BuiltInCode.ATTEMPT_CRASHED_ITS_CHILD_PROCESS,
            horsies.BuiltInCode.ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS,
            horsies.BuiltInCode.ATTEMPT_LOST_WHEN_REUSED_CHILD_PROCESS_DIED,
            horsies.BuiltInCode.ATTEMPT_LOST_WITH_WORKER,
            horsies.BuiltInCode.ATTEMPT_LOST_AT_WORKER_SHUTDOWN,
            horsies.BuiltInCode.ATTEMPT_LOST_SEAT_LEASE_EXPIRED,
            horsies.BuiltInCode.ATTEMPT_LOST_SEAT_DEFECT,
            horsies.BuiltInCode.NEIGHBOUR_BLOCKED_LOOP,
            horsies.BuiltInCode.NEIGHBOUR_STUCK,
        ),
    ),
)
def l8_retryable_echo(attempt: horsies.Attempt, payload: dict[str, Any]) -> horsies.TaskResult[str]:
    """Fail attempt 1 with a child-process crash; attempt 2 returns the label."""
    if attempt.number == 1:
        os._exit(1)
    return horsies.Ok(str(payload['label']))


@horsies.task(
    'l8_hold_echo',
    execution=horsies.Execution.ISOLATED,
    timeout=timedelta(seconds=30),
)
def l8_hold_echo(attempt: horsies.Attempt, payload: dict[str, Any]) -> horsies.TaskResult[str]:
    """Hold an isolated seat across the claim lease; use a monotonic wait because libfaketime breaks sleep."""
    _ = attempt
    end = time.monotonic() + float(payload.get('seconds', 7.0))
    while time.monotonic() < end:
        pass
    return horsies.Ok(str(payload['label']))


def build_definitions() -> horsies.Definitions:
    """Tier 1 fault definitions with the L19 schedules added."""
    base = tier1_instance.definitions
    return horsies.Definitions(
        tasks=(*base._tasks, l46_marker, l8_retryable_echo, l8_hold_echo),  # pyright: ignore[reportPrivateUsage]
        workflows=base._workflows,  # pyright: ignore[reportPrivateUsage]
        schedules=build_l19_schedules(),
        default_retention=base._default_retention,  # pyright: ignore[reportPrivateUsage]
    )


def _create(
    *,
    worker: horsies.Worker | None = None,
    with_scheduler: bool = False,
) -> horsies.AsyncHorsies:
    cfg = build_app_config()
    scheduler = (
        horsies.Scheduler(check_interval=timedelta(seconds=L19_SCHEDULE_CHECK_INTERVAL_S))
        if with_scheduler
        else None
    )
    created = horsies.AsyncHorsies.create(
        build_definitions(),
        database=cfg.database,
        worker=worker,
        telemetry=cfg.telemetry,
        scheduler=scheduler,
    )
    if not isinstance(created, horsies.Ok):
        raise RuntimeError(f'tier2 app create refused: {created.error}')
    return created.value


app = _create()
worker_app = _create(worker=build_app_config().worker)
reaper_app = _create(worker=build_app_config().reaper)
scheduler_app = _create(worker=build_app_config().worker, with_scheduler=True)
