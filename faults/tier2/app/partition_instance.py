"""Tier 2 worker application for the partition and retention fault row.

The application adds daily and two-day retention classes, two code schedules that
fire across a UTC leaf boundary, and a graph whose child holds one attempt open.
The worker, reaper and scheduler services of the row run this module so every
process registers the same retention classes, tasks, workflow and schedules.
"""

from __future__ import annotations

import asyncio
import os
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path
from typing import Any, Final
from zoneinfo import ZoneInfo

import horsies

from faults.tier1.app import instance as tier1_instance
from faults.tier1.app.config import build_app_config

PARTITION_SCHEDULE_LATEST_NAME: Final = 'partition_clock_latest'
PARTITION_SCHEDULE_CATCH_UP_NAME: Final = 'partition_clock_catch_up'
PARTITION_SCHEDULE_LATEST_TASK: Final = 'partition_clock_latest_tick'
PARTITION_SCHEDULE_CATCH_UP_TASK: Final = 'partition_clock_catch_up_tick'
PARTITION_INTERVAL_S: Final = 10
PARTITION_SCHEDULE_CATCH_UP: Final = 100
PARTITION_SCHEDULE_CHECK_INTERVAL_S: Final = 1
PARTITION_HELD_GRAPH_NAME: Final = 'partition_held_graph'
PARTITION_GATE_TASK_NAME: Final = 'partition_gate_task'

_ONE_DAY_RETENTION: Final = horsies.Retention.days(1)
_TWO_DAY_RETENTION: Final = horsies.Retention.days(2)
_LONG_TIMEOUT: Final = timedelta(days=30)
_GATE_POLL_INTERVAL_S: Final = 0.05


@horsies.task(
    PARTITION_SCHEDULE_LATEST_TASK,
    execution=horsies.Execution.SHARED,
    timeout=timedelta(minutes=1),
    retention=_ONE_DAY_RETENTION,
)
async def partition_tick_latest(attempt: horsies.AsyncAttempt, payload: dict[str, Any]) -> horsies.TaskResult[str]:
    """Return the schedule label of one daily-leaf schedule fire."""
    _ = attempt
    return horsies.Ok(str(payload.get('label', PARTITION_SCHEDULE_LATEST_NAME)))


@horsies.task(
    PARTITION_SCHEDULE_CATCH_UP_TASK,
    execution=horsies.Execution.SHARED,
    timeout=timedelta(minutes=1),
    retention=_TWO_DAY_RETENTION,
)
async def partition_tick_catch_up(attempt: horsies.AsyncAttempt, payload: dict[str, Any]) -> horsies.TaskResult[str]:
    """Return the schedule label of one two-day-class schedule fire."""
    _ = attempt
    return horsies.Ok(str(payload.get('label', PARTITION_SCHEDULE_CATCH_UP_NAME)))


@horsies.task(
    PARTITION_GATE_TASK_NAME,
    execution=horsies.Execution.SHARED,
    timeout=_LONG_TIMEOUT,
    retention=_ONE_DAY_RETENTION,
)
async def partition_gate_task(attempt: horsies.AsyncAttempt, payload: dict[str, Any]) -> horsies.TaskResult[str]:
    """Hold the attempt open until the test writes the gate file under the shared directory."""
    _ = attempt
    shared = Path(os.environ.get('FAULT_SHARED_DIR', '/fault-shared'))
    gate_path = shared / str(payload['run_id']) / str(payload['gate'])
    while not gate_path.exists():
        await asyncio.sleep(_GATE_POLL_INTERVAL_S)
    return horsies.Ok(str(payload['label']))


@dataclass(frozen=True, slots=True)
class PartitionHeldInput:
    """Input of the graph with one child attempt held across partition boundaries."""

    run_id: str
    label: str
    gate: str


_PARTITION_HELD_CHECK_INPUT: Final = PartitionHeldInput(run_id='check', label='check', gate='')


@horsies.graph(
    PARTITION_HELD_GRAPH_NAME,
    version=1,
    execution=horsies.Execution.SHARED,
    deadline=_LONG_TIMEOUT,
    retention=_ONE_DAY_RETENTION,
    check_inputs=(_PARTITION_HELD_CHECK_INPUT,),
)
def partition_held_graph(g: horsies.GraphBuilder, value: PartitionHeldInput) -> horsies.GraphEnd[str]:
    """One graph node whose shared child stays open until the test opens its gate."""
    node = g.task(
        'held_child',
        partition_gate_task,
        {
            'run_id': value.run_id,
            'label': value.label,
            'gate': value.gate,
        },
    )
    return g.end(output=node, completes_when=horsies.AllOf(node))


def build_partition_definitions(*, with_schedules: bool = True) -> horsies.Definitions:
    """Tier 1 fault definitions plus the partition row's tasks, graph and two schedules."""
    base = tier1_instance.definitions
    pattern = horsies.SchedulePattern.interval(timedelta(seconds=PARTITION_INTERVAL_S))
    schedules = (
        horsies.Schedule(
            PARTITION_SCHEDULE_LATEST_NAME,
            partition_tick_latest,
            {'label': PARTITION_SCHEDULE_LATEST_NAME},
            pattern=pattern,
            timezone=ZoneInfo('UTC'),
            catch_up=1,
            retention=_ONE_DAY_RETENTION,
        ),
        horsies.Schedule(
            PARTITION_SCHEDULE_CATCH_UP_NAME,
            partition_tick_catch_up,
            {'label': PARTITION_SCHEDULE_CATCH_UP_NAME},
            pattern=pattern,
            timezone=ZoneInfo('UTC'),
            catch_up=PARTITION_SCHEDULE_CATCH_UP,
            retention=_TWO_DAY_RETENTION,
        ),
    )
    return horsies.Definitions(
        tasks=(
            *base._tasks,  # pyright: ignore[reportPrivateUsage] -- extend the shared tier 1 task list with this row's tasks
            partition_tick_latest,
            partition_tick_catch_up,
            partition_gate_task,
        ),
        workflows=(
            *base._workflows,  # pyright: ignore[reportPrivateUsage] -- extend the shared tier 1 workflow list with this row's graph
            partition_held_graph,
        ),
        schedules=horsies.ScheduleSet('fault-partitions', schedules) if with_schedules else None,
    )


def _create(
    *,
    worker: horsies.Worker | None = None,
    with_scheduler: bool = False,
) -> horsies.AsyncHorsies:
    cfg = build_app_config()
    scheduler = (
        horsies.Scheduler(check_interval=timedelta(seconds=PARTITION_SCHEDULE_CHECK_INTERVAL_S))
        if with_scheduler
        else None
    )
    created = horsies.AsyncHorsies.create(
        build_partition_definitions(with_schedules=worker is None or with_scheduler),
        database=cfg.database,
        worker=worker,
        telemetry=cfg.telemetry,
        scheduler=scheduler,
    )
    if not isinstance(created, horsies.Ok):
        raise RuntimeError(f'partition app create refused: {created.error}')
    return created.value


app = _create()
worker_app = _create(worker=build_app_config().worker)
reaper_app = _create(worker=build_app_config().reaper)
scheduler_app = _create(worker=build_app_config().worker, with_scheduler=True)
