"""Scenario SCH-02: fire atomicity and database-clock due detection.

Programs:
- `app_atomic`: interval schedule `atomic_tick` (2 s) targeting `atomic_task`.
- `app_daily`: interval schedule `daily_tick` (1 day) targeting `daily_task`.
"""

from __future__ import annotations

import functools
from dataclasses import dataclass
from datetime import timedelta
from typing import Final, Never
from zoneinfo import ZoneInfo

import perennial
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.helpers_g import worker_app_with_scheduler
from tests.e2e.scenarios.programs.common import BODY_TIMEOUT, facts_of, mixed_worker

UTC: Final = ZoneInfo('UTC')
ATOMIC_EVERY: Final = timedelta(seconds=2)
DAILY_EVERY: Final = timedelta(days=1)


@dataclass(frozen=True)
class Label:
    label: str


@dataclass(frozen=True)
class Done:
    label: str


def fire_key(origin: perennial.Origin) -> str:
    match origin:
        case perennial.ScheduledFire(fire_time=fire_time):
            return fire_time.isoformat()
        case other:
            raise AssertionError(f'scheduled task saw unexpected origin {other}')


@dataclass(frozen=True)
class Program:
    definitions: perennial.Definitions
    atomic_task: perennial.Task[Label, Done, Never]
    daily_task: perennial.Task[Label, Done, Never]
    atomic_definitions: perennial.Definitions
    daily_definitions: perennial.Definitions


@functools.cache
def program() -> Program:
    execution = perennial.Execution.SHARED

    @perennial.task('sch02_fire_atomic_task', execution=execution, timeout=BODY_TIMEOUT)
    async def atomic_task(attempt: perennial.AsyncAttempt, value: Label) -> perennial.TaskResult[Done]:
        key = fire_key(attempt.root_origin)
        await ledger.record_start_async('atomic_tick', key, facts_of(attempt))
        await ledger.apply_effect_async('atomic_tick', key, facts_of(attempt))
        return perennial.Ok(Done(label=value.label))

    @perennial.task('sch02_fire_daily_task', execution=execution, timeout=BODY_TIMEOUT)
    async def daily_task(attempt: perennial.AsyncAttempt, value: Label) -> perennial.TaskResult[Done]:
        key = fire_key(attempt.root_origin)
        await ledger.record_start_async('daily_tick', key, facts_of(attempt))
        await ledger.apply_effect_async('daily_tick', key, facts_of(attempt))
        return perennial.Ok(Done(label=value.label))

    atomic_schedule = perennial.Schedule(
        'atomic_tick',
        atomic_task,
        Label(label='atomic'),
        pattern=perennial.SchedulePattern.interval(ATOMIC_EVERY),
        timezone=UTC,
        catch_up=2,
    )
    daily_schedule = perennial.Schedule(
        'daily_tick',
        daily_task,
        Label(label='daily'),
        pattern=perennial.SchedulePattern.interval(DAILY_EVERY),
        timezone=UTC,
        catch_up=1,
    )
    atomic_definitions = perennial.Definitions(tasks=(atomic_task,), schedules=perennial.ScheduleSet('test', (atomic_schedule,)))
    daily_definitions = perennial.Definitions(tasks=(daily_task,), schedules=perennial.ScheduleSet('test', (daily_schedule,)))
    definitions = perennial.Definitions(
        tasks=(atomic_task, daily_task), schedules=perennial.ScheduleSet('test', (atomic_schedule, daily_schedule))
    )
    return Program(
        definitions=definitions,
        atomic_task=atomic_task,
        daily_task=daily_task,
        atomic_definitions=atomic_definitions,
        daily_definitions=daily_definitions,
    )


def _app_atomic() -> perennial.AsyncPerennial:
    worker = mixed_worker('sch02-fire-atomic', isolated=1, shared_seats=4)
    return worker_app_with_scheduler(program().atomic_definitions, worker)


def _app_daily() -> perennial.AsyncPerennial:
    worker = mixed_worker('sch02-fire-daily', isolated=1, shared_seats=4)
    return worker_app_with_scheduler(program().daily_definitions, worker)


def __getattr__(name: str) -> perennial.AsyncPerennial:
    if name == 'app_atomic':
        return _app_atomic()
    if name == 'app_daily':
        return _app_daily()
    raise AttributeError(name)
