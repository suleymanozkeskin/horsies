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

import horsies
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


def fire_key(origin: horsies.Origin) -> str:
    match origin:
        case horsies.ScheduledFire(fire_time=fire_time):
            return fire_time.isoformat()
        case other:
            raise AssertionError(f'scheduled task saw unexpected origin {other}')


@dataclass(frozen=True)
class Program:
    definitions: horsies.Definitions
    atomic_task: horsies.Task[Label, Done, Never]
    daily_task: horsies.Task[Label, Done, Never]
    atomic_definitions: horsies.Definitions
    daily_definitions: horsies.Definitions


@functools.cache
def program() -> Program:
    execution = horsies.Execution.SHARED

    @horsies.task('sch02_fire_atomic_task', execution=execution, timeout=BODY_TIMEOUT)
    async def atomic_task(attempt: horsies.AsyncAttempt, value: Label) -> horsies.TaskResult[Done]:
        key = fire_key(attempt.root_origin)
        await ledger.record_start_async('atomic_tick', key, facts_of(attempt))
        await ledger.apply_effect_async('atomic_tick', key, facts_of(attempt))
        return horsies.Ok(Done(label=value.label))

    @horsies.task('sch02_fire_daily_task', execution=execution, timeout=BODY_TIMEOUT)
    async def daily_task(attempt: horsies.AsyncAttempt, value: Label) -> horsies.TaskResult[Done]:
        key = fire_key(attempt.root_origin)
        await ledger.record_start_async('daily_tick', key, facts_of(attempt))
        await ledger.apply_effect_async('daily_tick', key, facts_of(attempt))
        return horsies.Ok(Done(label=value.label))

    atomic_schedule = horsies.Schedule(
        'atomic_tick',
        atomic_task,
        Label(label='atomic'),
        pattern=horsies.SchedulePattern.interval(ATOMIC_EVERY),
        timezone=UTC,
        catch_up=2,
    )
    daily_schedule = horsies.Schedule(
        'daily_tick',
        daily_task,
        Label(label='daily'),
        pattern=horsies.SchedulePattern.interval(DAILY_EVERY),
        timezone=UTC,
        catch_up=1,
    )
    atomic_definitions = horsies.Definitions(tasks=(atomic_task,), schedules=horsies.ScheduleSet('test', (atomic_schedule,)))
    daily_definitions = horsies.Definitions(tasks=(daily_task,), schedules=horsies.ScheduleSet('test', (daily_schedule,)))
    definitions = horsies.Definitions(
        tasks=(atomic_task, daily_task), schedules=horsies.ScheduleSet('test', (atomic_schedule, daily_schedule))
    )
    return Program(
        definitions=definitions,
        atomic_task=atomic_task,
        daily_task=daily_task,
        atomic_definitions=atomic_definitions,
        daily_definitions=daily_definitions,
    )


def _app_atomic() -> horsies.AsyncHorsies:
    worker = mixed_worker('sch02-fire-atomic', isolated=1, shared_seats=4)
    return worker_app_with_scheduler(program().atomic_definitions, worker)


def _app_daily() -> horsies.AsyncHorsies:
    worker = mixed_worker('sch02-fire-daily', isolated=1, shared_seats=4)
    return worker_app_with_scheduler(program().daily_definitions, worker)


def __getattr__(name: str) -> horsies.AsyncHorsies:
    if name == 'app_atomic':
        return _app_atomic()
    if name == 'app_daily':
        return _app_daily()
    raise AttributeError(name)
