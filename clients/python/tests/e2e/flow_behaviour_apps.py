# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Tasks, graphs, schedules and worker apps (`PERENNIAL_APP_LOCATOR` entry points) of the live workflow tests."""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass
from datetime import timedelta
from typing import Any
from zoneinfo import ZoneInfo

import perennial
from tests import environment
from tests.flow_support import FLOW_TASKS, FlowError, Num, Nums, ok_task, sum_task


@dataclass(frozen=True)
class Span:
    """The wall-clock seconds at which a body started and ended."""

    start: float
    end: float


@dataclass(frozen=True)
class Timeline:
    root: Span
    branches: tuple[Span, ...]


@dataclass(frozen=True)
class RootAndBranches:
    root: Span
    branches: tuple[Span, ...]


BRANCH_SECONDS = 0.6


async def _timed(seconds: float) -> Span:
    start = time.time()
    await asyncio.sleep(seconds)
    return Span(start=start, end=time.time())


@perennial.task(
    'live_shared_root',
    execution=perennial.Execution.SHARED,
    timeout=timedelta(seconds=20),
    cancel_grace=timedelta(seconds=1),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(7),
)
async def shared_root(attempt: perennial.AsyncAttempt, value: Num) -> perennial.TaskResult[Span, FlowError]:
    _ = attempt
    return perennial.Ok(await _timed(value.n / 1000))


@perennial.task(
    'live_shared_branch',
    execution=perennial.Execution.SHARED,
    timeout=timedelta(seconds=20),
    cancel_grace=timedelta(seconds=1),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(7),
)
async def shared_branch(attempt: perennial.AsyncAttempt, value: Num) -> perennial.TaskResult[Span, FlowError]:
    _ = attempt
    return perennial.Ok(await _timed(value.n / 1000))


@perennial.task(
    'live_shared_collect',
    execution=perennial.Execution.SHARED,
    timeout=timedelta(seconds=20),
    cancel_grace=timedelta(seconds=1),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(7),
)
async def shared_collect(attempt: perennial.AsyncAttempt, value: RootAndBranches) -> perennial.TaskResult[Timeline, FlowError]:
    _ = attempt
    return perennial.Ok(Timeline(root=value.root, branches=value.branches))


@perennial.task(
    'live_isolated_root',
    execution=perennial.Execution.ISOLATED,
    timeout=timedelta(seconds=20),
    cancel_grace=timedelta(seconds=1),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(7),
)
async def isolated_root(attempt: perennial.AsyncAttempt, value: Num) -> perennial.TaskResult[Span, FlowError]:
    _ = attempt
    return perennial.Ok(await _timed(value.n / 1000))


@perennial.task(
    'live_isolated_branch',
    execution=perennial.Execution.ISOLATED,
    timeout=timedelta(seconds=20),
    cancel_grace=timedelta(seconds=1),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(7),
)
async def isolated_branch(attempt: perennial.AsyncAttempt, value: Num) -> perennial.TaskResult[Span, FlowError]:
    _ = attempt
    return perennial.Ok(await _timed(value.n / 1000))


@perennial.task(
    'live_isolated_collect',
    execution=perennial.Execution.ISOLATED,
    timeout=timedelta(seconds=20),
    cancel_grace=timedelta(seconds=1),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(7),
)
async def isolated_collect(attempt: perennial.AsyncAttempt, value: RootAndBranches) -> perennial.TaskResult[Timeline, FlowError]:
    _ = attempt
    return perennial.Ok(Timeline(root=value.root, branches=value.branches))


@perennial.graph(
    'live_fan_out_shared',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=2)),
    retention=perennial.Retention.days(7),
    check_inputs=(Num(n=100),),
)
def fan_out_shared(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[Timeline]:
    root = g.task('root', shared_root, data)
    branches = [
        g.task(f'branch_{i}', shared_branch, Num(n=int(BRANCH_SECONDS * 1000)), waits_for=perennial.AllOf(root))
        for i in range(3)
    ]
    collect = g.task(
        'collect',
        shared_collect,
        RootAndBranches(root=root.value(), branches=perennial.values_of(branches)),
        waits_for=perennial.AllOf(root, *branches),
    )
    return g.end(output=collect, completes_when=perennial.AllOf(collect))


@perennial.graph(
    'live_fan_out_isolated',
    version=1,
    execution=perennial.Execution.ISOLATED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=2)),
    retention=perennial.Retention.days(7),
    check_inputs=(Num(n=100),),
)
def fan_out_isolated(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[Timeline]:
    root = g.task('root', isolated_root, data)
    branches = [
        g.task(f'branch_{i}', isolated_branch, Num(n=int(BRANCH_SECONDS * 1000)), waits_for=perennial.AllOf(root))
        for i in range(3)
    ]
    collect = g.task(
        'collect',
        isolated_collect,
        RootAndBranches(root=root.value(), branches=perennial.values_of(branches)),
        waits_for=perennial.AllOf(root, *branches),
    )
    return g.end(output=collect, completes_when=perennial.AllOf(collect))


@perennial.task(
    'live_slow_target',
    execution=perennial.Execution.SHARED,
    timeout=timedelta(seconds=20),
    cancel_grace=timedelta(seconds=1),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(7),
)
async def slow_target(attempt: perennial.AsyncAttempt, value: Num) -> perennial.TaskResult[int, FlowError]:
    _ = attempt
    return perennial.Ok(value.n)


UTC = ZoneInfo('UTC')

ARGS_SCHEDULE = perennial.Schedule(
    'live_args', sum_task, Nums(values=(1, 2, 3)),
    pattern=perennial.SchedulePattern.interval(timedelta(seconds=2)), timezone=UTC, catch_up=1,
)
PAUSED_SCHEDULE = perennial.Schedule(
    'live_paused', ok_task, Num(n=3),
    pattern=perennial.SchedulePattern.interval(timedelta(seconds=2)), timezone=UTC, catch_up=1,
)
SLOW_SCHEDULE = perennial.Schedule(
    'live_slow', slow_target, Num(n=1),
    pattern=perennial.SchedulePattern.interval(timedelta(hours=1)), timezone=UTC, catch_up=1,
)
CRON_SCHEDULE = perennial.Schedule(
    'live_cron', ok_task, Num(n=2),
    pattern=perennial.SchedulePattern.cron('* * * * *'), timezone=UTC, catch_up=1,
)

LIVE_DEFS = perennial.Definitions(
    tasks=(
        *FLOW_TASKS, shared_root, shared_branch, shared_collect, isolated_root, isolated_branch, isolated_collect,
        slow_target,
    ),
    workflows=(fan_out_shared, fan_out_isolated),
    schedules=perennial.ScheduleSet('test', (ARGS_SCHEDULE, PAUSED_SCHEDULE, SLOW_SCHEDULE, CRON_SCHEDULE)),
)

# A schedule whose target task no definition registers: `create` refuses the definitions.
UNREGISTERED_TARGET_DEFS = perennial.Definitions(
    tasks=(sum_task,),
    schedules=perennial.ScheduleSet('test', (
        perennial.Schedule(
            'live_unregistered', ok_task, Num(n=1),
            pattern=perennial.SchedulePattern.interval(timedelta(seconds=2)), timezone=UTC, catch_up=1,
        ),
    )),
)


def _build(
    name: str,
    *,
    definitions: perennial.Definitions = LIVE_DEFS,
    isolated: int = 1,
    shared_async: int = 1,
    with_scheduler: bool = False,
) -> perennial.AsyncPerennial:
    worker = perennial.Worker(
        name,
        shared_async=perennial.SharedAsyncProcesses(count=shared_async, seats_per_process=4, max_drain_time=timedelta(seconds=5))
        if shared_async
        else None,
        isolated=perennial.IsolatedProcesses(count=isolated),
        workflows=perennial.WorkflowPolicy(wake_up_crash_limit=2),
        shutdown_wait_limit=timedelta(seconds=10),
    )
    created = perennial.AsyncPerennial.create(
        definitions,
        database=perennial.Database(url=environment.app_database_url()),
        worker=worker,
        scheduler=perennial.Scheduler(check_interval=timedelta(seconds=1)) if with_scheduler else None,
    )
    assert isinstance(created, perennial.Ok), created
    return created.value


def __getattr__(name: str) -> Any:
    match name:
        case 'flow_parallel_app':
            return _build('fl-parallel', isolated=1, shared_async=1)
        case 'flow_one_process_app':
            return _build('fl-one', isolated=1, shared_async=0)
        case 'flow_scheduler_app':
            return _build('fl-sched', isolated=1, shared_async=1, with_scheduler=True)
        case 'flow_unregistered_target_app':
            return _build('fl-bad', definitions=UNREGISTERED_TARGET_DEFS, isolated=1, shared_async=1, with_scheduler=True)
        case _:
            raise AttributeError(name)
