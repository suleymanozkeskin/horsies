# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Tasks, graphs, schedules and worker apps (`HORSIES_APP_LOCATOR` entry points) of the live workflow tests."""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass
from datetime import timedelta
from typing import Any
from zoneinfo import ZoneInfo

import horsies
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


@horsies.task(
    'live_shared_root',
    execution=horsies.Execution.SHARED,
    timeout=timedelta(seconds=20),
    cancel_grace=timedelta(seconds=1),
    retry=horsies.Retry.none(),
    retention=horsies.Retention.days(7),
)
async def shared_root(attempt: horsies.AsyncAttempt, value: Num) -> horsies.TaskResult[Span, FlowError]:
    _ = attempt
    return horsies.Ok(await _timed(value.n / 1000))


@horsies.task(
    'live_shared_branch',
    execution=horsies.Execution.SHARED,
    timeout=timedelta(seconds=20),
    cancel_grace=timedelta(seconds=1),
    retry=horsies.Retry.none(),
    retention=horsies.Retention.days(7),
)
async def shared_branch(attempt: horsies.AsyncAttempt, value: Num) -> horsies.TaskResult[Span, FlowError]:
    _ = attempt
    return horsies.Ok(await _timed(value.n / 1000))


@horsies.task(
    'live_shared_collect',
    execution=horsies.Execution.SHARED,
    timeout=timedelta(seconds=20),
    cancel_grace=timedelta(seconds=1),
    retry=horsies.Retry.none(),
    retention=horsies.Retention.days(7),
)
async def shared_collect(attempt: horsies.AsyncAttempt, value: RootAndBranches) -> horsies.TaskResult[Timeline, FlowError]:
    _ = attempt
    return horsies.Ok(Timeline(root=value.root, branches=value.branches))


@horsies.task(
    'live_isolated_root',
    execution=horsies.Execution.ISOLATED,
    timeout=timedelta(seconds=20),
    cancel_grace=timedelta(seconds=1),
    retry=horsies.Retry.none(),
    retention=horsies.Retention.days(7),
)
async def isolated_root(attempt: horsies.AsyncAttempt, value: Num) -> horsies.TaskResult[Span, FlowError]:
    _ = attempt
    return horsies.Ok(await _timed(value.n / 1000))


@horsies.task(
    'live_isolated_branch',
    execution=horsies.Execution.ISOLATED,
    timeout=timedelta(seconds=20),
    cancel_grace=timedelta(seconds=1),
    retry=horsies.Retry.none(),
    retention=horsies.Retention.days(7),
)
async def isolated_branch(attempt: horsies.AsyncAttempt, value: Num) -> horsies.TaskResult[Span, FlowError]:
    _ = attempt
    return horsies.Ok(await _timed(value.n / 1000))


@horsies.task(
    'live_isolated_collect',
    execution=horsies.Execution.ISOLATED,
    timeout=timedelta(seconds=20),
    cancel_grace=timedelta(seconds=1),
    retry=horsies.Retry.none(),
    retention=horsies.Retention.days(7),
)
async def isolated_collect(attempt: horsies.AsyncAttempt, value: RootAndBranches) -> horsies.TaskResult[Timeline, FlowError]:
    _ = attempt
    return horsies.Ok(Timeline(root=value.root, branches=value.branches))


@horsies.graph(
    'live_fan_out_shared',
    version=1,
    execution=horsies.Execution.SHARED,
    deadline=timedelta(minutes=2),
    retention=horsies.Retention.days(7),
    check_inputs=(Num(n=100),),
)
def fan_out_shared(g: horsies.GraphBuilder, data: Num) -> horsies.GraphEnd[Timeline]:
    root = g.task('root', shared_root, data)
    branches = [
        g.task(f'branch_{i}', shared_branch, Num(n=int(BRANCH_SECONDS * 1000)), waits_for=horsies.AllOf(root))
        for i in range(3)
    ]
    collect = g.task(
        'collect',
        shared_collect,
        RootAndBranches(root=root.value(), branches=horsies.values_of(branches)),
        waits_for=horsies.AllOf(root, *branches),
    )
    return g.end(output=collect, completes_when=horsies.AllOf(collect))


@horsies.graph(
    'live_fan_out_isolated',
    version=1,
    execution=horsies.Execution.ISOLATED,
    deadline=timedelta(minutes=2),
    retention=horsies.Retention.days(7),
    check_inputs=(Num(n=100),),
)
def fan_out_isolated(g: horsies.GraphBuilder, data: Num) -> horsies.GraphEnd[Timeline]:
    root = g.task('root', isolated_root, data)
    branches = [
        g.task(f'branch_{i}', isolated_branch, Num(n=int(BRANCH_SECONDS * 1000)), waits_for=horsies.AllOf(root))
        for i in range(3)
    ]
    collect = g.task(
        'collect',
        isolated_collect,
        RootAndBranches(root=root.value(), branches=horsies.values_of(branches)),
        waits_for=horsies.AllOf(root, *branches),
    )
    return g.end(output=collect, completes_when=horsies.AllOf(collect))


@horsies.task(
    'live_slow_target',
    execution=horsies.Execution.SHARED,
    timeout=timedelta(seconds=20),
    cancel_grace=timedelta(seconds=1),
    retry=horsies.Retry.none(),
    retention=horsies.Retention.days(7),
)
async def slow_target(attempt: horsies.AsyncAttempt, value: Num) -> horsies.TaskResult[int, FlowError]:
    _ = attempt
    return horsies.Ok(value.n)


UTC = ZoneInfo('UTC')

ARGS_SCHEDULE = horsies.Schedule(
    'live_args', sum_task, Nums(values=(1, 2, 3)),
    pattern=horsies.SchedulePattern.interval(timedelta(seconds=2)), timezone=UTC, catch_up=1,
)
PAUSED_SCHEDULE = horsies.Schedule(
    'live_paused', ok_task, Num(n=3),
    pattern=horsies.SchedulePattern.interval(timedelta(seconds=2)), timezone=UTC, catch_up=1,
)
SLOW_SCHEDULE = horsies.Schedule(
    'live_slow', slow_target, Num(n=1),
    pattern=horsies.SchedulePattern.interval(timedelta(hours=1)), timezone=UTC, catch_up=1,
)
CRON_SCHEDULE = horsies.Schedule(
    'live_cron', ok_task, Num(n=2),
    pattern=horsies.SchedulePattern.cron('* * * * *'), timezone=UTC, catch_up=1,
)

LIVE_DEFS = horsies.Definitions(
    tasks=(
        *FLOW_TASKS, shared_root, shared_branch, shared_collect, isolated_root, isolated_branch, isolated_collect,
        slow_target,
    ),
    workflows=(fan_out_shared, fan_out_isolated),
    schedules=horsies.ScheduleSet('test', (ARGS_SCHEDULE, PAUSED_SCHEDULE, SLOW_SCHEDULE, CRON_SCHEDULE)),
)

# A schedule whose target task no definition registers: `create` refuses the definitions.
UNREGISTERED_TARGET_DEFS = horsies.Definitions(
    tasks=(sum_task,),
    schedules=horsies.ScheduleSet('test', (
        horsies.Schedule(
            'live_unregistered', ok_task, Num(n=1),
            pattern=horsies.SchedulePattern.interval(timedelta(seconds=2)), timezone=UTC, catch_up=1,
        ),
    )),
)


def _build(
    name: str,
    *,
    definitions: horsies.Definitions = LIVE_DEFS,
    isolated: int = 1,
    shared_async: int = 1,
    with_scheduler: bool = False,
) -> horsies.AsyncHorsies:
    worker = horsies.Worker(
        name,
        shared_async=horsies.SharedAsyncProcesses(count=shared_async, seats_per_process=4, max_drain_time=timedelta(seconds=5))
        if shared_async
        else None,
        isolated=horsies.IsolatedProcesses(count=isolated),
        workflows=horsies.WorkflowPolicy(wake_up_crash_limit=2),
        shutdown_wait_limit=timedelta(seconds=10),
    )
    if not with_scheduler:
        # A worker of definitions with a schedule runs the scheduler.
        definitions = horsies.Definitions(tasks=definitions._tasks, workflows=definitions._workflows)
    created = horsies.AsyncHorsies.create(
        definitions,
        database=horsies.Database(url=environment.app_database_url()),
        worker=worker,
        scheduler=horsies.Scheduler(check_interval=timedelta(seconds=1)) if with_scheduler else None,
    )
    assert isinstance(created, horsies.Ok), created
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
