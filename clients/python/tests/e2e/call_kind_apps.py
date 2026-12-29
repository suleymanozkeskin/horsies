# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Tasks and worker apps of the live tests of the call kind, the target of a refusal and the declared queues."""

from __future__ import annotations

import time
from datetime import timedelta
from typing import Any

import perennial
from tests import environment
from tests.task_support import WEEK, isolated_task

Q_LOWEST = perennial.Queue('cck_lowest', priority=1)
Q_HIGHEST = perennial.Queue('cck_highest', priority=100)


def _isolated(name: str, queue: perennial.Queue) -> perennial.TaskDecorator:
    return isolated_task(
        name,
        timeout=timedelta(seconds=60),
        cancel_grace=timedelta(milliseconds=500),
        retention=WEEK,
        queue=queue,
    )


@_isolated('cck_quick_lowest', Q_LOWEST)
def quick_lowest(attempt: perennial.Attempt, value: int) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(value + 1)


@_isolated('cck_quick_highest', Q_HIGHEST)
def quick_highest(attempt: perennial.Attempt, value: int) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(value + 2)


@_isolated('cck_hold', Q_LOWEST)
def hold(attempt: perennial.Attempt, seconds: float) -> perennial.TaskResult[int]:
    _ = attempt
    time.sleep(seconds)
    return perennial.Ok(int(seconds))


CCK_DEFS = perennial.Definitions(tasks=(quick_lowest, quick_highest, hold))


def definitions_with_queue_priority(priority: int) -> perennial.Definitions:
    """The tasks of `CCK_DEFS` and one more task on a queue of the priority `priority`."""

    @perennial.task(
        'cck_on_queue_of_priority',
        execution=perennial.Execution.ISOLATED,
        timeout=timedelta(seconds=60),
        cancel_grace=timedelta(milliseconds=500),
        retention=perennial.Retention.days(7),
        retry=perennial.Retry.none(),
        queue=perennial.Queue('cck_probe', priority=priority),
    )
    def on_queue_of_priority(attempt: perennial.Attempt, value: int) -> perennial.TaskResult[int]:
        _ = attempt
        return perennial.Ok(value)

    return perennial.Definitions(tasks=(quick_lowest, quick_highest, hold, on_queue_of_priority))


def worker_app(name: str, definitions: perennial.Definitions) -> perennial.AsyncPerennial:
    created = perennial.AsyncPerennial.create(
        definitions,
        database=perennial.Database(url=environment.required_variable('DATABASE_URL')),
        worker=perennial.Worker(
            name,
            isolated=perennial.IsolatedProcesses(count=1),
            shutdown_wait_limit=timedelta(seconds=10),
        ),
    )
    if isinstance(created, perennial.Err):
        problems = [(p.code.value, p.subject.text, p.detail) for p in created.error.problems]
        raise AssertionError(f'the app {name} was refused: {created.error.code.value} {problems}')
    return created.value


def __getattr__(name: str) -> Any:
    match name:
        case 'cck_app':
            return worker_app('cck', CCK_DEFS)
        case 'cck_bad_priority_app':
            return worker_app('cck-bad', definitions_with_queue_priority(int(environment.required_variable('CCK_PRIORITY'))))
        case _:
            raise AttributeError(name)
