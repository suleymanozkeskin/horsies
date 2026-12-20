# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Tasks and worker apps of the live tests of the call kind, the target of a refusal and the declared queues."""

from __future__ import annotations

import time
from datetime import timedelta
from typing import Any

import horsies
from tests import environment

Q_LOWEST = horsies.Queue('cck_lowest', priority=1)
Q_HIGHEST = horsies.Queue('cck_highest', priority=100)


def _isolated(name: str, queue: horsies.Queue) -> Any:
    return horsies.task(
        name,
        execution=horsies.Execution.ISOLATED,
        timeout=timedelta(seconds=60),
        cancel_grace=timedelta(milliseconds=500),
        retention=horsies.Retention.days(7),
        retry=horsies.Retry.none(),
        queue=queue,
    )


@_isolated('cck_quick_lowest', Q_LOWEST)
def quick_lowest(attempt: horsies.Attempt, value: int) -> horsies.TaskResult[int]:
    _ = attempt
    return horsies.Ok(value + 1)


@_isolated('cck_quick_highest', Q_HIGHEST)
def quick_highest(attempt: horsies.Attempt, value: int) -> horsies.TaskResult[int]:
    _ = attempt
    return horsies.Ok(value + 2)


@_isolated('cck_hold', Q_LOWEST)
def hold(attempt: horsies.Attempt, seconds: float) -> horsies.TaskResult[int]:
    _ = attempt
    time.sleep(seconds)
    return horsies.Ok(int(seconds))


CCK_DEFS = horsies.Definitions(tasks=(quick_lowest, quick_highest, hold))


def definitions_with_queue_priority(priority: int) -> horsies.Definitions:
    """The tasks of `CCK_DEFS` and one more task on a queue of the priority `priority`."""

    @horsies.task(
        'cck_on_queue_of_priority',
        execution=horsies.Execution.ISOLATED,
        timeout=timedelta(seconds=60),
        cancel_grace=timedelta(milliseconds=500),
        retention=horsies.Retention.days(7),
        retry=horsies.Retry.none(),
        queue=horsies.Queue('cck_probe', priority=priority),
    )
    def on_queue_of_priority(attempt: horsies.Attempt, value: int) -> horsies.TaskResult[int]:
        _ = attempt
        return horsies.Ok(value)

    return horsies.Definitions(tasks=(quick_lowest, quick_highest, hold, on_queue_of_priority))


def worker_app(name: str, definitions: horsies.Definitions) -> horsies.AsyncHorsies:
    created = horsies.AsyncHorsies.create(
        definitions,
        database=horsies.Database(url=environment.required_variable('DATABASE_URL')),
        worker=horsies.Worker(
            name,
            isolated=horsies.IsolatedProcesses(count=1),
            shutdown_wait_limit=timedelta(seconds=10),
        ),
    )
    if isinstance(created, horsies.Err):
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
