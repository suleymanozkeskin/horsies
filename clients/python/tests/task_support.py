"""Typed decorators for the tasks of the tests.

Each decorator is the public `horsies.task` call with the numbers that the tests share: a timeout of 10 seconds, a
cancel grace of 1 second, no retry. `retention=None` names no retention, so the definitions of the app decide it.
The decorator that these helpers return is `horsies.TaskDecorator`: its overloads check the body of the test and give
back a `horsies.Task` with the input, output and error types of that body.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import timedelta
from typing import Never

import horsies

import horsies.sets

TEST_TIMEOUT = timedelta(seconds=10)
"""The timeout of a test task: long enough that no test task meets it."""

TEST_CANCEL_GRACE = timedelta(seconds=1)
"""The cancel grace of a test task that has an `async` body."""

WEEK = horsies.Retention.days(7)
"""The retention that most test tasks name: seven days."""


def shared_task(
    name: str,
    *,
    timeout: timedelta = TEST_TIMEOUT,
    cancel_grace: timedelta = TEST_CANCEL_GRACE,
    retry: horsies.Retry | None = None,
    retention: horsies.Retention | None = None,
    queue: horsies.Queue = horsies.Queue.DEFAULT,
    published: tuple[horsies.AnyPublishedValue, ...] = (),
    run_limit: horsies.RunLimit | horsies.KeyedRunLimit | None = None,
) -> horsies.TaskDecorator:
    """A shared task with an `async` body. It has no retry unless `retry` names one."""
    chosen_retry = retry if retry is not None else horsies.Retry.none()
    match retention:
        case None:
            return horsies.task(
                name,
                execution=horsies.Execution.SHARED,
                timeout=timeout,
                cancel_grace=cancel_grace,
                retry=chosen_retry,
                queue=queue,
                published=published,
                run_limit=run_limit,
            )
        case horsies.Retention():
            return horsies.task(
                name,
                execution=horsies.Execution.SHARED,
                timeout=timeout,
                cancel_grace=cancel_grace,
                retry=chosen_retry,
                retention=retention,
                queue=queue,
                published=published,
                run_limit=run_limit,
            )


def thread_task(
    name: str,
    *,
    timeout: timedelta = TEST_TIMEOUT,
    retry: horsies.Retry | None = None,
    retention: horsies.Retention | None = None,
    queue: horsies.Queue = horsies.Queue.DEFAULT,
    published: tuple[horsies.AnyPublishedValue, ...] = (),
    run_limit: horsies.RunLimit | horsies.KeyedRunLimit | None = None,
) -> horsies.TaskDecorator:
    """A shared task with a `def` body. It runs on a thread seat, which cannot be cancelled, so it names no cancel grace."""
    chosen_retry = retry if retry is not None else horsies.Retry.none()
    match retention:
        case None:
            return horsies.task(
                name,
                execution=horsies.Execution.SHARED,
                timeout=timeout,
                retry=chosen_retry,
                queue=queue,
                published=published,
                run_limit=run_limit,
            )
        case horsies.Retention():
            return horsies.task(
                name,
                execution=horsies.Execution.SHARED,
                timeout=timeout,
                retry=chosen_retry,
                retention=retention,
                queue=queue,
                published=published,
                run_limit=run_limit,
            )


def isolated_task(
    name: str,
    *,
    timeout: timedelta = TEST_TIMEOUT,
    cancel_grace: timedelta = TEST_CANCEL_GRACE,
    retry: horsies.Retry | None = None,
    retention: horsies.Retention | None = None,
    queue: horsies.Queue = horsies.Queue.DEFAULT,
    on_stop_request: horsies.OnStopRequest | None = None,
    published: tuple[horsies.AnyPublishedValue, ...] = (),
    run_limit: horsies.RunLimit | horsies.KeyedRunLimit | None = None,
) -> horsies.TaskDecorator:
    """An isolated task. The stop-request action is the default of `horsies.task` unless `on_stop_request` names one."""
    chosen_retry = retry if retry is not None else horsies.Retry.none()
    match (retention, on_stop_request):
        case (None, None):
            return horsies.task(
                name,
                execution=horsies.Execution.ISOLATED,
                timeout=timeout,
                cancel_grace=cancel_grace,
                retry=chosen_retry,
                queue=queue,
                published=published,
                run_limit=run_limit,
            )
        case (horsies.Retention(), None):
            return horsies.task(
                name,
                execution=horsies.Execution.ISOLATED,
                timeout=timeout,
                cancel_grace=cancel_grace,
                retry=chosen_retry,
                retention=retention,
                queue=queue,
                published=published,
                run_limit=run_limit,
            )
        case (None, _):
            return horsies.task(
                name,
                execution=horsies.Execution.ISOLATED,
                timeout=timeout,
                cancel_grace=cancel_grace,
                retry=chosen_retry,
                queue=queue,
                on_stop_request=on_stop_request,
                published=published,
                run_limit=run_limit,
            )
        case (horsies.Retention(), _):
            return horsies.task(
                name,
                execution=horsies.Execution.ISOLATED,
                timeout=timeout,
                cancel_grace=cancel_grace,
                retry=chosen_retry,
                retention=retention,
                queue=queue,
                on_stop_request=on_stop_request,
                published=published,
                run_limit=run_limit,
            )


def shared_graph[In](
    name: str,
    *,
    check_input: In,
    version: int = 1,
    deadline: timedelta | None = timedelta(minutes=30),
    retention: horsies.Retention | None = None,
    queue: horsies.Queue = horsies.Queue.DEFAULT,
    signals: tuple[type[horsies.Signal[Never]], ...] = (),
    published: tuple[horsies.AnyPublishedValue, ...] = (),
    end_hooks: tuple[horsies.EndHook, ...] = (),
    run_limit: horsies.RunLimit | horsies.KeyedRunLimit | None = None,
    other_targets: tuple[horsies.AnyTask | horsies.AnyWorkflow, ...] = (),
) -> horsies.GraphDecorator[In]:
    """A shared graph that `horsies check` builds once, for `check_input`."""
    return horsies.graph(
        name,
        version=version,
        execution=horsies.Execution.SHARED,
        deadline=deadline,
        check_inputs=(check_input,),
        queue=queue,
        retention=retention,
        signals=signals,
        published=published,
        end_hooks=end_hooks,
        run_limit=run_limit,
        other_targets=other_targets,
    )


@dataclass(frozen=True)
class TaskCall:
    """A task with an input that it takes. The type arguments of the task are erased, so a pytest case can hold calls
    of different tasks in one list. Build it with `task_call`."""

    task: horsies.AnyTask
    send: Callable[[horsies.AsyncHorsies], Awaitable[horsies.sets.SendOutcome[horsies.AnyTaskRunRef]]]
    """Sends the input to the task through the app. It does not wait for the run."""


def task_call[In, T, E: horsies.Error](task: horsies.Task[In, T, E], value: In) -> TaskCall:
    """The call of `task` with `value`. The type checker checks that `value` is an input of the task."""

    async def send(app: horsies.AsyncHorsies) -> horsies.sets.SendOutcome[horsies.AnyTaskRunRef]:
        return await app.send(task, value)

    return TaskCall(task=task, send=send)
