"""Typed decorators for the tasks of the tests.

Each decorator is the public `perennial.task` call with the numbers that the tests share: a timeout of 10 seconds, a
cancel grace of 1 second, no retry. `retention=None` names no retention, so the definitions of the app decide it.
The decorator that these helpers return is `perennial.TaskDecorator`: its overloads check the body of the test and give
back a `perennial.Task` with the input, output and error types of that body.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import timedelta
from typing import Never

import perennial

import perennial.sets

TEST_TIMEOUT = timedelta(seconds=10)
"""The timeout of a test task: long enough that no test task meets it."""

TEST_CANCEL_GRACE = timedelta(seconds=1)
"""The cancel grace of a test task that has an `async` body."""

WEEK = perennial.Retention.days(7)
"""The retention that most test tasks name: seven days."""


def shared_task(
    name: str,
    *,
    timeout: timedelta = TEST_TIMEOUT,
    cancel_grace: timedelta = TEST_CANCEL_GRACE,
    retry: perennial.Retry | None = None,
    retention: perennial.Retention | None = None,
    queue: perennial.Queue = perennial.Queue.DEFAULT,
    published: tuple[perennial.AnyPublishedValue, ...] = (),
    run_limit: perennial.RunLimit | perennial.KeyedRunLimit | None = None,
) -> perennial.TaskDecorator:
    """A shared task with an `async` body. It has no retry unless `retry` names one."""
    chosen_retry = retry if retry is not None else perennial.Retry.none()
    match retention:
        case None:
            return perennial.task(
                name,
                execution=perennial.Execution.SHARED,
                timeout=timeout,
                cancel_grace=cancel_grace,
                retry=chosen_retry,
                queue=queue,
                published=published,
                run_limit=run_limit,
            )
        case perennial.Retention():
            return perennial.task(
                name,
                execution=perennial.Execution.SHARED,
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
    retry: perennial.Retry | None = None,
    retention: perennial.Retention | None = None,
    queue: perennial.Queue = perennial.Queue.DEFAULT,
    published: tuple[perennial.AnyPublishedValue, ...] = (),
    run_limit: perennial.RunLimit | perennial.KeyedRunLimit | None = None,
) -> perennial.TaskDecorator:
    """A shared task with a `def` body. It runs on a thread seat, which cannot be cancelled, so it names no cancel grace."""
    chosen_retry = retry if retry is not None else perennial.Retry.none()
    match retention:
        case None:
            return perennial.task(
                name,
                execution=perennial.Execution.SHARED,
                timeout=timeout,
                retry=chosen_retry,
                queue=queue,
                published=published,
                run_limit=run_limit,
            )
        case perennial.Retention():
            return perennial.task(
                name,
                execution=perennial.Execution.SHARED,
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
    retry: perennial.Retry | None = None,
    retention: perennial.Retention | None = None,
    queue: perennial.Queue = perennial.Queue.DEFAULT,
    on_stop_request: perennial.OnStopRequest | None = None,
    published: tuple[perennial.AnyPublishedValue, ...] = (),
    run_limit: perennial.RunLimit | perennial.KeyedRunLimit | None = None,
) -> perennial.TaskDecorator:
    """An isolated task. The stop-request action is the default of `perennial.task` unless `on_stop_request` names one."""
    chosen_retry = retry if retry is not None else perennial.Retry.none()
    match (retention, on_stop_request):
        case (None, None):
            return perennial.task(
                name,
                execution=perennial.Execution.ISOLATED,
                timeout=timeout,
                cancel_grace=cancel_grace,
                retry=chosen_retry,
                queue=queue,
                published=published,
                run_limit=run_limit,
            )
        case (perennial.Retention(), None):
            return perennial.task(
                name,
                execution=perennial.Execution.ISOLATED,
                timeout=timeout,
                cancel_grace=cancel_grace,
                retry=chosen_retry,
                retention=retention,
                queue=queue,
                published=published,
                run_limit=run_limit,
            )
        case (None, _):
            return perennial.task(
                name,
                execution=perennial.Execution.ISOLATED,
                timeout=timeout,
                cancel_grace=cancel_grace,
                retry=chosen_retry,
                queue=queue,
                on_stop_request=on_stop_request,
                published=published,
                run_limit=run_limit,
            )
        case (perennial.Retention(), _):
            return perennial.task(
                name,
                execution=perennial.Execution.ISOLATED,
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
    deadline: timedelta = timedelta(minutes=30),
    retention: perennial.Retention | None = None,
    queue: perennial.Queue = perennial.Queue.DEFAULT,
    signals: tuple[type[perennial.Signal[Never]], ...] = (),
    published: tuple[perennial.AnyPublishedValue, ...] = (),
    end_hooks: tuple[perennial.EndHook, ...] = (),
    run_limit: perennial.RunLimit | perennial.KeyedRunLimit | None = None,
    other_targets: tuple[perennial.AnyTask | perennial.AnyWorkflow, ...] = (),
) -> perennial.GraphDecorator[In]:
    """A shared graph that `perennial check` builds once, for `check_input`."""
    return perennial.graph(
        name,
        version=version,
        execution=perennial.Execution.SHARED,
        deadline=perennial.RunDeadline.after(deadline),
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

    task: perennial.AnyTask
    send: Callable[[perennial.AsyncPerennial], Awaitable[perennial.sets.SendOutcome[perennial.AnyTaskRunRef]]]
    """Sends the input to the task through the app. It does not wait for the run."""


def task_call[In, T, E: perennial.Error](task: perennial.Task[In, T, E], value: In) -> TaskCall:
    """The call of `task` with `value`. The type checker checks that `value` is an input of the task."""

    async def send(app: perennial.AsyncPerennial) -> perennial.sets.SendOutcome[perennial.AnyTaskRunRef]:
        return await app.send(task, value)

    return TaskCall(task=task, send=send)
