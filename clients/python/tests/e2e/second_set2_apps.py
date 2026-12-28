# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Tasks and worker apps (`PERENNIAL_APP_LOCATOR` entry points) of the child-process behaviour tests of the second set, part 2."""

from __future__ import annotations

import asyncio
import pathlib
import threading
import time
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Literal, Never

import perennial
from tests import environment
from tests.task_support import WEEK, isolated_task, shared_task, thread_task


class Marked(perennial.Error, code='SS2_MARKED'):
    text: str


@dataclass(frozen=True)
class Hold:
    """A task that appends `<label>:<thread>:<unix time>` lines to `path` and waits `seconds`."""

    path: str
    label: str
    seconds: float


def append_line(path: str, text: str) -> None:
    with pathlib.Path(path).open('a', encoding='utf-8') as handle:
        handle.write(text + '\n')


_GRACE = timedelta(milliseconds=500)


def _thread_task(name: str, timeout_s: float) -> perennial.TaskDecorator:
    return thread_task(name, timeout=timedelta(seconds=timeout_s), retention=WEEK)


def _async_task(name: str, timeout_s: float, cancel_grace: timedelta = _GRACE) -> perennial.TaskDecorator:
    return shared_task(name, timeout=timedelta(seconds=timeout_s), cancel_grace=cancel_grace, retention=WEEK)


def _isolated_task(
    name: str,
    timeout_s: float,
    cancel_grace: timedelta = _GRACE,
    on_stop_request: perennial.OnStopRequest | None = None,
) -> perennial.TaskDecorator:
    return isolated_task(
        name,
        timeout=timedelta(seconds=timeout_s),
        cancel_grace=cancel_grace,
        on_stop_request=on_stop_request,
        retention=WEEK,
    )


@_thread_task('s2_thread_hold', 60)
def thread_hold(attempt: perennial.Attempt, value: Hold) -> perennial.TaskResult[str]:
    _ = attempt
    name = threading.current_thread().name
    append_line(value.path, f'{value.label}:start:{name}:{time.time()}')
    time.sleep(value.seconds)
    append_line(value.path, f'{value.label}:end:{name}:{time.time()}')
    return perennial.Ok(name)


@_thread_task('s2_thread_times_out', 1)
def thread_times_out(attempt: perennial.Attempt, value: Hold) -> perennial.TaskResult[str]:
    _ = attempt
    append_line(value.path, f'{value.label}:start::{time.time()}')
    time.sleep(value.seconds)
    return perennial.Ok('late')


@_thread_task('s2_thread_raises', 30)
def thread_raises(attempt: perennial.Attempt, value: int) -> perennial.TaskResult[int]:
    _ = attempt
    raise ValueError(f'thread body {value}')


@_async_task('s2_async_raises', 30)
async def async_raises(attempt: perennial.AsyncAttempt, value: int) -> perennial.TaskResult[int]:
    _ = attempt
    raise ValueError(f'async body {value}')


@_isolated_task('s2_isolated_stop_aware', 60, on_stop_request=perennial.OnStopRequest.LEAVE_TO_BODY)
def isolated_stop_aware(attempt: perennial.Attempt, value: Hold) -> perennial.TaskResult[str]:
    """Polls `stop_request()` every 50 ms for `seconds`; every change of the first cause is written to `path`."""
    append_line(value.path, f'{value.label}:start:{time.time()}')
    seen: list[str] = []
    deadline = time.monotonic() + value.seconds
    while time.monotonic() < deadline:
        request = attempt.stop_request()
        cause = request.cause.name if isinstance(request, perennial.StopRequested) else 'NONE'
        if not seen or seen[-1] != cause:
            seen.append(cause)
            append_line(value.path, f'{value.label}:cause:{cause}:{time.time()}')
        time.sleep(0.05)
    return perennial.Ok('>'.join(seen))


async def async_stop_aware_body(attempt: perennial.AsyncAttempt, value: Hold) -> perennial.TaskResult[str]:
    append_line(value.path, f'{value.label}:start:{time.time()}')
    seen: list[str] = []
    end = time.monotonic() + value.seconds
    while time.monotonic() < end:
        request = attempt.stop_request()
        cause = request.cause.name if isinstance(request, perennial.StopRequested) else 'NONE'
        if not seen or seen[-1] != cause:
            seen.append(cause)
            append_line(value.path, f'{value.label}:cause:{cause}:{time.time()}')
        await asyncio.sleep(0.05)
    return perennial.Ok('>'.join(seen))


@_async_task('s2_async_stop_aware', 1, cancel_grace=timedelta(seconds=6))
async def async_stop_aware(attempt: perennial.AsyncAttempt, value: Hold) -> perennial.TaskResult[str]:
    """Polls `stop_request()` for `seconds` and writes each change of the cause to `path` (timeout 1 s, grace 6 s)."""
    return await async_stop_aware_body(attempt, value)


@_async_task('s2_async_ignores_stop', 60, cancel_grace=timedelta(seconds=1))
async def async_ignores_stop(attempt: perennial.AsyncAttempt, value: Hold) -> perennial.TaskResult[str]:
    """Never reads `stop_request()`: one await of `seconds`. A cancel at that await writes `<label>:saw_cancel:<time>`."""
    _ = attempt
    append_line(value.path, f'{value.label}:start:{time.time()}')
    try:
        await asyncio.sleep(value.seconds)
    except asyncio.CancelledError:
        append_line(value.path, f'{value.label}:saw_cancel:{time.time()}')
        raise
    append_line(value.path, f'{value.label}:end:{time.time()}')
    return perennial.Ok(value.label)


@_async_task('s2_async_hold', 60)
async def async_hold(attempt: perennial.AsyncAttempt, value: Hold) -> perennial.TaskResult[str]:
    """Waits `seconds` and polls `stop_request()`; the result is `<label>` plus every cause that it saw."""
    append_line(value.path, f'{value.label}:start:{time.time()}')
    seen: list[str] = []
    end = time.monotonic() + value.seconds
    while time.monotonic() < end:
        request = attempt.stop_request()
        cause = request.cause.name if isinstance(request, perennial.StopRequested) else 'NONE'
        if not seen or seen[-1] != cause:
            seen.append(cause)
        await asyncio.sleep(0.05)
    append_line(value.path, f'{value.label}:end:{time.time()}')
    return perennial.Ok(f'{value.label}:' + '>'.join(seen))


@dataclass(frozen=True)
class Left:
    """Left work of a shared async body: a task that the body starts and does not wait for."""

    path: str
    label: str


type LeftKind = Literal['shared', 'isolated']
type LeftTask = perennial.Task[Left, str, Never]


def _left_task(name: str, kind: LeftKind, timeout_s: float, grace_s: float) -> perennial.TaskDecorator:
    """A task of `kind` (`shared` or `isolated`) with an `async def` body: the decorator for the left-work tasks."""
    grace = timedelta(seconds=grace_s)
    match kind:
        case 'shared':
            return _async_task(name, timeout_s, cancel_grace=grace)
        case 'isolated':
            return _isolated_task(name, timeout_s, cancel_grace=grace)


def _left_tasks(kind: LeftKind) -> tuple[LeftTask, LeftTask, LeftTask, LeftTask, LeftTask]:
    @_left_task(f's2_left_ends_within_grace_{kind}', kind, 10, 2)
    async def ends_within_grace(attempt: perennial.AsyncAttempt, value: Left) -> perennial.TaskResult[str]:
        _ = attempt

        async def later() -> None:
            await asyncio.sleep(0.8)
            append_line(value.path, f'{value.label}:left_done')

        asyncio.get_running_loop().create_task(later())
        return perennial.Ok('returned')

    @_left_task(f's2_left_starts_more_in_grace_{kind}', kind, 10, 3)
    async def starts_more_in_grace(attempt: perennial.AsyncAttempt, value: Left) -> perennial.TaskResult[str]:
        _ = attempt
        loop = asyncio.get_running_loop()

        async def inner() -> None:
            await asyncio.sleep(0.5)
            append_line(value.path, f'{value.label}:inner_done')

        async def outer() -> None:
            await asyncio.sleep(0.5)
            loop.create_task(inner())
            append_line(value.path, f'{value.label}:outer_done')

        loop.create_task(outer())
        return perennial.Ok('returned')

    @_left_task(f's2_left_alive_after_grace_{kind}', kind, 10, 1)
    async def alive_after_grace(attempt: perennial.AsyncAttempt, value: Left) -> perennial.TaskResult[str]:
        _ = attempt

        async def forever() -> None:
            try:
                await asyncio.sleep(60)
            except asyncio.CancelledError:
                append_line(value.path, f'{value.label}:saw_cancel:{time.time()}')
                raise

        asyncio.get_running_loop().create_task(forever())
        append_line(value.path, f'{value.label}:returned:{time.time()}')
        return perennial.Ok('returned')

    @_left_task(f's2_left_swallows_every_cancel_{kind}', kind, 10, 1)
    async def swallows_every_cancel(attempt: perennial.AsyncAttempt, value: Left) -> perennial.TaskResult[str]:
        _ = attempt

        async def stubborn() -> None:
            while True:
                try:
                    await asyncio.sleep(60)
                except asyncio.CancelledError:
                    append_line(value.path, f'{value.label}:swallowed:{time.time()}')

        asyncio.get_running_loop().create_task(stubborn())
        return perennial.Ok('returned')

    @_left_task(f's2_left_past_the_deadline_{kind}', kind, 1, 3)
    async def past_the_deadline(attempt: perennial.AsyncAttempt, value: Left) -> perennial.TaskResult[str]:
        _ = attempt

        async def later() -> None:
            await asyncio.sleep(1.6)
            append_line(value.path, f'{value.label}:left_done')

        asyncio.get_running_loop().create_task(later())
        await asyncio.sleep(0.2)
        return perennial.Ok('returned')

    return ends_within_grace, starts_more_in_grace, alive_after_grace, swallows_every_cancel, past_the_deadline


SHARED_LEFT = _left_tasks('shared')
ISOLATED_LEFT = _left_tasks('isolated')
LEFT_BY_KIND = {'shared': SHARED_LEFT, 'isolated': ISOLATED_LEFT}


@_thread_task('s2_thread_quick', 30)
def thread_quick(attempt: perennial.Attempt, value: int) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(value + 1)


@_async_task('s2_async_quick', 30)
async def async_quick(attempt: perennial.AsyncAttempt, value: int) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(value + 1)


@_isolated_task('s2_isolated_quick', 30)
def isolated_quick(attempt: perennial.Attempt, value: int) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(value + 1)


S2_DEFS = perennial.Definitions(
    tasks=(
        thread_hold, thread_times_out, thread_raises, async_raises, isolated_stop_aware, async_stop_aware, async_hold, async_ignores_stop, *SHARED_LEFT, *ISOLATED_LEFT, thread_quick, async_quick,
        isolated_quick,
    ),
)


def _build(name: str, *, thread_seats: int = 3, **worker_kwargs: Any) -> perennial.AsyncPerennial:
    worker = perennial.Worker(
        name,
        shared_async=perennial.SharedAsyncProcesses(count=1, seats_per_process=4, max_drain_time=timedelta(seconds=5)),
        shared_thread=perennial.SharedThreadProcesses(
            count=1, seats_per_process=thread_seats, max_drain_time=timedelta(seconds=5)
        ),
        isolated=perennial.IsolatedProcesses(count=1),
        shutdown_wait_limit=timedelta(seconds=10),
        **worker_kwargs,
    )
    created = perennial.AsyncPerennial.create(S2_DEFS, database=perennial.Database(url=environment.required_variable('DATABASE_URL')), worker=worker)
    assert isinstance(created, perennial.Ok), created
    return created.value


def __getattr__(name: str) -> Any:
    match name:
        case 's2_three_thread_seats_app':
            return _build('s2-seats', thread_seats=3)
        case 's2_one_thread_seat_app':
            return _build('s2-one-seat', thread_seats=1)
        case _:
            raise AttributeError(name)

