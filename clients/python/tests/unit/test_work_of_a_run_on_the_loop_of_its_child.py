"""What the code of a run or a wake-up starts on the loop of its child counts as its own: the steps of its asyncio tasks hold
the loop for it, and the run holds the calls that it makes in the default executor."""

from __future__ import annotations

import asyncio
import contextvars
import functools
import threading
from collections.abc import Awaitable, Callable, Coroutine, Iterator
from concurrent.futures import Future, ThreadPoolExecutor
from typing import Any, Final, cast

import pytest

import perennial._core as _core
from perennial.core.worker.child_loop import (
    RunCallsExecutor,
    set_executor_and_task_factory,
    wrap_those_of_the_start_hook,
)


class _Occupant:
    """An occupant of the loop as the bridge gives it. It keeps the names of the coroutines and of the calls that it gets,
    and counts the calls that ended."""

    def __init__(self) -> None:
        self.coroutines: list[str] = []
        self.calls: list[str] = []
        self.ended_calls = 0

    def steps_of[Value](self, coroutine: Coroutine[object, None, Value]) -> Coroutine[object, None, Value]:
        self.coroutines.append(coroutine.__name__)
        return coroutine

    def hold_call[Value](self, call: Future[Value], name: str) -> None:
        self.calls.append(name)
        call.add_done_callback(self._count)

    def _count[Value](self, _call: Future[Value]) -> None:
        self.ended_calls += 1


_OCCUPANT: Final[contextvars.ContextVar[_Occupant | None]] = contextvars.ContextVar('occupant_of_the_test', default=None)


def _occupant_of(context: contextvars.Context | None = None) -> _Occupant | None:
    return _OCCUPANT.get() if context is None else context.get(_OCCUPANT)


class _Child:
    """The loop of a child, and the occupant whose code `runs` starts on it."""

    def __init__(self) -> None:
        self.loop = asyncio.new_event_loop()
        self.occupant = _Occupant()
        set_executor_and_task_factory(self.loop)

    def runs[Value](self, function: Callable[[], Awaitable[Value]]) -> Value:
        """What `function()` gives as the code of the occupant."""
        return self._runs_for(self.occupant, function)

    def runs_for_nobody[Value](self, function: Callable[[], Awaitable[Value]]) -> Value:
        """What `function()` gives as code of no run and no wake-up."""
        return self._runs_for(None, function)

    def _runs_for[Value](self, occupant: _Occupant | None, function: Callable[[], Awaitable[Value]]) -> Value:
        async def first_coroutine() -> Value:
            _ = _OCCUPANT.set(occupant)
            return await function()

        return self.loop.run_until_complete(self.loop.create_task(first_coroutine(), context=contextvars.Context()))


@pytest.fixture
def child(monkeypatch: pytest.MonkeyPatch) -> Iterator[_Child]:
    monkeypatch.setattr(_core, 'loop_occupant', _occupant_of, raising=False)
    made = _Child()
    yield made
    made.loop.run_until_complete(made.loop.shutdown_default_executor())
    made.loop.close()


def _thread_name() -> str:
    return threading.current_thread().name


def _adds_one(number: int) -> int:
    return number + 1


class _AddsOne:
    """A callable object: it has no name of its own."""

    def __call__(self, number: int) -> int:
        return number + 1


# --- calls in the default executor


def test_each_call_of_the_code_and_of_the_tasks_that_it_starts_is_held(child: _Child) -> None:
    async def body() -> list[str]:
        running = asyncio.get_running_loop()
        return [
            await asyncio.to_thread(_thread_name),
            await running.run_in_executor(None, _thread_name),
            await asyncio.create_task(asyncio.to_thread(_thread_name)),
        ]

    names = child.runs(body)
    assert child.occupant.calls == ['_thread_name'] * 3
    assert child.occupant.ended_calls == 3
    assert all(name.startswith('asyncio') for name in names), names


def test_the_name_of_a_held_call_is_the_function_that_the_body_handed_over(child: _Child) -> None:
    async def body() -> None:
        running = asyncio.get_running_loop()
        await running.run_in_executor(None, functools.partial(_adds_one, 1))
        await asyncio.to_thread(functools.partial(_adds_one, 1))
        await asyncio.to_thread(_AddsOne(), 1)

    child.runs(body)
    assert child.occupant.calls == ['_adds_one', '_adds_one', '_AddsOne']


def test_a_call_of_nobody_runs_and_is_not_held(child: _Child) -> None:
    assert child.runs_for_nobody(lambda: asyncio.to_thread(_thread_name)).startswith('asyncio')
    assert child.occupant.calls == []


def test_the_default_executor_that_a_start_hook_set_runs_the_calls_and_they_are_held(child: _Child) -> None:
    child.loop.set_default_executor(ThreadPoolExecutor(max_workers=1, thread_name_prefix='of-the-hook'))
    wrap_those_of_the_start_hook(child.loop)
    name = child.runs(lambda: asyncio.to_thread(_thread_name))
    assert name.startswith('of-the-hook') and len(child.occupant.calls) == 1


def test_a_call_that_raises_gives_its_error_to_the_body(child: _Child) -> None:
    def fails() -> None:
        raise OSError('the disk is full')

    with pytest.raises(OSError, match='the disk is full'):
        child.runs(lambda: asyncio.to_thread(fails))


def test_the_shutdown_of_the_executor_ends_the_threads_that_ran_the_calls(child: _Child) -> None:
    _ = child
    inner = ThreadPoolExecutor(max_workers=1)
    executor = RunCallsExecutor(inner)
    assert executor.submit(_thread_name).result()
    executor.shutdown()
    with pytest.raises(RuntimeError, match='after shutdown'):
        _ = inner.submit(_thread_name)


# --- asyncio tasks


async def _part() -> None:
    await asyncio.sleep(0)


async def _starts_a_part() -> None:
    await asyncio.create_task(_part())


def test_the_occupant_holds_the_steps_of_each_task_that_its_code_or_its_tasks_start(child: _Child) -> None:
    async def body() -> None:
        async with asyncio.TaskGroup() as group:
            _ = group.create_task(_starts_a_part())
        _ = await asyncio.gather(_part())

    child.runs(body)
    assert child.occupant.coroutines == ['_starts_a_part', '_part', '_part']


def test_a_task_of_a_function_that_was_not_called_is_refused_by_asyncio(child: _Child) -> None:
    async def body() -> None:
        # SAFETY: the missing call is the mistake under test: a program without a type checker hands over the function itself.
        await asyncio.create_task(cast('Coroutine[object, None, None]', _part))

    with pytest.raises(TypeError, match='a coroutine was expected, got <function _part'):
        child.runs(body)
    assert child.occupant.coroutines == []


def test_the_steps_of_a_task_in_a_context_of_nobody_are_not_held(child: _Child) -> None:
    async def body() -> None:
        await asyncio.create_task(_part(), context=contextvars.Context())

    child.runs(body)
    child.runs_for_nobody(_starts_a_part)
    assert child.occupant.coroutines == []


def test_the_bridge_is_told_each_task_that_the_loop_makes(child: _Child, monkeypatch: pytest.MonkeyPatch) -> None:
    told: list[object] = []
    monkeypatch.setattr(_core, 'know_asyncio_task', told.append)

    async def body() -> list[asyncio.Task[None]]:
        of_the_occupant_and_of_nobody = [
            asyncio.create_task(_part()),
            asyncio.create_task(_part(), context=contextvars.Context()),
        ]
        _ = await asyncio.wait(of_the_occupant_and_of_nobody)
        return of_the_occupant_and_of_nobody

    made = child.runs(body)
    assert told[-len(made) :] == made


def test_the_task_factory_that_a_start_hook_set_builds_the_tasks_and_their_steps_are_held(child: _Child) -> None:
    built: list[str] = []

    # SAFETY: a task factory gets the keyword arguments of `asyncio.Task` and passes them on.
    def factory[T](loop: asyncio.AbstractEventLoop, coro: Coroutine[Any, Any, T], **kwargs: Any) -> asyncio.Future[T]:
        built.append(coro.__name__)
        return asyncio.Task(coro, loop=loop, **kwargs)

    child.loop.set_task_factory(factory)
    wrap_those_of_the_start_hook(child.loop)
    child.runs(_starts_a_part)
    assert child.occupant.coroutines == ['_part']
    assert built[-1] == '_part'


def test_a_start_hook_that_removes_the_task_factory_leaves_the_steps_held(child: _Child) -> None:
    child.loop.set_task_factory(None)
    wrap_those_of_the_start_hook(child.loop)
    child.runs(_starts_a_part)
    assert child.occupant.coroutines == ['_part']
