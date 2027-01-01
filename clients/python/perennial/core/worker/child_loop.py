"""The default executor and the task factory of the event loop of a child. With them, what the code of a run or of a wake-up
starts on the loop counts as its own.

The bridge marks the context of each coroutine that it starts for a run or a wake-up (`_core.loop_occupant`). Every asyncio
task copies the context of the code that creates it, so the mark reaches all that the coroutine starts.

- Each step of a marked asyncio task marks its run or its wake-up as the holder of the loop, as each step of the body does.
  The worker blames the holder of a blocked loop, and not the runs beside it.
- A call that this code makes in the default executor (`asyncio.to_thread`, `loop.run_in_executor(None, ...)`, a host name
  lookup) is work of the run or of the wake-up until the call ended: the seat stays held, and no retry and no later wake-up
  starts beside a call of the body before it. A thread cannot be cancelled, so a call that goes on after the cancel of its run
  makes the run stuck, and the worker ends the child.
- The bridge knows each task that the factory makes, so the end of a body finds the tasks that it left and asks no other task.

Not seen: a thread or an executor that a body makes itself, `anyio.to_thread`, which has threads of its own, and the steps of
a task that `asyncio.Task(...)` makes and not the loop.
"""

from __future__ import annotations

import asyncio
import functools
import sys
import sysconfig
from collections.abc import Callable, Coroutine
from concurrent.futures import Future, ThreadPoolExecutor
from contextvars import Context
from pathlib import Path
from types import FrameType
from typing import Any, Final, Protocol, TypeGuard, cast, final

import perennial
import perennial._core as _core


@final
class RunCallsExecutor(ThreadPoolExecutor):
    """The default executor of the loop of a child: each call runs in `inner`, and the run that makes it holds it.

    The loop takes only a `ThreadPoolExecutor` as its default executor, so this class is one. It starts no thread of its
    own.
    """

    def __init__(self, inner: ThreadPoolExecutor) -> None:
        super().__init__(max_workers=1, thread_name_prefix='perennial-unused')
        self._inner = inner

    def submit[**P, T](self, fn: Callable[P, T], /, *args: P.args, **kwargs: P.kwargs) -> Future[T]:
        call = self._inner.submit(fn, *args, **kwargs)
        occupant = _core.loop_occupant()
        if occupant is not None:
            occupant.hold_call(call, _name_of(fn))
        return call

    def shutdown(self, wait: bool = True, *, cancel_futures: bool = False) -> None:
        self._inner.shutdown(wait=wait, cancel_futures=cancel_futures)
        super().shutdown(wait=wait, cancel_futures=cancel_futures)


def _is_partial(value: object) -> TypeGuard[functools.partial[object]]:
    return isinstance(value, functools.partial)


def _name_of(call: Callable[..., object]) -> str:
    """The name of a call in the reports of left work: the function that the body handed over.

    `asyncio.to_thread` hands over `functools.partial(context.run, function, ...)`: the function is its first argument.
    """
    named: object = call
    if _is_partial(named) and isinstance(getattr(named.func, '__self__', None), Context):
        named = named.args[0]
    if _is_partial(named):
        named = named.func
    return str(getattr(named, '__qualname__', type(named).__name__))


class TaskFactory(Protocol):
    """Builds the asyncio tasks of a loop (`loop.set_task_factory`)."""

    # SAFETY: asyncio calls a task factory with a coroutine of any type and with the keyword arguments of `asyncio.Task`; a factory only passes them on.
    def __call__[T](
        self, loop: asyncio.AbstractEventLoop, coro: Coroutine[Any, Any, T], /, **kwargs: Any
    ) -> asyncio.Future[T]: ...


# SAFETY: the keyword arguments are those of `asyncio.Task`, which asyncio gives to a task factory; they go on unchanged.
def _asyncio_task[T](
    loop: asyncio.AbstractEventLoop, coro: Coroutine[Any, Any, T], /, **kwargs: Any
) -> asyncio.Future[T]:
    """The task that asyncio builds with no task factory."""
    return asyncio.Task(coro, loop=loop, **kwargs)


@final
class HeldStepsTaskFactory:
    """The task factory of the loop of a child: `inner` builds each task, and the steps of a task that a run or a wake-up
    starts mark it as the holder of the loop. The bridge is told each task."""

    __slots__ = ('_inner',)

    def __init__(self, inner: TaskFactory = _asyncio_task) -> None:
        self._inner = inner

    # SAFETY: the signature of `TaskFactory`: the coroutine and the keyword arguments go on to `inner`.
    def __call__[T](
        self, loop: asyncio.AbstractEventLoop, coro: Coroutine[Any, Any, T], /, **kwargs: Any
    ) -> asyncio.Future[T]:
        occupant = _core.loop_occupant(kwargs.get('context'))
        # asyncio itself refuses what is no coroutine, with the `TypeError` that names it.
        if occupant is not None and asyncio.iscoroutine(coro):
            coro = occupant.steps_of(coro)
        task = self._inner(loop, coro, **kwargs)
        _core.know_asyncio_task(task)
        return task


def set_executor_and_task_factory(loop: asyncio.AbstractEventLoop) -> None:
    """Give the new loop of a child its default executor, of the size that asyncio gives one, and its task factory. Call it
    before the start hook. A shared async child gets the size of its worker at the boot (`LoopOfTheChild`)."""
    loop.set_default_executor(RunCallsExecutor(ThreadPoolExecutor(thread_name_prefix='asyncio')))
    loop.set_task_factory(HeldStepsTaskFactory())


@final
class LoopOfTheChild:
    """What the core asks about the event loop of a child (`HostLoopProgram` of `core/worker/src/worker/executor/child_host/event_loop.rs`)."""

    __slots__ = ('_loop', '_thread_id')

    def __init__(self, loop: asyncio.AbstractEventLoop, thread_id: int) -> None:
        """`thread_id`: the thread that runs `loop`."""
        self._loop = loop
        self._thread_id = thread_id

    @property
    def event_loop(self) -> asyncio.AbstractEventLoop:
        """The loop, to which the core brings the bodies."""
        return self._loop

    def set_executor_threads(self, threads: int) -> None:
        """Gives the loop a default executor of `threads` threads, the size that the worker computed from the seats of a
        shared async child. The core calls it at the boot, before the start hook, so the executor of the hook stays."""
        executor = ThreadPoolExecutor(max_workers=threads, thread_name_prefix='asyncio')
        self._loop.set_default_executor(RunCallsExecutor(executor))

    def place(self) -> str | None:
        """The source line that the thread of the loop runs now. The core asks for it when the loop is blocked."""
        return place_of_thread(self._thread_id)


_FOLDERS_OF_LIBRARIES: Final[tuple[Path, ...]] = (
    Path(perennial.__file__).resolve().parent,
    *(Path(sysconfig.get_path(scheme)).resolve() for scheme in ('stdlib', 'platstdlib', 'purelib', 'platlib')),
)
"""The folders of Perennial, of the standard library and of the installed packages. A frame in another file is code of the
app."""


def _is_of_a_library(frame: FrameType) -> bool:
    name = frame.f_code.co_filename
    return name.startswith('<') or any(Path(name).resolve().is_relative_to(folder) for folder in _FOLDERS_OF_LIBRARIES)


def _place_of(frame: FrameType) -> str:
    return f'{frame.f_code.co_filename}:{frame.f_lineno} in {frame.f_code.co_name}'


def place_of_thread(thread_id: int) -> str | None:
    """The innermost line of the app that the thread runs, as `file:line in function`, and the line of the library that it
    waits in, if any. `None` for a thread that has no frame. It reads the frames of another thread, so the line can be one
    step past a block that just ended."""
    innermost = sys._current_frames().get(thread_id)  # pyright: ignore[reportPrivateUsage]  # SAFETY: the standard library documents this read of another thread, and it has no public name
    if innermost is None:
        return None
    frame: FrameType | None = innermost
    while frame is not None and _is_of_a_library(frame):
        frame = frame.f_back
    if frame is None or frame is innermost:
        return _place_of(innermost)
    return f'{_place_of(frame)} (inside {_place_of(innermost)})'


def wrap_those_of_the_start_hook(loop: asyncio.AbstractEventLoop) -> None:
    """Wrap a default executor and a task factory that the start hook set in place of those of the child. They keep their
    size and their behaviour. Call it after the start hook, before the first body."""
    # kein-slop: ignore[no-dynamic-getattr] -- asyncio has no public read of the default executor; a loop of another library has no such attribute and keeps the executor that it has
    executor: object = getattr(loop, '_default_executor', None)
    if isinstance(executor, ThreadPoolExecutor) and not isinstance(executor, RunCallsExecutor):
        loop.set_default_executor(RunCallsExecutor(executor))
    factory = loop.get_task_factory()
    if factory is None:
        loop.set_task_factory(HeldStepsTaskFactory())
    elif not isinstance(factory, HeldStepsTaskFactory):
        # SAFETY: a task factory gets the keyword arguments of `asyncio.Task`; the stub of asyncio leaves them out.
        loop.set_task_factory(HeldStepsTaskFactory(cast('TaskFactory', factory)))
