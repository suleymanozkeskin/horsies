"""The tasks of `test_thread_state_of_a_child.py`: bodies that tell what an earlier body left on their thread."""

from __future__ import annotations

import ctypes
import threading
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import timedelta
from typing import Final

import perennial

from tests import environment

TIMEOUT: Final[timedelta] = timedelta(seconds=60)
DRAIN: Final[timedelta] = timedelta(seconds=5)
NOT_SET: Final[int] = 0


class _LeftOnTheThread(threading.local):
    number: int = NOT_SET


_LEFT: Final[_LeftOnTheThread] = _LeftOnTheThread()
_REQUEST: Final[ContextVar[int]] = ContextVar('request', default=NOT_SET)
"""A context variable that bodies set."""
_BEFORE_THE_BODIES: Final[ContextVar[int]] = ContextVar('before_the_bodies', default=NOT_SET)
"""A context variable that the import of this module and the start hook of a child process set."""
_ = _BEFORE_THE_BODIES.set(1)


def _start_hook() -> None:
    _ = _BEFORE_THE_BODIES.set(2)


@dataclass(frozen=True, slots=True)
class SeenByABody:
    """What a body found when it began: `NOT_SET`, or the number of the body that set it."""

    thread: int
    thread_local: int
    context_variable: int
    context_variable_set_before_the_bodies: int


def _seen() -> SeenByABody:
    return SeenByABody(threading.get_ident(), _LEFT.number, _REQUEST.get(), _BEFORE_THE_BODIES.get())


def _seen_and_set(number: int) -> SeenByABody:
    seen = _seen()
    _LEFT.number = number
    _ = _REQUEST.set(number)
    return seen


@perennial.task('ts_shared_thread', execution=perennial.Execution.SHARED, timeout=TIMEOUT)
def on_a_thread_seat(attempt: perennial.Attempt, number: int) -> perennial.TaskResult[SeenByABody]:
    return perennial.Ok(_seen_and_set(number))


@perennial.task('ts_isolated', execution=perennial.Execution.ISOLATED, timeout=TIMEOUT)
def in_an_isolated_child(attempt: perennial.Attempt, number: int) -> perennial.TaskResult[SeenByABody]:
    return perennial.Ok(_seen_and_set(number))


@perennial.task('ts_shared_async', execution=perennial.Execution.SHARED, timeout=TIMEOUT)
async def on_an_async_seat(attempt: perennial.AsyncAttempt, number: int) -> perennial.TaskResult[int]:
    return perennial.Ok(number)


LONG_LIST: Final[int] = 300_000
"""Numbers whose encode takes more than one piece of 5 ms, so the body gives the loop back in between."""


@perennial.task('ts_leaves_a_variable', execution=perennial.Execution.SHARED, timeout=TIMEOUT)
async def leaves_a_variable(attempt: perennial.AsyncAttempt, number: int) -> perennial.TaskResult[list[int]]:
    """Sets the context variable, then takes the two ways that bring the loop back to the core: a call of the app, and a
    result in pieces."""
    _ = _REQUEST.set(number)
    sent = await attempt.app.send(on_an_async_seat, number)
    assert isinstance(sent, perennial.Sent), sent
    return perennial.Ok([number] * LONG_LIST)


@perennial.task('ts_sees_the_variables', execution=perennial.Execution.SHARED, timeout=TIMEOUT)
async def sees_the_variables(attempt: perennial.AsyncAttempt, input: None) -> perennial.TaskResult[SeenByABody]:
    return perennial.Ok(_seen())


def _newest_thread_state() -> int:
    """The number of a Python thread state that is made now. CPython numbers the states that a process makes."""
    current = ctypes.pythonapi.PyThreadState_Get
    current.restype = ctypes.c_void_p
    number_of = ctypes.pythonapi.PyThreadState_GetID
    number_of.argtypes = [ctypes.c_void_p]
    number_of.restype = ctypes.c_int64
    seen: list[int] = []
    thread = threading.Thread(target=lambda: seen.append(number_of(current())))
    thread.start()
    thread.join()
    return seen[0]


@perennial.task('ts_states_async', execution=perennial.Execution.SHARED, timeout=TIMEOUT)
async def states_of_the_async_child(attempt: perennial.AsyncAttempt, input: None) -> perennial.TaskResult[int]:
    return perennial.Ok(_newest_thread_state())


@perennial.task('ts_states_thread', execution=perennial.Execution.SHARED, timeout=TIMEOUT)
def states_of_the_thread_child(attempt: perennial.Attempt, input: None) -> perennial.TaskResult[int]:
    return perennial.Ok(_newest_thread_state())


DEFINITIONS: Final[perennial.Definitions] = perennial.Definitions(
    tasks=(
        on_a_thread_seat,
        in_an_isolated_child,
        on_an_async_seat,
        leaves_a_variable,
        sees_the_variables,
        states_of_the_async_child,
        states_of_the_thread_child,
    )
)


def _app() -> perennial.AsyncPerennial:
    created = perennial.AsyncPerennial.create(
        DEFINITIONS,
        database=perennial.Database(url=environment.app_database_url()),
        worker=perennial.Worker(
            'thread-state',
            shared_async=perennial.SharedAsyncProcesses(count=1, seats_per_process=8, max_drain_time=DRAIN),
            shared_thread=perennial.SharedThreadProcesses(count=1, seats_per_process=1, max_drain_time=DRAIN),
            isolated=perennial.IsolatedProcesses(count=1),
            child_process_start=perennial.ChildProcessStart(_start_hook, max_duration=timedelta(seconds=10)),
        ),
    )
    assert isinstance(created, perennial.Ok), created
    return created.value


def __getattr__(name: str) -> perennial.AsyncPerennial:
    if name == 'app':
        return _app()
    raise AttributeError(name)
