"""The worker app of `test_child_after_the_end_of_a_thread_live.py`: one isolated child, which starts as a new process."""

from __future__ import annotations

import asyncio
import os
import threading
import weakref
from datetime import timedelta
from typing import Final

import perennial
from tests import environment

TIMEOUT: Final = timedelta(seconds=60)


class _Value:
    """What a body leaves on its thread."""


class _OnTheThread(threading.local):
    value: _Value | None = None


_ON_THE_THREAD: Final = _OnTheThread()
_LEFT: Final[list[weakref.ref[_Value]]] = []
"""The values that the bodies of this process left. Python drops a value with the state that it has for the thread."""


@perennial.task('et_leave_a_value', execution=perennial.Execution.ISOLATED, timeout=TIMEOUT)
def leave_a_value_on_the_thread(attempt: perennial.Attempt, input: None) -> perennial.TaskResult[int]:
    """Gives the process that ran it."""
    _ = (attempt, input)
    value = _Value()
    _ON_THE_THREAD.value = value
    _LEFT.append(weakref.ref(value))
    return perennial.Ok(os.getpid())


@perennial.task('et_see_it_dropped', execution=perennial.Execution.ISOLATED, timeout=TIMEOUT)
async def see_the_value_dropped(attempt: perennial.AsyncAttempt, input: None) -> perennial.TaskResult[int]:
    """Waits on the event loop until the thread of the value has ended. Gives the process that ran it."""
    _ = (attempt, input)
    assert _LEFT, 'another process ran the body before'
    while any(left() is not None for left in _LEFT):
        await asyncio.sleep(0.05)
    return perennial.Ok(os.getpid())


DEFINITIONS: Final = perennial.Definitions(tasks=(leave_a_value_on_the_thread, see_the_value_dropped))


def __getattr__(name: str) -> perennial.AsyncPerennial:
    """The app, made at its first use: only a worker process has a database in its environment."""
    if name != 'app':
        raise AttributeError(name)
    created = perennial.AsyncPerennial.create(
        DEFINITIONS,
        database=perennial.Database(url=environment.app_database_url()),
        worker=perennial.Worker(
            'ended-thread',
            isolated=perennial.IsolatedProcesses(count=1),
            child_preload=perennial.ChildPreload.NO_PRELOAD,
        ),
    )
    assert isinstance(created, perennial.Ok), created
    return created.value
