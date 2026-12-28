"""What the core asks about the event loop of a child: the size of its default executor, and the source line that holds a
blocked loop."""

from __future__ import annotations

import asyncio
import contextvars
import threading
import time
from collections.abc import Iterator

import pytest

import perennial._core as _core
from perennial.core.worker.child_loop import LoopOfTheChild, place_of_thread, set_executor_and_task_factory

_THREADS = 3
_CALLS = 6


def _no_occupant(_context: contextvars.Context | None = None) -> None:
    """The code of these tests belongs to no run."""


@pytest.fixture
def loop(monkeypatch: pytest.MonkeyPatch) -> Iterator[asyncio.AbstractEventLoop]:
    monkeypatch.setattr(_core, 'loop_occupant', _no_occupant, raising=False)
    made = asyncio.new_event_loop()
    set_executor_and_task_factory(made)
    yield made
    made.run_until_complete(made.shutdown_default_executor())
    made.close()


def test_the_default_executor_of_the_loop_has_the_threads_that_the_worker_computed(loop: asyncio.AbstractEventLoop) -> None:
    LoopOfTheChild(loop, threading.get_ident()).set_executor_threads(_THREADS)
    lock, running, most = threading.Lock(), 0, 0

    def call() -> None:
        nonlocal running, most
        with lock:
            running += 1
            most = max(most, running)
        time.sleep(0.05)
        with lock:
            running -= 1

    async def calls() -> None:
        await asyncio.gather(*(asyncio.to_thread(call) for _ in range(_CALLS)))

    loop.run_until_complete(calls())
    assert most == _THREADS


class _BlockedThread:
    """A thread that waits in this file until the block ends."""

    def __init__(self) -> None:
        self._waits, self._ends = threading.Event(), threading.Event()
        self._thread = threading.Thread(target=self._block_the_loop)

    def _block_the_loop(self) -> None:
        self._waits.set()
        self._ends.wait(timeout=30)

    def __enter__(self) -> int:
        self._thread.start()
        assert self._waits.wait(timeout=30)
        assert self._thread.ident is not None
        return self._thread.ident

    def __exit__(self, *_raised: object) -> None:
        self._ends.set()
        self._thread.join(timeout=30)


def test_the_place_of_a_blocked_loop_is_the_line_of_the_app_and_the_line_that_it_waits_in(loop: asyncio.AbstractEventLoop) -> None:
    with _BlockedThread() as thread_id:
        deadline = time.monotonic() + 10
        place = None
        while place is None or 'threading.py' not in place:
            assert time.monotonic() < deadline, place
            place = LoopOfTheChild(loop, thread_id).place()
    app, _, library = place.partition(' (inside ')
    assert app.startswith(f'{__file__}:') and app.endswith(' in _block_the_loop'), place
    assert 'threading.py:' in library and library.endswith(')'), place


def test_a_line_of_the_app_that_waits_in_no_library_stands_alone() -> None:
    place = place_of_thread(threading.get_ident())
    # This thread runs the function of Perennial that reads it: the innermost line of the app is the call in this test.
    assert place is not None and place.startswith(f'{__file__}:'), place


def test_a_thread_that_ended_has_no_place() -> None:
    thread = threading.Thread(target=time.sleep, args=(0,))
    thread.start()
    thread.join()
    assert thread.ident is not None and place_of_thread(thread.ident) is None
