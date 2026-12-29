"""The event loop of a worker child: it runs until the core host ended. Code of the app that stops the loop, or that asks
the interpreter to exit, does not end it."""

from __future__ import annotations

import asyncio
import sys
import threading
import time
from collections.abc import Callable, Iterator

import pytest

from perennial.core.worker.child_main import run_loop_until

HOST_SECONDS = 0.4
WORK_SECONDS = 0.2


@pytest.fixture
def loop() -> Iterator[asyncio.AbstractEventLoop]:
    made = asyncio.new_event_loop()
    yield made
    made.close()


def _run_beside_a_host(loop: asyncio.AbstractEventLoop) -> float:
    """Run `loop` as a child does, with a host that ends after `HOST_SECONDS`; the seconds that the loop ran."""
    host_ended = threading.Event()

    def host() -> None:
        time.sleep(HOST_SECONDS)
        host_ended.set()
        loop.call_soon_threadsafe(loop.stop)

    thread = threading.Thread(target=host)
    began = time.monotonic()
    thread.start()
    run_loop_until(host_ended, loop)
    ran = time.monotonic() - began
    thread.join()
    return ran


def _stop_the_loop(loop: asyncio.AbstractEventLoop) -> None:
    loop.stop()


def _exit_in_a_callback(loop: asyncio.AbstractEventLoop) -> None:
    _ = loop
    sys.exit(3)


def _interrupt_in_a_callback(loop: asyncio.AbstractEventLoop) -> None:
    _ = loop
    raise KeyboardInterrupt


@pytest.mark.parametrize(
    ('end_the_loop', 'named'),
    [(_stop_the_loop, None), (_exit_in_a_callback, 'SystemExit'), (_interrupt_in_a_callback, 'KeyboardInterrupt')],
    ids=['loop_stop', 'sys_exit', 'keyboard_interrupt'],
)
def test_the_work_beside_code_that_ends_the_loop_goes_on_until_the_host_ended(
    loop: asyncio.AbstractEventLoop,
    capsys: pytest.CaptureFixture[str],
    end_the_loop: Callable[[asyncio.AbstractEventLoop], None],
    named: str | None,
) -> None:
    async def work() -> str:
        await asyncio.sleep(WORK_SECONDS)
        return 'done'

    beside = loop.create_task(work())
    loop.call_later(WORK_SECONDS / 4, end_the_loop, loop)
    ran = _run_beside_a_host(loop)

    assert beside.done() and beside.result() == 'done'
    assert ran >= HOST_SECONDS
    lines = capsys.readouterr().err.splitlines()
    assert len(lines) == (0 if named is None else 1), lines
    assert named is None or named in lines[0]


def test_an_exit_request_of_a_task_stays_the_exception_of_that_task(loop: asyncio.AbstractEventLoop) -> None:
    async def exits() -> None:
        sys.exit(4)

    left = loop.create_task(exits())
    _ = _run_beside_a_host(loop)

    ended = left.exception()
    assert isinstance(ended, SystemExit) and ended.code == 4


def test_a_loop_whose_host_ended_already_does_not_run(loop: asyncio.AbstractEventLoop) -> None:
    host_ended = threading.Event()
    host_ended.set()
    ran: list[str] = []
    _ = loop.call_soon(ran.append, 'ran')
    run_loop_until(host_ended, loop)
    assert ran == []
