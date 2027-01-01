"""The stop signals of a worker process: before its `serve` call, and while the call runs."""

from __future__ import annotations

import os
import signal
from collections.abc import Callable, Generator
from contextlib import contextmanager
from types import FrameType
from typing import Final

from perennial.core.worker.serve_end import StopSignal

type _Handler = Callable[[int, FrameType | None], object] | int
"""What `signal.signal` gives and takes: a function, or one of `signal.SIG_DFL` and `signal.SIG_IGN`."""


STOPPED_BEFORE_SERVE_EXIT_STATUS: Final[int] = 128 + signal.SIGTERM
"""The exit status of a command that got `SIGTERM` before `serve`: the one that a shell shows for an end by that signal."""


def _end_the_process(_signum: int, _frame: FrameType | None) -> None:
    os._exit(STOPPED_BEFORE_SERVE_EXIT_STATUS)


def end_at_sigterm_until_serve() -> None:
    """From now on `SIGTERM` ends the process at once with `STOPPED_BEFORE_SERVE_EXIT_STATUS`. Nothing was claimed yet.

    The default action of the signal is no substitute: the kernel drops a signal with no handler when the process is the
    first one of a container. `stop_signals_go_to` takes the signal over, and a handler that the module of the user
    installs replaces this one. Call it on the main thread.
    """
    signal.signal(signal.SIGTERM, _end_the_process)


@contextmanager
def stop_signals_go_to(stop_signal: StopSignal) -> Generator[None]:
    """SIGINT and SIGTERM trigger `stop_signal` inside the block. After it, the handlers from before the block are back.

    A handler that an event loop holds (`loop.add_signal_handler`) stays registered in its loop: the loop still calls it
    inside the block, and it is whole after the block. A handler that no Python code installed cannot be put back: the
    handler of this block stays, and it does nothing after the end of `serve`.

    Only the main thread can install a handler. In another thread the block changes nothing, and `serve` ends by its
    stop signal alone.
    """

    def on_stop(_signum: int, _frame: FrameType | None) -> None:
        stop_signal.trigger()

    earlier: list[tuple[signal.Signals, _Handler]] = []
    for stop in (signal.SIGINT, signal.SIGTERM):
        try:
            handler = signal.signal(stop, on_stop)
        # kein-slop: ignore[no-swallowed-failure] -- a thread that is not the main thread cannot install a handler: the handlers of the program stay, and `serve` still ends by its stop signal
        except ValueError:
            break
        if handler is not None:
            earlier.append((stop, handler))
    try:
        yield
    finally:
        for stop, handler in earlier:
            signal.signal(stop, handler)
