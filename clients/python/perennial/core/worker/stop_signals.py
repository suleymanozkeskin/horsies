"""The stop signals of the process while a `serve` call runs."""

from __future__ import annotations

import signal
from collections.abc import Callable, Generator
from contextlib import contextmanager
from types import FrameType

from perennial.core.worker.serve_end import StopSignal

type _Handler = Callable[[int, FrameType | None], object] | int
"""What `signal.signal` gives and takes: a function, or one of `signal.SIG_DFL` and `signal.SIG_IGN`."""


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
