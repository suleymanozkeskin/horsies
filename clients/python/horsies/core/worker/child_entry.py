"""A child of a worker that the user's own program started with `app.serve()`.

The worker starts each child as `python <interpreter options> -m horsies.core.worker.child_launch script <path>
<arguments> <socket descriptor> <worker pid>` (or `module <name> ...`; `import_path` has the form for a program that changed
`sys.path`). `child_launch` records the child start here, then
runs the program of the worker again with its own arguments (`runpy`, `__main__`). When that program reaches `app.serve()`,
`serve()` finds the child start and serves as the child. A program that ends without reaching `serve()` ends the child
without a handshake; the worker reports the exit.
"""

from __future__ import annotations

import asyncio
import contextlib
import sys
import threading
from collections.abc import Generator
from dataclasses import dataclass
from typing import TYPE_CHECKING, NoReturn

from horsies._codes import ServeInvalid
from horsies._reasons import CallName, HorsiesDefect, InvalidCall, InvalidCallCode, ReasonSubject
from horsies.core.settings import app_locator_of_this_process
from horsies.core.worker.import_path import module_arguments
from horsies.core.worker.rerun_entry import (
    ModuleEntry,
    NotRerunnableEntry,
    ScriptEntry,
    WorkerEntry,
    read_worker_entry,
)

if TYPE_CHECKING:
    from horsies._app_calls import AsyncHorsies
    from horsies._blocking_calls import Horsies

CHILD_LAUNCH_MODULE = 'horsies.core.worker.child_launch'
PRELOAD_MODULE = 'horsies.core.worker.preload_main'
SCRIPT_KIND = 'script'
MODULE_KIND = 'module'
LOCATOR_KIND = 'locator'
"""The entry of a child of `horsies worker <app>` in the command line of the preload process: the next word is the
locator of the app."""


@dataclass(frozen=True)
class ChildStart:
    """What the worker passed to this child process."""

    socket_fd: int
    worker_pid: int


_child_start: ChildStart | None = None


def record_child_start(start: ChildStart) -> None:
    """Called once by `child_launch` before the program of the worker runs again."""
    global _child_start
    _child_start = start


_child_host_started = False


def child_host_started() -> bool:
    """Whether the program of this child reached `app.serve()`: from then on the core host owns the socket to the worker."""
    return _child_host_started


def current_child_start() -> ChildStart | None:
    """The child start of this process; `None` in the worker."""
    return _child_start


def _child_start_arguments(entry: WorkerEntry, module_of_horsies: str) -> list[str] | None:
    match entry:
        case ScriptEntry(interpreter_options=options, path=path, arguments=arguments):
            return [*options, *module_arguments(module_of_horsies, [SCRIPT_KIND, path, *arguments])]
        case ModuleEntry(interpreter_options=options, module=module, arguments=arguments):
            return [*options, *module_arguments(module_of_horsies, [MODULE_KIND, module, *arguments])]
        case NotRerunnableEntry():
            return None


def child_launch_arguments(entry: WorkerEntry) -> list[str] | None:
    """The arguments (after the interpreter) of a child for `entry`; `None` when the entry cannot be run again."""
    return _child_start_arguments(entry, CHILD_LAUNCH_MODULE)


def preload_launch_arguments(entry: WorkerEntry) -> list[str] | None:
    """The arguments (after the interpreter) of the preload process whose children run `entry`; `None` when the entry
    cannot be run again."""
    return _child_start_arguments(entry, PRELOAD_MODULE)


_serve_runs = threading.Lock()
"""Held while a `serve` of this process runs, in either form of the client."""


@contextlib.contextmanager
def the_one_serve_of_this_process() -> Generator[None, None, None]:
    """Holds the place of the one running `serve` of this process until the block ends, in each way that it can end.

    A child of a worker runs the program of the worker again, and each `serve` in it would read the one socket to the
    worker. So a program serves one app at a time; a second `serve` is a mistake of the program.

    Raises:
        HorsiesDefect: another `serve` of this process runs. That one goes on.
    """
    if not _serve_runs.acquire(blocking=False):
        raise HorsiesDefect('app.serve', 'a worker of this program runs already: serve one app for each process')
    try:
        yield
    finally:
        _serve_runs.release()


def _serve_as_child_blocking(app: AsyncHorsies | Horsies, start: ChildStart) -> NoReturn:
    from horsies.core.worker.child_main import end_child, run_child_with_app

    global _child_host_started
    _child_host_started = True
    end_child(run_child_with_app(start.socket_fd, start.worker_pid, app))


async def enter_serve_async(app: AsyncHorsies, *, has_worker: bool) -> InvalidCall[ServeInvalid] | None:
    """Called first by `AsyncHorsies.serve`. In a child it serves as the child and never returns. In the worker it
    returns the refusal for an entry that no child can run again, or `None`. Nothing is started by a refusal."""
    start = current_child_start()
    if start is not None:
        await asyncio.to_thread(_serve_as_child_blocking, app, start)
    return _refusal_of_unrerunnable_entry(has_worker=has_worker)


def enter_serve_blocking(app: Horsies, *, has_worker: bool) -> InvalidCall[ServeInvalid] | None:
    """Called first by `Horsies.serve`; as `enter_serve_async`."""
    start = current_child_start()
    if start is not None:
        _serve_as_child_blocking(app, start)
    return _refusal_of_unrerunnable_entry(has_worker=has_worker)


def _refusal_of_unrerunnable_entry(*, has_worker: bool) -> InvalidCall[ServeInvalid] | None:
    if not has_worker or app_locator_of_this_process() is not None:
        return None
    entry = read_worker_entry(list(sys.orig_argv), interactive=bool(sys.flags.interactive))
    match entry:
        case NotRerunnableEntry(reason=reason, detail=detail):
            return InvalidCall(
                code=InvalidCallCode.WORKER_ENTRY_NOT_RERUNNABLE,
                field='sys.orig_argv',
                subject=ReasonSubject(call=CallName.SERVE, target=None),
                detail=(
                    f'{reason.value}: the entry {detail!r} cannot be run again by a child. Start the worker from a '
                    'script file or with `python -m module`, or with `horsies worker <app>`.'
                ),
            )
        case ScriptEntry() | ModuleEntry():
            return None
