"""A child of a worker that the user's own program started with `app.serve()`.

The worker starts each child as `python <interpreter options> -m perennial.core.worker.child_launch script <path>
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
from typing import TYPE_CHECKING, NoReturn, final

from perennial._codes import ServeInvalid
from perennial._reasons import CallName, PerennialDefect, InvalidCall, InvalidCallCode, ReasonSubject
from perennial.core.settings import app_locator_of_this_process
from perennial.core.worker.import_path import words_before_the_module
from perennial.core.worker.rerun_entry import (
    EntryNotRerunnable,
    ModuleEntry,
    NotRerunnableEntry,
    ScriptEntry,
    WorkerEntry,
    read_worker_entry,
)

if TYPE_CHECKING:
    from perennial._app_calls import AsyncPerennial
    from perennial._blocking_calls import Perennial

CHILD_LAUNCH_MODULE = 'perennial.core.worker.child_launch'
PRELOAD_MODULE = 'perennial.core.worker.preload_main'
SCRIPT_KIND = 'script'
MODULE_KIND = 'module'
LOCATOR_KIND = 'locator'
"""The entry of a child of `perennial worker <app>` in the command line of the preload process: the next word is the
locator of the app."""


@dataclass(frozen=True, slots=True)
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
    """Whether the thread of the core host of this child started: from then on the host owns the socket to the worker."""
    return _child_host_started


def note_child_host_started() -> None:
    """Called once by the child, as soon as the thread of its core host started."""
    global _child_host_started
    _child_host_started = True


def current_child_start() -> ChildStart | None:
    """The child start of this process; `None` in the worker."""
    return _child_start


@final
@dataclass(frozen=True, slots=True)
class LaunchArguments:
    """The arguments (after the interpreter) of a child that runs the program of the worker again, and of the preload
    process whose children run it."""

    child: list[str]
    preload: list[str]


def launch_arguments(entry: WorkerEntry) -> LaunchArguments | None:
    """The arguments that run `entry` again; `None` when the entry cannot be run again."""
    match entry:
        case ScriptEntry(interpreter_options=options, path=path, arguments=arguments):
            before, program = [*options, *words_before_the_module()], (SCRIPT_KIND, path, *arguments)
        case ModuleEntry(interpreter_options=options, module=module, arguments=arguments):
            before, program = [*options, *words_before_the_module()], (MODULE_KIND, module, *arguments)
        case NotRerunnableEntry():
            return None
    return LaunchArguments(child=[*before, CHILD_LAUNCH_MODULE, *program], preload=[*before, PRELOAD_MODULE, *program])


_serve_runs = threading.Lock()
"""Held while a `serve` of this process runs, in either form of the client."""


@contextlib.contextmanager
def the_one_serve_of_this_process() -> Generator[None, None, None]:
    """Holds the place of the one running `serve` of this process until the block ends, in each way that it can end.

    A child of a worker runs the program of the worker again, and each `serve` in it would read the one socket to the
    worker. So a program serves one app at a time; a second `serve` is a mistake of the program.

    Raises:
        PerennialDefect: another `serve` of this process runs. That one goes on.
    """
    if not _serve_runs.acquire(blocking=False):
        raise PerennialDefect('app.serve', 'a worker of this program runs already: serve one app for each process')
    try:
        yield
    finally:
        _serve_runs.release()


def _serve_as_child_blocking(app: AsyncPerennial | Perennial, start: ChildStart) -> NoReturn:
    from perennial.core.worker.child_main import serve_child_to_its_end

    serve_child_to_its_end(start.socket_fd, start.worker_pid, app)


async def enter_serve_async(app: AsyncPerennial, *, has_worker: bool) -> InvalidCall[ServeInvalid] | None:
    """Called first by `AsyncPerennial.serve`. In a child it serves as the child and never returns. In the worker it
    returns the refusal for an entry that no child can run again, or `None`. Nothing is started by a refusal."""
    start = current_child_start()
    if start is not None:
        await asyncio.to_thread(_serve_as_child_blocking, app, start)
    return _refusal_of_unrerunnable_entry(has_worker=has_worker)


def enter_serve_blocking(app: Perennial, *, has_worker: bool) -> InvalidCall[ServeInvalid] | None:
    """Called first by `Perennial.serve`; as `enter_serve_async`."""
    start = current_child_start()
    if start is not None:
        _serve_as_child_blocking(app, start)
    return _refusal_of_unrerunnable_entry(has_worker=has_worker)


def text_of_unrerunnable_entry(reason: EntryNotRerunnable, entry: str) -> str:
    """The cause and the repair for a command line that a child cannot run again."""
    match reason:
        case EntryNotRerunnable.SCRIPT_PATH_NOT_FOUND:
            return (
                f'{reason.value}: the script {entry!r} is not there, seen from the present directory of the process, so no '
                'child can run it. Keep the file, and do not change the directory before `serve`.'
            )
        case (
            EntryNotRerunnable.INTERACTIVE_INTERPRETER
            | EntryNotRerunnable.ENTRY_MISSING
            | EntryNotRerunnable.COMMAND_TEXT
            | EntryNotRerunnable.SCRIPT_FROM_STDIN
        ):
            return (
                f'{reason.value}: the entry {entry!r} cannot be run again by a child. Start the worker from a '
                'script file or with `python -m module`, or with `perennial worker <app>`.'
            )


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
                detail=text_of_unrerunnable_entry(reason, detail),
            )
        case ScriptEntry() | ModuleEntry():
            return None
