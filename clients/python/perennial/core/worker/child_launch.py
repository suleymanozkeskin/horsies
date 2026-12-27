"""Entry of a child of a worker that the user's own program started (`python -m perennial.core.worker.child_launch`).

Kept apart from `child_entry`: this module runs as `__main__`, and the child start must live in the one module that
`app.serve()` reads.
"""

from __future__ import annotations

import os
import pkgutil
import runpy
import sys
from typing import NoReturn

import perennial._core as _core
from perennial.core.worker.arguments import BadArguments
from perennial.core.worker.child_entry import MODULE_KIND, SCRIPT_KIND, ChildStart, child_host_started, record_child_start
from perennial.core.worker.child_main import (
    end_child,
    install_child_signal_handlers,
    report_boot_failure,
    write_bad_arguments_line,
)


def _read_child_words(words: list[str]) -> tuple[str, str, list[str], ChildStart] | BadArguments:
    """`(kind, target, program arguments, start)` from the words after the module name; `BadArguments` when the words
    are not `script|module TARGET [ARGUMENTS...] FD WORKER_PID` with `FD >= 0` and `WORKER_PID > 0`."""
    if len(words) < 4 or words[0] not in (SCRIPT_KIND, MODULE_KIND):
        return BadArguments(f'expected a kind ({SCRIPT_KIND} or {MODULE_KIND}), a target, a socket fd and a worker pid, got {words!r}')
    try:
        start = ChildStart(socket_fd=int(words[-2]), worker_pid=int(words[-1]))
    except ValueError:
        return BadArguments(f'the socket fd and the worker pid must be integers, got {words[-2]!r} and {words[-1]!r}')
    if start.socket_fd < 0 or start.worker_pid <= 0:
        return BadArguments(f'the socket fd must not be negative and the worker pid must be positive, got {start.socket_fd} and {start.worker_pid}')
    return words[0], words[1], words[2:-2], start


def _take_import_path_of_script(path: str) -> None:
    """Give `sys.path` the first entry that Python gave the worker for its program `path`, in place of the current
    folder, which `-m` put there for this process.

    The entry of a script is its folder, with links followed. A folder or an archive that holds a `__main__` module is
    its own entry, and `runpy.run_path` adds it. With `-P` and `-I` Python adds no entry, so nothing changes.
    """
    if sys.flags.safe_path:
        return
    del sys.path[0]
    if pkgutil.get_importer(path) is None:
        sys.path.insert(0, os.path.dirname(os.path.realpath(path)))


def main(words: list[str]) -> NoReturn:
    """Runs the worker's program in this child. Exits with the code of the child host when the program serves; exits
    with the boot failed code, and one stderr line, when the program ends another way. The worker gets the error of a
    program that raised before `app.serve()`."""
    install_child_signal_handlers()
    numbers = _core.protocol_numbers()
    parsed = _read_child_words(words)
    if isinstance(parsed, BadArguments):
        write_bad_arguments_line(parsed.cause)
        os._exit(numbers.bad_arguments_exit_code)
    kind, target, program_arguments, start = parsed
    record_child_start(start)
    try:
        sys.argv = [target, *program_arguments]
        if kind == SCRIPT_KIND:
            _take_import_path_of_script(target)
            runpy.run_path(target, run_name='__main__')
        else:
            # `-m` gave this process the same first import path that it gave the worker.
            runpy.run_module(target, run_name='__main__', alter_sys=True)
    except SystemExit as exit_request:
        sys.stderr.write(f'perennial child: the program ended {_moment()} app.serve() ({exit_request.code!r})\n')
    except BaseException as error:
        sys.stderr.write(f'perennial child: the program raised {_moment()} app.serve(): {error!r}\n')
        if not child_host_started():
            report_boot_failure(start.socket_fd, error, 'APP_LOAD_FAILED')
    else:
        sys.stderr.write(f'perennial child: the program ended {_moment()} app.serve()\n')
    end_child(numbers.boot_failed_exit_code)


def _moment() -> str:
    """Where the program of this child ended: before its `app.serve()`, or beside the `serve()` that still ran."""
    return 'beside' if child_host_started() else 'before'


if __name__ == '__main__':
    main(sys.argv[1:])
