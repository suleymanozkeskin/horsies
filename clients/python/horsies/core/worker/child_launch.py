"""Entry of a child of a worker that the user's own program started (`python -m horsies.core.worker.child_launch`).

Kept apart from `child_entry`: this module runs as `__main__`, and the child start must live in the one module that
`app.serve()` reads.
"""

from __future__ import annotations

import os
import runpy
import sys
from typing import NoReturn

import horsies._core as _core
from horsies.core.worker.arguments import BadArguments
from horsies.core.worker.child_entry import MODULE_KIND, SCRIPT_KIND, ChildStart, record_child_start
from horsies.core.worker.child_main import install_child_signal_handlers, write_bad_arguments_line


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


def main(words: list[str]) -> NoReturn:
    """Runs the worker's program in this child. Exits with the code of the child host when the program serves; exits
    with the program's own end otherwise."""
    install_child_signal_handlers()
    numbers = _core.protocol_numbers()
    parsed = _read_child_words(words)
    if isinstance(parsed, BadArguments):
        write_bad_arguments_line(parsed.cause)
        os._exit(numbers.bad_arguments_exit_code)
    kind, target, program_arguments, start = parsed
    record_child_start(start)
    try:
        if kind == SCRIPT_KIND:
            sys.argv = [target, *program_arguments]
            sys.path.insert(0, os.path.dirname(target))
            runpy.run_path(target, run_name='__main__')
        else:
            sys.argv = [target, *program_arguments]
            sys.path.insert(0, os.getcwd())
            runpy.run_module(target, run_name='__main__', alter_sys=True)
    except SystemExit as exit_request:
        code = exit_request.code
        sys.stderr.write(f'horsies child: the program ended before app.serve() ({code!r})\n')
    except BaseException as error:
        sys.stderr.write(f'horsies child: the program raised before app.serve(): {error!r}\n')
    else:
        sys.stderr.write('horsies child: the program ended without calling app.serve()\n')
    sys.stderr.flush()
    os._exit(numbers.boot_failed_exit_code)




if __name__ == '__main__':
    main(sys.argv[1:])
