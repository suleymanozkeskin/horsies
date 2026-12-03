"""The preload parent: one exec'd process that forks worker children.

Run as ``python -m horsies.core.worker.preload_main <socket fd> <worker pid>
<mode>``. Linux only.

It imports code once, freezes the heap, and forks a child for each request, so
children start in milliseconds and share those pages. It runs no task and opens
no connection. It stays single-threaded, because a fork copies only the calling
thread.

Each fork is a double fork. The middle process exits at once, so the child
reparents to the worker, which holds ``PR_SET_CHILD_SUBREAPER`` during the
spawn. The worker is then the real parent: it reaps the child, and the child's
parent-death signal follows the worker. The death of this process touches no
running child.
"""

from __future__ import annotations

import gc
import importlib
import os
import socket
import sys
import threading
import time
from collections.abc import Callable, Sequence
from typing import Final, NoReturn, assert_never

from horsies import _core as core
from horsies._core import core_state
from horsies.core.logging import configure_logging, get_logger
from horsies.core.worker.child_frames import (
    PROTOCOL_NUMBERS,
    ChildForkedFrame,
    ForkFailedFrame,
    PreloadFrame,
    PreloadReadyFrame,
    PreloadRefusedFrame,
    encode_preload_frame,
)
from horsies.core.worker.child_main import (
    BAD_ARGUMENTS_EXIT_CODE,
    BAD_PARENT_FRAME_EXIT_CODE,
    PARENT_GONE_EXIT_CODE,
    BootFn,
    ParentFrameReader,
    TaskRunners,
    bind_to_parent,
    boot_app,
    bounded_text,
    flush_output,
    ignore_stop_signals,
    open_parent_channel,
    production_runners,
    python_program_of,
    read_init_frame,
    restore_parent_state,
    serve,
)
from horsies.core.worker.config import ChildPreload

logger = get_logger('worker')

# A forked child runs ``child_main.serve`` after the reparent, so this code
# differs from every exit code of ``child_main``.
REPARENT_FAILED_EXIT_CODE: Final = PROTOCOL_NUMBERS.reparent_failed_exit_code
REPARENT_TIMEOUT_S: Final = 5.0
REPARENT_POLL_S: Final = 0.0002
MAX_REFUSAL_CHARS: Final = 4096
"""The longest reason of a refused preload (the core cuts the same); the
text is made valid UTF-8 first (``bounded_text``)."""
SPAWN_REQUEST: Final = bytes([PROTOCOL_NUMBERS.spawn_request_byte])
"""The one byte of a spawn request, sent with the socket of the child."""
# Importing these gives a child the library code that it would otherwise load
# after its start. Task code stays out, so module state stays per child.
LIBRARY_MODULES: Final[tuple[str, ...]] = (
    'horsies',
    'horsies.core.app',
    'horsies.core.brokers.postgres',
    'horsies.core.worker.child_runner',
    'horsies.core.worker.shared_runner',
)

PrepareFn = Callable[[core.InitFrame], BootFn]


def _send_frame(ctrl: socket.socket, frame: PreloadFrame) -> None:
    """Write one frame. A failed write means the worker is gone."""
    try:
        ctrl.sendall(encode_preload_frame(frame))
    except OSError:
        os._exit(PARENT_GONE_EXIT_CODE)


def _refuse(ctrl: socket.socket, reason: str) -> NoReturn:
    """Report why this process cannot fork, and exit."""
    _send_frame(ctrl, PreloadRefusedFrame(bounded_text(reason, MAX_REFUSAL_CHARS)))
    os._exit(1)


def _prepare_library(init: core.InitFrame) -> BootFn:
    """Import the library only. Each child still imports the app itself."""
    restore_parent_state(init)
    for module in LIBRARY_MODULES:
        importlib.import_module(module)
    return boot_app


def _prepare_app(init: core.InitFrame) -> BootFn:
    """Import the library and the app. Children then share module state.

    A child still runs the normal boot: the import cache makes that step
    cheap, and each child still runs its own hooks, opens its own pool and
    sets the task-send pool of its own kind. A broker that an import built
    here, with the task-send pool of ``init``, is discarded in each child.
    """
    from horsies.core.worker.child_runner import import_app_for_child, log_level_of

    boot = _prepare_library(init)
    program = python_program_of(init)
    _ = import_app_for_child(
        program.app_locator,
        program.imports,
        program.sys_path_roots,
        log_level_of(init.log_level),
        init.child_kind.task_send_pool,
    )
    return boot


def _open_socket_fds(ctrl_fd: int) -> list[int]:
    """Return the socket descriptors that a fork would share between children.

    The standard streams stay out: under a supervisor they can be sockets, and
    every process shares them on purpose.
    """
    found: list[int] = []
    for entry in os.listdir('/proc/self/fd'):
        fd = int(entry)
        if fd in (0, 1, 2, ctrl_fd):
            continue
        try:
            target = os.readlink(f'/proc/self/fd/{fd}')
        except OSError:
            # The descriptor of this listing, closed by now.
            continue
        if target.startswith('socket:'):
            found.append(fd)
    return found


def _os_thread_refusal() -> str | None:
    """Return why the OS threads of this process make a fork unsafe, or None.

    Threads that Python did not start (a native extension, the core runtime)
    are not in ``threading.enumerate()``; ``/proc/self/task`` lists every one.
    A count that cannot be read refuses, as the check cannot pass.
    """
    try:
        count = len(os.listdir('/proc/self/task'))
    except OSError as exc:
        return f'the OS threads of this process cannot be counted: {exc}'
    if count > 1:
        return f'{count} OS threads run in this process; a fork copies only one'
    return None


def fork_refusal(ctrl_fd: int) -> str | None:
    """Return why a fork from this process is not safe, or None.

    A fork copies a lock in whatever state another thread left it, and every
    child would share a socket on one connection. A started core refuses
    every call in a fork child, so it must not have started here.
    """
    current = threading.current_thread()
    threads = [thread.name for thread in threading.enumerate() if thread is not current]
    if threads:
        return f'threads started during import: {threads}'
    os_threads = _os_thread_refusal()
    if os_threads is not None:
        return os_threads
    core = core_state()
    if core != 'not_started':
        return f'the core of horsies._core is {core} in this process'
    sockets = _open_socket_fds(ctrl_fd)
    if sockets:
        return f'sockets opened during import: descriptors {sockets}'
    return None


def _wait_for_reparent(worker_pid: int) -> None:
    """Wait until the middle process is gone and the worker is the parent.

    ``serve`` binds this child to its real parent, so it must not run before.
    """
    deadline = time.monotonic() + REPARENT_TIMEOUT_S
    while os.getppid() != worker_pid:
        if time.monotonic() > deadline:
            os._exit(REPARENT_FAILED_EXIT_CODE)
        time.sleep(REPARENT_POLL_S)


def _run_child(
    child_fd: int,
    worker_pid: int,
    boot: BootFn,
    runners: TaskRunners,
) -> NoReturn:
    """Become a worker child. After a stop frame, ``serve`` ends the process."""
    os.setsid()
    _wait_for_reparent(worker_pid)
    serve(open_parent_channel(child_fd), worker_pid, boot, runners)


def _run_middle(
    ctrl: socket.socket,
    child_fd: int,
    write_end: int,
    worker_pid: int,
    boot: BootFn,
    runners: TaskRunners,
) -> NoReturn:
    """Fork the child, report its pid, and exit, which orphans the child."""
    try:
        child = os.fork()
    except OSError:
        os._exit(1)
    if child == 0:
        ctrl.close()
        os.close(write_end)
        _run_child(child_fd, worker_pid, boot, runners)
    try:
        os.write(write_end, str(child).encode('ascii'))
    finally:
        os._exit(0)


def _fork_child(
    ctrl: socket.socket,
    child_fd: int,
    worker_pid: int,
    boot: BootFn,
    runners: TaskRunners,
) -> PreloadFrame:
    """Run one double fork. Returns after the middle process is reaped."""
    # Anything buffered would otherwise print once more from each fork.
    flush_output()
    try:
        read_end, write_end = os.pipe()
    except OSError as exc:
        return ForkFailedFrame(bounded_text(f'{type(exc).__name__}: {exc}', MAX_REFUSAL_CHARS))
    try:
        middle = os.fork()
    except OSError as exc:
        os.close(read_end)
        os.close(write_end)
        return ForkFailedFrame(bounded_text(f'{type(exc).__name__}: {exc}', MAX_REFUSAL_CHARS))
    if middle == 0:
        os.close(read_end)
        _run_middle(ctrl, child_fd, write_end, worker_pid, boot, runners)
    os.close(write_end)
    reported = os.read(read_end, 32)
    os.close(read_end)
    os.waitpid(middle, 0)
    if not reported:
        return ForkFailedFrame('the middle process could not fork the child')
    return ChildForkedFrame(pid=int(reported))


def _serve_requests(
    ctrl: socket.socket,
    worker_pid: int,
    boot: BootFn,
    runners: TaskRunners,
) -> NoReturn:
    """Fork one child per request, until the worker closes the socket."""
    while True:
        try:
            message, fds, _flags, _address = socket.recv_fds(ctrl, 1, 1)
        except OSError:
            os._exit(PARENT_GONE_EXIT_CODE)
        if not message:
            os._exit(0)
        if message != SPAWN_REQUEST or len(fds) != 1:
            logger.critical('Worker sent a bad spawn request')
            os._exit(BAD_PARENT_FRAME_EXIT_CODE)
        frame = _fork_child(ctrl, fds[0], worker_pid, boot, runners)
        os.close(fds[0])
        _send_frame(ctrl, frame)


def run(
    ctrl: socket.socket,
    worker_pid: int,
    prepare: PrepareFn,
    runners: TaskRunners,
) -> NoReturn:
    """Prepare once, report, then serve spawn requests.

    Failure exits: an import that raises, or a state that is not safe to fork
    from, becomes a refused frame and exit 1. The worker decides what that
    means for this mode.
    """
    from horsies.core.worker.child_runner import log_level_of

    ignore_stop_signals()
    bind_to_parent(worker_pid)
    # Nothing follows the init frame on this socket before the ready frame,
    # so the reader holds no byte of a spawn request.
    init = read_init_frame(ctrl, ParentFrameReader(ctrl))
    configure_logging(log_level_of(init.log_level))
    try:
        boot = prepare(init)
    except (Exception, SystemExit) as exc:
        _refuse(ctrl, f'{type(exc).__name__}: {exc}')
    refusal = fork_refusal(ctrl.fileno())
    if refusal is not None:
        _refuse(ctrl, refusal)
    gc.collect()
    gc.freeze()
    _send_frame(ctrl, PreloadReadyFrame(pid=os.getpid()))
    _serve_requests(ctrl, worker_pid, boot, runners)


def parse_arguments(argv: Sequence[str]) -> tuple[int, int, ChildPreload] | None:
    """Return (socket fd, worker pid, mode), or None when they are invalid."""
    if len(argv) != 3 or not argv[0].isdecimal() or not argv[1].isdecimal():
        return None
    try:
        mode = ChildPreload(argv[2])
    except ValueError:
        return None
    return int(argv[0]), int(argv[1]), mode


def main(argv: Sequence[str]) -> NoReturn:
    """Program entry."""
    parsed = parse_arguments(argv)
    if parsed is None:
        sys.stderr.write(f'preload_main: bad arguments: {list(argv)!r}\n')
        sys.exit(BAD_ARGUMENTS_EXIT_CODE)
    fd, worker_pid, mode = parsed
    ctrl = socket.socket(fileno=fd)
    match mode:
        case ChildPreload.LIBRARY:
            run(ctrl, worker_pid, _prepare_library, production_runners())
        case ChildPreload.APP:
            run(ctrl, worker_pid, _prepare_app, production_runners())
        case ChildPreload.NO_PRELOAD:
            sys.stderr.write('preload_main: mode none starts no preload parent\n')
            sys.exit(BAD_ARGUMENTS_EXIT_CODE)
        case _ as unreachable:
            assert_never(unreachable)


if __name__ == '__main__':
    main(sys.argv[1:])
