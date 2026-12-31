"""The preload process of a Linux worker (`python -m perennial.core.worker.preload_main`).

It imports the library once, freezes the heap, and forks one child for each request of the worker, so the children share
those pages of memory. It runs no task and opens no connection. It stays single-threaded, and the Perennial core never
starts in it: a fork copies the calling thread alone, and the core of a child starts after the fork.

Each fork is a double fork. The middle process exits at once, so the child gets the worker as its parent: the worker
holds `PR_SET_CHILD_SUBREAPER` during the request. The worker reaps the child, and the end of this process touches no
running child.

A child runs the entry that `exec` would run for it (`child_main`, or `child_launch` for a worker that the user's own
program started). When this process cannot start, or a fork fails, the worker starts its children with `exec`.
"""

from __future__ import annotations

import array
import ctypes
import gc
import importlib
import logging
import os
import select
import signal
import socket
import sys
import threading
import time
import traceback
from dataclasses import dataclass
from enum import StrEnum
from typing import Final, NoReturn, assert_never, final

import perennial._core as _core
from perennial.core.exception_text import exception_end_text
from perennial.core.logging import PERENNIAL_LOGGER_NAME
from perennial.core.settings import forget_app_locator
from perennial.core.worker import app_of, child_launch, child_main, load_app_object
from perennial.core.worker.arguments import BadArguments
from perennial.core.worker.child_entry import LOCATOR_KIND, MODULE_KIND, SCRIPT_KIND

LIBRARY_MODULES: Final[tuple[str, ...]] = (
    'perennial',
    'perennial._app',
    'perennial._blocking',
    'perennial._context',
    'perennial._definitions',
    'perennial._outcomes',
    'perennial._catalog.wire_context',
    'perennial.core.codec',
    'perennial.core.compile',
    'perennial.core.durable',
    'perennial.core.graph',
    'perennial.core.held_calls',
    'perennial.core.lost_calls',
    'perennial.core.telemetry',
    'perennial.core.wire_reads',
    'perennial.core.wire_sends',
)
"""The library code that a child loads after its start. The code of the app stays out, so each child has its own."""

PRELOAD_PROCESS_NAME: Final = 'perennial-fork'
"""The name of this process in `ps -o comm`: its children fork from it and have its command line, so the name tells them
apart. Linux keeps 15 bytes of a name and drops the rest, so a longer name is not the one that `ps` shows."""

_PR_SET_PDEATHSIG: Final[int] = 1
_PR_SET_NAME: Final[int] = 15
_READ_CHUNK_BYTES: Final[int] = 4096
_INIT_FRAME_TIMEOUT_SECONDS: Final[float] = 30.0
"""The longest wait for the first frame of the worker, as in a child (`INIT_FRAME_TIMEOUT` of the core)."""
_REPARENT_WAIT_SECONDS: Final[float] = 5.0
"""The longest wait of a child for its new parent: the core waits as long for the answer to a fork request."""
_REPARENT_POLL_SECONDS: Final[float] = 0.0002
_PID_READ_BYTES: Final[int] = 32
_FD_CMSG_SPACE: Final[int] = socket.CMSG_SPACE(array.array('i').itemsize)
_STANDARD_STREAMS: Final[frozenset[int]] = frozenset({0, 1, 2})


class PreloadMode(StrEnum):
    """What the process imports before it forks. The values are the mode argument of the core."""

    LIBRARY = 'library'
    APP = 'app'


@final
@dataclass(frozen=True, slots=True)
class LocatorEntry:
    """Each child loads the app of `locator`."""

    locator: str


@final
@dataclass(frozen=True, slots=True)
class ProgramEntry:
    """Each child runs the program of the worker again. `words` are the kind, the target and the arguments that
    `child_launch` takes."""

    words: tuple[str, ...]


type ChildEntryWords = LocatorEntry | ProgramEntry


@final
@dataclass(frozen=True, slots=True)
class PreloadArguments:
    """The parsed command line of the preload process."""

    entry: ChildEntryWords
    socket_fd: int
    worker_pid: int
    mode: PreloadMode


@final
@dataclass(frozen=True, slots=True)
class ParentClosed:
    """The worker closed the preload socket."""


@final
@dataclass(frozen=True, slots=True)
class BadParentFrame:
    """The worker sent bytes that are not a spawn request or an init frame. `cause` names what was wrong."""

    cause: str


@final
@dataclass(frozen=True, slots=True)
class SpawnRequest:
    """The worker asked for one child. `child_fd` is the socket that the child serves."""

    child_fd: int


@final
@dataclass(frozen=True, slots=True)
class InitRead:
    """The init frame of the worker arrived, for a child program of this protocol version."""


@final
@dataclass(frozen=True, slots=True)
class ForkFailed:
    """A double fork gave no child. The preload process goes on."""

    cause: str


def _entry_of(words: list[str]) -> ChildEntryWords | None:
    """The entry that the words before the socket fd name; `None` for words that the client does not write."""
    kind, target = words[0], words[1]
    if kind == LOCATOR_KIND and target and len(words) == 2:
        return LocatorEntry(target)
    if kind in (SCRIPT_KIND, MODULE_KIND):
        return ProgramEntry(tuple(words))
    return None


def parse_preload_arguments(words: list[str]) -> PreloadArguments | BadArguments:
    """Reads `locator LOCATOR FD WORKER_PID MODE`, or `script|module TARGET [ARGUMENTS...] FD WORKER_PID MODE`. The core
    appends the last three words. Pure."""
    if len(words) < 5:
        return BadArguments(f'expected an entry, a socket fd, a worker pid and a mode, got {words!r}')
    *entry_words, fd_word, pid_word, mode_word = words
    entry = _entry_of(entry_words)
    if entry is None:
        return BadArguments(f'expected {LOCATOR_KIND}, {SCRIPT_KIND} or {MODULE_KIND} with a target, got {entry_words!r}')
    if not fd_word.isdecimal() or not pid_word.isdecimal() or int(pid_word) == 0:
        return BadArguments(f'the socket fd and the worker pid must be positive integers, got {fd_word!r} and {pid_word!r}')
    if mode_word not in tuple(PreloadMode):
        return BadArguments(f'expected the mode {PreloadMode.LIBRARY} or {PreloadMode.APP}, got {mode_word!r}')
    return PreloadArguments(entry, int(fd_word), int(pid_word), PreloadMode(mode_word))


def _send_all(sock: socket.socket, data: bytes) -> None:
    """Writes one frame. A failed write means that the worker is gone: the process ends."""
    try:
        sock.sendall(data)
    except OSError:
        os._exit(_core.protocol_numbers().parent_gone_exit_code)


def _read_init_frame(sock: socket.socket) -> InitRead | ParentClosed | BadParentFrame:
    """Reads the first frame, for at most `_INIT_FRAME_TIMEOUT_SECONDS`. The worker sends nothing after it before it
    gets the ready frame, so no byte of a spawn request is lost here."""
    reader = _core.PreloadFrameReader()
    sock.settimeout(_INIT_FRAME_TIMEOUT_SECONDS)
    try:
        while True:
            frame = reader.next_frame()
            if frame is not None:
                meta, body = frame
                _core.decode_init_frame(meta, body)
                return InitRead()
            chunk = sock.recv(_READ_CHUNK_BYTES)
            if not chunk:
                return ParentClosed()
            reader.push_bytes(chunk)
    except (ValueError, OSError) as error:  # the extension refuses bytes that are no frame; the wait ended
        return BadParentFrame(str(error))
    finally:
        sock.settimeout(None)


def _recv_spawn_request(sock: socket.socket, expected_byte: int) -> SpawnRequest | ParentClosed | BadParentFrame:
    fds = array.array('i')
    try:
        msg, ancdata, _flags, _addr = sock.recvmsg(1, _FD_CMSG_SPACE)
    except OSError:
        return ParentClosed()
    if not msg:
        return ParentClosed()
    if msg[0] != expected_byte:
        return BadParentFrame(f'unexpected spawn request byte {msg[0]!r}')
    for cmsg_level, cmsg_type, cmsg_data in ancdata:
        if cmsg_level == socket.SOL_SOCKET and cmsg_type == socket.SCM_RIGHTS:
            fds.frombytes(cmsg_data[: len(cmsg_data) - (len(cmsg_data) % fds.itemsize)])
    if len(fds) != 1:
        return BadParentFrame(f'expected 1 SCM_RIGHTS fd, received {len(fds)}')
    return SpawnRequest(int(fds[0]))


def _sockets_of_this_process(preload_fd: int) -> list[int]:
    """The socket descriptors that every child would share. The standard streams stay out: under a supervisor they can
    be sockets, and every process shares them on purpose."""
    found: list[int] = []
    for entry in os.listdir('/proc/self/fd'):
        fd = int(entry)
        if fd in _STANDARD_STREAMS or fd == preload_fd:
            continue
        try:
            target = os.readlink(f'/proc/self/fd/{fd}')
        # kein-slop: ignore[no-swallowed-failure] -- the descriptor of this listing is closed by now
        except OSError:
            continue
        if target.startswith('socket:'):
            found.append(fd)
    return found


def fork_refusal(preload_fd: int) -> str | None:
    """Why a fork from this process is not safe; `None` when it is. Linux only: it reads `/proc`.

    A fork copies a lock in the state in which another thread left it, and the children would share one connection.
    `/proc/self/task` also lists the threads that Python did not start.
    """
    current = threading.current_thread()
    threads = [thread.name for thread in threading.enumerate() if thread is not current]
    if threads:
        return f'threads started during the import: {threads}'
    os_threads = len(os.listdir('/proc/self/task'))
    if os_threads > 1:
        return f'{os_threads} OS threads run in this process, and a fork copies only one'
    core = _core.core_state()
    if core != 'not_started':
        return f'the import started the Perennial core ({core})'
    sockets = _sockets_of_this_process(preload_fd)
    if sockets:
        return f'the import opened sockets: descriptors {sockets}'
    return None


def _import_what_children_share(entry: ChildEntryWords, mode: PreloadMode) -> str | None:
    """Imports the library, and in the mode `APP` the app. Gives the reason when nothing can be shared.

    An exception of an import of the library is a defect and leaves this function.
    """
    for module in LIBRARY_MODULES:
        importlib.import_module(module)
    match mode, entry:
        case PreloadMode.LIBRARY, _:
            return None
        case PreloadMode.APP, LocatorEntry(locator=locator):
            try:
                # A child that a refusal concerns reports it itself, so its worker names it.
                _ = app_of(load_app_object(locator))
            except (Exception, SystemExit) as error:  # code of the user: any exception means that the app cannot be shared
                return f'app import failed: {exception_end_text(error)}'
            return None
        case PreloadMode.APP, ProgramEntry():
            return 'the app of a worker that starts from its own program cannot be imported before a fork'
        case _ as unreachable:
            assert_never(unreachable)


def _own_process_name() -> str:
    """The name that the interpreter has as a new process, which each child gets back. Empty on another platform."""
    if sys.platform != 'linux':
        return ''
    with open('/proc/self/comm', encoding='utf-8', errors='replace') as comm:
        return comm.read().rstrip('\n')


def _prctl(option: int, value: ctypes.c_ulong | ctypes.c_char_p) -> int:
    """`prctl(option, value, 0, 0, 0)` on Linux: the result of the C function, -1 with `errno` set when it failed.

    The C function is variadic, and the C library can read all four `unsigned long` arguments after the option for every
    option (musl does). So each call passes all four, each one as wide as an `unsigned long`: ctypes passes a Python int
    as a C `int`, whose upper bits a read of an `unsigned long` does not define.
    """
    unused = ctypes.c_ulong(0)
    result: int = ctypes.CDLL(None, use_errno=True).prctl(ctypes.c_int(option), value, unused, unused, unused)
    return result


def _set_process_name(name: str) -> None:
    """Sets the name of this process on Linux. A name that the kernel refuses changes nothing else."""
    if sys.platform == 'linux':
        _named = _prctl(_PR_SET_NAME, ctypes.c_char_p(name.encode('utf-8')))


def _bind_to_worker(worker_pid: int) -> None:
    """In the forked child: wait until the worker is the parent, then die with it.

    A fork clears the parent-death signal that `exec` children get from the spawner. The check after the `prctl` call
    closes the race with a worker that ended before it. Ends the process when the worker does not become the parent.
    A death signal that the kernel refuses ends nothing: the child logs one WARN line, and then the check of its parent
    and the end of its socket to the worker are its guards, as on a platform with no such signal.

    The pause is a `select` with no descriptor. `time.sleep` gives the kernel an end time on the monotonic clock, and a
    library that shifts the clock of the process (libfaketime) makes the kernel refuse it with EINVAL.
    """
    numbers = _core.protocol_numbers()
    deadline = time.monotonic() + _REPARENT_WAIT_SECONDS
    while os.getppid() != worker_pid:
        if time.monotonic() > deadline:
            os._exit(numbers.reparent_failed_exit_code)
        select.select([], [], [], _REPARENT_POLL_SECONDS)
    if sys.platform == 'linux' and _prctl(_PR_SET_PDEATHSIG, ctypes.c_ulong(signal.SIGKILL)) == -1:
        _warn_death_signal_refused(worker_pid, ctypes.get_errno())
    if os.getppid() != worker_pid:
        os._exit(numbers.parent_gone_exit_code)


def _warn_death_signal_refused(worker_pid: int, errno: int) -> None:
    """The one WARN line of a child whose parent-death signal the kernel refused with `errno`."""
    logging.getLogger(PERENNIAL_LOGGER_NAME).warning(
        'Child pid=%d: the kernel refused its parent-death signal (%s). It does not end at the end of worker pid=%d: '
        'it ends at the end of its socket to the worker, and it checked its parent once',
        os.getpid(),
        os.strerror(errno),
        worker_pid,
    )


def _run_entry(entry: ChildEntryWords, child_fd: int, worker_pid: int) -> None:
    """Runs in the child what `exec` would run for it. The programs end the process themselves."""
    start = [str(child_fd), str(worker_pid)]
    match entry:
        case LocatorEntry(locator=locator):
            arguments = ['--app', locator, *start]
            sys.argv = [child_main.__file__, *arguments]
            child_main.main(arguments)
        case ProgramEntry(words=words):
            sys.argv = [child_launch.__file__, *words, *start]
            child_launch.main([*words, *start])
        case _ as unreachable:
            assert_never(unreachable)


def _run_child(
    preload_sock: socket.socket, entry: ChildEntryWords, child_fd: int, pid_writer: int, worker_pid: int, child_name: str
) -> NoReturn:
    """The forked child, from its first step. Never returns or raises: nothing of the child may reach the code of the
    preload process that called the fork, whose exit code 0 would hide the failure from the worker."""
    try:
        os.close(pid_writer)
        preload_sock.close()
        os.setsid()
        _set_process_name(child_name)
        _bind_to_worker(worker_pid)
        _run_entry(entry, child_fd, worker_pid)
    except BaseException:  # the end of the process: an interpreter that `exec` started prints the error and ends with 1
        traceback.print_exc()
    finally:
        sys.stderr.flush()
        os._exit(1)


def _run_middle(
    preload_sock: socket.socket, entry: ChildEntryWords, child_fd: int, pid_writer: int, worker_pid: int, child_name: str
) -> NoReturn:
    """The middle process: forks the child, writes its pid, and exits, which gives the child to the worker."""
    try:
        child_pid = os.fork()
        if child_pid == 0:
            _run_child(preload_sock, entry, child_fd, pid_writer, worker_pid, child_name)
        os.write(pid_writer, str(child_pid).encode('ascii'))
    finally:
        os._exit(0)


def _flush_output() -> None:
    """Text in the buffers would be written once more by each fork."""
    for stream in (sys.stdout, sys.stderr):
        if stream is not None:
            stream.flush()


def _double_fork_child(
    preload_sock: socket.socket, entry: ChildEntryWords, child_fd: int, worker_pid: int, child_name: str
) -> int | ForkFailed:
    """The pid of a new child of the worker, or why there is none. Returns after the middle process is reaped."""
    _flush_output()
    try:
        pid_reader, pid_writer = os.pipe()
    except OSError as error:
        return ForkFailed(f'no pipe for the pid of the child: {error}')
    try:
        middle_pid = os.fork()
    except OSError as error:
        os.close(pid_reader)
        os.close(pid_writer)
        return ForkFailed(f'the fork failed: {error}')
    if middle_pid == 0:
        os.close(pid_reader)
        _run_middle(preload_sock, entry, child_fd, pid_writer, worker_pid, child_name)
    os.close(pid_writer)
    reported = os.read(pid_reader, _PID_READ_BYTES)
    os.close(pid_reader)
    os.waitpid(middle_pid, 0)
    if not reported:
        return ForkFailed('the middle process could not fork the child')
    return int(reported.decode('ascii'))


def _serve_fork_requests(sock: socket.socket, entry: ChildEntryWords, worker_pid: int, child_name: str) -> int:
    """Forks one child for each request until the worker closes the socket. Gives the exit code of this process."""
    numbers = _core.protocol_numbers()
    while True:
        request = _recv_spawn_request(sock, numbers.spawn_request_byte)
        match request:
            case ParentClosed():
                return 0
            case BadParentFrame(cause=cause):
                sys.stderr.write(f'Perennial preload: bad spawn request: {cause}\n')
                return numbers.bad_parent_frame_exit_code
            case SpawnRequest(child_fd=child_fd):
                child = _double_fork_child(sock, entry, child_fd, worker_pid, child_name)
                os.close(child_fd)
                answer = (
                    _core.encode_fork_failed(child.cause)
                    if isinstance(child, ForkFailed)
                    else _core.encode_child_forked(child)
                )
                _send_all(sock, answer)
            case _ as unreachable:
                assert_never(unreachable)


def run_preload(arguments: PreloadArguments) -> int:
    """Imports once, answers ready or refused, then serves the fork requests. Gives the exit code of this process."""
    numbers = _core.protocol_numbers()
    child_name = _own_process_name()
    _set_process_name(PRELOAD_PROCESS_NAME)
    sock = socket.socket(fileno=arguments.socket_fd)
    try:
        init = _read_init_frame(sock)
        match init:
            case ParentClosed():
                return numbers.parent_gone_exit_code
            case BadParentFrame(cause=cause):
                sys.stderr.write(f'Perennial preload: bad init frame: {cause}\n')
                return numbers.bad_parent_frame_exit_code
            case InitRead():
                pass
            case _ as unreachable:
                assert_never(unreachable)
        refusal = _import_what_children_share(arguments.entry, arguments.mode) or fork_refusal(sock.fileno())
        if refusal is not None:
            _send_all(sock, _core.encode_preload_refused(refusal))
            return numbers.boot_failed_exit_code
        gc.collect()
        # The collector writes to the header of each object that it visits, and a write copies the page. Frozen objects
        # are not visited, so their pages stay shared.
        gc.freeze()
        _send_all(sock, _core.encode_preload_ready(os.getpid()))
        return _serve_fork_requests(sock, arguments.entry, arguments.worker_pid, child_name)
    finally:
        sock.close()


def main(words: list[str]) -> NoReturn:
    """Entry of the preload process. The worker closes the socket to end it."""
    child_main.install_child_signal_handlers()
    parsed = parse_preload_arguments(words)
    if isinstance(parsed, BadArguments):
        sys.stderr.write(f'Perennial preload: bad arguments: {parsed.cause}\n')
        sys.stderr.flush()
        os._exit(_core.protocol_numbers().bad_arguments_exit_code)
    # Each child gets the locator as an argument, so no program of the app may read it from the environment.
    forget_app_locator()
    exit_code = run_preload(parsed)
    _flush_output()
    os._exit(exit_code)


if __name__ == '__main__':
    main(sys.argv[1:])
