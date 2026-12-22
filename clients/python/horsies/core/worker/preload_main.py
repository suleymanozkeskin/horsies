"""Linux preload parent process (`python -m horsies.core.worker.preload_main`).

Imports user code while `horsies._core.core_state() == 'not_started'`, then forks
worker child processes on demand using double-fork reparenting to the worker parent.
"""

from __future__ import annotations

import array
import os
import socket
import sys
from dataclasses import dataclass
from typing import Final, final

import horsies._core as _core
from horsies.core.bridge_dict import BridgeDict
from horsies._reasons import HorsiesDefect
from horsies.core.logging import configure_logging
from horsies.core.settings import forget_app_locator
from horsies.core.worker import load_app_object
from horsies.core.worker.arguments import BadArguments, parse_process_arguments
from horsies.core.worker.child_main import install_child_signal_handlers, run_child_with_app

_READ_CHUNK_BYTES: Final[int] = 4096
_REPARENT_WAIT_SECONDS: Final[float] = 1.0
_REPARENT_POLL_SECONDS: Final[float] = 0.002
_PID_READ_BYTES: Final[int] = 32
_FD_CMSG_SPACE: Final[int] = socket.CMSG_SPACE(array.array('i').itemsize)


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
class ForkFailed:
    """The intermediate process of a double fork reported no grandchild pid."""

    cause: str


def _send_all(sock: socket.socket, data: bytes) -> None:
    view = memoryview(data)
    sent = 0
    while sent < len(data):
        n = sock.send(view[sent:])
        if n <= 0:
            raise HorsiesDefect('preload', 'the preload socket accepted no bytes while the parent still waited')
        sent += n


def _read_init_frame(sock: socket.socket) -> BridgeDict | ParentClosed | BadParentFrame:
    reader = _core.PreloadFrameReader()
    while True:
        try:
            frame = reader.next_frame()
            if frame is not None:
                meta, body = frame
                return _core.decode_init_frame(meta, body)
            chunk = sock.recv(_READ_CHUNK_BYTES)
            if not chunk:
                return ParentClosed()
            reader.push_bytes(chunk)
        except ValueError as err:  # the extension refuses bytes that are no frame
            return BadParentFrame(str(err))


def _recv_spawn_request(sock: socket.socket, expected_byte: int) -> SpawnRequest | ParentClosed | BadParentFrame:
    fds = array.array('i')
    msg, ancdata, _flags, _addr = sock.recvmsg(1, _FD_CMSG_SPACE)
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


def _double_fork_child(
    *,
    preload_sock: socket.socket,
    child_fd: int,
    worker_pid: int,
    # SAFETY: `app_obj` is the object that the locator names, of any type; `run_child_with_app` refuses anything but `AsyncHorsies` or `Horsies`.
    app_obj: object,
    reparent_failed_exit_code: int,
) -> int | ForkFailed:
    """Double-fork so the grandchild is reparented to the worker parent (subreaper).

    Answers the grandchild pid, or `ForkFailed` when the intermediate process reported no pid. A failure of
    `os.fork` itself closes the pipe and raises its `OSError` to the caller.
    """
    r_fd, w_fd = os.pipe()
    try:
        mid_pid = os.fork()
    except BaseException:
        os.close(r_fd)
        os.close(w_fd)
        raise

    if mid_pid == 0:
        # Intermediate process: fork grandchild, report grandchild pid, exit immediately.
        os.close(r_fd)
        try:
            grand_pid = os.fork()
        except BaseException:
            os.close(w_fd)
            os._exit(1)
        if grand_pid == 0:
            os.close(w_fd)
            preload_sock.close()
            try:
                os.setsid()
            # kein-slop: ignore[no-swallowed-failure] -- OSError means the process already leads its session; the double fork needs no second one
            except OSError:
                pass
            if os.getppid() != worker_pid and sys.platform == 'linux':
                # Wait briefly for intermediate parent to exit and reparent us.
                import time

                deadline = time.monotonic() + _REPARENT_WAIT_SECONDS
                while os.getppid() != worker_pid and time.monotonic() < deadline:
                    time.sleep(_REPARENT_POLL_SECONDS)
                if os.getppid() != worker_pid:
                    os._exit(reparent_failed_exit_code)
            exit_code = run_child_with_app(child_fd, worker_pid, app_obj)
            os._exit(exit_code)
        # Intermediate parent writes grandchild pid and exits.
        try:
            os.write(w_fd, str(grand_pid).encode('ascii'))
        finally:
            os.close(w_fd)
        os._exit(0)

    # Preload parent: read grandchild pid and reap intermediate child.
    os.close(w_fd)
    pid_bytes = bytearray()
    try:
        while True:
            part = os.read(r_fd, _PID_READ_BYTES)
            if not part:
                break
            pid_bytes.extend(part)
    finally:
        os.close(r_fd)
        try:
            os.waitpid(mid_pid, 0)
        # kein-slop: ignore[no-swallowed-failure] -- ChildProcessError means the intermediate process is already reaped
        except ChildProcessError:
            pass
    if not pid_bytes:
        return ForkFailed('intermediate fork failed before reporting grandchild pid')
    return int(pid_bytes.decode('ascii'))


def run_preload_loop(socket_fd: int, worker_pid: int, app_locator: str) -> int:
    """Run the preload parent handshake and fork loop until the worker closes the socket."""
    install_child_signal_handlers()
    nums = _core.protocol_numbers()
    sock = socket.fromfd(socket_fd, socket.AF_UNIX, socket.SOCK_STREAM)
    os.close(socket_fd)
    try:
        init = _read_init_frame(sock)
        if isinstance(init, ParentClosed):
            return nums.parent_gone_exit_code
        if isinstance(init, BadParentFrame):
            return nums.bad_parent_frame_exit_code
        log_level_value = init.get('log_level')
        if not isinstance(log_level_value, str) or not log_level_value:
            raise HorsiesDefect('preload.init', 'core fact missing: the init frame of the worker has no log level text')
        log_level = log_level_value
        configure_logging(log_level)

        if _core.core_state() != 'not_started':
            _send_all(sock, _core.encode_preload_refused('core started before preload import'))
            return nums.boot_failed_exit_code

        try:
            app_obj = load_app_object(app_locator)
        except BaseException as exc:
            _send_all(sock, _core.encode_preload_refused(f'app import failed: {exc}'))
            return nums.boot_failed_exit_code

        if _core.core_state() != 'not_started':
            _send_all(sock, _core.encode_preload_refused('app import started the horsies core runtime'))
            return nums.boot_failed_exit_code

        _send_all(sock, _core.encode_preload_ready(os.getpid()))

        while True:
            request = _recv_spawn_request(sock, nums.spawn_request_byte)
            if isinstance(request, ParentClosed):
                return 0
            if isinstance(request, BadParentFrame):
                return nums.bad_parent_frame_exit_code
            child_fd = request.child_fd
            try:
                if _core.core_state() != 'not_started':
                    os.close(child_fd)
                    _send_all(sock, _core.encode_fork_failed('core started in preload parent'))
                    return nums.core_stopped_exit_code
                grand_pid = _double_fork_child(
                    preload_sock=sock,
                    child_fd=child_fd,
                    worker_pid=worker_pid,
                    app_obj=app_obj,
                    reparent_failed_exit_code=nums.reparent_failed_exit_code,
                )
                os.close(child_fd)
                if isinstance(grand_pid, ForkFailed):
                    _send_all(sock, _core.encode_fork_failed(grand_pid.cause))
                    continue
                _send_all(sock, _core.encode_child_forked(grand_pid))
            except BaseException as exc:
                try:
                    os.close(child_fd)
                # kein-slop: ignore[no-swallowed-failure] -- OSError means the descriptor is already closed; the fork failure below is what the worker needs
                except OSError:
                    pass
                _send_all(sock, _core.encode_fork_failed(str(exc)))
    finally:
        sock.close()


def main(argv: list[str] | None = None) -> None:
    """CLI entry point for the Linux preload parent process."""
    install_child_signal_handlers()
    nums = _core.protocol_numbers()
    parsed = parse_process_arguments(sys.argv[1:] if argv is None else argv)
    if isinstance(parsed, BadArguments):
        sys.stderr.write(f'horsies preload: bad arguments: {parsed.cause}\n')
        sys.stderr.flush()
        os._exit(nums.bad_arguments_exit_code)
    app_locator, socket_fd, worker_pid = parsed.app_locator, parsed.socket_fd, parsed.worker_pid
    if not app_locator:
        sys.stderr.write('horsies preload: bad arguments: no app locator (--app or HORSIES_APP_LOCATOR)\n')
        sys.stderr.flush()
        os._exit(nums.bad_arguments_exit_code)
    forget_app_locator()
    exit_code = run_preload_loop(socket_fd, worker_pid, app_locator)
    os._exit(exit_code)


if __name__ == '__main__':
    main()
