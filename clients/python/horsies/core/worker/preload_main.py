"""Linux preload parent process (`python -m horsies.core.worker.preload_main`).

Imports user code while `horsies._core.core_state() == 'not_started'`, then forks
worker child processes on demand using double-fork reparenting to the worker parent.
"""

from __future__ import annotations

import array
import os
import socket
import sys
from typing import Any, Final

import horsies._core as _core
from horsies.core.logging import configure_logging
from horsies.core.worker import load_app_object
from horsies.core.worker.child_main import install_child_signal_handlers, run_child_with_app

_READ_CHUNK_BYTES: Final[int] = 4096
_REPARENT_WAIT_SECONDS: Final[float] = 1.0
_REPARENT_POLL_SECONDS: Final[float] = 0.002
_PID_READ_BYTES: Final[int] = 32
_FD_CMSG_SPACE: Final[int] = socket.CMSG_SPACE(array.array('i').itemsize)


def _send_all(sock: socket.socket, data: bytes) -> None:
    view = memoryview(data)
    sent = 0
    while sent < len(data):
        n = sock.send(view[sent:])
        if n <= 0:
            raise OSError('preload socket closed while writing')
        sent += n


def _read_init_frame(sock: socket.socket) -> dict[str, object]:
    reader = _core.PreloadFrameReader()
    while True:
        frame = reader.next_frame()
        if frame is not None:
            meta, body = frame
            return _core.decode_init_frame(meta, body)
        chunk = sock.recv(_READ_CHUNK_BYTES)
        if not chunk:
            raise EOFError('worker closed preload socket before InitFrame')
        reader.push_bytes(chunk)


def _recv_spawn_request(sock: socket.socket, expected_byte: int) -> int | None:
    fds = array.array('i')
    msg, ancdata, _flags, _addr = sock.recvmsg(1, _FD_CMSG_SPACE)
    if not msg:
        return None
    if msg[0] != expected_byte:
        raise ValueError(f'unexpected spawn request byte {msg[0]!r}')
    for cmsg_level, cmsg_type, cmsg_data in ancdata:
        if cmsg_level == socket.SOL_SOCKET and cmsg_type == socket.SCM_RIGHTS:
            fds.frombytes(cmsg_data[: len(cmsg_data) - (len(cmsg_data) % fds.itemsize)])
    if len(fds) != 1:
        raise ValueError(f'expected 1 SCM_RIGHTS fd, received {len(fds)}')
    return int(fds[0])


def _double_fork_child(
    *,
    preload_sock: socket.socket,
    child_fd: int,
    worker_pid: int,
    app_obj: Any,
    reparent_failed_exit_code: int,
) -> int:
    """Double-fork so the grandchild is reparented to the worker parent (subreaper)."""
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
        except ChildProcessError:
            pass
    if not pid_bytes:
        raise OSError('intermediate fork failed before reporting grandchild pid')
    return int(pid_bytes.decode('ascii'))


def _parse_args(argv: list[str]) -> tuple[str | None, int, int] | None:
    app_locator: str | None = os.environ.get('HORSIES_APP_LOCATOR') or None
    positional: list[str] = []
    idx = 0
    while idx < len(argv):
        tok = argv[idx]
        if tok == '--app' and idx + 1 < len(argv):
            app_locator = argv[idx + 1]
            idx += 2
            continue
        positional.append(tok)
        idx += 1
    if len(positional) < 2:
        return None
    try:
        socket_fd = int(positional[0])
        worker_pid = int(positional[1])
    except ValueError:
        return None
    if socket_fd < 0 or worker_pid <= 0:
        return None
    return app_locator, socket_fd, worker_pid


def run_preload_loop(socket_fd: int, worker_pid: int, app_locator: str) -> int:
    """Run the preload parent handshake and fork loop until the worker closes the socket."""
    install_child_signal_handlers()
    nums = _core.protocol_numbers()
    sock = socket.fromfd(socket_fd, socket.AF_UNIX, socket.SOCK_STREAM)
    os.close(socket_fd)
    try:
        init = _read_init_frame(sock)
        log_level = str(init.get('log_level', 'INFO'))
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
            child_fd = _recv_spawn_request(sock, nums.spawn_request_byte)
            if child_fd is None:
                return 0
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
                _send_all(sock, _core.encode_child_forked(grand_pid))
            except BaseException as exc:
                try:
                    os.close(child_fd)
                except OSError:
                    pass
                _send_all(sock, _core.encode_fork_failed(str(exc)))
    except EOFError:
        return nums.parent_gone_exit_code
    except ValueError:
        return nums.bad_parent_frame_exit_code
    finally:
        sock.close()


def main(argv: list[str] | None = None) -> None:
    """CLI entry point for the Linux preload parent process."""
    install_child_signal_handlers()
    nums = _core.protocol_numbers()
    parsed = _parse_args(sys.argv[1:] if argv is None else argv)
    if parsed is None:
        os._exit(nums.bad_arguments_exit_code)
    app_locator, socket_fd, worker_pid = parsed
    if not app_locator:
        os._exit(nums.bad_arguments_exit_code)
    exit_code = run_preload_loop(socket_fd, worker_pid, app_locator)
    os._exit(exit_code)


if __name__ == '__main__':
    main()
