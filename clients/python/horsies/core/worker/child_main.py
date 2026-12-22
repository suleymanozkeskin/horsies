"""Worker child process entry point (`python -m horsies.core.worker.child_main`).

Signal disposition:
- `SIGINT` is ignored (`SIG_IGN`) so terminal Ctrl-C stops only the worker parent.
- `SIGTERM` uses a Python no-op handler (not `SIG_IGN`) so subprocesses spawned by
  user code receive the default `SIGTERM` action across `exec`.

Execution:
- Installs signal handlers before importing user code.
- Starts an `asyncio` event loop on the main thread with a 100 ms `CoreHostLoop.turned()`
  ticker while `horsies._core.serve_child_blocking(...)` runs in a background thread.
- Exits via `os._exit(exit_code)` so core controls child shutdown and exit codes.
"""

from __future__ import annotations
# pyright: reportPrivateUsage=false

import asyncio
import errno
import os
import signal
import sys
import threading
from types import FrameType
from collections.abc import Callable
from typing import TYPE_CHECKING, Final, Literal, NoReturn

import horsies._core as _core
from horsies._reasons import HorsiesDefect
from horsies.core.compile import compile_app_code
from horsies.core.worker import load_app_object
from horsies.core.worker.arguments import BadArguments, parse_process_arguments

if TYPE_CHECKING:
    from horsies._app import ValueCodec, Worker
    from horsies._definitions import Definitions

_LOOP_TICK_SECONDS: Final[float] = 0.1
_HOST_THREAD_STACK_BYTES: Final[int] = 8 * 1024 * 1024
_HOST_THREAD_JOIN_TIMEOUT_SECONDS: Final[float] = 2.0

type AppParts = tuple[
    Definitions,
    Worker | None,
    ValueCodec | None,
    list[tuple[str, Callable[[object], None]]],
    Literal['TEXT', 'JSON'],
]
"""`(definitions, worker, value_codec, notice_handlers, log_format)` of an app. `log_format` is its `Telemetry.logs`."""


def _sigterm_noop(_signum: int, _frame: FrameType | None) -> None:
    """No-op Python handler so `SIGTERM` does not kill the child and resets to SIG_DFL on exec."""


def install_child_signal_handlers() -> None:
    """Install the child process signal dispositions (`SIGINT=SIG_IGN`, `SIGTERM=no-op`)."""
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    if hasattr(signal, 'SIGTERM'):
        signal.signal(signal.SIGTERM, _sigterm_noop)


# SAFETY: `app_obj` is the object that the locator names, of any type; the match below refuses anything but `AsyncHorsies` or `Horsies`.
def extract_app_parts(app_obj: object) -> AppParts:
    """Extract `(definitions, worker, value_codec, notice_handlers, log_format)` from `AsyncHorsies` or `Horsies`."""
    from horsies._app import AsyncHorsies
    from horsies._blocking import Horsies

    match app_obj:
        case AsyncHorsies():
            log_format = app_obj._core.log_format()
        case Horsies():
            log_format = app_obj._core.client.log_format()
        case _:
            raise HorsiesDefect(
                'worker',
                f'the loaded app object must be AsyncHorsies or Horsies, got {type(app_obj).__name__}',
            )
    return (
        app_obj._definitions,
        app_obj._worker,
        app_obj._value_codec,
        list(app_obj._notice_handlers),
        log_format,
    )


def _boot_failure_cause(error: BaseException) -> tuple[str, str | None]:
    """The core boot failure cause of an error before the child host starts: a resource shortage for EMFILE,
    ENFILE, ENOMEM or EAGAIN, else the event loop creation failure."""
    if isinstance(error, OSError) and error.errno is not None:
        shortage = {
            errno.EMFILE: 'EMFILE',
            errno.ENFILE: 'ENFILE',
            errno.ENOMEM: 'ENOMEM',
            errno.EAGAIN: 'EAGAIN',
        }.get(error.errno)
        if shortage is not None:
            return ('RESOURCE_SHORTAGE', shortage)
    return ('TASK_LOOP_CREATE_FAILED', None)


def _write_frame(socket_fd: int, frame: bytes) -> OSError | None:
    """Writes `frame` to `socket_fd` until it is written or the write gives no byte. `None` when the loop ended;
    the `OSError` of the write when it failed (the bytes written before it stay written). Nothing is retried."""
    view = memoryview(frame)
    try:
        while view:
            written = os.write(socket_fd, view)
            if written <= 0:
                break
            view = view[written:]
    except OSError as error:
        return error
    return None


def _report_boot_failure(socket_fd: int, error: BaseException) -> NoReturn:
    """Write the core's `boot_failed` frame of an error before the child host starts, then exit with the boot
    failed exit code."""
    cause, shortage = _boot_failure_cause(error)
    error_name = type(error).__name__
    detail = f'{error_name}: {error}'
    frame = _core.encode_boot_failed_frame(cause, shortage, error_name, detail)
    # The worker also learns the failure from the exit code below, so a failed write is reported on stderr and stops there.
    failure = _write_frame(socket_fd, frame)
    if failure is not None:
        sys.stderr.write(f'horsies child: cannot write the boot_failed frame: {failure}\n')
        sys.stderr.flush()
    os._exit(_core.protocol_numbers().boot_failed_exit_code)


# SAFETY: `app_obj` is the object that the locator names, of any type; `extract_app_parts` refuses anything but `AsyncHorsies` or `Horsies`.
def run_child_with_app(socket_fd: int, worker_pid: int, app_obj: object) -> int:
    """Serve a child host on `socket_fd` for `worker_pid` using an already-loaded app object. The signal
    dispositions are installed here only on the main thread; `child_entry` installs them before it uses a thread."""
    if threading.current_thread() is threading.main_thread():
        install_child_signal_handlers()
    definitions, worker, value_codec, notice_handlers, log_format = extract_app_parts(app_obj)
    host_loop = _core.CoreHostLoop()

    try:
        loop = asyncio.new_event_loop()
    except BaseException as error:
        _report_boot_failure(socket_fd, error)
    asyncio.set_event_loop(loop)
    code_dict = compile_app_code(
        definitions,
        worker=worker,
        value_codec=value_codec,
        event_loop=loop,
    )

    result_box: list[int] = [0]
    done_event = threading.Event()

    def _serve_thread() -> None:
        try:
            exit_code = _core.serve_child_blocking(
                socket_fd,
                worker_pid,
                code_dict,
                notice_handlers,
                host_loop,
                log_format,
            )
            result_box[0] = exit_code
        except BaseException as error:
            sys.stderr.write(f'horsies child: the core host failed: {type(error).__name__}: {error}\n')
            sys.stderr.flush()
            result_box[0] = _core.protocol_numbers().boot_failed_exit_code
        finally:
            done_event.set()
            try:
                loop.call_soon_threadsafe(loop.stop)
            # kein-slop: ignore[no-swallowed-failure] -- RuntimeError means the loop is already closed: there is nothing left to stop
            except RuntimeError:
                pass

    async def _heartbeat() -> None:
        while not done_event.is_set():
            try:
                host_loop.turned()
            # kein-slop: ignore[no-swallowed-failure] -- the next tick calls `turned` again; the ticker must keep the loop alive until the host thread is done
            except Exception:  # noqa: S110 -- the reason is on the kein-slop suppression line above
                pass
            await asyncio.sleep(_LOOP_TICK_SECONDS)

    prev_stack = threading.stack_size()
    try:
        try:
            threading.stack_size(_HOST_THREAD_STACK_BYTES)
        # kein-slop: ignore[no-swallowed-failure] -- a platform that refuses the stack size starts the host thread with its default stack
        except (ValueError, RuntimeError):
            pass
        worker_thread = threading.Thread(target=_serve_thread, name='horsies-child-host', daemon=True)
        worker_thread.start()
    finally:
        try:
            threading.stack_size(prev_stack)
        # kein-slop: ignore[no-swallowed-failure] -- restoring the stack size of this process after the thread started: a refusal leaves the size that the platform kept
        except (ValueError, RuntimeError):
            pass
    ticker_task = loop.create_task(_heartbeat())
    try:
        loop.run_forever()
    finally:
        ticker_task.cancel()
        try:
            loop.run_until_complete(asyncio.gather(ticker_task, return_exceptions=True))
        # kein-slop: ignore[no-swallowed-failure] -- shutdown of the ticker in a child that ends with os._exit: the exit code is already decided
        except Exception:  # noqa: S110 -- the reason is on the kein-slop suppression line above
            pass
        worker_thread.join(timeout=_HOST_THREAD_JOIN_TIMEOUT_SECONDS)
        try:
            loop.close()
        # kein-slop: ignore[no-swallowed-failure] -- closing the loop of a child that ends with os._exit: the exit code is already decided
        except Exception:  # noqa: S110 -- the reason is on the kein-slop suppression line above
            pass
    return result_box[0]


def write_bad_arguments_line(cause: str) -> None:
    """Writes the one stderr line of a child that cannot read its command line. Effects: stderr only; no exit."""
    sys.stderr.write(f'horsies child: bad arguments: {cause}\n')
    sys.stderr.flush()


def main(argv: list[str] | None = None) -> None:
    """CLI entry point invoked by the worker supervisor to start a child process."""
    install_child_signal_handlers()
    nums = _core.protocol_numbers()
    parsed = parse_process_arguments(sys.argv[1:] if argv is None else argv)
    if isinstance(parsed, BadArguments):
        write_bad_arguments_line(parsed.cause)
        os._exit(nums.bad_arguments_exit_code)
    app_locator, socket_fd, worker_pid = parsed.app_locator, parsed.socket_fd, parsed.worker_pid
    if not app_locator:
        sys.stderr.write('horsies child: bad arguments: no app locator (--app or HORSIES_APP_LOCATOR)\n')
        sys.stderr.flush()
        os._exit(nums.bad_arguments_exit_code)
    try:
        app_obj = load_app_object(app_locator)
    except BaseException as exc:
        sys.stderr.write(f'horsies child boot failed loading {app_locator!r}: {exc}\n')
        sys.stderr.flush()
        os._exit(nums.boot_failed_exit_code)
    exit_code = run_child_with_app(socket_fd, worker_pid, app_obj)
    os._exit(exit_code)


if __name__ == '__main__':
    main()
