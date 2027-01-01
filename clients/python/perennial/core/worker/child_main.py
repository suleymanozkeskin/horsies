"""Worker child process entry point (`python -m perennial.core.worker.child_main`).

Signal disposition:
- `SIGINT` is ignored (`SIG_IGN`) so terminal Ctrl-C stops only the worker parent.
- `SIGTERM` uses a Python no-op handler (not `SIG_IGN`) so subprocesses spawned by
  user code receive the default `SIGTERM` action across `exec`.

Execution:
- Installs signal handlers before importing user code.
- Starts an `asyncio` event loop on the main thread with a 100 ms `CoreHostLoop.turned()`
  ticker while `perennial._core.serve_child_blocking(...)` runs in a background thread.
- Exits via `os._exit(exit_code)` so core controls child shutdown and exit codes, after the last output of the child
  (`end_child`).
"""

from __future__ import annotations
# pyright: reportPrivateUsage=false

import asyncio
import atexit
import errno
import os
import signal
import sys
import threading
from types import FrameType
from collections.abc import Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Final, Literal, NoReturn, assert_never, final

import perennial._core as _core
from perennial._reasons import PerennialDefect
from perennial.core.compile import compile_app_code
from perennial.core.exception_text import exception_message
from perennial.core.settings import forget_app_locator
from perennial.core.worker import AppRefused, LoadedObject, NoCreateResult, app_of, load_app_object
from perennial.core.worker.arguments import BadArguments, parse_process_arguments
from perennial.core.worker.child_entry import child_host_started, note_child_host_started
from perennial.core.worker.child_loop import LoopOfTheChild, set_executor_and_task_factory

if TYPE_CHECKING:
    from perennial._app import ValueCodec, Worker
    from perennial._definitions import Definitions

_LOOP_TICK_SECONDS: Final[float] = 0.1
_HOST_THREAD_STACK_BYTES: Final[int] = 8 * 1024 * 1024
_HOST_THREAD_JOIN_TIMEOUT_SECONDS: Final[float] = 2.0

type AppParts = tuple[
    Definitions,
    Worker | None,
    ValueCodec | None,
    list[tuple[str, Callable[[object], None]]],
    _core.CoreClient,
]
"""`(definitions, worker, value_codec, notice_handlers, core_client)` of an app."""


def _sigterm_noop(_signum: int, _frame: FrameType | None) -> None:
    """No-op Python handler so `SIGTERM` does not kill the child and resets to SIG_DFL on exec."""


def install_child_signal_handlers() -> None:
    """Install the child process signal dispositions (`SIGINT=SIG_IGN`, `SIGTERM=no-op`)."""
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    if hasattr(signal, 'SIGTERM'):
        signal.signal(signal.SIGTERM, _sigterm_noop)


# SAFETY: `app_obj` is the object that the locator names, of any type; the match below refuses anything but `AsyncPerennial` or `Perennial`.
def extract_app_parts(app_obj: object) -> AppParts:
    """Extract `(definitions, worker, value_codec, notice_handlers, core_client)` from `AsyncPerennial` or `Perennial`."""
    from perennial._app import AsyncPerennial
    from perennial._blocking import Perennial

    match app_obj:
        case AsyncPerennial():
            core_client = app_obj._core
        case Perennial():
            core_client = app_obj._core.client
        case _:
            raise PerennialDefect(
                'worker',
                f'the loaded app object must be AsyncPerennial or Perennial, got {type(app_obj).__name__}',
            )
    return (
        app_obj._definitions,
        app_obj._worker,
        app_obj._value_codec,
        list(app_obj._notice_handlers),
        core_client,
    )


type BootFailureCause = Literal['APP_LOAD_FAILED', 'TASK_LOOP_CREATE_FAILED', 'THREAD_START_REFUSED']
"""The core causes of a failed boot that an error does not name by itself: the app, or the program of the worker, raised
before it could serve; the event loop of the bodies could not be created; the system gave no thread for the core host."""


def _boot_failure_cause(
    error: BaseException, otherwise: BootFailureCause = 'TASK_LOOP_CREATE_FAILED'
) -> tuple[str, str | None]:
    """The core boot failure cause of an error before the child host starts: a resource shortage for EMFILE,
    ENFILE, ENOMEM or EAGAIN, which can clear, else `otherwise`."""
    if isinstance(error, OSError) and error.errno is not None:
        shortage = {
            errno.EMFILE: 'EMFILE',
            errno.ENFILE: 'ENFILE',
            errno.ENOMEM: 'ENOMEM',
            errno.EAGAIN: 'EAGAIN',
        }.get(error.errno)
        if shortage is not None:
            return ('RESOURCE_SHORTAGE', shortage)
    return (otherwise, None)


@final
@dataclass(frozen=True, slots=True)
class ShortWrite:
    """A write of a frame gave no byte before every byte was written."""

    written: int
    total: int


def _write_frame(socket_fd: int, frame: bytes) -> OSError | ShortWrite | None:
    """Writes `frame` to `socket_fd` until it is written or the write gives no byte. `None` when every byte is written;
    `ShortWrite` when the write gave 0 or fewer bytes before the end; the `OSError` of the write when it failed (the
    bytes written before it stay written). Nothing is retried."""
    view = memoryview(frame)
    try:
        while view:
            written = os.write(socket_fd, view)
            if written <= 0:
                return ShortWrite(written=len(frame) - len(view), total=len(frame))
            view = view[written:]
    except OSError as error:
        return error
    return None


def report_boot_failure(socket_fd: int, error: BaseException, otherwise: BootFailureCause) -> NoReturn:
    """Tell the worker why this child cannot serve, then end the child with the boot failed exit code: write the core's
    `boot_failed` frame of `error` on `socket_fd`. Call it only before the child host starts, which owns the socket."""
    cause, shortage = _boot_failure_cause(error, otherwise)
    # A path in the text of an import error can hold bytes that are no UTF-8 (lone surrogates): the frame escapes them.
    detail = exception_message(error).encode('utf-8', 'backslashreplace').decode('utf-8')
    # The worker writes the name of the error before its text.
    frame = _core.encode_boot_failed_frame(cause, shortage, type(error).__name__, detail)
    # The worker also learns the failure from the exit code below, so a failed write is reported on stderr and stops there.
    failure = _write_frame(socket_fd, frame)
    match failure:
        case None:
            pass
        case OSError() as write_error:
            sys.stderr.write(f'perennial child: cannot write the boot_failed frame: {write_error}\n')
        case ShortWrite(written=written, total=total):
            sys.stderr.write(f'perennial child: short write of the boot_failed frame: wrote {written} of {total} bytes\n')
        case _ as unreachable:
            assert_never(unreachable)
    end_child(_core.protocol_numbers().boot_failed_exit_code)


def run_loop_until(host_ended: threading.Event, loop: asyncio.AbstractEventLoop) -> None:
    """Run `loop` until the core host set `host_ended` and stopped the loop.

    The core alone ends a child: every run of the child lives on the loop. Code of the app can stop the loop before
    that, with `loop.stop()`, or with a `SystemExit` or a `KeyboardInterrupt` that leaves a callback or a task that a
    body started (asyncio raises both out of the loop). The loop then runs again. The exit request of a task stays the
    exception of that task; one line on stderr names it. No failure exits.
    """
    while not host_ended.is_set():
        try:
            loop.run_forever()
        except (SystemExit, KeyboardInterrupt) as request:
            sys.stderr.write(
                f'perennial child: {type(request).__name__} left a callback or a task on the event loop of the task bodies; '
                'the child goes on, because only the worker ends it\n'
            )
            sys.stderr.flush()


# SAFETY: `app_obj` is the object that the locator names, of any type; `extract_app_parts` refuses anything but `AsyncPerennial` or `Perennial`.
def run_child_with_app(socket_fd: int, worker_pid: int, app_obj: object) -> int:
    """Serve a child host on `socket_fd` for `worker_pid` using an already-loaded app object. The signal
    dispositions are installed here only on the main thread; `child_entry` installs them before it uses a thread."""
    if threading.current_thread() is threading.main_thread():
        install_child_signal_handlers()
    definitions, worker, value_codec, notice_handlers, core_client = extract_app_parts(app_obj)

    try:
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        set_executor_and_task_factory(loop)
        # On this thread and before the loop runs: it opens the queue that brings the bodies to the loop.
        host_loop = _core.CoreHostLoop(LoopOfTheChild(loop, threading.get_ident()))
    except BaseException as error:
        report_boot_failure(socket_fd, error, 'TASK_LOOP_CREATE_FAILED')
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
                core_client,
            )
            result_box[0] = exit_code
        except Exception as error:  # the bridge refused the app before the core host took the socket
            sys.stderr.write(f'perennial child: the core host did not start: {type(error).__name__}: {error}\n')
            report_boot_failure(socket_fd, error, 'APP_LOAD_FAILED')
        except BaseException as error:  # a panic of the bridge: the core host gives an exit for a panic of its own
            sys.stderr.write(f'perennial child: the core host failed: {type(error).__name__}: {error}\n')
            sys.stderr.flush()
            result_box[0] = _core.host_defect_exit_code()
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
        worker_thread = threading.Thread(target=_serve_thread, name='perennial-child-host', daemon=True)
        try:
            worker_thread.start()
        except RuntimeError as error:  # the system gives no thread
            report_boot_failure(socket_fd, error, 'THREAD_START_REFUSED')
        note_child_host_started()
    finally:
        try:
            threading.stack_size(prev_stack)
        # kein-slop: ignore[no-swallowed-failure] -- restoring the stack size of this process after the thread started: a refusal leaves the size that the platform kept
        except (ValueError, RuntimeError):
            pass
    ticker_task = loop.create_task(_heartbeat())
    try:
        run_loop_until(done_event, loop)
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


# SAFETY: a program can call `serve` on any object that it exports; `extract_app_parts` reads the app of it, and refuses another object.
def serve_child_to_its_end(socket_fd: int, worker_pid: int, app_obj: object) -> NoReturn:
    """Serves the app in this child and ends the process with the code of the core host. An error before the core host
    starts is a failed boot, and the worker gets its cause. An error beside the running host is a defect of Perennial."""
    try:
        exit_code = run_child_with_app(socket_fd, worker_pid, app_obj)
    except BaseException as error:
        if not child_host_started():
            sys.stderr.write(f'perennial child: cannot serve the app: {type(error).__name__}: {error}\n')
            report_boot_failure(socket_fd, error, 'APP_LOAD_FAILED')
        sys.stderr.write(f'perennial child: a defect beside the core host: {type(error).__name__}: {error}\n')
        exit_code = _core.host_defect_exit_code()
    end_child(exit_code)


def _flush_output() -> None:
    """Flush the standard streams, which `os._exit` does not do. A process with no stream has nothing to flush."""
    for stream in (sys.stdout, sys.stderr):
        if stream is None:
            continue
        try:
            stream.flush()
        # kein-slop: ignore[no-swallowed-failure] -- the app closed the stream, or its reader is gone: the process ends either way
        except (OSError, ValueError):
            continue


def end_child(exit_code: int) -> NoReturn:
    """End this child process with `exit_code`, after its last output.

    A child that stopped in order (code 0) runs its `atexit` handlers first, as every program that ends does: `logging`
    flushes its handlers, and a tracing or an error library sends its last data. A handler that raises is reported by
    `atexit`, and one that does not end is cut by the worker, which kills a child that has not ended in its stop time.
    Every child then flushes the standard streams. The teardown of the interpreter is skipped: a thread that still runs
    is cut.
    """
    if exit_code == 0:
        atexit._run_exitfuncs()
    _flush_output()
    os._exit(exit_code)


def write_bad_arguments_line(cause: str) -> None:
    """Writes the one stderr line of a child that cannot read its command line. Effects: stderr only; no exit."""
    sys.stderr.write(f'perennial child: bad arguments: {cause}\n')
    sys.stderr.flush()


class AppFunctionFailed(Exception):
    """The function of the locator gave no app to this child. A value, never raised: `report_boot_failure` gives the worker
    the name and the text of an exception."""


def _app_of_the_child(locator: str) -> LoadedObject | AppFunctionFailed:
    """The app of the locator, or why its function gave none. An exception of the module or of the function leaves this
    function."""
    match app_of(load_app_object(locator)):
        case LoadedObject() as loaded:
            return loaded
        case AppRefused(refusal=refusal):
            return AppFunctionFailed(refusal.detail)
        case NoCreateResult() as wrong:
            return AppFunctionFailed(wrong.text)
        case _ as unreachable:
            assert_never(unreachable)


def _report_app_not_loaded(socket_fd: int, app_locator: str, cause: BaseException) -> NoReturn:
    """Writes `cause` on stderr, reports it to the worker, and ends the child."""
    sys.stderr.write(f'Perennial child boot failed loading {app_locator!r}: {exception_message(cause)}\n')
    report_boot_failure(socket_fd, cause, 'APP_LOAD_FAILED')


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
        sys.stderr.write('perennial child: bad arguments: no app locator (--app or PERENNIAL_APP_LOCATOR)\n')
        sys.stderr.flush()
        os._exit(nums.bad_arguments_exit_code)
    forget_app_locator()
    try:
        loaded = _app_of_the_child(app_locator)
    except BaseException as exc:
        _report_app_not_loaded(socket_fd, app_locator, exc)
    if isinstance(loaded, AppFunctionFailed):
        _report_app_not_loaded(socket_fd, app_locator, loaded)
    serve_child_to_its_end(socket_fd, worker_pid, loaded.value)


if __name__ == '__main__':
    main()
