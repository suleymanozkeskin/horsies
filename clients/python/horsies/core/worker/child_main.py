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
import os
import signal
import sys
import threading
from types import FrameType
from typing import Any, Final

import horsies._core as _core
from horsies._reasons import HorsiesDefect
from horsies.core.compile import compile_app_code
from horsies.core.worker import load_app_object

_LOOP_TICK_SECONDS: Final[float] = 0.1
_HOST_THREAD_STACK_BYTES: Final[int] = 8 * 1024 * 1024
_HOST_THREAD_JOIN_TIMEOUT_SECONDS: Final[float] = 2.0


def _sigterm_noop(_signum: int, _frame: FrameType | None) -> None:
    """No-op Python handler so `SIGTERM` does not kill the child and resets to SIG_DFL on exec."""


def install_child_signal_handlers() -> None:
    """Install the child process signal dispositions (`SIGINT=SIG_IGN`, `SIGTERM=no-op`)."""
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    if hasattr(signal, 'SIGTERM'):
        signal.signal(signal.SIGTERM, _sigterm_noop)


def _extract_app_parts(app_obj: Any) -> tuple[Any, Any, Any, list[tuple[str, Any]]]:
    """Extract `(definitions, worker, value_codec, notice_handlers)` from `AsyncHorsies` or `Horsies`."""
    from horsies._app import AsyncHorsies
    from horsies._blocking import Horsies

    if isinstance(app_obj, (AsyncHorsies, Horsies)):
        return (
            app_obj._definitions,
            app_obj._worker,
            app_obj._value_codec,
            list(app_obj._notice_handlers),
        )
    raise HorsiesDefect(
        'worker',
        f'the loaded app object must be AsyncHorsies or Horsies, got {type(app_obj).__name__}',
    )


def run_child_with_app(socket_fd: int, worker_pid: int, app_obj: Any) -> int:
    """Serve a child host on `socket_fd` for `worker_pid` using an already-loaded app object. The signal
    dispositions are installed here only on the main thread; `child_entry` installs them before it uses a thread."""
    if threading.current_thread() is threading.main_thread():
        install_child_signal_handlers()
    definitions, worker, value_codec, notice_handlers = _extract_app_parts(app_obj)
    host_loop = _core.CoreHostLoop()

    loop = asyncio.new_event_loop()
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
            )
            result_box[0] = exit_code
        except BaseException:
            result_box[0] = _core.protocol_numbers().boot_failed_exit_code
        finally:
            done_event.set()
            try:
                loop.call_soon_threadsafe(loop.stop)
            except RuntimeError:
                pass

    async def _heartbeat() -> None:
        while not done_event.is_set():
            try:
                host_loop.turned()
            except Exception:
                pass
            await asyncio.sleep(_LOOP_TICK_SECONDS)

    prev_stack = threading.stack_size()
    try:
        try:
            threading.stack_size(_HOST_THREAD_STACK_BYTES)
        except (ValueError, RuntimeError):
            pass
        worker_thread = threading.Thread(target=_serve_thread, name='horsies-child-host', daemon=True)
        worker_thread.start()
    finally:
        try:
            threading.stack_size(prev_stack)
        except (ValueError, RuntimeError):
            pass
    ticker_task = loop.create_task(_heartbeat())
    try:
        loop.run_forever()
    finally:
        ticker_task.cancel()
        try:
            loop.run_until_complete(asyncio.gather(ticker_task, return_exceptions=True))
        except Exception:
            pass
        worker_thread.join(timeout=_HOST_THREAD_JOIN_TIMEOUT_SECONDS)
        try:
            loop.close()
        except Exception:
            pass
    return result_box[0]


def _parse_cli_args(argv: list[str]) -> tuple[str | None, int, int] | None:
    app_locator: str | None = os.environ.get('HORSIES_APP_LOCATOR') or None
    positional: list[str] = []
    idx = 0
    while idx < len(argv):
        tok = argv[idx]
        if tok == '--app' and idx + 1 < len(argv):
            app_locator = argv[idx + 1]
            idx += 2
            continue
        if tok == '--horsies-child':
            idx += 1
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


def main(argv: list[str] | None = None) -> None:
    """CLI entry point invoked by the worker supervisor to start a child process."""
    install_child_signal_handlers()
    nums = _core.protocol_numbers()
    parsed = _parse_cli_args(sys.argv[1:] if argv is None else argv)
    if parsed is None:
        os._exit(nums.bad_arguments_exit_code)
    app_locator, socket_fd, worker_pid = parsed
    if not app_locator:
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
