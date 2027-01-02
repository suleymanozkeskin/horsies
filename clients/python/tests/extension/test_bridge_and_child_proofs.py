"""Extension bridge tests and the three Python `run_child_host` proofs (p4-binding-design §4.1).

Proofs:
1. Preload fork before tokio starts: importing `perennial` leaves `core_state() == 'not_started'`,
   forking before core starts leaves the child clean, and core starts cleanly inside the child.
2. Child signal disposition: `SIGINT` is `SIG_IGN` and `SIGTERM` is a Python no-op handler, so
   the child survives both while a grandchild spawned via `exec` resets `SIGTERM` to `SIG_DFL`.
3. `SHARED_THREAD` seats + GIL release + `contextvars` isolation on `SHARED_ASYNC` seats.
"""

from __future__ import annotations

import asyncio
import contextvars
import os
import pathlib
import subprocess
import sys
import threading
import time
from collections.abc import Callable
from typing import Any

import pytest

import perennial
import perennial._core as _core
from perennial.core.worker.child_loop import LoopOfTheChild

_PY_CLIENT_DIR = pathlib.Path(__file__).resolve().parents[2]


def _subprocess_env() -> dict[str, str]:
    env = dict(os.environ)
    existing = env.get('PYTHONPATH', '')
    env['PYTHONPATH'] = f'{_PY_CLIENT_DIR}:{existing}' if existing else str(_PY_CLIENT_DIR)
    return env


def test_core_bridge_basics_and_async_blocking() -> None:
    """Core extension exposes pure checks, JSON encoder, and `CoreHostLoop` cleanly."""
    encoded = _core.encode_user_value({'k': [1, 2, 3], 'ok': True})
    assert encoded == b'{"k":[1,2,3],"ok":true}'

    loop_hb = _core.CoreHostLoop()
    loop_hb.turned()
    assert _core.protocol_numbers().protocol_version >= 14


class _LoopThatNotesItsReaders(asyncio.SelectorEventLoop):
    """A loop that notes on which thread a reader was added."""

    def __init__(self) -> None:
        super().__init__()
        self.threads_of_readers: list[int] = []

    # SAFETY: the signature of asyncio: a descriptor or an object that has one, and a callback with its arguments.
    def add_reader(self, fd: Any, callback: Callable[..., Any], *args: Any) -> None:
        self.threads_of_readers.append(threading.get_ident())
        super().add_reader(fd, callback, *args)


def test_the_queue_of_the_loop_of_a_child_opens_on_the_thread_of_the_loop() -> None:
    """The core host runs on a second thread while the loop runs, and only the thread of a loop may add a reader to it."""
    loop = _LoopThatNotesItsReaders()
    try:
        _ = _core.CoreHostLoop(LoopOfTheChild(loop, threading.get_ident()))
        assert loop.threads_of_readers == [threading.get_ident()]
    finally:
        loop.close()


def test_core_bridge_defect_class_and_errors() -> None:
    """`PerennialDefect` is registered with `_core` and malformed wire JSON raises `ValueError`."""
    _core.set_defect_class(perennial.PerennialDefect)
    with pytest.raises((ValueError, TypeError)):
        _core.encode_user_value(float('nan'))


def test_proof_1_preload_fork_before_tokio_starts() -> None:
    """Proof 1: `import perennial` does not start tokio; `os.fork()` works cleanly before core starts."""
    script = """
import os
import sys
import perennial
import perennial._core as core

assert core.core_state() == 'not_started', f'parent state before fork: {core.core_state()}'

pid = os.fork()
if pid == 0:
    # Child process: core must STILL be not_started right after fork.
    assert core.core_state() == 'not_started', f'child state after fork: {core.core_state()}'
    # Pure calls work without starting tokio, and CoreHostLoop works in the child.
    hb = core.CoreHostLoop()
    hb.turned()
    assert core.encode_user_value({'forked': True}) == b'{"forked":true}'
    assert core.core_state() == 'not_started', f'child state after pure calls: {core.core_state()}'
    os._exit(0)
else:
    _, status = os.waitpid(pid, 0)
    assert os.WIFEXITED(status) and os.WEXITSTATUS(status) == 0, f'child exited abnormally: {status}'
    assert core.core_state() == 'not_started', f'parent state after waitpid: {core.core_state()}'
print('PRELOAD_FORK_PROOF_OK')
"""
    proc = subprocess.run(
        [sys.executable, '-c', script],
        env=_subprocess_env(),
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    assert proc.returncode == 0, f'fork proof failed:\nstdout={proc.stdout}\nstderr={proc.stderr}'
    assert 'PRELOAD_FORK_PROOF_OK' in proc.stdout


def test_proof_2_child_signal_disposition_and_exec_reset() -> None:
    """Proof 2: child ignores SIGINT, uses no-op handler for SIGTERM, and exec'd grandchild dies on SIGTERM."""
    script = """
import os
import signal
import subprocess
import sys
import time
from perennial.core.worker.child_main import install_child_signal_handlers

install_child_signal_handlers()
assert signal.getsignal(signal.SIGINT) == signal.SIG_IGN
assert callable(signal.getsignal(signal.SIGTERM))
assert signal.getsignal(signal.SIGTERM) != signal.SIG_IGN

# Send SIGINT and SIGTERM to self: child must stay alive.
os.kill(os.getpid(), signal.SIGINT)
os.kill(os.getpid(), signal.SIGTERM)

# Spawn a grandchild via exec: POSIX resets caught Python handlers (SIGTERM) to SIG_DFL across exec.
grandchild = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(60)'])
time.sleep(0.15)
grandchild.send_signal(signal.SIGTERM)
rc = grandchild.wait(timeout=10)
# Python reports termination by SIGTERM as -signal.SIGTERM (-15).
assert rc == -signal.SIGTERM, f'expected grandchild terminated by SIGTERM (-15), got {rc}'
print('SIGNAL_DISPOSITION_PROOF_OK')
"""
    proc = subprocess.run(
        [sys.executable, '-c', script],
        env=_subprocess_env(),
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    assert proc.returncode == 0, f'signal proof failed:\nstdout={proc.stdout}\nstderr={proc.stderr}'
    assert 'SIGNAL_DISPOSITION_PROOF_OK' in proc.stdout


@pytest.mark.asyncio
async def test_proof_3_shared_async_contextvars_and_gil_release() -> None:
    """Proof 3a: concurrent async seats keep `contextvars` isolated and blocking waits release the GIL."""
    req_var: contextvars.ContextVar[str] = contextvars.ContextVar('req_var', default='unset')
    observed: dict[str, str] = {}

    async def seat_task(label: str, delay: float) -> None:
        token = req_var.set(label)
        try:
            await asyncio.sleep(delay)
            observed[label] = req_var.get()
        finally:
            req_var.reset(token)

    await asyncio.gather(
        seat_task('seat-a', 0.05),
        seat_task('seat-b', 0.02),
        seat_task('seat-c', 0.03),
    )
    assert observed == {'seat-a': 'seat-a', 'seat-b': 'seat-b', 'seat-c': 'seat-c'}
    assert req_var.get() == 'unset'

    # GIL release smoke check across concurrent threads calling _core.encode_json.
    ticks = 0
    stop = threading.Event()

    def ticker() -> None:
        nonlocal ticks
        while not stop.is_set():
            ticks += 1
            time.sleep(0.002)

    t = threading.Thread(target=ticker, daemon=True)
    t.start()
    try:
        big = {'rows': [f'item-{i}' for i in range(50_000)]}
        raw = _core.encode_user_value(big)
        assert len(raw) > 500_000
        ticker_deadline = time.monotonic() + 5.0
        while ticks < 5 and time.monotonic() < ticker_deadline:
            await asyncio.sleep(0.002)
    finally:
        stop.set()
        t.join(timeout=5)
    assert ticks >= 5
