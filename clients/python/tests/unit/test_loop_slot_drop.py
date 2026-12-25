"""The async client keeps the event loop of its last call. The loop of the next call takes its place, and the old loop
is dropped. That drop runs Python code (`__del__`), which can give the GIL to another thread: that thread must be able
to call the client. The program runs in a process of its own, because two threads that wait for each other end no
test."""

import os
import subprocess
import sys
from pathlib import Path

_PROGRAM = r"""
import asyncio
import os
import threading
import time

import horsies
from tests.flow_support import ok_task


class SlowDropLoop(asyncio.SelectorEventLoop):
    # A loop whose drop gives the GIL away for half a second.
    def __del__(self):
        time.sleep(0.5)
        super().__del__()


created = horsies.AsyncHorsies.create(
    horsies.Definitions(tasks=(ok_task,)),
    database=horsies.Database(url=os.environ['HORSIES_TEST_DATABASE_URL']),
    worker=None,
)
assert isinstance(created, horsies.Ok), created
app = created.value


def call_on_a_new_loop(make_loop):
    loop = make_loop()
    try:
        loop.run_until_complete(app.ops.database_time())
    finally:
        loop.close()


# The client now keeps the closed loop of this call: it holds the last reference.
call_on_a_new_loop(SlowDropLoop)
go = threading.Event()


def second_thread():
    go.wait()
    # The first thread is inside the drop of the old loop by now.
    time.sleep(0.1)
    call_on_a_new_loop(asyncio.new_event_loop)


thread = threading.Thread(target=second_thread, daemon=True)
thread.start()
go.set()
call_on_a_new_loop(asyncio.new_event_loop)
thread.join(20)
print('STUCK' if thread.is_alive() else 'ENDED', flush=True)
"""

# The longest time of the program: each call ends in seconds on a server that answers.
_PROGRAM_BOUND_SECONDS = 60


def test_a_second_thread_calls_the_client_while_the_first_thread_drops_its_old_loop() -> None:
    python_root = Path(__file__).resolve().parents[2]
    try:
        ended = subprocess.run(
            [sys.executable, '-c', _PROGRAM],
            cwd=python_root,
            env=dict(os.environ),
            capture_output=True,
            text=True,
            timeout=_PROGRAM_BOUND_SECONDS,
            check=False,
        )
    except subprocess.TimeoutExpired as stood_still:
        raise AssertionError(
            f'the two threads stood still for {_PROGRAM_BOUND_SECONDS} s: '
            f'stdout={stood_still.stdout!r} stderr={stood_still.stderr!r}'
        ) from stood_still
    assert (ended.returncode, ended.stdout.strip()) == (0, 'ENDED'), ended.stderr
