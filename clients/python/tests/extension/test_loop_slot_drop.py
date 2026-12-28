"""The async client keeps the event loop of its last call. The loop of the next call takes its place, and the old loop
is dropped. That drop runs Python code (`__del__`), which can give the GIL to another thread: that thread must be able
to call the client. The program runs in a process of its own, because two threads that wait for each other end no
test. After 20 s the program writes the stack of each thread and ends with status 1."""

import os
import subprocess
import sys
from pathlib import Path

_PROGRAM = r"""
import asyncio
import faulthandler
import sys
import threading
import time

import perennial
from tests.flow_support import ok_task

# The stacks of all threads go to stderr after 20 s, then the process ends with status 1.
faulthandler.dump_traceback_later(20, exit=True)

# 'slow': the drop of the old loop gives the GIL away for half a second. 'control': it does not.
DROP_SECONDS = 0.5 if sys.argv[1] == 'slow' else 0.0


class WatchedDropLoop(asyncio.SelectorEventLoop):
    def __del__(self):
        if DROP_SECONDS:
            time.sleep(DROP_SECONDS)
        super().__del__()


created = perennial.AsyncPerennial.create(
    perennial.Definitions(tasks=(ok_task,)),
    database=perennial.Database(url=sys.argv[2]),
    worker=None,
)
assert isinstance(created, perennial.Ok), created
app = created.value


def call_on_a_new_loop(make_loop):
    loop = make_loop()
    try:
        loop.run_until_complete(app.ops.database_time())
    finally:
        loop.close()


# The client now keeps the closed loop of this call: it holds the last reference.
call_on_a_new_loop(WatchedDropLoop)
go = threading.Event()


def second_thread():
    go.wait()
    # In the slow form the first thread is inside the drop of the old loop by now.
    time.sleep(0.1)
    call_on_a_new_loop(asyncio.new_event_loop)


thread = threading.Thread(target=second_thread, name='second-thread', daemon=True)
thread.start()
go.set()
call_on_a_new_loop(asyncio.new_event_loop)
thread.join(15)
print('STUCK' if thread.is_alive() else 'ENDED', flush=True)
"""

# The longest time of the program: it ends itself after 20 s.
_PROGRAM_BOUND_SECONDS = 60


def _run(form: str, db_url: str) -> subprocess.CompletedProcess[str]:
    """Runs the program in the form `form` ('slow' or 'control') on the database `db_url`, from the folder of the Python
    client."""
    python_root = Path(__file__).resolve().parents[2]
    return subprocess.run(
        [sys.executable, '-c', _PROGRAM, form, db_url],
        cwd=python_root,
        env=dict(os.environ),
        capture_output=True,
        text=True,
        timeout=_PROGRAM_BOUND_SECONDS,
        check=False,
    )


def test_two_threads_call_the_client_when_the_drop_of_the_old_loop_keeps_the_gil(db_url: str) -> None:
    ended = _run('control', db_url)
    assert (ended.returncode, ended.stdout.strip()) == (0, 'ENDED'), ended.stderr


def test_a_second_thread_calls_the_client_while_the_first_thread_drops_its_old_loop(db_url: str) -> None:
    ended = _run('slow', db_url)
    assert (ended.returncode, ended.stdout.strip()) == (0, 'ENDED'), ended.stderr
