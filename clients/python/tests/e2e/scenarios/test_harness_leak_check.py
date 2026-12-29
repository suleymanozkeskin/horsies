"""The leak check of the harness sees every child process of a worker, also a child that no read of the process tree saw."""

from __future__ import annotations

import os
import pathlib
import signal
import sys
from datetime import timedelta
from typing import Final

from tests.e2e.scenarios.harness import WORKER_BOOT_BOUND, Workers

LEAVE_A_CHILD: Final = """
import pathlib, subprocess, sys
child = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(60)'], start_new_session=True)
pathlib.Path(sys.argv[1]).write_text(str(child.pid), encoding='utf-8')
"""
"""A worker that starts one child in a session of its own, as the core starts a task child, and then ends at once."""


def test_a_child_that_outlives_its_worker_is_a_leak_when_no_read_of_the_tree_saw_it(tmp_path: pathlib.Path) -> None:
    child_file = tmp_path / 'child'
    workers = Workers('postgresql://no-database', tmp_path, extra_env={})
    worker = workers.start_command(
        [sys.executable, '-c', LEAVE_A_CHILD, str(child_file)], name='leaves-a-child', environment=dict(os.environ)
    )
    assert worker.process.wait(timeout=WORKER_BOOT_BOUND.total_seconds()) == 0, worker.log_tail()
    child = int(child_file.read_text(encoding='utf-8'))
    try:
        assert worker.children_seen == set(), 'a read of the tree saw the child: the test shows nothing'
        assert worker.leaked_children(bound=timedelta(0)) == [child], 'the leak check did not see the child that the worker left'
    finally:
        os.kill(child, signal.SIGKILL)
    assert worker.leaked_children() == []
