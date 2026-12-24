"""The worker app of the live tests of the preload process: one isolated child, and tasks that tell how it started."""

from __future__ import annotations

import ctypes
import gc
import os
import pathlib
import sys
from dataclasses import dataclass
from datetime import timedelta
from typing import Final

import horsies
from tests import environment

BODY_TIMEOUT: Final = timedelta(seconds=60)


@dataclass(frozen=True)
class ChildReport:
    """What a body sees in its child process. `frozen_objects` is above 0 only in a child that was forked from the
    preload process. `own_kib` is the memory that no other process shares, 0 on a system without `/proc`."""

    pid: int
    parent_pid: int
    frozen_objects: int
    library_modules: list[str]
    own_kib: int


def _own_kib() -> int:
    rollup = pathlib.Path('/proc/self/smaps_rollup')
    if not rollup.exists():
        return 0
    lines = rollup.read_text(encoding='ascii').splitlines()
    return sum(int(line.split()[1]) for line in lines if line.startswith(('Private_Clean:', 'Private_Dirty:')))


@horsies.task('pl_report', execution=horsies.Execution.ISOLATED, timeout=BODY_TIMEOUT, retry=horsies.Retry.none())
def report(attempt: horsies.Attempt, label: str) -> horsies.TaskResult[ChildReport]:
    _ = (attempt, label)
    return horsies.Ok(
        ChildReport(
            pid=os.getpid(),
            parent_pid=os.getppid(),
            frozen_objects=gc.get_freeze_count(),
            library_modules=sorted(name for name in sys.modules if name.split('.')[0] == 'horsies'),
            own_kib=_own_kib(),
        )
    )


@horsies.task('pl_hold_the_gil', execution=horsies.Execution.ISOLATED, timeout=BODY_TIMEOUT, retry=horsies.Retry.none())
def hold_the_gil(attempt: horsies.Attempt, pid_file: str) -> horsies.TaskResult[int]:
    """Writes the pid of the child, then sleeps in C code that keeps the lock of the interpreter: no thread of Python
    in this child can see the end of the worker."""
    _ = attempt
    pathlib.Path(pid_file).write_text(str(os.getpid()), encoding='ascii')
    return horsies.Ok(int(ctypes.PyDLL(None).sleep(50)))


DEFINITIONS: Final = horsies.Definitions(tasks=(report, hold_the_gil), workflows=())


def __getattr__(name: str) -> horsies.AsyncHorsies:
    """The worker app `app`, made at its first use: only a worker process has a database in its environment."""
    if name != 'app':
        raise AttributeError(name)
    worker = horsies.Worker('preload', isolated=horsies.IsolatedProcesses(count=1))
    created = horsies.AsyncHorsies.create(
        DEFINITIONS, database=horsies.Database(url=environment.app_database_url()), worker=worker
    )
    assert isinstance(created, horsies.Ok), created
    return created.value
