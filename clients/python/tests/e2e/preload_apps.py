"""The worker apps of the live tests of the preload process: one isolated child, and tasks that tell how it started. One
app for each `ChildPreload`, and one whose import leaves a thread, which the worker cannot share."""

from __future__ import annotations

import ctypes
import gc
import os
import pathlib
import sys
import threading
from dataclasses import dataclass
from datetime import timedelta
from typing import Final

import perennial
from tests import environment

BODY_TIMEOUT: Final = timedelta(seconds=60)
IMPORTED_BY_PID: Final = os.getpid()
"""The process that ran the code of this module: the child itself, or the preload process that shares the app."""
BUILT_BY_PIDS: Final[list[int]] = []
"""The process of each call of `build_shared_app` that this process ran, or that it has from the preload process."""


@dataclass(frozen=True)
class ChildReport:
    """What a body sees in its child process. `frozen_objects` is above 0 only in a child that was forked from the
    preload process. `app_imported_by` is the process that ran the import of the app, and `app_built_by` has the process of
    each call of `build_shared_app`. `own_kib` is the memory that no other process shares, 0 on a system without `/proc`."""

    pid: int
    parent_pid: int
    app_imported_by: int
    app_built_by: list[int]
    frozen_objects: int
    library_modules: list[str]
    own_kib: int


def _own_kib() -> int:
    rollup = pathlib.Path('/proc/self/smaps_rollup')
    if not rollup.exists():
        return 0
    lines = rollup.read_text(encoding='ascii').splitlines()
    return sum(int(line.split()[1]) for line in lines if line.startswith(('Private_Clean:', 'Private_Dirty:')))


@perennial.task('pl_report', execution=perennial.Execution.ISOLATED, timeout=BODY_TIMEOUT, retry=perennial.Retry.none())
def report(attempt: perennial.Attempt, label: str) -> perennial.TaskResult[ChildReport]:
    _ = (attempt, label)
    return perennial.Ok(
        ChildReport(
            pid=os.getpid(),
            parent_pid=os.getppid(),
            app_imported_by=IMPORTED_BY_PID,
            app_built_by=BUILT_BY_PIDS,
            frozen_objects=gc.get_freeze_count(),
            library_modules=sorted(name for name in sys.modules if name.split('.')[0] == 'perennial'),
            own_kib=_own_kib(),
        )
    )


@perennial.task('pl_hold_the_gil', execution=perennial.Execution.ISOLATED, timeout=BODY_TIMEOUT, retry=perennial.Retry.none())
def hold_the_gil(attempt: perennial.Attempt, pid_file: str) -> perennial.TaskResult[int]:
    """Writes the pid of the child, then sleeps in C code that keeps the lock of the interpreter: no thread of Python
    in this child can see the end of the worker."""
    _ = attempt
    pathlib.Path(pid_file).write_text(str(os.getpid()), encoding='ascii')
    return perennial.Ok(int(ctypes.PyDLL(None).sleep(50)))


DEFINITIONS: Final = perennial.Definitions(tasks=(report, hold_the_gil), workflows=())


PRELOAD_OF_APP: Final = {
    'app': perennial.ChildPreload.LIBRARY,
    'shared_app': perennial.ChildPreload.APP,
    'app_with_a_thread': perennial.ChildPreload.APP,
    'app_of_new_processes': perennial.ChildPreload.NO_PRELOAD,
}
"""The apps of this module by name."""


def __getattr__(name: str) -> perennial.AsyncPerennial:
    """One of the apps, made at its first use: only a worker process has a database in its environment."""
    if name not in PRELOAD_OF_APP:
        raise AttributeError(name)
    if name == 'app_with_a_thread':
        threading.Thread(target=threading.Event().wait, daemon=True).start()
    created = _created(PRELOAD_OF_APP[name])
    assert isinstance(created, perennial.Ok), created
    return created.value


def _created(preload: perennial.ChildPreload) -> perennial.Ok[perennial.AsyncPerennial] | perennial.Err[perennial.InvalidConfig]:
    worker = perennial.Worker('preload', isolated=perennial.IsolatedProcesses(count=1), child_preload=preload)
    return perennial.AsyncPerennial.create(
        DEFINITIONS, database=perennial.Database(url=environment.app_database_url()), worker=worker
    )


def build_shared_app() -> perennial.Ok[perennial.AsyncPerennial] | perennial.Err[perennial.InvalidConfig]:
    """The app of the preload process as a function that the locator names."""
    BUILT_BY_PIDS.append(os.getpid())
    return _created(perennial.ChildPreload.APP)
