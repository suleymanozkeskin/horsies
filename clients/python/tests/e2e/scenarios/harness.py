"""Live workers and bounded waits for the end-to-end scenarios.

A worker is a real `perennial.core.cli worker <locator>` process in a process group of its own. Its output goes to a
log file, never to a pipe: nothing reads a worker's pipe while a scenario runs, so a worker that logs enough would
block on a full pipe and wedge the scenario. Faults are signals to the worker's process tree.
"""

from __future__ import annotations

import asyncio
import contextlib
import os
import pathlib
import signal
import subprocess
import sys
import tempfile
import time
import uuid
from collections.abc import AsyncGenerator, Awaitable, Callable, Iterator
from dataclasses import dataclass, field
from datetime import timedelta
from enum import Enum
from typing import Final, Literal, Protocol, cast

import psutil

import perennial
from tests.e2e.scenarios.topology import scenario_database

PYTHON_ROOT: Final = pathlib.Path(__file__).resolve().parents[3]
"""`clients/python`: the working folder and the import root of every worker process."""

SERVE_ENTRY: Final = pathlib.Path(__file__).resolve().parent / 'serve_entry.py'
"""The user program that serves an app with app.serve() (the `serve_async` and `serve_blocking` entries)."""


class Entry(Enum):
    """How a worker starts (catalog dimension `entry`)."""

    CLI = 'cli'
    """The command `perennial worker <module:app>`; the locator names an AsyncPerennial app."""
    SERVE_ASYNC = 'serve_async'
    """A user program that awaits app.serve(); the locator names an AsyncPerennial app."""
    SERVE_BLOCKING = 'serve_blocking'
    """A user program that calls Perennial.serve(); the locator names a blocking Perennial app."""

    def command(self, locator: str, interpreter_options: tuple[str, ...]) -> list[str]:
        match self:
            case Entry.CLI:
                return [sys.executable, *interpreter_options, '-m', 'perennial.core.cli', 'worker', locator]
            case Entry.SERVE_ASYNC:
                return [sys.executable, *interpreter_options, str(SERVE_ENTRY), 'async', locator]
            case Entry.SERVE_BLOCKING:
                return [sys.executable, *interpreter_options, str(SERVE_ENTRY), 'blocking', locator]


IDLE_IN_TRANSACTION_SESSION_TIMEOUT_SECONDS: Final = 2
"""The `idle_in_transaction_session_timeout` of every scenario database, in seconds.

The source is the smallest scenario `wake_up_time_limit`, 3 s in
`tests/e2e/scenarios/programs/long_inline.py` (`WAKE_UP_TIME_LIMIT`); `check_live` requires the timeout strictly below
that limit (`IDLE_TRANSACTION_TIMEOUT_NOT_BELOW_WAKE_UP_TIME_LIMIT`). The server setting stays untouched; the scenario
harness sets this value on each database it creates with `ALTER DATABASE ... SET`."""

IDLE_IN_TRANSACTION_SESSION_TIMEOUT: Final = f'{IDLE_IN_TRANSACTION_SESSION_TIMEOUT_SECONDS}s'

WORKER_BOOT_BOUND: Final = timedelta(seconds=60)
"""How long a fresh worker may take to appear in `ops.health()`: the boot of its child processes on a loaded machine
(other agents build here). A worker that is not visible by then failed to start."""

WORKER_STOP_BOUND: Final = timedelta(seconds=30)
"""How long a SIGTERM drain may take before the harness kills the worker: above the shutdown_wait_limit of the
scenario profiles (10 s) and the child drain."""

CHILD_EXIT_BOUND: Final = timedelta(seconds=10)
"""How long the child processes of a killed or stopped worker may take to exit (the parent-death watch of a child
reacts within one beat; 10 s covers a loaded machine)."""

WORKER_MARK_VARIABLE: Final = 'PERENNIAL_E2E_WORKER_MARK'
"""The environment variable that marks a worker process; its value is different for each worker. Every child process of
the worker inherits it. The process group does not name the children: each task child leads a session of its own (the
core calls setsid before the exec)."""

ID_RANGE_OPEN_BOUND: Final = timedelta(seconds=60)
"""How long a send may meet the transient ID_RANGE_NOT_OPEN on a fresh database: a worker opens the id range at its
boot, late on a loaded machine."""

POLL: Final = timedelta(milliseconds=200)
"""Time between two reads of a waited state. Short against the step times of the scenarios (seconds)."""

LOG_TAIL_BYTES: Final = 16_384
"""Bytes of a worker log printed when a scenario fails or a worker exits early."""


def process_runs(pid: int) -> bool:
    """True while the process `pid` runs. A process that ended and still waits for its parent (a zombie) does not run."""
    with contextlib.suppress(psutil.NoSuchProcess):
        return psutil.Process(pid).status() != psutil.STATUS_ZOMBIE
    return False


class ProcessRead(Protocol):
    """What the leak check reads of a process."""

    @property
    def pid(self) -> int: ...

    def environ(self) -> dict[str, str]: ...


def all_processes() -> Iterator[ProcessRead]:
    """Every process of this machine now."""
    return psutil.process_iter()  # pyright: ignore[reportUnknownMemberType, reportUnknownVariableType]  # SAFETY: psutil declares no types; its Process has both reads


@dataclass
class WorkerProcess:
    """One live worker process, started by `Workers.start_command`."""

    name: str
    process: subprocess.Popen[bytes]
    log_path: pathlib.Path
    mark: str
    """The value of `WORKER_MARK_VARIABLE` in the environment of this worker and of its child processes."""
    children_seen: set[int] = field(default_factory=lambda: set())

    @property
    def pid(self) -> int:
        return self.process.pid

    def alive(self) -> bool:
        return self.process.poll() is None

    def descendants(self) -> list[psutil.Process]:
        with contextlib.suppress(psutil.NoSuchProcess):
            found = psutil.Process(self.pid).children(recursive=True)
            self.children_seen.update(p.pid for p in found)
            return found
        return []

    def log_tail(self) -> str:
        with contextlib.suppress(OSError):
            data = self.log_path.read_bytes()
            return data[-LOG_TAIL_BYTES:].decode('utf-8', 'replace')
        return ''

    def kill_tree(self) -> None:
        """SIGKILL the worker alone: no drain, no release of any claim. The children of the worker must stop by the
        product's parent-death watch; the leak check of the scenario proves it."""
        self.descendants()
        with contextlib.suppress(ProcessLookupError):
            os.kill(self.pid, signal.SIGKILL)
        self.process.wait(timeout=WORKER_STOP_BOUND.total_seconds())

    def stop_signal(self, number: signal.Signals) -> None:
        """Send `number` to every process of the tree (SIGSTOP, SIGCONT)."""
        members = self.descendants()
        with contextlib.suppress(ProcessLookupError):
            os.killpg(self.pid, number)
        for member in members:
            with contextlib.suppress(psutil.NoSuchProcess):
                member.send_signal(number)

    def terminate(self) -> int:
        """SIGTERM the worker (a drain) and wait for its exit; SIGKILL after `WORKER_STOP_BOUND`. Gives the exit code."""
        if self.alive():
            self.descendants()
            self.process.send_signal(signal.SIGTERM)
            try:
                return self.process.wait(timeout=WORKER_STOP_BOUND.total_seconds())
            except subprocess.TimeoutExpired:
                self.kill_tree()
        code = self.process.returncode
        assert code is not None
        return code

    def _tree_members(self) -> set[int]:
        """Every process of this worker but the worker itself: the pids seen in its tree, the processes of its process
        group, and each process that carries its mark (a child that no read of the tree saw is one of these)."""
        members = set(self.children_seen)
        for process in all_processes():
            if process.pid == self.pid:
                continue
            with contextlib.suppress(psutil.NoSuchProcess, psutil.AccessDenied, OSError):
                if os.getpgid(process.pid) == self.pid or process.environ().get(WORKER_MARK_VARIABLE) == self.mark:
                    members.add(process.pid)
        return members

    def leaked_children(self, *, bound: timedelta = CHILD_EXIT_BOUND) -> list[int]:
        """Pids of child processes of this worker that still run after the worker ended, once `bound` passed for their
        exit. It sees every child from the start of the worker (`_tree_members`)."""
        deadline = time.monotonic() + bound.total_seconds()
        while True:
            alive = [pid for pid in sorted(self._tree_members()) if process_runs(pid)]
            if not alive or time.monotonic() >= deadline:
                return alive
            time.sleep(POLL.total_seconds())


class Workers:
    """The live workers of one scenario. `close` stops every worker and checks that no child process leaked."""

    def __init__(self, database_url: str, log_folder: pathlib.Path, extra_env: dict[str, str]) -> None:
        self.database_url = database_url
        self.log_folder = log_folder
        self.extra_env = extra_env
        self.started: list[WorkerProcess] = []

    def start(
        self, locator: str, *, name: str, entry: Entry = Entry.CLI, interpreter_options: tuple[str, ...] = (),
        env: dict[str, str] | None = None,
    ) -> WorkerProcess:
        """Start one worker by `entry`, under `interpreter_options` (for example ('-X', 'dev'))."""
        environment = dict(os.environ)
        environment['DATABASE_URL'] = self.database_url
        if entry is Entry.CLI:
            environment['PERENNIAL_APP_LOCATOR'] = locator
        else:
            environment.pop('PERENNIAL_APP_LOCATOR', None)
        environment['PYTHONPATH'] = str(PYTHON_ROOT)
        environment['PYTHONDONTWRITEBYTECODE'] = '1'
        environment.update(self.extra_env)
        environment.update(env or {})
        return self.start_command(entry.command(locator, interpreter_options), name=name, environment=environment)

    def start_command(self, command: list[str], *, name: str, environment: dict[str, str]) -> WorkerProcess:
        """Start `command` as a worker process in a process group of its own, with its mark in its environment and its
        output in a log file. `start` is this call for the worker entries."""
        mark = uuid.uuid4().hex
        handle, path = tempfile.mkstemp(prefix=f'{name}-', suffix='.log', dir=self.log_folder)
        process = subprocess.Popen(
            command,
            cwd=str(PYTHON_ROOT),
            env=environment | {WORKER_MARK_VARIABLE: mark},
            stdout=handle,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
        os.close(handle)
        worker = WorkerProcess(name=name, process=process, log_path=pathlib.Path(path), mark=mark)
        self.started.append(worker)
        return worker

    def close(self) -> list[str]:
        """Stop every live worker; give the problems found (leaked child processes, by worker)."""
        problems: list[str] = []
        for worker in self.started:
            worker.descendants()
            if worker.alive():
                worker.terminate()
            leaked = worker.leaked_children()
            if leaked:
                for pid in leaked:
                    with contextlib.suppress(psutil.NoSuchProcess):
                        psutil.Process(pid).kill()
                problems.append(f'worker {worker.name} left child processes {leaked}')
        return problems

    def tails(self) -> str:
        return '\n'.join(f'--- {w.name} (pid {w.pid}) ---\n{w.log_tail()}' for w in self.started)


async def wait_until[T](
    read: Callable[[], Awaitable[T | None]], *, bound: timedelta, what: str
) -> T:
    """Read until `read` gives a value that is not None; fail after `bound` naming `what`."""
    deadline = time.monotonic() + bound.total_seconds()
    while True:
        value = await read()
        if value is not None:
            return value
        if time.monotonic() >= deadline:
            raise AssertionError(f'{what}: not reached within {bound.total_seconds()} s')
        await asyncio.sleep(POLL.total_seconds())


async def wait_for_workers(app: perennial.AsyncPerennial, count: int) -> None:
    """Wait until `ops.health()` lists at least `count` live workers."""

    async def read() -> bool | None:
        health = await app.ops.health()
        if isinstance(health, perennial.Found):
            live = [w for w in health.value.workers if getattr(w, 'state', None) is perennial.WorkerStateCode.LIVE]
            return True if len(live) >= count else None
        return None

    await wait_until(read, bound=WORKER_BOOT_BOUND, what=f'{count} live workers in ops.health()')


def producer(definitions: perennial.Definitions, database_url: str) -> perennial.AsyncPerennial:
    """The caller app of a scenario: the same definitions, no worker."""
    created = perennial.AsyncPerennial.create(definitions, database=scenario_database(database_url))
    assert isinstance(created, perennial.Ok), created
    return created.value


def _id_range_not_open(
    outcome: object,  # SAFETY: the outcome of any call of the app; the function narrows with `isinstance`
) -> bool:
    if not isinstance(outcome, (perennial.NotSent, perennial.NotStarted)):
        return False
    # SAFETY: the narrowed refusal outcome carries a reason of its call
    refusal = cast('perennial.NotSent[perennial.Reason] | perennial.NotStarted[perennial.Reason]', outcome)
    reason = refusal.reason
    if not isinstance(reason, perennial.TransientError):
        return False
    # SAFETY: the transient error carries a transient code
    transient = cast('perennial.TransientError[perennial.TransientCode]', reason)
    return transient.code is perennial.TransientCode.ID_RANGE_NOT_OPEN


async def when_range_open[T](call: Callable[[], Awaitable[T]]) -> T:
    """Make `call` again while it answers the transient ID_RANGE_NOT_OPEN of a fresh database, up to the bound."""
    deadline = time.monotonic() + ID_RANGE_OPEN_BOUND.total_seconds()
    while True:
        outcome = await call()
        if not _id_range_not_open(outcome) or time.monotonic() >= deadline:
            return outcome
        await asyncio.sleep(POLL.total_seconds())


@contextlib.asynccontextmanager
async def open_app(definitions: perennial.Definitions, database_url: str) -> AsyncGenerator[perennial.AsyncPerennial]:
    app = producer(definitions, database_url)
    async with app:
        yield app


async def serving_worker_id(app: perennial.AsyncPerennial, pid: int) -> perennial.WorkerId:
    """The id of the live worker process `pid`, once its snapshot reports child processes. The first snapshot of a
    worker follows its first coverage pass and declares no child process; a snapshot with child processes means that
    the worker has started its children and is claiming, so a start-by time that follows is not spent on the boot."""

    async def read() -> perennial.WorkerId | None:
        health = await app.ops.health()
        if not isinstance(health, perennial.Found):
            return None
        for facts in health.value.workers:
            if (
                isinstance(facts, perennial.WorkerFacts)
                and facts.pid == pid
                and facts.state is perennial.WorkerStateCode.LIVE
                and facts.child_process_count > 0
            ):
                return facts.id
        return None

    return await wait_until(read, bound=WORKER_BOOT_BOUND, what=f'the worker of pid {pid} live with child processes in ops.health()')


async def live_worker_id(app: perennial.AsyncPerennial, pid: int) -> perennial.WorkerId:
    """The id that `ops.health()` gives the live worker process `pid`, once it is visible (new beside the copy in
    test_composition, so that every scenario file can use it)."""

    async def read() -> perennial.WorkerId | None:
        health = await app.ops.health()
        if not isinstance(health, perennial.Found):
            return None
        for facts in health.value.workers:
            if isinstance(facts, perennial.WorkerFacts) and facts.pid == pid and facts.state is perennial.WorkerStateCode.LIVE:
                return facts.id
        return None

    return await wait_until(read, bound=WORKER_BOOT_BOUND, what=f'the worker of pid {pid} live in ops.health()')


async def exit_code_of_start(worker: WorkerProcess) -> int | Literal['STILL_RUNS']:
    """How the start of a worker that must refuse was decided: its exit code, or `STILL_RUNS` when the process runs after
    `WORKER_BOOT_BOUND`. `ops.health()` does not decide it: a worker is listed live for a moment before it refuses."""
    deadline = time.monotonic() + WORKER_BOOT_BOUND.total_seconds()
    while (code := worker.process.poll()) is None:
        if time.monotonic() >= deadline:
            return 'STILL_RUNS'
        await asyncio.sleep(POLL.total_seconds())
    return code
