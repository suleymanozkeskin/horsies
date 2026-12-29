"""The tasks and the worker settings that the programs of `tests/e2e/serve_programs` serve with `app.serve()`."""

from __future__ import annotations

import asyncio
import os
import pathlib
import sys
from dataclasses import dataclass
from datetime import timedelta

import perennial
from tests import environment


@dataclass(frozen=True)
class ChildFacts:
    """What a task body saw in its own process."""

    pid: int
    optimize: int
    dev_mode: bool
    argv: list[str]
    main_file: str
    main_module: str


def _facts() -> ChildFacts:
    main = sys.modules['__main__']
    spec = getattr(main, '__spec__', None)
    return ChildFacts(
        pid=os.getpid(),
        optimize=sys.flags.optimize,
        dev_mode=sys.flags.dev_mode,
        argv=list(sys.argv),
        main_file=str(getattr(main, '__file__', '')),
        main_module='' if spec is None else spec.name,
    )


@perennial.task(
    'sp_isolated',
    execution=perennial.Execution.ISOLATED,
    timeout=timedelta(seconds=30),
    cancel_grace=timedelta(seconds=1),
    on_stop_request=perennial.OnStopRequest.KILL_AFTER_GRACE,
    retention=perennial.Retention.days(1),
)
def isolated_facts(attempt: perennial.Attempt, label: str) -> perennial.TaskResult[ChildFacts]:
    _ = (attempt, label)
    return perennial.Ok(_facts())


@perennial.task(
    'sp_shared_async',
    execution=perennial.Execution.SHARED,
    timeout=timedelta(seconds=30),
    cancel_grace=timedelta(milliseconds=500),
    retention=perennial.Retention.days(1),
)
async def shared_async_facts(attempt: perennial.AsyncAttempt, label: str) -> perennial.TaskResult[ChildFacts]:
    _ = (attempt, label)
    return perennial.Ok(_facts())


@perennial.task(
    'sp_shared_thread',
    execution=perennial.Execution.SHARED,
    timeout=timedelta(seconds=30),
    retention=perennial.Retention.days(1),
)
def shared_thread_facts(attempt: perennial.Attempt, label: str) -> perennial.TaskResult[ChildFacts]:
    _ = (attempt, label)
    return perennial.Ok(_facts())


@perennial.task(
    'sp_shared_async_wait',
    execution=perennial.Execution.SHARED,
    timeout=timedelta(seconds=30),
    cancel_grace=timedelta(milliseconds=500),
    retention=perennial.Retention.days(1),
)
async def shared_async_wait(attempt: perennial.AsyncAttempt, seconds: float) -> perennial.TaskResult[float]:
    _ = attempt
    await asyncio.sleep(seconds)
    return perennial.Ok(seconds)


DEFINITIONS = perennial.Definitions(tasks=(isolated_facts, shared_async_facts, shared_thread_facts, shared_async_wait))


def build_worker() -> perennial.Worker:
    return perennial.Worker(
        'serve-program',
        isolated=perennial.IsolatedProcesses(count=1),
        shared_async=perennial.SharedAsyncProcesses(count=1, seats_per_process=2, max_drain_time=timedelta(seconds=5)),
        shared_thread=perennial.SharedThreadProcesses(count=1, seats_per_process=2, max_drain_time=timedelta(seconds=5)),
        shutdown_wait_limit=timedelta(seconds=10),
    )


def database() -> perennial.Database:
    return perennial.Database(url=environment.required_variable('DATABASE_URL'))


@dataclass(frozen=True)
class FirstProcess:
    """This process wrote the marker file: it is the first process of the program."""


@dataclass(frozen=True)
class LaterProcess:
    """The marker file existed already: an earlier process of the program wrote it."""

    marker_path: str


def first_run_only(marker_path: str) -> FirstProcess | LaterProcess:
    """`FirstProcess` for the first process that calls it with this path; `LaterProcess` for later ones (the children)."""
    try:
        with pathlib.Path(marker_path).open('x', encoding='utf-8') as handle:
            handle.write(str(os.getpid()))
    except FileExistsError:
        return LaterProcess(marker_path=marker_path)
    return FirstProcess()
