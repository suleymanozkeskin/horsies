# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Worker apps (`PERENNIAL_APP_LOCATOR` entry points) of the first-set unit live tests: child start hooks."""

from __future__ import annotations

import asyncio
import os
import pathlib
import time
from datetime import timedelta
from typing import Any

import perennial
from tests.flow_support import FlowError, Num
from tests import environment


def _append(path_text: str, line: str) -> None:
    with pathlib.Path(path_text).open('a', encoding='utf-8') as handle:
        handle.write(line + '\n')


@perennial.task(
    'pu_shared_probe',
    execution=perennial.Execution.SHARED,
    timeout=timedelta(seconds=20),
    cancel_grace=timedelta(seconds=1),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(7),
)
async def shared_probe(attempt: perennial.AsyncAttempt, value: Num) -> perennial.TaskResult[str, FlowError]:
    _ = attempt
    return perennial.Ok(f'{os.getpid()}|{id(asyncio.get_running_loop())}|{value.n}')


@perennial.task(
    'pu_isolated_probe',
    execution=perennial.Execution.ISOLATED,
    timeout=timedelta(seconds=20),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(7),
)
def isolated_probe(attempt: perennial.Attempt, value: Num) -> perennial.TaskResult[str, FlowError]:
    _ = attempt
    return perennial.Ok(f'{os.getpid()}||{value.n}')


DEFINITIONS = perennial.Definitions(tasks=(shared_probe, isolated_probe))


def _build(start: perennial.ChildProcessStart) -> perennial.AsyncPerennial:
    worker = perennial.Worker(
        'pu-hooks',
        shared_async=perennial.SharedAsyncProcesses(count=1, seats_per_process=4, max_drain_time=timedelta(seconds=5)),
        isolated=perennial.IsolatedProcesses(count=1),
        child_process_start=start,
        shutdown_wait_limit=timedelta(seconds=10),
    )
    created = perennial.AsyncPerennial.create(
        DEFINITIONS, database=perennial.Database(url=environment.required_variable('DATABASE_URL')), worker=worker
    )
    assert isinstance(created, perennial.Ok), created
    return created.value


def _build_recording_async_hook() -> perennial.AsyncPerennial:
    hook_file = environment.required_variable('PERENNIAL_HOOK_FILE')

    async def hook() -> None:
        loop = asyncio.get_running_loop()
        _append(hook_file, f'{os.getpid()}|{id(loop)}|{loop.is_running()}')

    return _build(perennial.ChildProcessStart(hook, max_duration=timedelta(seconds=10)))


def _build_recording_sync_hook() -> perennial.AsyncPerennial:
    hook_file = environment.required_variable('PERENNIAL_HOOK_FILE')

    def hook() -> None:
        _append(hook_file, f'{os.getpid()}|sync')

    return _build(perennial.ChildProcessStart(hook, max_duration=timedelta(seconds=10)))


def _build_hook_that_blocks() -> perennial.AsyncPerennial:
    def hook() -> None:
        time.sleep(60)

    return _build(perennial.ChildProcessStart(hook, max_duration=timedelta(seconds=1)))


def _build_hook_that_raises() -> perennial.AsyncPerennial:
    def hook() -> None:
        raise RuntimeError('the start hook failed on purpose')

    return _build(perennial.ChildProcessStart(hook, max_duration=timedelta(seconds=5)))


def __getattr__(name: str) -> Any:
    match name:
        case 'async_hook_app':
            return _build_recording_async_hook()
        case 'sync_hook_app':
            return _build_recording_sync_hook()
        case 'blocking_hook_app':
            return _build_hook_that_blocks()
        case 'raising_hook_app':
            return _build_hook_that_raises()
        case _:
            raise AttributeError(name)
