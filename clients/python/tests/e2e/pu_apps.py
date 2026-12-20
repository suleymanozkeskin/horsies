# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Worker apps (`HORSIES_APP_LOCATOR` entry points) of the first-set unit live tests: child start hooks."""

from __future__ import annotations

import asyncio
import os
import pathlib
import time
from datetime import timedelta
from typing import Any

import horsies
from tests.flow_support import FlowError, Num
from tests import environment


def _append(path_text: str, line: str) -> None:
    with pathlib.Path(path_text).open('a', encoding='utf-8') as handle:
        handle.write(line + '\n')


@horsies.task(
    'pu_shared_probe',
    execution=horsies.Execution.SHARED,
    timeout=timedelta(seconds=20),
    cancel_grace=timedelta(seconds=1),
    retry=horsies.Retry.none(),
    retention=horsies.Retention.days(7),
)
async def shared_probe(attempt: horsies.AsyncAttempt, value: Num) -> horsies.TaskResult[str, FlowError]:
    _ = attempt
    return horsies.Ok(f'{os.getpid()}|{id(asyncio.get_running_loop())}|{value.n}')


@horsies.task(
    'pu_isolated_probe',
    execution=horsies.Execution.ISOLATED,
    timeout=timedelta(seconds=20),
    retry=horsies.Retry.none(),
    retention=horsies.Retention.days(7),
)
def isolated_probe(attempt: horsies.Attempt, value: Num) -> horsies.TaskResult[str, FlowError]:
    _ = attempt
    return horsies.Ok(f'{os.getpid()}||{value.n}')


DEFINITIONS = horsies.Definitions(tasks=(shared_probe, isolated_probe))


def _build(start: horsies.ChildProcessStart) -> horsies.AsyncHorsies:
    worker = horsies.Worker(
        'pu-hooks',
        shared_async=horsies.SharedAsyncProcesses(count=1, seats_per_process=4, max_drain_time=timedelta(seconds=5)),
        isolated=horsies.IsolatedProcesses(count=1),
        child_process_start=start,
        shutdown_wait_limit=timedelta(seconds=10),
    )
    created = horsies.AsyncHorsies.create(
        DEFINITIONS, database=horsies.Database(url=environment.required_variable('DATABASE_URL')), worker=worker
    )
    assert isinstance(created, horsies.Ok), created
    return created.value


def _build_recording_async_hook() -> horsies.AsyncHorsies:
    hook_file = environment.required_variable('HORSIES_HOOK_FILE')

    async def hook() -> None:
        loop = asyncio.get_running_loop()
        _append(hook_file, f'{os.getpid()}|{id(loop)}|{loop.is_running()}')

    return _build(horsies.ChildProcessStart(hook, max_duration=timedelta(seconds=10)))


def _build_recording_sync_hook() -> horsies.AsyncHorsies:
    hook_file = environment.required_variable('HORSIES_HOOK_FILE')

    def hook() -> None:
        _append(hook_file, f'{os.getpid()}|sync')

    return _build(horsies.ChildProcessStart(hook, max_duration=timedelta(seconds=10)))


def _build_hook_that_blocks() -> horsies.AsyncHorsies:
    def hook() -> None:
        time.sleep(60)

    return _build(horsies.ChildProcessStart(hook, max_duration=timedelta(seconds=1)))


def _build_hook_that_raises() -> horsies.AsyncHorsies:
    def hook() -> None:
        raise RuntimeError('the start hook failed on purpose')

    return _build(horsies.ChildProcessStart(hook, max_duration=timedelta(seconds=5)))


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
