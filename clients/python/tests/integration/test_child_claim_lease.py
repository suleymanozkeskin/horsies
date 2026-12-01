"""A Python task child ends itself at the end of its claim lease.

The child program (``horsies.core.worker.child_main``) runs as a real
process under this test, which acts as its worker parent: it gives the child
its init frame, waits for the ready frame, and sends one run frame whose
claim lease is short. No renewal follows. The serve loop of the child kind
takes the run and counts it for the lease, so the child ends itself with
``CLAIM_LEASE_ENDED_EXIT_CODE`` at the end of the lease, within a few watch
ticks, while the body still runs. One isolated body holds the GIL in a C
call for the whole run: the lease is kept on native threads, so the child
still ends at its lease.

The other side of the count: a run whose body returns at once ends, its end
reaches the parent, and the child holds no run. No renewal follows, and the
child lives past the end of its lease, in each serve loop.
"""

from __future__ import annotations

import os
import socket
import subprocess
import sys
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Final

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from horsies.core.worker.claim_lease import CLAIM_LEASE_ENDED_EXIT_CODE
from tests.fixtures.core_frames import (
    CLAIMED_AT,
    WORKER_ID,
    async_work,
    framed,
    init_meta,
    isolated_kind,
    lease_until,
    run_meta,
    shared_async_kind,
    shared_run_meta,
    shared_thread_kind,
    thread_work,
)
from tests.fixtures.preload_worker import read_frame
from tests.integration.conftest import DB_URL, compute_test_command_fingerprint

pytestmark = [pytest.mark.integration]

LEASE_MS: Final = 1_000
"""The claim lease of the run frame."""
EXIT_SLACK_S: Final = 0.5
"""The longest time from the end of the lease to the exit of the child that
the test accepts: the stated budget of the exit, the 500 ms kill margin of
the worker between the end of its fail-closed window and the reaper."""
PAST_LEASE_S: Final = LEASE_MS / 1000 + 2 * EXIT_SLACK_S
"""How long after the run frame a child whose run ended must still live:
past the end of its lease and twice the budget of the exit."""
MAX_FRAMES_BEFORE_END: Final = 16
"""The most child frames the test reads before the end of the run."""
END_FRAME_KINDS: Final = frozenset({'result', 'shared_result'})
"""The kinds of the frame that reports the end of a run."""
CHILD_WAIT_S: Final = 30.0
"""The longest wait for the ready frame and for the exit of the child."""
TASK_TIMEOUT_MS: Final = 60_000
"""The deadline of the shared runs: far past the lease."""
CANCEL_GRACE_MS: Final = 1_000
REPOSITORY_ROOT: Final = Path(__file__).resolve().parents[2]

TASK_APP: Final = """
import asyncio
import ctypes
import time
from datetime import timedelta

from horsies.core.app import Horsies
from horsies.core.models.app import AppConfig
from horsies.core.models.broker import PostgresConfig
from horsies.core.models.outage_tolerance import OutageTolerance
from horsies.core.models.tasks import Execution, TaskError
from horsies.core.types.result import Ok, Result

app = Horsies(
    AppConfig(
        database_outage_tolerance=OutageTolerance.none(),
        idempotency_key_horizon=timedelta(days=1),
        database=PostgresConfig(database_url='postgresql://u:p@localhost/none'),
    ),
)


@app.task(name='lease_isolated')
def lease_isolated() -> Result[None, TaskError]:
    time.sleep(60)
    return Ok(None)


@app.task(name='lease_isolated_gil')
def lease_isolated_gil() -> Result[None, TaskError]:
    # PyDLL keeps the GIL during the foreign call.
    ctypes.PyDLL(None).sleep(60)
    return Ok(None)


@app.task(name='lease_shared_async', execution=Execution.SHARED_ASYNC, timeout_ms=60_000)
async def lease_shared_async() -> Result[None, TaskError]:
    await asyncio.sleep(60)
    return Ok(None)


@app.task(name='lease_shared_thread', execution=Execution.SHARED_THREAD, timeout_ms=60_000)
def lease_shared_thread() -> Result[None, TaskError]:
    time.sleep(60)
    return Ok(None)


@app.task(name='quick_isolated')
def quick_isolated() -> Result[None, TaskError]:
    return Ok(None)


@app.task(name='quick_shared_async', execution=Execution.SHARED_ASYNC, timeout_ms=60_000)
async def quick_shared_async() -> Result[None, TaskError]:
    return Ok(None)


@app.task(name='quick_shared_thread', execution=Execution.SHARED_THREAD, timeout_ms=60_000)
def quick_shared_thread() -> Result[None, TaskError]:
    return Ok(None)
"""


@dataclass(frozen=True, slots=True)
class LeaseCase:
    """One child kind: its init kind, its task, the execution class of the
    row, and the run frame of the row."""

    child_kind: dict[str, object]
    task_name: str
    execution: str
    run_frame: Callable[[uuid.UUID, str], bytes]


def _isolated_run(task_id: uuid.UUID, task_name: str) -> bytes:
    return framed(
        run_meta(task_id=task_id, task_name=task_name, claim_lease=lease_until(LEASE_MS)),
        b'{}',
    )


def _shared_async_run(task_id: uuid.UUID, task_name: str) -> bytes:
    return framed(
        shared_run_meta(
            dispatch=1,
            task_id=task_id,
            task_name=task_name,
            work=async_work(TASK_TIMEOUT_MS, CANCEL_GRACE_MS),
            claim_lease=lease_until(LEASE_MS),
        ),
        b'{}',
    )


def _shared_thread_run(task_id: uuid.UUID, task_name: str) -> bytes:
    return framed(
        shared_run_meta(
            dispatch=1,
            task_id=task_id,
            task_name=task_name,
            work=thread_work(TASK_TIMEOUT_MS),
            claim_lease=lease_until(LEASE_MS),
        ),
        b'{}',
    )


CASES: Final = {
    'isolated': LeaseCase(isolated_kind(), 'lease_isolated', 'ISOLATED', _isolated_run),
    'isolated_gil': LeaseCase(isolated_kind(), 'lease_isolated_gil', 'ISOLATED', _isolated_run),
    'shared_async': LeaseCase(
        shared_async_kind(),
        'lease_shared_async',
        'SHARED_ASYNC',
        _shared_async_run,
    ),
    'shared_thread': LeaseCase(
        shared_thread_kind(),
        'lease_shared_thread',
        'SHARED_THREAD',
        _shared_thread_run,
    ),
}


QUICK_CASES: Final = {
    'isolated': LeaseCase(isolated_kind(), 'quick_isolated', 'ISOLATED', _isolated_run),
    'shared_async': LeaseCase(
        shared_async_kind(),
        'quick_shared_async',
        'SHARED_ASYNC',
        _shared_async_run,
    ),
    'shared_thread': LeaseCase(
        shared_thread_kind(),
        'quick_shared_thread',
        'SHARED_THREAD',
        _shared_thread_run,
    ),
}
"""One child kind each, with a body that returns at once."""


async def _seed_claimed_task(session: AsyncSession, case: LeaseCase) -> uuid.UUID:
    """A CLAIMED row of ``case`` that ``WORKER_ID`` holds since
    ``CLAIMED_AT``: the claim that the run frame names."""
    task_id = uuid.uuid4()
    sent_at, fingerprint = compute_test_command_fingerprint(task_name=case.task_name)
    _ = await session.execute(
        text("""
            INSERT INTO horsies_tasks
                (
                    id, task_name, queue_name, priority, input, status, sent_at,
                    enqueued_at, created_at, updated_at, retry_count, max_retries,
                    claimed_at, claimed_by_worker_id, claim_expires_at,
                    is_workflow_task, retention_class_key, command_fingerprint_version,
                    command_fingerprint, retain_rerun_input, execution
                ) VALUES (
                    :id, :task_name, 'default', 100, '{}', 'CLAIMED', :sent_at,
                    NOW(), NOW(), NOW(), 0, 0, :claimed_at, :worker_id,
                    NOW() + interval '10 minutes', FALSE, 'standard_30d', 1,
                    :command_fingerprint, FALSE, :execution
                )
        """),
        {
            'id': str(task_id),
            'task_name': case.task_name,
            'sent_at': sent_at,
            'claimed_at': CLAIMED_AT,
            'worker_id': WORKER_ID,
            'command_fingerprint': fingerprint,
            'execution': case.execution,
        },
    )
    await session.commit()
    return task_id


def _start_child(child_end: socket.socket) -> subprocess.Popen[bytes]:
    return subprocess.Popen(
        [
            sys.executable,
            '-m',
            'horsies.core.worker.child_main',
            str(child_end.fileno()),
            str(os.getpid()),
        ],
        pass_fds=(child_end.fileno(),),
        stdin=subprocess.DEVNULL,
        cwd=REPOSITORY_ROOT,
    )


def _exit_after_lease_sent(
    case: LeaseCase,
    app_locator: str,
    task_id: uuid.UUID,
) -> tuple[int | None, float]:
    """Start a child of ``case``, send it the run frame of ``task_id`` with
    the short lease, and return its exit code and the seconds from the send
    to its exit. ``None`` when it did not exit within ``CHILD_WAIT_S``."""
    worker_end, child_end = socket.socketpair()
    worker_end.settimeout(CHILD_WAIT_S)
    child = _start_child(child_end)
    child_end.close()
    try:
        worker_end.sendall(
            framed(
                init_meta(
                    child_kind=case.child_kind,
                    app_locator=app_locator,
                    parent_sys_path=(str(REPOSITORY_ROOT), *sys.path),
                    database_url=DB_URL,
                ),
            ),
        )
        ready = read_frame(worker_end)
        assert ready['kind'] == 'ready', ready
        sent_s = time.monotonic()
        worker_end.sendall(case.run_frame(task_id, case.task_name))
        try:
            code = child.wait(timeout=CHILD_WAIT_S)
        except subprocess.TimeoutExpired:
            return None, time.monotonic() - sent_s
        return code, time.monotonic() - sent_s
    finally:
        if child.poll() is None:
            child.kill()
            _ = child.wait()
        worker_end.close()


def _read_until_end(worker_end: socket.socket) -> str:
    """The kind of the frame that reports the end of the run; the frames
    before it are read and dropped."""
    for _ in range(MAX_FRAMES_BEFORE_END):
        kind = read_frame(worker_end)['kind']
        if kind in END_FRAME_KINDS:
            return str(kind)
    pytest.fail(f'the child sent {MAX_FRAMES_BEFORE_END} frames and no end of its run')


def _exit_code_after_run_ended(
    case: LeaseCase,
    app_locator: str,
    task_id: uuid.UUID,
) -> tuple[str, int | None]:
    """Start a child of ``case``, send it the run frame of ``task_id`` with
    the short lease, read the end of the run, and wait until
    ``PAST_LEASE_S`` after the send. Return the kind of the end frame and the
    exit code of the child then: ``None`` while it lives."""
    worker_end, child_end = socket.socketpair()
    worker_end.settimeout(CHILD_WAIT_S)
    child = _start_child(child_end)
    child_end.close()
    try:
        worker_end.sendall(
            framed(
                init_meta(
                    child_kind=case.child_kind,
                    app_locator=app_locator,
                    parent_sys_path=(str(REPOSITORY_ROOT), *sys.path),
                    database_url=DB_URL,
                ),
            ),
        )
        ready = read_frame(worker_end)
        assert ready['kind'] == 'ready', ready
        sent_s = time.monotonic()
        worker_end.sendall(case.run_frame(task_id, case.task_name))
        end_kind = _read_until_end(worker_end)
        time.sleep(max(0.0, sent_s + PAST_LEASE_S - time.monotonic()))
        return end_kind, child.poll()
    finally:
        if child.poll() is None:
            child.kill()
            _ = child.wait()
        worker_end.close()


@pytest.mark.parametrize('kind', sorted(QUICK_CASES))
@pytest.mark.asyncio(loop_scope='function')
async def test_a_child_whose_run_ended_lives_past_its_lease(
    session: AsyncSession,
    clean_workflow_tables: None,  # noqa: ARG001
    tmp_path: Path,
    kind: str,
) -> None:
    """The serve loop ends the count of the run with the run: a child that
    holds no run ignores its lease."""
    case = QUICK_CASES[kind]
    app = tmp_path / 'claim_lease_app.py'
    app.write_text(TASK_APP, encoding='utf-8')
    task_id = await _seed_claimed_task(session, case)

    end_kind, code = _exit_code_after_run_ended(case, f'{app}:app', task_id)

    assert end_kind in END_FRAME_KINDS
    assert code is None, f'the child ended with {code} after its run ended'


@pytest.mark.parametrize('kind', sorted(CASES))
@pytest.mark.asyncio(loop_scope='function')
async def test_a_run_that_the_serve_loop_took_ends_the_child_at_its_lease(
    session: AsyncSession,
    clean_workflow_tables: None,  # noqa: ARG001
    tmp_path: Path,
    kind: str,
) -> None:
    case = CASES[kind]
    app = tmp_path / 'claim_lease_app.py'
    app.write_text(TASK_APP, encoding='utf-8')
    task_id = await _seed_claimed_task(session, case)

    code, after_send_s = _exit_after_lease_sent(case, f'{app}:app', task_id)

    lease_s = LEASE_MS / 1000
    assert code == CLAIM_LEASE_ENDED_EXIT_CODE, (code, after_send_s)
    assert lease_s <= after_send_s <= lease_s + EXIT_SLACK_S, after_send_s
