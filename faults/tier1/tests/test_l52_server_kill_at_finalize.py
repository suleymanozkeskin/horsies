"""Fault Row L52: ``SIGKILL`` of the PostgreSQL server while it is inside the end write of attempts.

A test session holds the queue rows of two running tasks, so the end statement of the worker waits inside the server. The
server is killed there, without a clean stop, and starts again on the same data with its crash recovery. The worker holds the
two results, sends the end again, and stores each one once. ``L4`` restarts the server with a stop signal during a graph; this
row kills it, and at a proven place.
"""

from __future__ import annotations

import asyncio
import time
from datetime import timedelta
from typing import Any, Final

import psycopg
import pytest

import perennial
from faults.tier1.app.instance import app, fault_l36_end_shared_async
from faults.tier1.harness.compat_api import is_ok, send_task
from faults.tier1.harness.db import wait_postgres
from faults.tier1.harness.public_api import TaskDetail, read_task_detail, wait_task_detail
from faults.tier1.harness.report import RowRecord
from faults.tier1.harness.server_kill import (
    ServerKillObservation,
    collect_server_kill_task_outcomes,
    decide_server_kill_verdict,
)
from faults.tier1.harness.verdicts import TimedOutTask
from faults.tier1.tests.conftest import FaultEnv

TASKS: Final = 2
END_FUNCTION: Final = 'perennial_end_task_run_batch'
MARKER_TIMEOUT_S: Final = 45.0
END_STATEMENT_TIMEOUT_S: Final = 20.0
SERVER_EXIT_TIMEOUT_S: Final = 15.0
SERVER_READY_TIMEOUT_S: Final = 45.0
RESULT_TIMEOUT_S: Final = 90.0
HOLD_TIMEOUT_S: Final = 120.0
POLL_S: Final = 0.05

_OPERATIONAL_ERRORS: Final[tuple[type[BaseException], ...]] = (TimeoutError, psycopg.Error, OSError, RuntimeError)


def _end_rows(db_url: str, task_ids: list[str]) -> int:
    with psycopg.connect(db_url, autocommit=True, connect_timeout=5) as connection:
        row = connection.execute(
            'SELECT count(*) FROM perennial.perennial_task_run_ends WHERE task_run_id = ANY(%s::uuid[])', (task_ids,),
        ).fetchone()
    return int(row[0]) if row is not None else 0


def _end_statements_waiting(db_url: str) -> int:
    with psycopg.connect(db_url, autocommit=True, connect_timeout=5) as connection:
        row = connection.execute(
            "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND state = 'active' "
            "AND wait_event_type = 'Lock' AND position(%s IN query) > 0",
            (END_FUNCTION,),
        ).fetchone()
    return int(row[0]) if row is not None else 0


@pytest.mark.fault_row('L52-server-kill')
@pytest.mark.asyncio(loop_scope='session')
async def test_l52_server_kill_at_finalize(fault_env: FaultEnv) -> None:
    started = time.monotonic()
    db_url = fault_env.direct_db_url
    run_id = fault_env.new_run_id('l52')
    await fault_env.start_worker_ready()
    refs: list[Any] = []
    task_ids: list[str] = []
    for index in range(TASKS):
        sent = await send_task(
            fault_l36_end_shared_async, run_id=run_id, case_id='l52', item_idx=index, hold_timeout_s=HOLD_TIMEOUT_S,
        )
        assert is_ok(sent), sent
        refs.append(sent.ok_value.ref)
        task_ids.append(str(sent.ok_value.task_id))
    for index in range(TASKS):
        await asyncio.to_thread(fault_env.wait_marker, run_id, f'l52_{index:02d}_ready.json', timeout_s=MARKER_TIMEOUT_S)

    waiting = end_rows_before = completed = single_attempts = end_rows_after = 0
    server_exit_code: int | None = None
    server_started_again = False
    post_fault_error: str | None = None
    ends: list[str] = []
    timed_out_tasks: tuple[TimedOutTask, ...] = ()
    holder = await psycopg.AsyncConnection.connect(db_url)
    try:
        await holder.execute("SET LOCAL idle_in_transaction_session_timeout = '0'")
        await holder.execute(
            'SELECT 1 FROM perennial.perennial_attempt_queue WHERE task_run_id = ANY(%s::uuid[]) FOR UPDATE', (task_ids,),
        )
        fault_env.write_gate(run_id, 'l52_go')
        deadline = time.monotonic() + END_STATEMENT_TIMEOUT_S
        while waiting == 0 and time.monotonic() < deadline:
            waiting = await asyncio.to_thread(_end_statements_waiting, db_url)
            await asyncio.sleep(POLL_S)
        end_rows_before = await asyncio.to_thread(_end_rows, db_url, task_ids)

        fault_env.mark_fault_injected('L52: SIGKILL of PostgreSQL inside the end write')
        await asyncio.to_thread(fault_env.docker.kill, 'postgres', signal_name='SIGKILL')
        state = await asyncio.to_thread(fault_env.docker.wait_exit, 'postgres', timeout_s=SERVER_EXIT_TIMEOUT_S)
        server_exit_code = state.exit_code if state is not None and not state.running else None
        await asyncio.to_thread(fault_env.docker.start, 'postgres')
        await asyncio.to_thread(wait_postgres, db_url, timeout_s=SERVER_READY_TIMEOUT_S)
        server_started_again = True

        async def _wait_detail(ref: object) -> TaskDetail:
            return await wait_task_detail(app, ref, timeout_s=RESULT_TIMEOUT_S)

        async def _read_end(ref: Any) -> object:
            # The ref of the send knows its task, so the value comes back decoded. A ref of a bare id does not.
            return await app.wait(ref, max_wait=timedelta(0))

        async def _read_last_state(ref: object) -> str:
            try:
                detail = await read_task_detail(app, ref)
            except _OPERATIONAL_ERRORS:
                return 'TIMED_OUT'
            return detail.task_row.status if detail is not None else 'NOT_FOUND'

        outcomes = await collect_server_kill_task_outcomes(
            list(zip(refs, task_ids, strict=True)),
            wait_detail=_wait_detail,
            read_end=_read_end,
            read_last_state=_read_last_state,
            expected_end=lambda index: perennial.Completed(f'l36_ok:l52:{index}'),
        )
        completed = outcomes.completed_exact
        single_attempts = outcomes.single_attempts
        ends = list(outcomes.ends)
        timed_out_tasks = outcomes.timed_out_tasks
        end_rows_after = await asyncio.to_thread(_end_rows, db_url, task_ids)
    except _OPERATIONAL_ERRORS as exc:
        post_fault_error = f'{type(exc).__name__}: {exc}'
    finally:
        await holder.close()

    decision = decide_server_kill_verdict(ServerKillObservation(
        tasks=TASKS, end_statements_waiting_before=waiting, end_rows_before=end_rows_before,
        server_exit_code=server_exit_code, server_started_again=server_started_again, completed_exact=completed,
        single_attempts=single_attempts, end_rows_after=end_rows_after,
        worker_running=fault_env.docker.inspect('worker').running, post_fault_error=post_fault_error,
        timed_out_tasks=timed_out_tasks,
    ))
    record = RowRecord(
        row='L52-server-kill',
        fault='SIGKILL of the PostgreSQL server while an end statement of the worker waits inside it, then a start on the same data',
        invariant='Each held result is stored once after the crash recovery, with one attempt and no worker restart',
        clients='Python', precondition='fsync=on, synchronous_commit=on', verdict=decision.verdict, calibrated=False,
        summary=f'{decision.verdict.value} ({decision.reason}): {decision.fault_proof or post_fault_error or ""}',
        duration_s=round(time.monotonic() - started, 2), invariants_ok=True, fault_proof=decision.fault_proof,
        metrics={
            'profile': fault_env.timing.name,
            'cell_error': post_fault_error,
            'ends': ends,
            'timed_out_tasks': [
                {'task_id': item.task_id, 'status': item.last_state}
                for item in timed_out_tasks
            ],
        },
    )
    await fault_env.verify_and_record(record, expected_task_ids=task_ids)
