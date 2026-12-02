"""Worker application for Tier 2 Fault Row L49 (4 workers x 16 busy seats through PgBouncer).

Configures a single 16-seat ``SHARED_ASYNC`` worker profile (``fault-l49``) with an explicit
parent pool of ``L49_PARENT_POOL_CONNECTIONS`` connections (flusher bound ``L49_FLUSHER_BOUND``:
the steady flushers and the surge flushers) and transaction-mode PgBouncer split URLs, plus gated
payload tasks and public ``AttemptEnded`` and ``AttemptRecorded`` telemetry capture. In the worker
parent of an L49 worker service, it starts the parent memory sampler
(``faults.tier2.app.l49_parent_memory``).
"""

from __future__ import annotations

import asyncio
import json
import os
import socket
import time
from datetime import timedelta
from pathlib import Path
from typing import Final

from horsies import (
    ChildPreload,
    Execution,
    Horsies,
    Ok,
    ParentPool,
    PoolSize,
    Result,
    SharedAsyncChildren,
    TaskError,
    TaskRuntime,
    WorkerProfile,
)
from horsies.telemetry import (
    AttemptEnded,
    AttemptRecordCompleted,
    AttemptRecorded,
    AttemptRecordEndWriteSpanEnded,
)

from faults.tier1.app.config import build_app_config, load_profile_timing
from faults.tier2.app.l49_profile import (
    L49_DEFAULT_HOLD_TIMEOUT_S,
    L49_ECHO_TASK_TIMEOUT_MS,
    L49_PARENT_POOL_CONNECTIONS,
    L49_PAYLOAD_TASK_TIMEOUT_MS,
    L49_SEATS_PER_WORKER,
    L49_SHARED_CHILDREN_PER_WORKER,
    l49_parent_memory_log_name,
)
from faults.tier2.app.l49_parent_memory import samples_parent_memory, start_parent_memory_sampler

SHARED_DIR: Final = Path(os.environ.get('FAULT_SHARED_DIR', '/fault-shared'))
EVENTS_DIR_NAME: Final = '_events'
L49_SPAN_ENDED_EVENTS_FILE: Final = 'l49_end_write_span_ended.jsonl'
L49_COMPLETED_EVENTS_FILE: Final = 'l49_attempt_completed.jsonl'
L49_ATTEMPT_ENDED_EVENTS_FILE: Final = 'l49_attempt_ended.jsonl'

L49_GATE_POLL_S: Final = 0.05


def _append_jsonl(filename: str, payload: dict[str, object]) -> None:
    events_dir = SHARED_DIR / EVENTS_DIR_NAME
    events_dir.mkdir(parents=True, exist_ok=True)
    path = events_dir / filename
    line = json.dumps(payload, sort_keys=True) + '\n'
    with path.open('a', encoding='utf-8') as fh:
        fh.write(line)
        fh.flush()


def _write_marker(run_id: str, filename: str, payload: dict[str, object]) -> None:
    run_dir = SHARED_DIR / run_id
    run_dir.mkdir(parents=True, exist_ok=True)
    path = run_dir / filename
    tmp = run_dir / f'.{filename}.tmp'
    tmp.write_text(json.dumps(payload, sort_keys=True), encoding='utf-8')
    os.replace(tmp, path)


def build_l49_worker_app(
    *,
    db_url: str | None = None,
    session_db_url: str | None = None,
    pgbouncer_transaction_mode: bool | None = None,
) -> Horsies:
    """Build the L49 ``Horsies`` app with the 16-seat ``fault-l49`` profile."""
    timing = load_profile_timing()
    use_pgb = (
        pgbouncer_transaction_mode
        if pgbouncer_transaction_mode is not None
        else os.environ.get('FAULT_PGBOUNCER_TRANSACTION_MODE', '0') == '1'
    )
    base = build_app_config(
        profile_name=timing.name,
        db_url=db_url,
        session_db_url=session_db_url,
        pgbouncer_transaction_mode=use_pgb,
    )
    l49_profile = WorkerProfile(
        shared_async=SharedAsyncChildren(count=L49_SHARED_CHILDREN_PER_WORKER, seats=L49_SEATS_PER_WORKER),
        pool=ParentPool(max_size=PoolSize(connections=L49_PARENT_POOL_CONNECTIONS)),
        drain_timeout=timedelta(seconds=timing.drain_timeout_s),
        preload=ChildPreload.LIBRARY,
    )
    profiles = dict(base.worker_profiles)
    profiles['fault-l49'] = l49_profile
    cfg = base.model_copy(
        update={
            'worker_profiles': profiles,
        },
    )
    return Horsies(cfg)


app = build_l49_worker_app()

if samples_parent_memory(os.environ):
    start_parent_memory_sampler(SHARED_DIR / EVENTS_DIR_NAME / l49_parent_memory_log_name(socket.gethostname()))


@app.on_event(AttemptEnded)
def record_l49_attempt_ended(event: AttemptEnded) -> None:
    """Persist when each end reached the worker: a held end starts its end-write span there."""
    _append_jsonl(
        L49_ATTEMPT_ENDED_EVENTS_FILE,
        {
            'task_id': str(event.task_id),
            'attempt': event.attempt,
            'at_wall': event.at.timestamp(),
            'worker_host': socket.gethostname(),
        },
    )


@app.on_event(AttemptRecorded)
def _record_l49_attempt_events(event: AttemptRecorded) -> None:
    """Persist public ``AttemptRecorded`` events for L49 verification."""
    match event.record:
        case AttemptRecordEndWriteSpanEnded(last_send=last_send):
            _append_jsonl(
                L49_SPAN_ENDED_EVENTS_FILE,
                {
                    'task_id': str(event.task_id),
                    'task_name': event.task_name,
                    'attempt': event.attempt,
                    'last_send': last_send,
                    'worker_host': socket.gethostname(),
                    'ts_wall': time.time(),
                },
            )
        case AttemptRecordCompleted():
            _append_jsonl(
                L49_COMPLETED_EVENTS_FILE,
                {
                    'task_id': str(event.task_id),
                    'task_name': event.task_name,
                    'attempt': event.attempt,
                    'worker_host': socket.gethostname(),
                    'ts_wall': time.time(),
                },
            )
        case _:
            return


@app.task(
    name='fault_l49_echo',
    execution=Execution.SHARED_ASYNC,
    timeout_ms=L49_ECHO_TASK_TIMEOUT_MS,
)
async def fault_l49_echo(*, label: str) -> Result[str, TaskError]:
    """Lightweight ``SHARED_ASYNC`` healthcheck / claim-gate probe task."""
    return Ok(label)


@app.task(
    name='fault_l49_payload',
    execution=Execution.SHARED_ASYNC,
    timeout_ms=L49_PAYLOAD_TASK_TIMEOUT_MS,
)
async def fault_l49_payload(
    runtime: TaskRuntime,
    *,
    run_id: str,
    case_id: str,
    gate_name: str,
    payload_bytes: int,
    hold_timeout_s: float = L49_DEFAULT_HOLD_TIMEOUT_S,
) -> Result[str, TaskError]:
    """Gated ``SHARED_ASYNC`` task returning a deterministic payload of ``payload_bytes`` chars."""
    _write_marker(
        run_id,
        f'{case_id}_started.json',
        {
            'task_id': str(runtime.task_id),
            'case_id': case_id,
            'gate_name': gate_name,
            'attempt': runtime.attempt.value,
            'pid': os.getpid(),
            'ppid': os.getppid(),
            'worker_host': socket.gethostname(),
            'ts_wall': time.time(),
        },
    )
    gate_path = SHARED_DIR / run_id / gate_name
    deadline = time.monotonic() + hold_timeout_s
    while time.monotonic() < deadline and not gate_path.exists():
        await asyncio.sleep(L49_GATE_POLL_S)

    resolved_bytes = payload_bytes
    if gate_path.exists():
        raw_gate = gate_path.read_text(encoding='utf-8').strip()
        if raw_gate.isdigit():
            resolved_bytes = int(raw_gate)

    prefix = f'{case_id}:'
    if resolved_bytes <= len(prefix):
        body = prefix[:max(0, resolved_bytes)]
    else:
        body = prefix + ('x' * (resolved_bytes - len(prefix)))
    return Ok(body)
