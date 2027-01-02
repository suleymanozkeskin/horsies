"""Worker application for Tier 2 Fault Row L49 (4 workers x 16 busy seats through PgBouncer).

Configures a single 16-seat ``SHARED`` async worker profile (``fault-l49``) with an explicit
parent pool of ``L49_PARENT_POOL_CONNECTIONS`` connections and transaction-mode PgBouncer split
URLs, plus gated payload tasks and ``ops.on_notice`` capture of committed ``TaskRunEndedEvent``
records. Note: 0.9.0 removed ``perennial.telemetry.on_event(AttemptEnded |
AttemptRecordEndWriteSpanEnded)``, so ``l49_attempt_ended.jsonl`` and
``l49_end_write_span_ended.jsonl`` are not emitted by the worker API.
"""

from __future__ import annotations

import asyncio
import json
import os
import socket
import time
from datetime import timedelta
from pathlib import Path
from typing import Any, Final

import perennial

from faults.tier1.app.config import (
    FAIL_CLOSED_WINDOW_DIVISOR,
    build_app_config,
    load_profile_timing,
)
from faults.tier1.harness.public_api import db_uuid_of
from faults.tier2.app.l49_profile import (
    L49_DEFAULT_HOLD_TIMEOUT_S,
    L49_ECHO_TASK_TIMEOUT_MS,
    L49_PARENT_POOL_CONNECTIONS,
    L49_PAYLOAD_TASK_TIMEOUT_MS,
    L49_SEATS_PER_WORKER,
    L49_SHARED_CHILDREN_PER_WORKER,
    l49_parent_memory_log_name,
    read_core_held_end_byte_bounds,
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


@perennial.task(
    'fault_l49_echo',
    execution=perennial.Execution.SHARED,
    timeout=timedelta(milliseconds=L49_ECHO_TASK_TIMEOUT_MS),
)
async def fault_l49_echo(attempt: perennial.AsyncAttempt, payload: dict[str, Any]) -> perennial.TaskResult[str]:
    """Lightweight ``SHARED`` async healthcheck / claim-gate probe task."""
    _ = attempt
    return perennial.Ok(str(payload['label']))


@perennial.task(
    'fault_l49_payload',
    execution=perennial.Execution.SHARED,
    timeout=timedelta(milliseconds=L49_PAYLOAD_TASK_TIMEOUT_MS),
)
async def fault_l49_payload(attempt: perennial.AsyncAttempt, payload: dict[str, Any]) -> perennial.TaskResult[str]:
    """Gated ``SHARED`` async task returning a deterministic payload of ``payload_bytes`` chars."""
    run_id = str(payload['run_id'])
    case_id = str(payload['case_id'])
    gate_name = str(payload['gate_name'])
    payload_bytes = int(payload['payload_bytes'])
    hold_timeout_s = float(payload.get('hold_timeout_s', L49_DEFAULT_HOLD_TIMEOUT_S))

    _write_marker(
        run_id,
        f'{case_id}_started.json',
        {
            'task_id': db_uuid_of(attempt.run_id),
            'case_id': case_id,
            'gate_name': gate_name,
            'attempt': attempt.number,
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
    _write_marker(
        run_id,
        f'{case_id}_returning.json',
        {
            'task_id': db_uuid_of(attempt.run_id),
            'case_id': case_id,
            'worker_host': socket.gethostname(),
            'ts_wall': time.time(),
        },
    )
    return perennial.Ok(body)


@perennial.task(
    'fault_l49_payload_isolated',
    execution=perennial.Execution.ISOLATED,
    timeout=timedelta(milliseconds=L49_PAYLOAD_TASK_TIMEOUT_MS),
)
def fault_l49_payload_isolated(attempt: perennial.Attempt, payload: dict[str, Any]) -> perennial.TaskResult[str]:
    """Gated ``ISOLATED`` task returning a payload sized from core byte bounds.

    Uses ``ISOLATED`` so each near-maximum result is built and sent in its own child process
    without blocking a shared async child's event loop (``LOOP_BLOCK_LIMIT``), while still going
    through the exact same ``OutcomeWriter::write_end -> write_held_end -> HeldEnds::hold`` path.
    """
    run_id = str(payload['run_id'])
    case_id = str(payload['case_id'])
    gate_name = str(payload['gate_name'])
    payload_bytes = int(payload['payload_bytes'])
    hold_timeout_s = float(payload.get('hold_timeout_s', L49_DEFAULT_HOLD_TIMEOUT_S))

    _write_marker(
        run_id,
        f'{case_id}_started.json',
        {
            'task_id': db_uuid_of(attempt.run_id),
            'case_id': case_id,
            'gate_name': gate_name,
            'attempt': attempt.number,
            'pid': os.getpid(),
            'ppid': os.getppid(),
            'worker_host': socket.gethostname(),
            'ts_wall': time.time(),
        },
    )
    gate_path = SHARED_DIR / run_id / gate_name
    deadline = time.monotonic() + hold_timeout_s
    while time.monotonic() < deadline and not gate_path.exists():
        time.sleep(L49_GATE_POLL_S)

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
    _write_marker(
        run_id,
        f'{case_id}_returning.json',
        {
            'task_id': db_uuid_of(attempt.run_id),
            'case_id': case_id,
            'worker_host': socket.gethostname(),
            'ts_wall': time.time(),
        },
    )
    return perennial.Ok(body)


def l49_definitions(*, include_isolated: bool, cluster: perennial.Cluster) -> perennial.Definitions:
    tasks = (
        (fault_l49_echo, fault_l49_payload, fault_l49_payload_isolated)
        if include_isolated
        else (fault_l49_echo, fault_l49_payload)
    )
    return perennial.Definitions(tasks=tasks, cluster=cluster)


def l49_cluster() -> perennial.Cluster:
    """The cluster settings of every L49 app: a stored value may have the largest size that the engine takes.

    The results of ``L49-bytes-fill`` have 32 MiB with default bounds, above the default limit of 8 MiB.
    """
    return perennial.Cluster(stored_value_limit=perennial.StoredValueLimit.at_most_bytes(read_core_held_end_byte_bounds().stored_value_maximum))


def build_l49_worker_app(
    *,
    db_url: str | None = None,
    session_db_url: str | None = None,
    pgbouncer_transaction_mode: bool | None = None,
    with_worker: bool = True,
    above_budget: bool = False,
) -> perennial.AsyncPerennial:
    """Build the L49 ``AsyncPerennial`` app with the 16-seat ``fault-l49`` profile.

    With ``above_budget`` the app also has the ``ISOLATED`` payload task, and its worker one isolated seat for each end
    that ``HELD_ENDS_BYTE_BOUND`` cannot hold together.
    """
    timing = load_profile_timing()
    use_pgb = (
        pgbouncer_transaction_mode
        if pgbouncer_transaction_mode is not None
        else os.environ.get('FAULT_PGBOUNCER_TRANSACTION_MODE', '0') == '1'
    )
    base = build_app_config(
        profile_name=timing.name,
        db_url=db_url,
        session_db_url=session_db_url if use_pgb else None,
        pool_size=L49_PARENT_POOL_CONNECTIONS,
        pgbouncer_transaction_mode=use_pgb,
    )
    core_bounds = read_core_held_end_byte_bounds() if above_budget else None
    claim_lease_ms = timing.claim_lease_ms if timing.claim_lease_ms is not None else 60_000
    l49_worker = (
        perennial.Worker(
            'fault-l49',
            shared_async=perennial.SharedAsyncProcesses(
                count=L49_SHARED_CHILDREN_PER_WORKER,
                seats_per_process=L49_SEATS_PER_WORKER,
                max_drain_time=timedelta(seconds=timing.drain_timeout_s),
            ),
            isolated=(
                perennial.IsolatedProcesses(count=core_bounds.ends_to_exceed)
                if core_bounds is not None
                else None
            ),
            claim_lease=timedelta(milliseconds=claim_lease_ms),
            beat_interval=timedelta(milliseconds=timing.runner_heartbeat_interval_ms),
            self_stop_after=timedelta(milliseconds=timing.running_stale_threshold_ms // FAIL_CLOSED_WINDOW_DIVISOR),
            liveness_margin=timedelta(milliseconds=timing.crashed_worker_recovery_grace_ms),
            shutdown_wait_limit=timedelta(seconds=timing.drain_timeout_s),
        )
        if with_worker
        else None
    )
    created = perennial.AsyncPerennial.create(
        l49_definitions(
            include_isolated=above_budget,
            cluster=l49_cluster(),
        ),
        database=base.database,
        worker=l49_worker,
        telemetry=base.telemetry,
    )
    if not isinstance(created, perennial.Ok):
        raise RuntimeError(f'l49 app create refused: {created.error}')
    target = created.value
    if with_worker:
        def _on_notice(event: perennial.FeedEvent) -> None:
            if not isinstance(event, perennial.TaskRunEndedEvent):
                return
            _append_jsonl(
                L49_COMPLETED_EVENTS_FILE,
                {
                    'task_id': db_uuid_of(event.run_id),
                    'end': event.end.value,
                    'worker_host': socket.gethostname(),
                    'ts_wall': time.time(),
                },
            )

        target.ops.on_notice(_on_notice)
    return target


app = build_l49_worker_app(above_budget=os.environ.get('FAULT_L49_ABOVE_BUDGET', '0') == '1')

if samples_parent_memory(os.environ):
    start_parent_memory_sampler(SHARED_DIR / EVENTS_DIR_NAME / l49_parent_memory_log_name(socket.gethostname()))
