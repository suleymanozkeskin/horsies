"""Perennial Tier 1 fault tasks and application definitions on the redesigned public API."""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import inspect
import json
import os
import socket
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import timedelta
from enum import Enum
from pathlib import Path
from typing import Any, Final, TypeAlias

import psycopg
from pydantic import BaseModel

import perennial

from faults.tier1.app.config import build_app_config

SHARED_DIR: Final = Path(os.environ.get('FAULT_SHARED_DIR', '/fault-shared'))
DIRECT_DB_URL: Final = os.environ.get(
    'FAULT_DIRECT_DB_URL',
    os.environ.get(
        'FAULT_DB_URL',
        'postgresql://perennial:perennial@postgres:5432/perennial_faults',
    ),
)

config = build_app_config()

EVENTS_DIR_NAME: Final = '_events'
ATTEMPT_COMPLETED_EVENTS_FILE: Final = 'attempt_completed.jsonl'

Ok = perennial.Ok
Err = perennial.Err
Succeeded = perennial.Completed
Failed = perennial.Err
CancelRequested = perennial.StopRequested


@dataclass(frozen=True, slots=True)
class TaskError:
    """The old fault task error value kept for the task bodies' return values."""

    code: str
    message: str


class L48SeedFailure(perennial.Error, code='L48_SEED_FAILURE'):
    """Deterministic seed failure of the L48 rerun source task."""

    message: str


Result: TypeAlias = Any
TaskOutcome: TypeAlias = Any


class Execution(Enum):
    """Legacy decorator seat names mapped to the redesigned two execution modes."""

    SHARED_ASYNC = 'SHARED_ASYNC'
    SHARED_THREAD = 'SHARED_THREAD'
    ISOLATED = 'ISOLATED'


class OperationalCode(Enum):
    """Legacy retry code used by the fault task decorators."""

    WORKER_CRASHED = 'WORKER_CRASHED'


@dataclass(frozen=True, slots=True)
class _LegacyRetryPolicy:
    max_attempts: int


class RetryPolicy:
    """The old decorator's retry helper, converted to a redesigned `Retry`."""

    @staticmethod
    def fixed(delays: list[int], *, retry_for: list[OperationalCode], jitter: bool = False) -> _LegacyRetryPolicy:
        _ = jitter
        if not delays:
            raise ValueError('a fixed retry policy needs at least one delay')
        if OperationalCode.WORKER_CRASHED not in retry_for:
            raise ValueError('the fault tasks retry only on the worker-crash condition')
        return _LegacyRetryPolicy(max_attempts=len(delays) + 1)


class _AttemptNumberView:
    __slots__ = ('value',)
    value: int

    def __init__(self, value: int) -> None:
        self.value = value


@dataclass(frozen=True, slots=True)
class _LegacyRuntime:
    """The facts of one redesigned attempt under the old fault-task field names."""

    task_id: str
    attempt: _AttemptNumberView
    fencing_token: _AttemptNumberView
    _stop_request: Callable[[], Any]

    def cancel_state(self) -> Any:
        return self._stop_request()


TaskRuntime: TypeAlias = _LegacyRuntime


def _runtime_of(attempt: perennial.Attempt | perennial.AsyncAttempt) -> _LegacyRuntime:
    from faults.tier1.harness.public_api import db_uuid_of

    return _LegacyRuntime(
        task_id=db_uuid_of(attempt.run_id),
        attempt=_AttemptNumberView(attempt.number),
        fencing_token=_AttemptNumberView(attempt.fencing_token),
        _stop_request=attempt.stop_request,
    )


def _redesigned_retry(
    policy: _LegacyRetryPolicy | None,
    retry_on: tuple[perennial.BuiltInCode, ...] | None = None,
) -> perennial.Retry:
    if policy is None:
        return perennial.Retry.none()
    codes = perennial.PROCESS_LOSS_CODES if retry_on is None else retry_on
    return perennial.Retry.fixed(
        max_attempts=policy.max_attempts,
        delay=timedelta(seconds=1),
        on=codes,
    )


def _redesigned_execution(execution: Execution) -> perennial.Execution:
    match execution:
        case Execution.ISOLATED:
            return perennial.Execution.ISOLATED
        case Execution.SHARED_ASYNC | Execution.SHARED_THREAD:
            return perennial.Execution.SHARED


def _has_runtime_parameter(body: Any) -> bool:
    parameters = list(inspect.signature(body).parameters.values())
    return bool(parameters) and parameters[0].name == 'runtime'


class _TaskBuilder:
    """Collects the fault task bodies and registers them on redesigned task definitions."""

    __slots__ = ('tasks',)

    def __init__(self) -> None:
        self.tasks: list[perennial.Task[Any, Any, Any]] = []

    def task(
        self,
        *,
        name: str,
        execution: Execution = Execution.ISOLATED,
        timeout_ms: int | None = None,
        cancel_grace_ms: int | None = None,
        retry_policy: _LegacyRetryPolicy | None = None,
        retry_on: tuple[perennial.BuiltInCode, ...] | None = None,
        declared_error: type[Any] | None = None,
    ) -> Any:
        timeout = timedelta(seconds=60) if timeout_ms is None else timedelta(milliseconds=timeout_ms)
        new_execution = _redesigned_execution(execution)
        retry = _redesigned_retry(retry_policy, retry_on=retry_on)

        def decorate(body: Any) -> perennial.Task[Any, Any, Any]:
            takes_runtime = _has_runtime_parameter(body)
            if inspect.iscoroutinefunction(body):
                async def async_wrapped(
                    attempt: perennial.AsyncAttempt,
                    payload: dict[str, Any],
                ) -> perennial.TaskResult[Any]:
                    if takes_runtime:
                        return await body(_runtime_of(attempt), **payload)
                    return await body(**payload)
                async_wrapped.__name__ = body.__name__
                async_wrapped.__qualname__ = body.__qualname__
                async_wrapped.__doc__ = body.__doc__
                body_to_register: Any = async_wrapped
            else:
                def sync_wrapped(
                    attempt: perennial.Attempt,
                    payload: dict[str, Any],
                ) -> perennial.TaskResult[Any]:
                    if takes_runtime:
                        return body(_runtime_of(attempt), **payload)
                    return body(**payload)
                sync_wrapped.__name__ = body.__name__
                sync_wrapped.__qualname__ = body.__qualname__
                sync_wrapped.__doc__ = body.__doc__
                if declared_error is not None:
                    sync_wrapped.__annotations__['return'] = (
                        f'perennial.TaskResult[Any, {declared_error.__name__}]'
                    )
                body_to_register = sync_wrapped
            declared = (
                perennial.task(name, execution=new_execution, timeout=timeout, retry=retry)
                if cancel_grace_ms is None
                else perennial.task(
                    name,
                    execution=new_execution,
                    timeout=timeout,
                    retry=retry,
                    cancel_grace=timedelta(milliseconds=cancel_grace_ms),
                )
            )
            task: perennial.Task[Any, Any, Any] = declared(body_to_register)
            self.tasks.append(task)
            return task

        return decorate


app = _TaskBuilder()


class AttemptOutcomePayload(BaseModel):
    """Structured JSON-safe return payload for multi-attempt fault tasks."""

    task_id: str
    attempt: int
    fencing_token: int
    fenced_committed: bool
    case_id: str


class CpuBurnPayload(BaseModel):
    """Structured JSON-safe return payload for CPU-starved isolated tasks (L45)."""

    task_id: str
    attempt: int
    case_id: str
    iterations: int
    cpu_time_s: float
    wall_time_s: float


def _run_dir(run_id: str) -> Path:
    d = SHARED_DIR / run_id
    d.mkdir(parents=True, exist_ok=True)
    return d


def _write_marker(run_id: str, filename: str, payload: dict[str, object]) -> None:
    d = _run_dir(run_id)
    target = d / filename
    tmp = d / f'.{filename}.{os.getpid()}.tmp'
    tmp.write_text(json.dumps(payload), encoding='utf-8')
    os.replace(tmp, target)


def _append_jsonl(run_id: str, filename: str, payload: dict[str, object]) -> None:
    d = _run_dir(run_id)
    target = d / filename
    with target.open('a', encoding='utf-8') as fh:
        fh.write(json.dumps(payload) + '\n')
        fh.flush()
        os.fsync(fh.fileno())


def _runtime_execution_observables() -> dict[str, object]:
    """Capture observable event-loop and thread identity from the executing task body."""
    try:
        asyncio.get_running_loop()
        has_running_loop = True
    except RuntimeError:
        has_running_loop = False
    current = threading.current_thread()
    return {
        'has_running_loop': has_running_loop,
        'thread_name': current.name,
        'is_main_thread': current is threading.main_thread(),
    }


GATE_POLL_INTERVAL_S: Final = 0.02
L36_GATE_POLL_INTERVAL_S: Final = 0.002
L36_RETURN_BARRIER_TIMEOUT_S: Final = 2.0
L1_SHARED_TIMEOUT_MS: Final = 180_000
LONG_BODY_TIMEOUT_MS: Final = 600_000
"""The time limit of each fault task whose body runs long on purpose: a task with no limit of its own gets 60 s. The
longest body is 360 s (default bounds). A larger value changes no verdict."""
L5_TASK_TIMEOUT_MS: Final = LONG_BODY_TIMEOUT_MS
L6_SHARED_TIMEOUT_MS: Final = 180_000
L6_ALLOC_CHUNK_BYTES: Final = 16 * 1024 * 1024
L6_PAGE_BYTES: Final = 4096
L6_ALLOC_STEP_SLEEP_S: Final = 0.02
_SHARED_ASYNC_GATE_EVENTS: dict[tuple[str, str], asyncio.Event] = {}
_SHARED_ASYNC_RETURN_BARRIERS: dict[tuple[str, str], tuple[int, asyncio.Event]] = {}
_SHARED_THREAD_GATE_LOCK = threading.Lock()
_SHARED_THREAD_GATE_EVENTS: dict[tuple[str, str], threading.Event] = {}
_SHARED_THREAD_RETURN_BARRIERS: dict[tuple[str, str], tuple[int, threading.Event]] = {}


def _wait_for_gate(
    run_id: str,
    gate_name: str,
    timeout_s: float,
    *,
    poll_interval_s: float = GATE_POLL_INTERVAL_S,
) -> bool:
    gate = _run_dir(run_id) / gate_name
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if gate.exists():
            return True
        time.sleep(poll_interval_s)
    return gate.exists()


async def _wait_for_gate_async(
    run_id: str,
    gate_name: str,
    timeout_s: float,
    *,
    poll_interval_s: float = GATE_POLL_INTERVAL_S,
) -> bool:
    gate = _run_dir(run_id) / gate_name
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if gate.exists():
            return True
        await asyncio.sleep(poll_interval_s)
    return gate.exists()


def _acquire_external_fence(task_id: str, attempt: int, token: int) -> bool:
    """Monotonically acquire the external fence for ``task_id``."""
    worker_host = socket.gethostname()
    with psycopg.connect(DIRECT_DB_URL, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO fault_fenced_state (
                    task_id, fencing_token, owner_attempt, owner_host,
                    committed, committed_attempt, updated_at
                )
                VALUES (%s::uuid, %s, %s, %s, FALSE, NULL, NOW())
                ON CONFLICT (task_id) DO UPDATE SET
                    fencing_token = EXCLUDED.fencing_token,
                    owner_attempt = EXCLUDED.owner_attempt,
                    owner_host = EXCLUDED.owner_host,
                    updated_at = NOW()
                WHERE fault_fenced_state.fencing_token < EXCLUDED.fencing_token
                """,
                (task_id, token, attempt, worker_host),
            )
            return cur.rowcount == 1


def _commit_external_fenced(
    task_id: str,
    attempt: int,
    token: int,
    case_id: str,
) -> bool:
    """Attempt a fenced external write guarded strictly by ``fencing_token``.

    Commits into ``fault_fenced_committed`` only if ``fault_fenced_state`` still
    holds this attempt's exact token and has not yet committed. Otherwise logs a
    refusal into ``fault_fenced_refusals``.
    """
    worker_host = socket.gethostname()
    with psycopg.connect(DIRECT_DB_URL, autocommit=False) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE fault_fenced_state
                SET committed = TRUE,
                    committed_attempt = %s,
                    updated_at = NOW()
                WHERE task_id = %s::uuid
                  AND fencing_token = %s
                  AND committed = FALSE
                """,
                (attempt, task_id, token),
            )
            if cur.rowcount == 1:
                cur.execute(
                    """
                    INSERT INTO fault_fenced_committed (
                        task_id, attempt, fencing_token, case_id, worker_host, written_at
                    )
                    VALUES (%s::uuid, %s, %s, %s, %s, NOW())
                    """,
                    (task_id, attempt, token, case_id, worker_host),
                )
                conn.commit()
                return True
            cur.execute(
                """
                INSERT INTO fault_fenced_refusals (
                    task_id, attempt, fencing_token, case_id, worker_host, refused_at
                )
                VALUES (%s::uuid, %s, %s, %s, %s, NOW())
                """,
                (task_id, attempt, token, case_id, worker_host),
            )
            conn.commit()
            return False


def _record_unfenced_write(task_id: str, attempt: int, case_id: str, note: str) -> None:
    """Record an unfenced side effect to expose at-least-once / zombie duplicates."""
    worker_host = socket.gethostname()
    with psycopg.connect(DIRECT_DB_URL, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO fault_unfenced_writes (
                    task_id, attempt, case_id, note, worker_host, written_at
                )
                VALUES (%s::uuid, %s, %s, %s, %s, NOW())
                """,
                (task_id, attempt, case_id, note, worker_host),
            )


# ---------------------------------------------------------------------------
# Basic & probe tasks (healthcheck, L3, L9)
# ---------------------------------------------------------------------------


@app.task(name='fault_healthcheck')
def fault_healthcheck() -> Result[str, TaskError]:
    return Ok('ready')


@app.task(name='fault_echo')
def fault_echo(*, label: str) -> Result[str, TaskError]:
    return Ok(label)


@app.task(name='fault_l9_echo_9a')
def fault_l9_echo_9a(*, label: str) -> Result[str, TaskError]:
    return Ok(label)


@app.task(name='fault_l9_echo_9b')
def fault_l9_echo_9b(*, label: str) -> Result[str, TaskError]:
    return Ok(label)


@app.task(name='fault_l9_echo_9c')
def fault_l9_echo_9c(*, label: str) -> Result[str, TaskError]:
    return Ok(label)


# ---------------------------------------------------------------------------
# L1: DB outage during finalize (refuse, blackhole, pause, shared modes, 64-row batch)
# ---------------------------------------------------------------------------


def _run_l1_sync_body(
    runtime: TaskRuntime,
    *,
    run_id: str,
    case_id: str,
    hold_timeout_s: float,
) -> Result[str, TaskError]:
    """Signal ready, wait for outage gate, record external marker, return Ok."""
    _write_marker(
        run_id,
        f'{case_id}_ready.json',
        {
            'task_id': str(runtime.task_id),
            'attempt': runtime.attempt.value,
            'pid': os.getpid(),
            'ppid': os.getppid(),
            **_runtime_execution_observables(),
            'ts_wall': time.time(),
        },
    )
    _wait_for_gate(run_id, f'{case_id}_go', hold_timeout_s)
    _write_marker(
        run_id,
        f'{case_id}_returning.json',
        {
            'task_id': str(runtime.task_id),
            'attempt': runtime.attempt.value,
            'pid': os.getpid(),
            'ts_wall': time.time(),
        },
    )
    return Ok(f'l1_ok:{case_id}')


@app.task(name='fault_l1_finalize', timeout_ms=L1_SHARED_TIMEOUT_MS)
def fault_l1_finalize(
    runtime: TaskRuntime,
    *,
    run_id: str,
    case_id: str,
    hold_timeout_s: float = 20.0,
) -> Result[str, TaskError]:
    return _run_l1_sync_body(
        runtime,
        run_id=run_id,
        case_id=case_id,
        hold_timeout_s=hold_timeout_s,
    )


@app.task(
    name='fault_l1_finalize_shared_async',
    execution=Execution.SHARED_ASYNC,
    timeout_ms=L1_SHARED_TIMEOUT_MS,
)
async def fault_l1_finalize_shared_async(
    runtime: TaskRuntime,
    *,
    run_id: str,
    case_id: str,
    hold_timeout_s: float = 20.0,
) -> Result[str, TaskError]:
    """Shared-async L1 task: non-blocking gate poll on the shared event loop."""
    exec_obs = _runtime_execution_observables()
    await asyncio.to_thread(
        _write_marker,
        run_id,
        f'{case_id}_ready.json',
        {
            'task_id': str(runtime.task_id),
            'attempt': runtime.attempt.value,
            'pid': os.getpid(),
            'ppid': os.getppid(),
            **exec_obs,
            'ts_wall': time.time(),
        },
    )
    await _wait_for_gate_async(run_id, f'{case_id}_go', hold_timeout_s)
    await asyncio.to_thread(
        _write_marker,
        run_id,
        f'{case_id}_returning.json',
        {
            'task_id': str(runtime.task_id),
            'attempt': runtime.attempt.value,
            'pid': os.getpid(),
            'ts_wall': time.time(),
        },
    )
    return Ok(f'l1_ok:{case_id}')


@app.task(
    name='fault_l1_finalize_shared_thread',
    execution=Execution.SHARED_THREAD,
    timeout_ms=L1_SHARED_TIMEOUT_MS,
)
def fault_l1_finalize_shared_thread(
    runtime: TaskRuntime,
    *,
    run_id: str,
    case_id: str,
    hold_timeout_s: float = 20.0,
) -> Result[str, TaskError]:
    return _run_l1_sync_body(
        runtime,
        run_id=run_id,
        case_id=case_id,
        hold_timeout_s=hold_timeout_s,
    )


@app.task(
    name='fault_l1_batch_finalize',
    execution=Execution.SHARED_ASYNC,
    timeout_ms=L1_SHARED_TIMEOUT_MS,
)
async def fault_l1_batch_finalize(
    runtime: TaskRuntime,
    *,
    run_id: str,
    case_id: str,
    item_idx: int,
    hold_timeout_s: float = 60.0,
) -> Result[str, TaskError]:
    """64-row batch-end L1 task: all seats release together on one shared gate."""
    exec_obs = _runtime_execution_observables()
    await asyncio.to_thread(
        _write_marker,
        run_id,
        f'{case_id}_{item_idx:02d}_ready.json',
        {
            'task_id': str(runtime.task_id),
            'attempt': runtime.attempt.value,
            'item_idx': item_idx,
            'pid': os.getpid(),
            'ppid': os.getppid(),
            **exec_obs,
            'ts_wall': time.time(),
        },
    )
    await _wait_for_gate_async(run_id, f'{case_id}_go', hold_timeout_s)
    await asyncio.to_thread(
        _write_marker,
        run_id,
        f'{case_id}_{item_idx:02d}_returning.json',
        {
            'task_id': str(runtime.task_id),
            'attempt': runtime.attempt.value,
            'item_idx': item_idx,
            'pid': os.getpid(),
            'ts_wall': time.time(),
        },
    )
    return Ok(f'l1_ok:{case_id}:{item_idx}')


# ---------------------------------------------------------------------------
# L2: Worker SIGKILL during finalize (non-retryable and retryable variants)
# ---------------------------------------------------------------------------


def _run_l2_body(
    runtime: TaskRuntime,
    *,
    run_id: str,
    case_id: str,
    hold_timeout_s: float,
) -> Result[AttemptOutcomePayload, TaskError]:
    task_id = str(runtime.task_id)
    attempt = runtime.attempt.value
    token = runtime.fencing_token.value

    _acquire_external_fence(task_id, attempt, token)
    _write_marker(
        run_id,
        f'{case_id}_attempt_{attempt}_ready.json',
        {
            'task_id': task_id,
            'attempt': attempt,
            'fencing_token': token,
            'pid': os.getpid(),
            'ts_wall': time.time(),
        },
    )
    if attempt == 1:
        _wait_for_gate(run_id, f'{case_id}_go_1', hold_timeout_s)

    committed = _commit_external_fenced(task_id, attempt, token, case_id)
    _record_unfenced_write(task_id, attempt, case_id, f'l2_attempt_{attempt}')
    _write_marker(
        run_id,
        f'{case_id}_attempt_{attempt}_returning.json',
        {
            'task_id': task_id,
            'attempt': attempt,
            'fencing_token': token,
            'fenced_committed': committed,
            'pid': os.getpid(),
            'ts_wall': time.time(),
        },
    )
    return Ok(
        AttemptOutcomePayload(
            task_id=task_id,
            attempt=attempt,
            fencing_token=token,
            fenced_committed=committed,
            case_id=case_id,
        )
    )


@app.task(name='fault_l2_finalize_once')
def fault_l2_finalize_once(
    runtime: TaskRuntime,
    *,
    run_id: str,
    case_id: str,
    hold_timeout_s: float = 20.0,
) -> Result[AttemptOutcomePayload, TaskError]:
    return _run_l2_body(
        runtime,
        run_id=run_id,
        case_id=case_id,
        hold_timeout_s=hold_timeout_s,
    )


@app.task(
    name='fault_l2_finalize_retryable',
    retry_policy=RetryPolicy.fixed(
        [1],
        retry_for=[OperationalCode.WORKER_CRASHED],
        jitter=False,
    ),
)
def fault_l2_finalize_retryable(
    runtime: TaskRuntime,
    *,
    run_id: str,
    case_id: str,
    hold_timeout_s: float = 20.0,
) -> Result[AttemptOutcomePayload, TaskError]:
    return _run_l2_body(
        runtime,
        run_id=run_id,
        case_id=case_id,
        hold_timeout_s=hold_timeout_s,
    )


# ---------------------------------------------------------------------------
# L4: Workflow phase 1 -> DB restart -> phase 2 recovery
# ---------------------------------------------------------------------------


@app.task(
    name='fault_l4_step',
    retry_policy=RetryPolicy.fixed(
        [1, 1],
        retry_for=[OperationalCode.WORKER_CRASHED],
        jitter=False,
    ),
)
def fault_l4_step(*, wf_label: str, step: str, sleep_ms: int = 250) -> Result[str, TaskError]:
    time.sleep(sleep_ms / 1000.0)
    return Ok(f'{wf_label}:{step}')


def _node_outcome_value(outcome: object, *, label: str) -> object:
    """Read the value of a succeeded graph node outcome from its typed or plain-JSON form."""
    match outcome:
        case perennial.Completed(value=value):
            return value
        case dict() if outcome.get('kind') == 'ok':
            return outcome.get('value')
        case _:
            raise RuntimeError(f'{label}: node outcome did not complete: {outcome!r}')


@app.task(
    name='fault_l4_join',
    retry_policy=RetryPolicy.fixed(
        [1, 1],
        retry_for=[OperationalCode.WORKER_CRASHED],
        jitter=False,
    ),
)
def fault_l4_join(
    *,
    wf_label: str,
    left: TaskOutcome[str, TaskError],
    right: TaskOutcome[str, TaskError],
) -> Result[str, TaskError]:
    left_val = _node_outcome_value(left, label=f'{wf_label}:left')
    right_val = _node_outcome_value(right, label=f'{wf_label}:right')
    return Ok(f'{wf_label}:joined:{left_val}+{right_val}')


# ---------------------------------------------------------------------------
# L5: Worker parent SIGSTOP past stale threshold, then SIGCONT (all modes & default policy)
# ---------------------------------------------------------------------------


def _run_l5_sync_body(
    runtime: TaskRuntime,
    *,
    run_id: str,
    case_id: str,
    hold_timeout_s: float,
) -> Result[AttemptOutcomePayload, TaskError]:
    task_id = str(runtime.task_id)
    attempt = runtime.attempt.value
    token = runtime.fencing_token.value

    _acquire_external_fence(task_id, attempt, token)
    _write_marker(
        run_id,
        f'{case_id}_attempt_{attempt}_entered.json',
        {
            'task_id': task_id,
            'case_id': case_id,
            'attempt': attempt,
            'fencing_token': token,
            'pid': os.getpid(),
            'ppid': os.getppid(),
            **_runtime_execution_observables(),
            'host': socket.gethostname(),
            'ts_wall': time.time(),
        },
    )

    _wait_for_gate(run_id, f'{case_id}_go_attempt_{attempt}', hold_timeout_s)

    _write_marker(
        run_id,
        f'{case_id}_attempt_{attempt}_resumed.json',
        {
            'task_id': task_id,
            'case_id': case_id,
            'attempt': attempt,
            'fencing_token': token,
            'pid': os.getpid(),
            'ts_wall': time.time(),
        },
    )

    committed = _commit_external_fenced(task_id, attempt, token, f'l5:{case_id}')
    _record_unfenced_write(task_id, attempt, f'l5:{case_id}', f'zombie_attempt_{attempt}')

    _write_marker(
        run_id,
        f'{case_id}_attempt_{attempt}_finished.json',
        {
            'task_id': task_id,
            'case_id': case_id,
            'attempt': attempt,
            'fencing_token': token,
            'fenced_committed': committed,
            'pid': os.getpid(),
            'ts_wall': time.time(),
        },
    )
    return Ok(
        AttemptOutcomePayload(
            task_id=task_id,
            attempt=attempt,
            fencing_token=token,
            fenced_committed=committed,
            case_id=case_id,
        ),
    )


@app.task(
    name='fault_l5_zombie',
    # The row stops the worker after three beats, about 90 s with default bounds: past the 60 s limit of a fault task.
    timeout_ms=L5_TASK_TIMEOUT_MS,
    retry_policy=RetryPolicy.fixed(
        [1],
        retry_for=[OperationalCode.WORKER_CRASHED],
        jitter=False,
    ),
)
def fault_l5_zombie(
    runtime: TaskRuntime,
    *,
    run_id: str,
    case_id: str = 'isolated_retryable',
    hold_timeout_s: float = 90.0,
) -> Result[AttemptOutcomePayload, TaskError]:
    return _run_l5_sync_body(
        runtime,
        run_id=run_id,
        case_id=case_id,
        hold_timeout_s=hold_timeout_s,
    )


@app.task(name='fault_l5_zombie_default_policy', timeout_ms=L5_TASK_TIMEOUT_MS)
def fault_l5_zombie_default_policy(
    runtime: TaskRuntime,
    *,
    run_id: str,
    case_id: str = 'isolated_default_policy',
    hold_timeout_s: float = 90.0,
) -> Result[AttemptOutcomePayload, TaskError]:
    """Default no-retry policy variant of L5 (L3/stalled-parent)."""
    return _run_l5_sync_body(
        runtime,
        run_id=run_id,
        case_id=case_id,
        hold_timeout_s=hold_timeout_s,
    )


@app.task(
    name='fault_l5_zombie_shared_async',
    execution=Execution.SHARED_ASYNC,
    timeout_ms=L5_TASK_TIMEOUT_MS,
    retry_policy=RetryPolicy.fixed(
        [1],
        retry_for=[OperationalCode.WORKER_CRASHED],
        jitter=False,
    ),
)
async def fault_l5_zombie_shared_async(
    runtime: TaskRuntime,
    *,
    run_id: str,
    case_id: str = 'shared_async',
    hold_timeout_s: float = 90.0,
) -> Result[AttemptOutcomePayload, TaskError]:
    """Shared-async variant of L5: offloads DB/file writes to avoid blocking the loop."""
    task_id = str(runtime.task_id)
    attempt = runtime.attempt.value
    token = runtime.fencing_token.value

    await asyncio.to_thread(_acquire_external_fence, task_id, attempt, token)
    exec_obs = _runtime_execution_observables()
    await asyncio.to_thread(
        _write_marker,
        run_id,
        f'{case_id}_attempt_{attempt}_entered.json',
        {
            'task_id': task_id,
            'case_id': case_id,
            'attempt': attempt,
            'fencing_token': token,
            'pid': os.getpid(),
            'ppid': os.getppid(),
            **exec_obs,
            'host': socket.gethostname(),
            'ts_wall': time.time(),
        },
    )

    await _wait_for_gate_async(run_id, f'{case_id}_go_attempt_{attempt}', hold_timeout_s)

    await asyncio.to_thread(
        _write_marker,
        run_id,
        f'{case_id}_attempt_{attempt}_resumed.json',
        {
            'task_id': task_id,
            'case_id': case_id,
            'attempt': attempt,
            'fencing_token': token,
            'pid': os.getpid(),
            'ts_wall': time.time(),
        },
    )

    committed = await asyncio.to_thread(
        _commit_external_fenced,
        task_id,
        attempt,
        token,
        f'l5:{case_id}',
    )
    await asyncio.to_thread(
        _record_unfenced_write,
        task_id,
        attempt,
        f'l5:{case_id}',
        f'zombie_attempt_{attempt}',
    )

    await asyncio.to_thread(
        _write_marker,
        run_id,
        f'{case_id}_attempt_{attempt}_finished.json',
        {
            'task_id': task_id,
            'case_id': case_id,
            'attempt': attempt,
            'fencing_token': token,
            'fenced_committed': committed,
            'pid': os.getpid(),
            'ts_wall': time.time(),
        },
    )
    return Ok(
        AttemptOutcomePayload(
            task_id=task_id,
            attempt=attempt,
            fencing_token=token,
            fenced_committed=committed,
            case_id=case_id,
        ),
    )


@app.task(
    name='fault_l5_zombie_shared_thread',
    execution=Execution.SHARED_THREAD,
    timeout_ms=L5_TASK_TIMEOUT_MS,
    retry_policy=RetryPolicy.fixed(
        [1],
        retry_for=[OperationalCode.WORKER_CRASHED],
        jitter=False,
    ),
)
def fault_l5_zombie_shared_thread(
    runtime: TaskRuntime,
    *,
    run_id: str,
    case_id: str = 'shared_thread',
    hold_timeout_s: float = 90.0,
) -> Result[AttemptOutcomePayload, TaskError]:
    """Shared-thread variant of L5."""
    return _run_l5_sync_body(
        runtime,
        run_id=run_id,
        case_id=case_id,
        hold_timeout_s=hold_timeout_s,
    )


# ---------------------------------------------------------------------------
# L7: Network blackhole (Toxiproxy timeout=0) between worker and DB
# ---------------------------------------------------------------------------


@app.task(
    name='fault_l7_blackhole',
    timeout_ms=LONG_BODY_TIMEOUT_MS,
    retry_policy=RetryPolicy.fixed(
        [1],
        retry_for=[OperationalCode.WORKER_CRASHED],
        jitter=False,
    ),
)
def fault_l7_blackhole(
    runtime: TaskRuntime,
    *,
    run_id: str,
    attempt1_max_s: float = 120.0,
) -> Result[AttemptOutcomePayload, TaskError]:
    task_id = str(runtime.task_id)
    attempt = runtime.attempt.value
    token = runtime.fencing_token.value

    _acquire_external_fence(task_id, attempt, token)
    duration_s = attempt1_max_s if attempt == 1 else 1.0
    deadline = time.monotonic() + duration_s
    while time.monotonic() < deadline:
        _append_jsonl(
            run_id,
            f'ticks_attempt_{attempt}.jsonl',
            {
                'task_id': task_id,
                'attempt': attempt,
                'fencing_token': token,
                'pid': os.getpid(),
                'host': socket.gethostname(),
                'ts_wall': time.time(),
            },
        )
        time.sleep(0.2)

    committed = _commit_external_fenced(task_id, attempt, token, 'l7')
    _write_marker(
        run_id,
        f'attempt_{attempt}_finished.json',
        {
            'task_id': task_id,
            'attempt': attempt,
            'fencing_token': token,
            'fenced_committed': committed,
            'pid': os.getpid(),
            'ts_wall': time.time(),
        },
    )
    return Ok(
        AttemptOutcomePayload(
            task_id=task_id,
            attempt=attempt,
            fencing_token=token,
            fenced_committed=committed,
            case_id='l7',
        )
    )


# ---------------------------------------------------------------------------
# L10: Poison task (os._exit(1)) with max_retries=20
# ---------------------------------------------------------------------------


@app.task(
    name='fault_l10_poison',
    retry_policy=RetryPolicy.fixed(
        [1] * 20,
        retry_for=[OperationalCode.WORKER_CRASHED],
        jitter=False,
    ),
    retry_on=(
        perennial.BuiltInCode.ATTEMPT_CRASHED_ITS_CHILD_PROCESS,
        perennial.BuiltInCode.ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS,
        perennial.BuiltInCode.ATTEMPT_LOST_WHEN_REUSED_CHILD_PROCESS_DIED,
        perennial.BuiltInCode.ATTEMPT_LOST_WITH_WORKER,
        perennial.BuiltInCode.ATTEMPT_LOST_AT_WORKER_SHUTDOWN,
        perennial.BuiltInCode.ATTEMPT_LOST_SEAT_LEASE_EXPIRED,
        perennial.BuiltInCode.ATTEMPT_LOST_SEAT_DEFECT,
        perennial.BuiltInCode.ATTEMPT_LOST_SEAT_START_TIMED_OUT,
        perennial.BuiltInCode.ATTEMPT_LOST_SEAT_START_FAILED,
        perennial.BuiltInCode.ATTEMPT_LOST_BEFORE_BODY_START,
        perennial.BuiltInCode.ATTEMPT_LOST_AS_CHILD_PROCESS_ENDED,
        perennial.BuiltInCode.NEIGHBOUR_BLOCKED_LOOP,
        perennial.BuiltInCode.NEIGHBOUR_STUCK,
    ),
)
def fault_l10_poison(runtime: TaskRuntime, *, run_id: str) -> Result[str, TaskError]:
    _append_jsonl(
        run_id,
        'poison_attempts.jsonl',
        {
            'task_id': str(runtime.task_id),
            'attempt': runtime.attempt.value,
            'pid': os.getpid(),
            'ts_wall': time.time(),
        },
    )
    os._exit(1)


# ---------------------------------------------------------------------------
# L16: Kill LISTEN backend, then cancel running task
# ---------------------------------------------------------------------------


@app.task(name='fault_l16_cancellable')
def fault_l16_cancellable(
    runtime: TaskRuntime,
    *,
    run_id: str,
    max_duration_s: float = 90.0,
) -> Result[str, TaskError]:
    _write_marker(
        run_id,
        'started.json',
        {
            'task_id': str(runtime.task_id),
            'attempt': runtime.attempt.value,
            'pid': os.getpid(),
            'ts_wall': time.time(),
        },
    )
    deadline = time.monotonic() + max_duration_s
    while time.monotonic() < deadline:
        state = runtime.cancel_state()
        if isinstance(state, CancelRequested):
            _write_marker(
                run_id,
                'cancelled_seen.json',
                {
                    'task_id': str(runtime.task_id),
                    'attempt': runtime.attempt.value,
                    'cause': state.cause.value,
                    'ts_wall': time.time(),
                },
            )
            return Ok(f'cancelled:{state.cause.value}')
        time.sleep(0.05)

    _write_marker(
        run_id,
        'timed_out.json',
        {
            'task_id': str(runtime.task_id),
            'attempt': runtime.attempt.value,
            'ts_wall': time.time(),
        },
    )
    return Ok('not_cancelled')


# ---------------------------------------------------------------------------
# L17: LOCK TABLE perennial_tasks IN ACCESS EXCLUSIVE MODE
# ---------------------------------------------------------------------------


@app.task(
    name='fault_l17_locked',
    timeout_ms=LONG_BODY_TIMEOUT_MS,
    retry_policy=RetryPolicy.fixed(
        [1],
        retry_for=[OperationalCode.WORKER_CRASHED],
        jitter=False,
    ),
)
def fault_l17_locked(
    runtime: TaskRuntime,
    *,
    run_id: str,
    attempt1_max_s: float = 120.0,
) -> Result[AttemptOutcomePayload, TaskError]:
    task_id = str(runtime.task_id)
    attempt = runtime.attempt.value
    token = runtime.fencing_token.value

    _acquire_external_fence(task_id, attempt, token)
    _write_marker(
        run_id,
        f'attempt_{attempt}_started.json',
        {
            'task_id': task_id,
            'attempt': attempt,
            'fencing_token': token,
            'pid': os.getpid(),
            'ts_wall': time.time(),
        },
    )
    if attempt == 1:
        deadline = time.monotonic() + attempt1_max_s
        while time.monotonic() < deadline:
            _append_jsonl(
                run_id,
                'ticks_attempt_1.jsonl',
                {
                    'task_id': task_id,
                    'attempt': attempt,
                    'pid': os.getpid(),
                    'ts_wall': time.time(),
                },
            )
            time.sleep(0.2)
    else:
        time.sleep(0.2)

    committed = _commit_external_fenced(task_id, attempt, token, 'l17')
    _write_marker(
        run_id,
        f'attempt_{attempt}_done.json',
        {
            'task_id': task_id,
            'attempt': attempt,
            'fencing_token': token,
            'fenced_committed': committed,
            'ts_wall': time.time(),
        },
    )
    return Ok(
        AttemptOutcomePayload(
            task_id=task_id,
            attempt=attempt,
            fencing_token=token,
            fenced_committed=committed,
            case_id='l17',
        )
    )


# ---------------------------------------------------------------------------
# L36: Downstream reset_peer on finalize (all modes + batch) and workflow phase 2
# ---------------------------------------------------------------------------


def _run_l36_end_sync_body(
    runtime: TaskRuntime,
    *,
    run_id: str,
    case_id: str,
    item_idx: int,
    hold_timeout_s: float,
) -> Result[str, TaskError]:
    """Signal ready with runtime observables, hold at shared gate, then return Ok."""
    _write_marker(
        run_id,
        f'{case_id}_{item_idx:02d}_ready.json',
        {
            'task_id': str(runtime.task_id),
            'attempt': runtime.attempt.value,
            'item_idx': item_idx,
            'pid': os.getpid(),
            'ppid': os.getppid(),
            **_runtime_execution_observables(),
            'ts_wall': time.time(),
        },
    )
    _wait_for_gate(
        run_id,
        f'{case_id}_go',
        hold_timeout_s,
        poll_interval_s=L36_GATE_POLL_INTERVAL_S,
    )
    _write_marker(
        run_id,
        f'{case_id}_{item_idx:02d}_returning.json',
        {
            'task_id': str(runtime.task_id),
            'attempt': runtime.attempt.value,
            'item_idx': item_idx,
            'pid': os.getpid(),
            'ts_wall': time.time(),
        },
    )
    return Ok(f'l36_ok:{case_id}:{item_idx}')


@app.task(name='fault_l36_end_isolated')
def fault_l36_end_isolated(
    runtime: TaskRuntime,
    *,
    run_id: str,
    case_id: str,
    item_idx: int,
    hold_timeout_s: float = 60.0,
) -> Result[str, TaskError]:
    return _run_l36_end_sync_body(
        runtime,
        run_id=run_id,
        case_id=case_id,
        item_idx=item_idx,
        hold_timeout_s=hold_timeout_s,
    )


@app.task(
    name='fault_l36_end_shared_async',
    execution=Execution.SHARED_ASYNC,
    timeout_ms=L1_SHARED_TIMEOUT_MS,
)
async def fault_l36_end_shared_async(
    runtime: TaskRuntime,
    *,
    run_id: str,
    case_id: str,
    item_idx: int,
    hold_timeout_s: float = 60.0,
    burst_size: int = 1,
) -> Result[str, TaskError]:
    """Shared-async L36 task: non-blocking gate poll and synchronized return barrier."""
    exec_obs = _runtime_execution_observables()
    await asyncio.to_thread(
        _write_marker,
        run_id,
        f'{case_id}_{item_idx:02d}_ready.json',
        {
            'task_id': str(runtime.task_id),
            'attempt': runtime.attempt.value,
            'item_idx': item_idx,
            'pid': os.getpid(),
            'ppid': os.getppid(),
            **exec_obs,
            'ts_wall': time.time(),
        },
    )
    gate_key = (run_id, f'{case_id}_go')
    gate_event = _SHARED_ASYNC_GATE_EVENTS.get(gate_key)
    if gate_event is None:
        gate_event = asyncio.Event()
        _SHARED_ASYNC_GATE_EVENTS[gate_key] = gate_event
        await _wait_for_gate_async(
            run_id,
            f'{case_id}_go',
            hold_timeout_s,
            poll_interval_s=L36_GATE_POLL_INTERVAL_S,
        )
        gate_event.set()
    else:
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(gate_event.wait(), timeout=hold_timeout_s)
    _write_marker(
        run_id,
        f'{case_id}_{item_idx:02d}_returning.json',
        {
            'task_id': str(runtime.task_id),
            'attempt': runtime.attempt.value,
            'item_idx': item_idx,
            'pid': os.getpid(),
            'ts_wall': time.time(),
        },
    )
    if burst_size > 1:
        count, ret_event = _SHARED_ASYNC_RETURN_BARRIERS.get(gate_key, (0, asyncio.Event()))
        count += 1
        _SHARED_ASYNC_RETURN_BARRIERS[gate_key] = (count, ret_event)
        if count >= burst_size:
            ret_event.set()
        else:
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(ret_event.wait(), timeout=L36_RETURN_BARRIER_TIMEOUT_S)
    return Ok(f'l36_ok:{case_id}:{item_idx}')


@app.task(
    name='fault_l36_end_shared_thread',
    execution=Execution.SHARED_THREAD,
    timeout_ms=L1_SHARED_TIMEOUT_MS,
)
def fault_l36_end_shared_thread(
    runtime: TaskRuntime,
    *,
    run_id: str,
    case_id: str,
    item_idx: int,
    hold_timeout_s: float = 60.0,
    burst_size: int = 1,
) -> Result[str, TaskError]:
    _write_marker(
        run_id,
        f'{case_id}_{item_idx:02d}_ready.json',
        {
            'task_id': str(runtime.task_id),
            'attempt': runtime.attempt.value,
            'item_idx': item_idx,
            'pid': os.getpid(),
            'ppid': os.getppid(),
            **_runtime_execution_observables(),
            'ts_wall': time.time(),
        },
    )
    gate_key = (run_id, f'{case_id}_go')
    is_poller = False
    with _SHARED_THREAD_GATE_LOCK:
        gate_event = _SHARED_THREAD_GATE_EVENTS.get(gate_key)
        if gate_event is None:
            gate_event = threading.Event()
            _SHARED_THREAD_GATE_EVENTS[gate_key] = gate_event
            is_poller = True
    if is_poller:
        _wait_for_gate(
            run_id,
            f'{case_id}_go',
            hold_timeout_s,
            poll_interval_s=L36_GATE_POLL_INTERVAL_S,
        )
        gate_event.set()
    else:
        gate_event.wait(timeout=hold_timeout_s)
    _write_marker(
        run_id,
        f'{case_id}_{item_idx:02d}_returning.json',
        {
            'task_id': str(runtime.task_id),
            'attempt': runtime.attempt.value,
            'item_idx': item_idx,
            'pid': os.getpid(),
            'ts_wall': time.time(),
        },
    )
    if burst_size > 1:
        with _SHARED_THREAD_GATE_LOCK:
            count, ret_event = _SHARED_THREAD_RETURN_BARRIERS.get(gate_key, (0, threading.Event()))
            count += 1
            _SHARED_THREAD_RETURN_BARRIERS[gate_key] = (count, ret_event)
            if count >= burst_size:
                ret_event.set()
        ret_event.wait(timeout=L36_RETURN_BARRIER_TIMEOUT_S)
    return Ok(f'l36_ok:{case_id}:{item_idx}')


def _run_l36_wf_step_sync_body(
    runtime: TaskRuntime,
    *,
    run_id: str,
    wf_label: str,
    step: str,
    gate_name: str,
    sleep_ms: int,
    hold_timeout_s: float,
) -> Result[str, TaskError]:
    obs = _runtime_execution_observables()
    if gate_name:
        _write_marker(
            run_id,
            f'{wf_label}_{step}_ready.json',
            {
                'task_id': str(runtime.task_id),
                'attempt': runtime.attempt.value,
                'pid': os.getpid(),
                'ppid': os.getppid(),
                **obs,
                'ts_wall': time.time(),
            },
        )
        _wait_for_gate(run_id, gate_name, hold_timeout_s)
        _write_marker(
            run_id,
            f'{wf_label}_{step}_returning.json',
            {
                'task_id': str(runtime.task_id),
                'attempt': runtime.attempt.value,
                'pid': os.getpid(),
                'ts_wall': time.time(),
            },
        )
    else:
        if sleep_ms > 0:
            time.sleep(sleep_ms / 1000.0)
        _write_marker(
            run_id,
            f'{wf_label}_{step}_mode.json',
            {
                'task_id': str(runtime.task_id),
                'attempt': runtime.attempt.value,
                'pid': os.getpid(),
                **obs,
                'ts_wall': time.time(),
            },
        )
    return Ok(f'{wf_label}:{step}')


@app.task(name='fault_l36_wf_step_isolated')
def fault_l36_wf_step_isolated(
    runtime: TaskRuntime,
    *,
    run_id: str,
    wf_label: str,
    step: str,
    gate_name: str = '',
    sleep_ms: int = 50,
    hold_timeout_s: float = 60.0,
) -> Result[str, TaskError]:
    return _run_l36_wf_step_sync_body(
        runtime,
        run_id=run_id,
        wf_label=wf_label,
        step=step,
        gate_name=gate_name,
        sleep_ms=sleep_ms,
        hold_timeout_s=hold_timeout_s,
    )


@app.task(
    name='fault_l36_wf_step_shared_async',
    execution=Execution.SHARED_ASYNC,
    timeout_ms=L1_SHARED_TIMEOUT_MS,
)
async def fault_l36_wf_step_shared_async(
    runtime: TaskRuntime,
    *,
    run_id: str,
    wf_label: str,
    step: str,
    gate_name: str = '',
    sleep_ms: int = 50,
    hold_timeout_s: float = 60.0,
) -> Result[str, TaskError]:
    obs = _runtime_execution_observables()
    if gate_name:
        await asyncio.to_thread(
            _write_marker,
            run_id,
            f'{wf_label}_{step}_ready.json',
            {
                'task_id': str(runtime.task_id),
                'attempt': runtime.attempt.value,
                'pid': os.getpid(),
                'ppid': os.getppid(),
                **obs,
                'ts_wall': time.time(),
            },
        )
        await _wait_for_gate_async(run_id, gate_name, hold_timeout_s)
        await asyncio.to_thread(
            _write_marker,
            run_id,
            f'{wf_label}_{step}_returning.json',
            {
                'task_id': str(runtime.task_id),
                'attempt': runtime.attempt.value,
                'pid': os.getpid(),
                'ts_wall': time.time(),
            },
        )
    else:
        if sleep_ms > 0:
            await asyncio.sleep(sleep_ms / 1000.0)
        await asyncio.to_thread(
            _write_marker,
            run_id,
            f'{wf_label}_{step}_mode.json',
            {
                'task_id': str(runtime.task_id),
                'attempt': runtime.attempt.value,
                'pid': os.getpid(),
                **obs,
                'ts_wall': time.time(),
            },
        )
    return Ok(f'{wf_label}:{step}')


@app.task(
    name='fault_l36_wf_step_shared_thread',
    execution=Execution.SHARED_THREAD,
    timeout_ms=L1_SHARED_TIMEOUT_MS,
)
def fault_l36_wf_step_shared_thread(
    runtime: TaskRuntime,
    *,
    run_id: str,
    wf_label: str,
    step: str,
    gate_name: str = '',
    sleep_ms: int = 50,
    hold_timeout_s: float = 60.0,
) -> Result[str, TaskError]:
    return _run_l36_wf_step_sync_body(
        runtime,
        run_id=run_id,
        wf_label=wf_label,
        step=step,
        gate_name=gate_name,
        sleep_ms=sleep_ms,
        hold_timeout_s=hold_timeout_s,
    )


@app.task(name='fault_l36_wf_join')
def fault_l36_wf_join(
    *,
    wf_label: str,
    left: TaskOutcome[str, TaskError],
    right: TaskOutcome[str, TaskError],
) -> Result[str, TaskError]:
    left_val = _node_outcome_value(left, label=f'{wf_label}:left')
    right_val = _node_outcome_value(right, label=f'{wf_label}:right')
    return Ok(f'{wf_label}:joined:{left_val}+{right_val}')


@app.task(name='fault_l45_cpu_burn', timeout_ms=LONG_BODY_TIMEOUT_MS)
def fault_l45_cpu_burn(
    runtime: TaskRuntime,
    *,
    run_id: str,
    case_id: str,
    burn_s: float,
    burn_gate_timeout_s: float = 60.0,
) -> Result[CpuBurnPayload, TaskError]:
    """CPU-bound ISOLATED task burning 100% CPU for ``burn_s`` wall seconds (L45).

    Writes ``{case_id}_started.json`` and waits on gate ``burn_go`` before
    starting the CPU loop so the harness can confirm all children are running on
    the target worker and apply the container CPU quota before any CPU is burned.
    Measures per-process CPU time via ``time.process_time()`` (excluding other
    processes and sleep time) alongside wall duration via ``time.monotonic()``.
    """
    task_id = str(runtime.task_id)
    attempt = runtime.attempt.value
    _write_marker(
        run_id,
        f'{case_id}_started.json',
        {
            'task_id': task_id,
            'attempt': attempt,
            'pid': os.getpid(),
            'ppid': os.getppid(),
            **_runtime_execution_observables(),
            'ts_wall': time.time(),
        },
    )
    _wait_for_gate(run_id, 'burn_go', burn_gate_timeout_s)
    wall_start = time.monotonic()
    cpu_start = time.process_time()
    deadline = wall_start + max(1.0, burn_s)
    iterations = 0
    digest = b'perennial-l45-cpu-starve-seed'
    salt = case_id.encode('utf-8')
    while time.monotonic() < deadline:
        digest = hashlib.pbkdf2_hmac('sha256', digest, salt, 10_000)
        acc = 0
        for i in range(4_000):
            acc = (acc * 31 + i + digest[i & 31]) & 0xFFFFFFFF
        if acc == 0xDEADBEEF:
            digest = b'never'
        iterations += 1

    wall_time_s = round(time.monotonic() - wall_start, 3)
    cpu_time_s = round(time.process_time() - cpu_start, 3)
    _write_marker(
        run_id,
        f'{case_id}_finished.json',
        {
            'task_id': task_id,
            'attempt': attempt,
            'pid': os.getpid(),
            'iterations': iterations,
            'cpu_time_s': cpu_time_s,
            'wall_time_s': wall_time_s,
            'ts_wall': time.time(),
        },
    )
    return Ok(
        CpuBurnPayload(
            task_id=task_id,
            attempt=attempt,
            case_id=case_id,
            iterations=iterations,
            cpu_time_s=cpu_time_s,
            wall_time_s=wall_time_s,
        ),
    )


@app.task(
    name='fault_l3_start_probe',
    execution=Execution.ISOLATED,
)
def fault_l3_start_probe(
    runtime: TaskRuntime,
    *,
    run_id: str,
    label: str,
    sleep_ms: int,
) -> Result[str, TaskError]:
    """ISOLATED task for L3-start: records one body-run marker only if the body runs."""
    task_id = str(runtime.task_id)
    _append_jsonl(
        run_id,
        f'body_{task_id}.jsonl',
        {
            'task_id': task_id,
            'label': label,
            'attempt': runtime.attempt.value,
            'fencing_token': runtime.fencing_token.value,
            'pid': os.getpid(),
            'ppid': os.getppid(),
            'ts_wall': time.time(),
        },
    )
    if sleep_ms > 0:
        time.sleep(sleep_ms / 1000.0)
    return Ok(label)


@app.task(
    name='fault_l20_sigterm_finalize',
    execution=Execution.ISOLATED,
)
def fault_l20_sigterm_finalize(
    runtime: TaskRuntime,
    *,
    run_id: str,
    case_id: str,
    item_idx: int,
    hold_timeout_s: float = 60.0,
) -> Result[str, TaskError]:
    """ISOLATED task for L20: signals ready, waits for outage gate, returns deterministic payload."""
    _write_marker(
        run_id,
        f'{case_id}_{item_idx:02d}_ready.json',
        {
            'task_id': str(runtime.task_id),
            'attempt': runtime.attempt.value,
            'item_idx': item_idx,
            'pid': os.getpid(),
            'ppid': os.getppid(),
            **_runtime_execution_observables(),
            'ts_wall': time.time(),
        },
    )
    _wait_for_gate(run_id, f'{case_id}_go', hold_timeout_s)
    _write_marker(
        run_id,
        f'{case_id}_{item_idx:02d}_returning.json',
        {
            'task_id': str(runtime.task_id),
            'attempt': runtime.attempt.value,
            'item_idx': item_idx,
            'pid': os.getpid(),
            'ts_wall': time.time(),
        },
    )
    return Ok(f'l20_ok:{case_id}:{item_idx}')


@app.task(
    name='fault_l21_regain_finalize',
    execution=Execution.ISOLATED,
)
def fault_l21_regain_finalize(
    runtime: TaskRuntime,
    *,
    run_id: str,
    case_id: str,
    item_idx: int,
    hold_timeout_s: float = 60.0,
) -> Result[str, TaskError]:
    """ISOLATED default-policy task for L21: finishes body into parent held-ends under DB refusal."""
    _write_marker(
        run_id,
        f'{case_id}_{item_idx:02d}_ready.json',
        {
            'task_id': str(runtime.task_id),
            'attempt': runtime.attempt.value,
            'item_idx': item_idx,
            'pid': os.getpid(),
            'ppid': os.getppid(),
            **_runtime_execution_observables(),
            'ts_wall': time.time(),
        },
    )
    _wait_for_gate(run_id, f'{case_id}_go', hold_timeout_s)
    _write_marker(
        run_id,
        f'{case_id}_{item_idx:02d}_returning.json',
        {
            'task_id': str(runtime.task_id),
            'attempt': runtime.attempt.value,
            'item_idx': item_idx,
            'pid': os.getpid(),
            'ts_wall': time.time(),
        },
    )
    return Ok(f'l21_ok:{case_id}:{item_idx}')


L22_TASK_TIMEOUT_MS: Final = 600_000


@app.task(
    name='fault_l22_below_tolerance',
    execution=Execution.ISOLATED,
    timeout_ms=L22_TASK_TIMEOUT_MS,
)
def fault_l22_below_tolerance(
    runtime: TaskRuntime,
    *,
    run_id: str,
    case_id: str,
    hold_timeout_s: float = 180.0,
) -> Result[str, TaskError]:
    """ISOLATED task for L22: stays running through below-tolerance lock/pause until gated."""
    _write_marker(
        run_id,
        f'{case_id}_ready.json',
        {
            'task_id': str(runtime.task_id),
            'attempt': runtime.attempt.value,
            'pid': os.getpid(),
            'ppid': os.getppid(),
            **_runtime_execution_observables(),
            'ts_wall': time.time(),
        },
    )
    _wait_for_gate(run_id, f'{case_id}_go', hold_timeout_s)
    _write_marker(
        run_id,
        f'{case_id}_returning.json',
        {
            'task_id': str(runtime.task_id),
            'attempt': runtime.attempt.value,
            'pid': os.getpid(),
            'ts_wall': time.time(),
        },
    )
    return Ok(f'l22_ok:{case_id}')


# ---------------------------------------------------------------------------
# L6: Child OOM containment (ISOLATED siblings survive; SHARED_ASYNC all seats lost)
# ---------------------------------------------------------------------------


def _allocate_touched_chunk(chunk_bytes: int = L6_ALLOC_CHUNK_BYTES) -> bytearray:
    """Allocate ``chunk_bytes`` and touch every 4 KiB page so Linux commits real anonymous RSS."""
    buf = bytearray(chunk_bytes)
    page_count = len(buf) // L6_PAGE_BYTES
    buf[::L6_PAGE_BYTES] = b'\xaa' * page_count
    return buf


@app.task(
    name='fault_l6_oom_isolated',
    execution=Execution.ISOLATED,
)
def fault_l6_oom_isolated(
    runtime: TaskRuntime,
    *,
    run_id: str,
    case_id: str,
    hold_timeout_s: float = 90.0,
    max_alloc_mib: int = 1280,
    max_wall_s: float = 25.0,
) -> Result[str, TaskError]:
    """Default no-retry ISOLATED rogue task that allocates touched memory until cgroup OOM kills it."""
    payload: dict[str, object] = {
        'task_id': str(runtime.task_id),
        'attempt': runtime.attempt.value,
        'pid': os.getpid(),
        'ppid': os.getppid(),
        **_runtime_execution_observables(),
        'ts_wall': time.time(),
    }
    _append_jsonl(run_id, f'{case_id}_starts.jsonl', payload)
    _write_marker(run_id, f'{case_id}_ready.json', payload)
    if not _wait_for_gate(run_id, f'{case_id}_go', hold_timeout_s):
        return Ok(f'l6_gate_timeout:{case_id}')

    chunks: list[bytearray] = []
    allocated_mib = 0
    chunk_mib = L6_ALLOC_CHUNK_BYTES // (1024 * 1024)
    deadline = time.monotonic() + max_wall_s
    while allocated_mib < max_alloc_mib and time.monotonic() < deadline:
        chunks.append(_allocate_touched_chunk(L6_ALLOC_CHUNK_BYTES))
        allocated_mib += chunk_mib
        time.sleep(L6_ALLOC_STEP_SLEEP_S)
    return Ok(f'l6_oom_did_not_kill:{case_id}:mib={allocated_mib}')


@app.task(
    name='fault_l6_sibling_isolated',
    execution=Execution.ISOLATED,
)
def fault_l6_sibling_isolated(
    runtime: TaskRuntime,
    *,
    run_id: str,
    case_id: str,
    hold_timeout_s: float = 90.0,
) -> Result[str, TaskError]:
    """Default no-retry ISOLATED healthy sibling that stays alive across rogue child OOM."""
    ready_payload: dict[str, object] = {
        'task_id': str(runtime.task_id),
        'attempt': runtime.attempt.value,
        'pid': os.getpid(),
        'ppid': os.getppid(),
        **_runtime_execution_observables(),
        'ts_wall': time.time(),
    }
    _append_jsonl(run_id, f'{case_id}_starts.jsonl', ready_payload)
    _write_marker(run_id, f'{case_id}_ready.json', ready_payload)
    _wait_for_gate(run_id, f'{case_id}_finish', hold_timeout_s)
    _write_marker(
        run_id,
        f'{case_id}_finishing.json',
        {
            'task_id': str(runtime.task_id),
            'attempt': runtime.attempt.value,
            'pid': os.getpid(),
            'ppid': os.getppid(),
            'ts_wall': time.time(),
        },
    )
    return Ok(f'l6_sibling_ok:{case_id}')


@app.task(
    name='fault_l6_oom_shared_async',
    execution=Execution.SHARED_ASYNC,
    timeout_ms=L6_SHARED_TIMEOUT_MS,
)
async def fault_l6_oom_shared_async(
    runtime: TaskRuntime,
    *,
    run_id: str,
    case_id: str,
    hold_timeout_s: float = 90.0,
    max_alloc_mib: int = 1280,
    max_wall_s: float = 25.0,
) -> Result[str, TaskError]:
    """Default no-retry SHARED_ASYNC rogue task that allocates touched memory until cgroup OOM."""
    payload: dict[str, object] = {
        'task_id': str(runtime.task_id),
        'attempt': runtime.attempt.value,
        'pid': os.getpid(),
        'ppid': os.getppid(),
        **_runtime_execution_observables(),
        'ts_wall': time.time(),
    }
    await asyncio.to_thread(_append_jsonl, run_id, f'{case_id}_starts.jsonl', payload)
    await asyncio.to_thread(_write_marker, run_id, f'{case_id}_ready.json', payload)
    if not await _wait_for_gate_async(run_id, f'{case_id}_go', hold_timeout_s):
        return Ok(f'l6_gate_timeout:{case_id}')

    chunks: list[bytearray] = []
    allocated_mib = 0
    chunk_mib = L6_ALLOC_CHUNK_BYTES // (1024 * 1024)
    deadline = time.monotonic() + max_wall_s
    while allocated_mib < max_alloc_mib and time.monotonic() < deadline:
        chunks.append(_allocate_touched_chunk(L6_ALLOC_CHUNK_BYTES))
        allocated_mib += chunk_mib
        await asyncio.sleep(L6_ALLOC_STEP_SLEEP_S)
    return Ok(f'l6_oom_did_not_kill:{case_id}:mib={allocated_mib}')


@app.task(
    name='fault_l6_neighbor_shared_async',
    execution=Execution.SHARED_ASYNC,
    timeout_ms=L6_SHARED_TIMEOUT_MS,
)
async def fault_l6_neighbor_shared_async(
    runtime: TaskRuntime,
    *,
    run_id: str,
    case_id: str,
    hold_timeout_s: float = 90.0,
) -> Result[str, TaskError]:
    """Default no-retry SHARED_ASYNC neighbor co-located in the same child as the rogue OOM task."""
    payload: dict[str, object] = {
        'task_id': str(runtime.task_id),
        'attempt': runtime.attempt.value,
        'pid': os.getpid(),
        'ppid': os.getppid(),
        **_runtime_execution_observables(),
        'ts_wall': time.time(),
    }
    await asyncio.to_thread(_append_jsonl, run_id, f'{case_id}_starts.jsonl', payload)
    await asyncio.to_thread(_write_marker, run_id, f'{case_id}_ready.json', payload)
    await _wait_for_gate_async(run_id, f'{case_id}_finish', hold_timeout_s)
    return Ok(f'l6_neighbor_survived:{case_id}')


@app.task(
    name='fault_l6_shared_async_echo',
    execution=Execution.SHARED_ASYNC,
    timeout_ms=L6_SHARED_TIMEOUT_MS,
)
async def fault_l6_shared_async_echo(
    runtime: TaskRuntime,
    *,
    run_id: str,
    case_id: str,
    label: str,
) -> Result[str, TaskError]:
    """Follow-up SHARED_ASYNC task that records its child OS PID to prove replacement after OOM."""
    await asyncio.to_thread(
        _write_marker,
        run_id,
        f'{case_id}_done.json',
        {
            'task_id': str(runtime.task_id),
            'attempt': runtime.attempt.value,
            'pid': os.getpid(),
            'ppid': os.getppid(),
            **_runtime_execution_observables(),
            'ts_wall': time.time(),
        },
    )
    return Ok(label)


# ---------------------------------------------------------------------------
# L18: Peer shorter running_stale_threshold recovers tasks; owner lost-claim stop
# ---------------------------------------------------------------------------

L18_CANCEL_POLL_INTERVAL_S: Final = 0.02
L18_TASK_CANCEL_GRACE_MS: Final = 2_000
L18_CANCEL_DB_CONNECT_TIMEOUT_S: Final = 1


def _read_pg_clock_epoch_direct() -> float | None:
    """Read PostgreSQL ``clock_timestamp()`` over ``DIRECT_DB_URL`` inside a task body."""
    try:
        with psycopg.connect(
            DIRECT_DB_URL,
            connect_timeout=L18_CANCEL_DB_CONNECT_TIMEOUT_S,
            autocommit=True,
        ) as conn:
            with conn.cursor() as cur:
                cur.execute('SELECT EXTRACT(EPOCH FROM clock_timestamp())::double precision')
                row = cur.fetchone()
                return float(row[0]) if row is not None and row[0] is not None else None
    except (psycopg.Error, OSError):
        return None


@app.task(
    name='fault_l18_kill_at_once',
    timeout_ms=LONG_BODY_TIMEOUT_MS,
    execution=Execution.ISOLATED,
)
def fault_l18_kill_at_once(
    runtime: TaskRuntime,
    *,
    run_id: str,
    case_id: str,
    hold_timeout_s: float = 300.0,
) -> Result[str, TaskError]:
    """Default no-retry ISOLATED task without ``cancel_grace_ms`` for L18/L19 ``KillAtOnce``."""
    tid = str(runtime.task_id)
    attempt = runtime.attempt.value
    token = runtime.fencing_token.value
    _acquire_external_fence(tid, attempt, token)
    payload: dict[str, object] = {
        'task_id': tid,
        'attempt': attempt,
        'pid': os.getpid(),
        'ppid': os.getppid(),
        'host': socket.gethostname(),
        'fencing_token': token,
        **_runtime_execution_observables(),
        'ts_wall': time.time(),
    }
    _write_marker(run_id, f'{case_id}_attempt_{attempt}_entered.json', payload)
    cancel_recorded = False
    deadline = time.monotonic() + hold_timeout_s
    gate = _run_dir(run_id) / f'{case_id}_go_attempt_{attempt}'
    while time.monotonic() < deadline:
        if gate.exists():
            break
        if not cancel_recorded:
            state = runtime.cancel_state()
            if isinstance(state, CancelRequested):
                cancel_recorded = True
                _write_marker(
                    run_id,
                    f'{case_id}_attempt_{attempt}_cancel_seen.json',
                    {
                        'task_id': tid,
                        'attempt': attempt,
                        'pid': os.getpid(),
                        'cause': state.cause.value,
                        'pg_clock_epoch': _read_pg_clock_epoch_direct(),
                        'ts_wall': time.time(),
                    },
                )
        time.sleep(L18_CANCEL_POLL_INTERVAL_S)
    _write_marker(
        run_id,
        f'{case_id}_attempt_{attempt}_finished.json',
        {
            'task_id': tid,
            'attempt': attempt,
            'pid': os.getpid(),
            'ts_wall': time.time(),
        },
    )
    _record_unfenced_write(tid, attempt, case_id, 'attempt1_survived_lost_claim')
    _commit_external_fenced(tid, attempt, token, case_id)
    return Ok(f'l18_immediate_returned:{case_id}:{attempt}')


@app.task(
    name='fault_l18_kill_after_grace',
    timeout_ms=LONG_BODY_TIMEOUT_MS,
    execution=Execution.ISOLATED,
    cancel_grace_ms=L18_TASK_CANCEL_GRACE_MS,
    retry_policy=RetryPolicy.fixed(
        [1],
        retry_for=[OperationalCode.WORKER_CRASHED],
        jitter=False,
    ),
)
def fault_l18_kill_after_grace(
    runtime: TaskRuntime,
    *,
    run_id: str,
    case_id: str,
    hold_timeout_s: float = 300.0,
) -> Result[AttemptOutcomePayload, TaskError]:
    """Retryable ISOLATED task with ``cancel_grace_ms=2000`` that ignores cancel on attempt 1."""
    tid = str(runtime.task_id)
    attempt = runtime.attempt.value
    token = runtime.fencing_token.value
    _acquire_external_fence(tid, attempt, token)
    _write_marker(
        run_id,
        f'{case_id}_attempt_{attempt}_entered.json',
        {
            'task_id': tid,
            'attempt': attempt,
            'pid': os.getpid(),
            'ppid': os.getppid(),
            'host': socket.gethostname(),
            'fencing_token': token,
            **_runtime_execution_observables(),
            'ts_wall': time.time(),
        },
    )
    if attempt == 1:
        cancel_recorded = False
        deadline = time.monotonic() + hold_timeout_s
        gate = _run_dir(run_id) / f'{case_id}_go_attempt_1'
        while time.monotonic() < deadline:
            if gate.exists():
                break
            if not cancel_recorded:
                state = runtime.cancel_state()
                if isinstance(state, CancelRequested):
                    cancel_recorded = True
                    cancel_wall_before_db = time.time()
                    cancel_pg_epoch = _read_pg_clock_epoch_direct()
                    _write_marker(
                        run_id,
                        f'{case_id}_attempt_1_cancel_seen.json',
                        {
                            'task_id': tid,
                            'attempt': attempt,
                            'pid': os.getpid(),
                            'cause': state.cause.value,
                            'pg_clock_epoch': cancel_pg_epoch,
                            'ts_wall_before_db': cancel_wall_before_db,
                            'ts_wall': time.time(),
                        },
                    )
            time.sleep(L18_CANCEL_POLL_INTERVAL_S)
        _write_marker(
            run_id,
            f'{case_id}_attempt_1_finished.json',
            {'task_id': tid, 'attempt': attempt, 'pid': os.getpid(), 'ts_wall': time.time()},
        )
        _record_unfenced_write(tid, attempt, case_id, 'attempt1_survived_lost_claim')
        committed = _commit_external_fenced(tid, attempt, token, case_id)
        return Ok(
            AttemptOutcomePayload(
                task_id=tid,
                attempt=attempt,
                fencing_token=token,
                fenced_committed=committed,
                case_id=case_id,
            ),
        )

    _wait_for_gate(run_id, f'{case_id}_go_attempt_{attempt}', hold_timeout_s)
    _record_unfenced_write(tid, attempt, case_id, 'attempt2_on_peer')
    committed = _commit_external_fenced(tid, attempt, token, case_id)
    _write_marker(
        run_id,
        f'{case_id}_attempt_{attempt}_finished.json',
        {
            'task_id': tid,
            'attempt': attempt,
            'pid': os.getpid(),
            'fenced_committed': committed,
            'ts_wall': time.time(),
        },
    )
    return Ok(
        AttemptOutcomePayload(
            task_id=tid,
            attempt=attempt,
            fencing_token=token,
            fenced_committed=committed,
            case_id=case_id,
        ),
    )


@app.task(name='fault_l47_send_in_echo')
def fault_l47_send_in_echo(*, label: str) -> Result[str, TaskError]:
    """Echo task enqueued inside a caller transaction for L47."""
    return Ok(f'l47_ok:{label}')


@app.task(name='fault_l48_send_in_echo')
def fault_l48_send_in_echo(*, label: str) -> Result[str, TaskError]:
    """Echo task enqueued inside a caller transaction for L48-send-in."""
    return Ok(f'l48_send_in_ok:{label}')


@app.task(name='fault_l48_rerun_source', declared_error=L48SeedFailure)
def fault_l48_rerun_source(
    *,
    run_id: str,
    case_id: str,
    label: str,
) -> Result[str, TaskError]:
    """Fail deterministically once (source task) and succeed on subsequent rerun (L48-rerun-in)."""
    marker = SHARED_DIR / run_id / f'{case_id}_failed_once.marker'
    marker.parent.mkdir(parents=True, exist_ok=True)
    try:
        fd = os.open(str(marker), os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o644)
    except FileExistsError:
        return Ok(f'l48_rerun_ok:{label}')
    with os.fdopen(fd, 'w', encoding='utf-8') as handle:
        handle.write(label)
    return Err(L48SeedFailure(message=f'seed failure for {label}'))


@dataclass(frozen=True, slots=True)
class L36DiamondInput:
    """Input of the L36 four-node workflow diamond."""

    run_id: str
    wf_label: str
    step_a_gate: str
    step_b_gate: str = ''
    step_c_gate: str = ''


_L36_CHECK_INPUT = L36DiamondInput(run_id='check', wf_label='check', step_a_gate='')


def _l36_diamond_nodes(
    g: perennial.GraphBuilder,
    value: L36DiamondInput,
    step_a: Any,
    step_c_task: Any,
) -> perennial.GraphEnd[str]:
    node_a = g.task(
        'step_a',
        step_a,
        {
            'run_id': value.run_id,
            'wf_label': value.wf_label,
            'step': 'A',
            'gate_name': value.step_a_gate,
            'sleep_ms': 0,
            'hold_timeout_s': 60.0,
        },
        among=(fault_l36_wf_step_shared_async, fault_l36_wf_step_shared_thread),
    )
    node_b = g.task(
        'step_b',
        fault_l36_wf_step_isolated,
        {
            'run_id': value.run_id,
            'wf_label': value.wf_label,
            'step': 'B',
            'gate_name': value.step_b_gate,
            'sleep_ms': 0,
            'hold_timeout_s': 60.0,
        },
        waits_for=perennial.AllOf(node_a),
    )
    node_c = g.task(
        'step_c',
        step_c_task,
        {
            'run_id': value.run_id,
            'wf_label': value.wf_label,
            'step': 'C',
            'gate_name': value.step_c_gate,
            'sleep_ms': 0,
            'hold_timeout_s': 60.0,
        },
        waits_for=perennial.AllOf(node_a),
        among=(fault_l36_wf_step_isolated, fault_l36_wf_step_shared_async),
    )
    node_d = g.task(
        'step_d',
        fault_l36_wf_join,
        {'wf_label': value.wf_label, 'left': node_b.outcome(), 'right': node_c.outcome()},
        waits_for=perennial.AllOf(node_b, node_c),
    )
    return g.end(output=node_d, completes_when=perennial.AllOf(node_d))


@perennial.graph(
    'fault_l36_diamond_promote_async',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=15)),
    check_inputs=(_L36_CHECK_INPUT,),
)
def fault_l36_diamond_promote_async(g: perennial.GraphBuilder, value: L36DiamondInput) -> perennial.GraphEnd[str]:
    return _l36_diamond_nodes(g, value, fault_l36_wf_step_shared_async, fault_l36_wf_step_isolated)


@perennial.graph(
    'fault_l36_diamond_promote_thread',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=15)),
    check_inputs=(_L36_CHECK_INPUT,),
)
def fault_l36_diamond_promote_thread(g: perennial.GraphBuilder, value: L36DiamondInput) -> perennial.GraphEnd[str]:
    return _l36_diamond_nodes(g, value, fault_l36_wf_step_shared_thread, fault_l36_wf_step_isolated)


@perennial.graph(
    'fault_l36_diamond_isolated_step',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=15)),
    check_inputs=(
        L36DiamondInput(run_id='check', wf_label='check', step_a_gate='', step_b_gate='b_go', step_c_gate='c_go'),
    ),
)
def fault_l36_diamond_isolated_step(g: perennial.GraphBuilder, value: L36DiamondInput) -> perennial.GraphEnd[str]:
    return _l36_diamond_nodes(g, value, fault_l36_wf_step_shared_async, fault_l36_wf_step_shared_async)


@dataclass(frozen=True, slots=True)
class L4DiamondInput:
    """Input of the L4/L38/L39 four-node diamond workflow."""

    wf_label: str
    sleep_ms: int = 350
    step_a_sleep_ms: int | None = None


_L4_CHECK_INPUT = L4DiamondInput(wf_label='check', sleep_ms=0)


def _l4_diamond_nodes(g: perennial.GraphBuilder, value: L4DiamondInput) -> perennial.GraphEnd[str]:
    node_a = g.task(
        'step_a',
        fault_l4_step,
        {
            'wf_label': value.wf_label,
            'step': 'A',
            'sleep_ms': value.sleep_ms if value.step_a_sleep_ms is None else value.step_a_sleep_ms,
        },
    )
    node_b = g.task(
        'step_b',
        fault_l4_step,
        {'wf_label': value.wf_label, 'step': 'B', 'sleep_ms': value.sleep_ms},
        waits_for=perennial.AllOf(node_a),
    )
    node_c = g.task(
        'step_c',
        fault_l4_step,
        {'wf_label': value.wf_label, 'step': 'C', 'sleep_ms': value.sleep_ms},
        waits_for=perennial.AllOf(node_a),
    )
    node_d = g.task(
        'step_d',
        fault_l4_join,
        {'wf_label': value.wf_label, 'left': node_b.outcome(), 'right': node_c.outcome()},
        waits_for=perennial.AllOf(node_b, node_c),
    )
    return g.end(output=node_d, completes_when=perennial.AllOf(node_d))


# L39 keeps the database away for 900 s with default bounds while these runs are open, and the runs complete after it.
# A shorter deadline ends them. A longer one changes no verdict.
L4_DIAMOND_DEADLINE: Final = timedelta(minutes=30)


@perennial.graph(
    'fault_l4_diamond',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(L4_DIAMOND_DEADLINE),
    check_inputs=(_L4_CHECK_INPUT,),
)
def fault_l4_diamond(g: perennial.GraphBuilder, value: L4DiamondInput) -> perennial.GraphEnd[str]:
    return _l4_diamond_nodes(g, value)


definitions = perennial.Definitions(
    tasks=tuple(app.tasks),
    workflows=(
        fault_l36_diamond_promote_async,
        fault_l36_diamond_promote_thread,
        fault_l36_diamond_isolated_step,
        fault_l4_diamond,
    ),
)


def _create_app(worker: perennial.Worker | None = None) -> perennial.AsyncPerennial:
    cfg = build_app_config()
    created = perennial.AsyncPerennial.create(
        definitions,
        database=cfg.database,
        worker=worker,
        telemetry=cfg.telemetry,
    )
    if not isinstance(created, perennial.Ok):
        raise RuntimeError(f'fault app create refused: {created.error}')
    return created.value


app = _create_app()
worker_app = _create_app(build_app_config().worker)
reaper_app = _create_app(build_app_config().reaper)
