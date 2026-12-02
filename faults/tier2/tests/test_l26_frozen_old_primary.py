"""Tier 2 Fault Row L26: frozen old primary (``docker pause``, TCP alive) during failover.

Proves ``sync-replication-no-loss/frozen-old-primary`` (calibrated on ``default-bounds``):
- ``pg-primary`` is frozen with ``docker pause`` while client proxies remain enabled and TCP
  sockets remain alive (no RST/EOF from the old primary).
- Statement-deadline termination and dead-connection discard are proven on an isolated
  single-connection (``pool_size=1, max_overflow=0, pool_pre_ping=False``) producer probe
  pointing at ``producer-pg`` before repoint (worker statements in flight at the pause are
  not separated from the proxy repoint on ``fast``, where the repoint at 6 s precedes their
  ``I + E = 11 s`` bound):
  1. Probe 1 sends onto the pre-warmed open TCP socket to frozen ``pg-primary`` and ends
     strictly within ``[P - 0.25s, P + WORST_END_AFTER_DEADLINE + 2s]`` with a retryable
     typed error (``CoreServerError(57014)`` refusal after cancel or ``CoreConnectionError``
     ``OutcomeUnknown``), never hanging and never succeeding.
  2. Probe 2 sends immediately on the exact same handle while ``producer-pg`` STILL points at
     paused ``pg-primary``: because Probe 1 discarded the dead connection, Probe 2 opens a
     new connection whose startup times out near ``P`` (strictly within
     ``[P - 0.25s, P + CANCEL_GRACE - 1.5s]``), separating connection discard from a kept
     dead connection (which with ``pool_pre_ping=False`` would hang past ``P + CANCEL_GRACE``)
     before any Toxiproxy repoint occurs.
- ``pg-standby`` is promoted to timeline 2 while ``pg-primary`` stays paused throughout the row
  until cleanup.
- After proxies repoint to the promoted standby, the exact same single-connection producer
  handle reaches the new primary and its task completes on timeline 2.
- All pre-failover synchronous commits (plain task, keyed send + replay, completed workflow)
  are preserved on timeline 2, all held ends (2 tasks + 1 in-flight workflow) complete once
  with exact results (proven held during the pause on ``default-bounds``: every read of
  ``horsies_finalize_held_ends`` summed over the ``worker`` and ``reaper`` containers, both of
  which serve the held runs' queue, reads 3 from ``FINALIZING_MARKER_END`` + slack after the
  gates to the repoint; on ``fast``,
  ``outage_tolerance=8s <= FINALIZING_MARKER_BOUND=10s``, so the row still detects any
  product defect as ``RED`` and reports ``INCONCLUSIVE`` with
  ``profile_cannot_prove_held_ends_below_tolerance`` when healthy), and both ``worker`` and
  ``reaper`` survive with 0 restarts and regain liveness locks with strictly newer generations
  within ``RB``.
"""

from __future__ import annotations

import asyncio
import http.client
import json
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any, Final, assert_never
from uuid import UUID

import psycopg
import pytest

from horsies import (
    Err,
    Horsies,
    Ok,
    OnError,
    ReadResult,
    Result,
    Succeeded,
    TaskError,
    TaskHandle,
    TaskNode,
    TaskSendEnqueueFailed,
    WorkflowHandle,
    WorkflowSpec,
    is_ok,
)
from horsies.monitoring import (
    MonitoringQueryDatabaseOperationFailed,
    MonitoringQueryHistoryContractViolation,
    TaskDetail,
    WorkflowNodeDetail,
    WorkflowRunDetail,
    get_workflow_node,
)

from faults.tier1.app.config import build_app_config
from faults.tier1.app.instance import (
    app,
    fault_echo,
    fault_l36_wf_step_shared_async,
)
from faults.tier1.harness.invariants import ExitExpectation
from faults.tier1.harness.metrics import WorkerMetricsClient, parse_held_ends
from faults.tier1.harness.public_api import (
    MonitoringReadError,
    MonitoringReadErrorKind,
    read_task_detail,
    read_workflow_detail,
    wait_task_handle_detail,
    wait_workflow_handle_detail,
)
from faults.tier1.harness.report import RowRecord
from faults.tier1.harness.verdicts import attempt_recorded_by_kind
from faults.tier2.harness.replication import (
    REQUIRED_SYNC_STANDBY_NAMES,
    SYNC_STANDBY_APP_NAME,
    fetch_node_role_and_timeline,
    fetch_sync_replication_snapshot,
    is_standby_flushed_to_primary,
    is_synchronous_primary_ready,
    promote_standby,
)
from faults.tier2.harness.verdicts import (
    L26_HELD_TASK_COUNT,
    L26_TOTAL_HELD_ENDS,
    L26_WF_NODE_COUNT,
    L26FrozenPrimaryObservation,
    L26FrozenStmtOutcomeKind,
    L26HeldEndsDuringPause,
    L26HeldEndsGatesNotWritten,
    L26HeldEndsSample,
    classify_l26_send_error,
    decide_l26_frozen_primary_verdict,
    derive_l26_frozen_primary_bounds,
    derive_l26_held_ends_due_s,
    describe_l26_held_ends_during_pause,
    summarize_l26_held_ends_during_pause,
)
from faults.tier2.tests.conftest import (
    CLEANUP_OPERATIONAL_ERRORS,
    STANDBY_UPSTREAM,
    Tier2FaultEnv,
)

WORKER_AND_REAPER_PROXIES: Final[tuple[str, ...]] = (
    'worker-pg',
    'worker-session-pg',
    'reaper-pg',
    'reaper-session-pg',
)
PRODUCER_PROXIES: Final[tuple[str, ...]] = ('producer-pg',)
REPL_PROXY_NAME: Final = 'pg-repl'

STANDBY_PROMOTE_WAIT_S: Final = 30
MARKER_READY_TIMEOUT_S: Final = 45.0
PRE_FAILOVER_TASK_TIMEOUT_S: Final = 30.0
PRE_FAILOVER_WF_TIMEOUT_S: Final = 45.0
STANDBY_FLUSH_WAIT_TIMEOUT_S: Final = 15.0
METRICS_SCRAPE_TIMEOUT_S: Final = 1.0
OUTAGE_POLL_S: Final = 0.2
HELD_POLL_S: Final = 0.05
REGAIN_WAIT_EXTRA_S: Final = 15.0
PROBE_SAFETY_EXTRA_S: Final = 10.0
TERMINAL_WAIT_MIN_S: Final = 60.0
TERMINAL_WAIT_MARGIN_S: Final = 30.0
HOLD_TIMEOUT_MIN_S: Final = 120.0
HOLD_TIMEOUT_MARGIN_S: Final = 60.0
READ_RETRY_TIMEOUT_S: Final = 15.0
READ_RETRY_SLEEP_S: Final = 0.25
ZERO_SECONDS_S: Final = 0.0

_OPERATIONAL_ERRORS: Final[tuple[type[BaseException], ...]] = (
    MonitoringReadError,
    TimeoutError,
    psycopg.Error,
    OSError,
    http.client.HTTPException,
    RuntimeError,
    json.JSONDecodeError,
)
# RuntimeError: WorkerMetricsClient.get_metrics_text raises it for a non-200 answer.
_METRICS_SCRAPE_ERRORS: Final[tuple[type[BaseException], ...]] = (
    OSError,
    http.client.HTTPException,
    TimeoutError,
    ValueError,
    RuntimeError,
)

L26_CLOCK_DOCUMENTATION: Final[dict[str, tuple[str, ...]]] = {
    'runner_monotonic': (
        'actual_worker_outage_s',
        'frozen_stmt_elapsed_s',
        'discard_probe_elapsed_s',
        'liveness_regain_elapsed_s',
    ),
    'postgres_server_clock': (
        'task.started_at',
        'task.terminal_at',
    ),
}


class _PreFaultSetupError(RuntimeError):
    """Raised when L26 setup fails before fault injection."""


@dataclass(frozen=True, slots=True)
class _FrozenProbeOutcome:
    """Closed outcome of one frozen-primary producer probe send."""

    elapsed_s: float
    timed_out: bool
    succeeded: bool
    failed_retryable: bool
    outcome_kind: L26FrozenStmtOutcomeKind | None
    cause_class: str | None


def _l26_probe_echo_fn(*, label: str) -> Result[str, TaskError]:
    return Ok(label)


@dataclass(frozen=True, slots=True)
class HeldEndsScrapeFailed:
    """A ``/metrics`` read of one container that did not answer 200 or did not parse."""

    endpoint: str
    cause: str


def _read_held_ends(client: WorkerMetricsClient, *, endpoint: str) -> int | HeldEndsScrapeFailed:
    """``horsies_finalize_held_ends`` of one container, or the failure of its read. I/O."""
    try:
        return parse_held_ends(client.get_metrics_text())
    except _METRICS_SCRAPE_ERRORS as exc:
        return HeldEndsScrapeFailed(endpoint=endpoint, cause=f'{type(exc).__name__}: {exc}')


def scrape_held_ends_sample(
    worker_client: WorkerMetricsClient,
    reaper_client: WorkerMetricsClient,
    *,
    started_s: float,
) -> L26HeldEndsSample | HeldEndsScrapeFailed:
    """Read the held ends of the ``worker`` and the ``reaper`` container. I/O.

    Both containers run ``horsies worker`` on the queue of the held runs, so either may claim
    one and hold its end. A failed read of either container is returned as the failure, never
    as a partial sum.
    """
    worker = _read_held_ends(worker_client, endpoint='worker')
    if isinstance(worker, HeldEndsScrapeFailed):
        return worker
    reaper = _read_held_ends(reaper_client, endpoint='reaper')
    if isinstance(reaper, HeldEndsScrapeFailed):
        return reaper
    return L26HeldEndsSample(
        started_s=started_s,
        worker_held_ends=worker,
        reaper_held_ends=reaper,
    )


def _held_end_changes(samples: list[L26HeldEndsSample]) -> list[tuple[float, int, int]]:
    """``(started_s, worker, reaper)`` of the first sample and of each sample whose pair of
    values differs from the previous sample. Pure."""
    changes: list[tuple[float, int, int]] = []
    previous: tuple[int, int] | None = None
    for sample in samples:
        pair = (sample.worker_held_ends, sample.reaper_held_ends)
        if pair != previous:
            changes.append((sample.started_s, *pair))
            previous = pair
    return changes


def _build_l26_workflow(
    *,
    run_id: str,
    wf_label: str,
    step_b_gate: str,
    hold_timeout_s: float,
) -> WorkflowSpec[str]:
    node_a = TaskNode(
        function=fault_l36_wf_step_shared_async,
        kwargs={
            'run_id': run_id,
            'wf_label': wf_label,
            'step': 'A',
            'gate_name': '',
            'sleep_ms': 0,
            'hold_timeout_s': hold_timeout_s,
        },
        node_id='step_a',
    )
    node_b = TaskNode(
        function=fault_l36_wf_step_shared_async,
        kwargs={
            'run_id': run_id,
            'wf_label': wf_label,
            'step': 'B',
            'gate_name': step_b_gate,
            'sleep_ms': 0,
            'hold_timeout_s': hold_timeout_s,
        },
        waits_for=[node_a],
        node_id='step_b',
    )
    return app.workflow(
        name=f'fault_l26_wf_{wf_label}',
        nodes=[node_a, node_b],
        on_error=OnError.FAIL,
        output=node_b,
        definition_key=f'fault_l26_wf.{wf_label}.v1',
    )


def _wait_standby_flushed_to_primary(
    primary_direct_db_url: str,
    *,
    timeout_s: float = STANDBY_FLUSH_WAIT_TIMEOUT_S,
) -> bool:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        snap = fetch_sync_replication_snapshot(primary_direct_db_url)
        if is_standby_flushed_to_primary(snap, standby_app_name=SYNC_STANDBY_APP_NAME):
            return True
        time.sleep(HELD_POLL_S)
    return False


async def _read_task_detail_retry(target_app: Horsies, task_id: UUID) -> TaskDetail | None:
    deadline = time.monotonic() + READ_RETRY_TIMEOUT_S
    last_err: BaseException | None = None
    while True:
        try:
            return await read_task_detail(target_app, task_id)
        except (MonitoringReadError, OSError, TimeoutError) as exc:
            last_err = exc
            if time.monotonic() >= deadline:
                raise last_err
            await asyncio.sleep(READ_RETRY_SLEEP_S)


async def _read_wf_detail_retry(target_app: Horsies, workflow_id: UUID) -> WorkflowRunDetail | None:
    deadline = time.monotonic() + READ_RETRY_TIMEOUT_S
    last_err: BaseException | None = None
    while True:
        try:
            return await read_workflow_detail(target_app, workflow_id)
        except (MonitoringReadError, OSError, TimeoutError) as exc:
            last_err = exc
            if time.monotonic() >= deadline:
                raise last_err
            await asyncio.sleep(READ_RETRY_SLEEP_S)


async def _read_workflow_node_detail_retry(
    target_app: Horsies,
    workflow_id: str,
    node_index: int,
) -> WorkflowNodeDetail | None:
    """Read per-node detail and attempt history through ``horsies.monitoring.get_workflow_node``."""
    deadline = time.monotonic() + READ_RETRY_TIMEOUT_S
    last_err: BaseException | None = None
    while True:
        try:
            result = await get_workflow_node(target_app, workflow_id, node_index)
            match result:
                case Ok(ok_value=detail):
                    return detail
                case Err(err_value=MonitoringQueryDatabaseOperationFailed() as err):
                    raise MonitoringReadError(
                        MonitoringReadErrorKind.DATABASE_OPERATION_FAILED,
                        f'get_workflow_node({workflow_id}, {node_index}) database failure: {err.message}',
                    )
                case Err(err_value=MonitoringQueryHistoryContractViolation() as err):
                    raise MonitoringReadError(
                        MonitoringReadErrorKind.HISTORY_CONTRACT_VIOLATION,
                        f'get_workflow_node({workflow_id}, {node_index}) history contract violation: '
                        f'{err.message}',
                    )
                case _ as unreachable:
                    assert_never(unreachable)
        except MonitoringReadError as exc:
            if exc.kind is MonitoringReadErrorKind.HISTORY_CONTRACT_VIOLATION:
                raise
            last_err = exc
            if time.monotonic() >= deadline:
                raise last_err
            await asyncio.sleep(READ_RETRY_SLEEP_S)
        except (OSError, TimeoutError) as exc:
            last_err = exc
            if time.monotonic() >= deadline:
                raise last_err
            await asyncio.sleep(READ_RETRY_SLEEP_S)


@dataclass(frozen=True, slots=True)
class InflightWorkflowOutcomeSummary:
    """Summary extracted from ``WorkflowHandle.get_async``, ``WorkflowRunDetail``, and ``WorkflowNodeDetail``."""

    completed: bool
    completed_nodes: int
    duplicate_node_runs: int
    output_exact: bool


async def summarize_inflight_workflow_outcome(
    wf_read: ReadResult[Any, TaskError[Any]],
    wf_detail: WorkflowRunDetail,
    *,
    expected_output: str,
    read_node_detail: Callable[[str, int], Awaitable[WorkflowNodeDetail | None]],
) -> InflightWorkflowOutcomeSummary:
    """Extract L26's in-flight workflow checks from public ``horsies`` workflow models."""
    completed = wf_detail.run.status == 'COMPLETED'
    completed_nodes = sum(
        1 for node in wf_detail.nodes if node.node_status == 'COMPLETED'
    )
    duplicate_node_runs = 0
    for node in wf_detail.nodes:
        node_detail = await read_node_detail(wf_detail.run.workflow_id, node.node_index)
        if node_detail is None or len(node_detail.attempts) != 1:
            duplicate_node_runs += 1
    output_exact = (
        isinstance(wf_read, Ok)
        and isinstance(wf_read.ok_value, Succeeded)
        and wf_read.ok_value.value == expected_output
    )
    return InflightWorkflowOutcomeSummary(
        completed=completed,
        completed_nodes=completed_nodes,
        duplicate_node_runs=duplicate_node_runs,
        output_exact=output_exact,
    )


@pytest.mark.fault_row('L26')
@pytest.mark.asyncio(loop_scope='session')
async def test_l26_frozen_old_primary_failover(tier2_env: Tier2FaultEnv) -> None:
    """L26: docker pause old primary (TCP alive) -> statements end by deadline+E -> new connections reach promoted standby."""
    started = time.monotonic()
    timing = tier2_env.timing
    is_default_bounds = timing.name == 'default-bounds'
    bounds = derive_l26_frozen_primary_bounds(timing)
    hold_timeout_s = max(
        HOLD_TIMEOUT_MIN_S,
        bounds.regain_bound_s + bounds.stmt_max_elapsed_s + HOLD_TIMEOUT_MARGIN_S,
    )

    run_id = tier2_env.new_run_id('l26_frozen')
    held_labels = tuple(f'l26_h{idx}_{run_id[-6:]}' for idx in range(L26_HELD_TASK_COUNT))
    held_gates = {lbl: f'{lbl}_go' for lbl in held_labels}
    inflight_wf_label = f'l26_wf_{run_id[-6:]}'
    inflight_wf_gate = f'{inflight_wf_label}_b_go'
    pre_keyed_key = f'l26_keyed_{run_id}'
    pre_keyed_label = f'l26_keyed_val_{run_id[-6:]}'
    post_repoint_label = f'l26_post_repoint_{run_id[-6:]}'

    expected_task_ids: list[str] = []
    expected_workflow_ids: list[str] = []
    cleanup_errors: list[str] = []
    worker_metrics_client = WorkerMetricsClient(
        tier2_env.worker_metrics_url,
        timeout_s=METRICS_SCRAPE_TIMEOUT_S,
    )
    reaper_metrics_client = WorkerMetricsClient(
        tier2_env.reaper_metrics_url,
        timeout_s=METRICS_SCRAPE_TIMEOUT_S,
    )

    probe_app: Horsies | None = None
    probe_echo: Any = None
    worker_id = ''
    reaper_id = ''
    worker_restart_base = 0
    reaper_restart_base = 0
    pre_completed_handle: TaskHandle[Any, Any] | None = None
    pre_keyed_handle: TaskHandle[Any, Any] | None = None
    pre_wf_handle: WorkflowHandle[str] | None = None
    held_handles: dict[str, TaskHandle[Any, Any]] = {}
    inflight_wf_handle: WorkflowHandle[str] | None = None

    setup_error: str | None = None
    post_fault_error: str | None = None

    pre_sync_primary_ready = False
    pre_standby_flushed_to_primary = False
    pre_primary_timeline = 0
    pre_worker_lock_held = False
    pre_reaper_lock_held = False
    pre_worker_generation: int | None = None
    pre_reaper_generation: int | None = None
    pre_completed_task_ok = False
    pre_keyed_send_ok = False
    pre_completed_workflow_ok = False
    held_tasks_started_before_fault = False
    inflight_wf_started_before_fault = False

    primary_paused_proven = False
    primary_remained_paused = False
    standby_promoted_new_timeline = False
    post_standby_timeline = 0
    proxies_repointed_verified = False
    gates_written_s: float | None = None
    held_ends_due_s: float | None = None
    held_end_samples: list[L26HeldEndsSample] = []
    held_end_scrape_failures = 0
    last_held_end_scrape_failure: str | None = None
    actual_worker_outage_s: float | None = None

    frozen_stmt_elapsed_s: float | None = None
    frozen_stmt_timed_out = False
    frozen_stmt_succeeded = False
    frozen_stmt_failed_retryable = False
    frozen_stmt_outcome_kind: L26FrozenStmtOutcomeKind | None = None
    frozen_stmt_cause_class: str | None = None
    discard_probe_elapsed_s: float | None = None
    discard_probe_timed_out = False
    discard_probe_succeeded = False
    discard_probe_failed_retryable = False
    discard_probe_outcome_kind: L26FrozenStmtOutcomeKind | None = None
    discard_probe_cause_class: str | None = None
    post_repoint_same_handle_send_ok = False
    post_repoint_task_completed = False
    post_repoint_task_exact = False
    probe_task: asyncio.Task[tuple[_FrozenProbeOutcome, _FrozenProbeOutcome | None]] | None = None

    pre_completed_task_preserved = False
    pre_keyed_send_preserved = False
    pre_completed_workflow_preserved = False
    held_tasks_completed_count = 0
    held_tasks_exact_result_count = 0
    held_tasks_single_attempt_count = 0
    held_tasks_worker_recorded_count = 0
    inflight_wf_completed = False
    inflight_wf_completed_nodes = 0
    inflight_wf_duplicate_node_runs = 0
    inflight_wf_output_exact = False
    worker_stayed_running = False
    worker_restart_count = 0
    reaper_stayed_running = False
    reaper_restart_count = 0
    post_worker_lock_held = False
    post_reaper_lock_held = False
    post_worker_generation: int | None = None
    post_reaper_generation: int | None = None
    liveness_regain_elapsed_s: float | None = None

    try:
        try:
            # 1. Verify synchronous replication preconditions on primary + standby.
            primary_snap = await asyncio.to_thread(
                fetch_sync_replication_snapshot,
                tier2_env.primary_direct_db_url,
            )
            standby_in_rec, _ = await asyncio.to_thread(
                fetch_node_role_and_timeline,
                tier2_env.standby_direct_db_url,
            )
            pre_sync_primary_ready = (
                is_synchronous_primary_ready(
                    primary_snap,
                    standby_app_name=SYNC_STANDBY_APP_NAME,
                    expected_sync_standby_names=REQUIRED_SYNC_STANDBY_NAMES,
                )
                and standby_in_rec
            )
            pre_primary_timeline = primary_snap.timeline_id
            if not pre_sync_primary_ready:
                raise _PreFaultSetupError(
                    f'Sync replication not ready: primary={primary_snap}, standby_in_recovery={standby_in_rec}',
                )

            # 2. Start worker + reaper and record baseline liveness generations.
            worker_id = await tier2_env.start_worker_ready()
            reaper_id = await tier2_env.start_reaper_ready()
            worker_restart_base = (await asyncio.to_thread(tier2_env.docker.inspect, 'worker')).restart_count
            reaper_restart_base = (await asyncio.to_thread(tier2_env.docker.inspect, 'reaper')).restart_count

            w_row = await tier2_env.wait_worker_liveness_held(worker_id)
            r_row = await tier2_env.wait_worker_liveness_held(reaper_id)
            pre_worker_lock_held = w_row.lock_held
            pre_reaper_lock_held = r_row.lock_held
            pre_worker_generation = w_row.generation
            pre_reaper_generation = r_row.generation

            # 3. Complete pre-failover durable commits: plain task, keyed task, and 2-node workflow.
            sent_plain = await fault_echo.send_async(label=f'l26_plain_{run_id[-6:]}')
            if not is_ok(sent_plain):
                raise _PreFaultSetupError(f'pre-failover plain send failed: {sent_plain}')
            pre_completed_handle = sent_plain.ok_value
            expected_task_ids.append(str(pre_completed_handle.task_id))
            _, plain_detail = await wait_task_handle_detail(
                app,
                pre_completed_handle,
                timeout_s=PRE_FAILOVER_TASK_TIMEOUT_S,
            )
            pre_completed_task_ok = plain_detail.task_row.status == 'COMPLETED'

            sent_keyed = await fault_echo.with_options(idempotency_key=pre_keyed_key).send_async(
                label=pre_keyed_label,
            )
            if not is_ok(sent_keyed):
                raise _PreFaultSetupError(f'pre-failover keyed send failed: {sent_keyed}')
            pre_keyed_handle = sent_keyed.ok_value
            expected_task_ids.append(str(pre_keyed_handle.task_id))
            _, keyed_detail = await wait_task_handle_detail(
                app,
                pre_keyed_handle,
                timeout_s=PRE_FAILOVER_TASK_TIMEOUT_S,
            )
            pre_keyed_send_ok = keyed_detail.task_row.status == 'COMPLETED'

            pre_wf_label = f'l26_prewf_{run_id[-6:]}'
            pre_wf_spec = _build_l26_workflow(
                run_id=run_id,
                wf_label=pre_wf_label,
                step_b_gate='',
                hold_timeout_s=hold_timeout_s,
            )
            started_pre_wf = await pre_wf_spec.start_async()
            if not is_ok(started_pre_wf):
                raise _PreFaultSetupError(f'pre-failover workflow start failed: {started_pre_wf}')
            pre_wf_handle = started_pre_wf.ok_value
            expected_workflow_ids.append(str(pre_wf_handle.workflow_id))
            _, pre_wf_detail = await wait_workflow_handle_detail(
                app,
                pre_wf_handle,
                timeout_s=PRE_FAILOVER_WF_TIMEOUT_S,
            )
            pre_completed_workflow_ok = pre_wf_detail.run.status == 'COMPLETED'

            # 4. Stage 2 gated SHARED_ASYNC held-end tasks + 1 gated 2-node workflow (step_b gated).
            for lbl in held_labels:
                sent_h = await fault_l36_wf_step_shared_async.send_async(
                    run_id=run_id,
                    wf_label=lbl,
                    step='H',
                    gate_name=held_gates[lbl],
                    sleep_ms=0,
                    hold_timeout_s=hold_timeout_s,
                )
                if not is_ok(sent_h):
                    raise _PreFaultSetupError(f'L26 held task stage send failed for {lbl}: {sent_h}')
                held_handles[lbl] = sent_h.ok_value
                expected_task_ids.append(str(sent_h.ok_value.task_id))

            for lbl in held_labels:
                await tier2_env.wait_marker_async(
                    run_id,
                    f'{lbl}_H_ready.json',
                    timeout_s=MARKER_READY_TIMEOUT_S,
                )
            held_tasks_started_before_fault = True

            inflight_spec = _build_l26_workflow(
                run_id=run_id,
                wf_label=inflight_wf_label,
                step_b_gate=inflight_wf_gate,
                hold_timeout_s=hold_timeout_s,
            )
            started_inf = await inflight_spec.start_async()
            if not is_ok(started_inf):
                raise _PreFaultSetupError(f'L26 inflight workflow start failed: {started_inf}')
            inflight_wf_handle = started_inf.ok_value
            expected_workflow_ids.append(str(inflight_wf_handle.workflow_id))
            await tier2_env.wait_marker_async(
                run_id,
                f'{inflight_wf_label}_B_ready.json',
                timeout_s=MARKER_READY_TIMEOUT_S,
            )
            inflight_wf_started_before_fault = True

            # 5. Build and warm a single-connection (pool_size=1, max_overflow=0,
            #    pool_pre_ping=False) producer handle over producer-pg so it holds one
            #    established TCP socket with cached prepared enqueue_task before pause,
            #    and so Probe 2 cleanly separates connection discard from reuse without
            #    idle-ping interference.
            probe_cfg = build_app_config(
                db_url=tier2_env.producer_proxy_db_url,
                session_db_url=tier2_env.producer_proxy_db_url,
                pool_pre_ping=False,
                pool_size=1,
                max_overflow=0,
                pool_timeout_seconds=bounds.probe_pool_timeout_s,
            )
            probe_app = Horsies(probe_cfg)
            probe_echo = probe_app.task(name='fault_echo')(_l26_probe_echo_fn)
            probe_schema = await probe_app.install_schema_async()
            if not is_ok(probe_schema):
                raise _PreFaultSetupError(f'probe_app install_schema_async failed: {probe_schema}')
            # Send and complete one warmup task on the single pooled connection to establish
            # the TCP socket and cache the prepared enqueue_task statement before pause.
            warmup_send = await probe_echo.send_async(label=f'l26_warmup_{run_id[-6:]}')
            if not is_ok(warmup_send):
                raise _PreFaultSetupError(f'probe_app warmup send failed: {warmup_send}')
            warmup_handle = warmup_send.ok_value
            expected_task_ids.append(str(warmup_handle.task_id))
            _, warmup_detail = await wait_task_handle_detail(
                app,
                warmup_handle,
                timeout_s=PRE_FAILOVER_TASK_TIMEOUT_S,
            )
            if warmup_detail.task_row.status != 'COMPLETED':
                raise _PreFaultSetupError(
                    f'probe_app warmup task did not complete: status={warmup_detail.task_row.status!r}',
                )

            # 6. Confirm standby WAL flush matches primary right before freezing pg-primary.
            pre_standby_flushed_to_primary = await asyncio.to_thread(
                _wait_standby_flushed_to_primary,
                tier2_env.primary_direct_db_url,
            )
            if not pre_standby_flushed_to_primary:
                raise _PreFaultSetupError('Standby flush_lsn did not catch up to primary before pause')
        except (_PreFaultSetupError, *_OPERATIONAL_ERRORS) as exc:
            setup_error = f'{type(exc).__name__}: {exc}'

        if setup_error is None:
            tier2_env.mark_fault_injected(
                f'L26 docker pause pg-primary (TCP alive; worker_outage={bounds.target_worker_outage_s:g}s, '
                f'probe_timeout={bounds.probe_pool_timeout_s}s)',
            )
            try:
                assert probe_app is not None and probe_echo is not None
                assert pre_completed_handle is not None and pre_keyed_handle is not None
                assert pre_wf_handle is not None and inflight_wf_handle is not None

                # Freeze pg-primary (TCP stays alive on worker-pg, reaper-pg, producer-pg!).
                t_pause_mono = time.monotonic()
                await asyncio.to_thread(tier2_env.docker.pause, 'pg-primary')
                paused_state = await asyncio.to_thread(tier2_env.docker.inspect, 'pg-primary')
                primary_paused_proven = paused_state.paused and paused_state.restart_count == 0

                # Drop pg-repl only so pg-standby cleanly leaves streaming before promotion;
                # leave ALL client proxies ENABLED pointing at the frozen pg-primary!
                await asyncio.to_thread(tier2_env.toxiproxy.set_enabled, REPL_PROXY_NAME, False)

                # Release held-end tasks and workflow step_b so worker writes onto live frozen TCP.
                for gate in held_gates.values():
                    tier2_env.write_gate(run_id, gate)
                tier2_env.write_gate(run_id, inflight_wf_gate)
                gates_written_s = round(time.monotonic() - t_pause_mono, 3)
                held_ends_due_s = derive_l26_held_ends_due_s(bounds, gates_written_s=gates_written_s)

                # Launch Probe 1 (statement on warm frozen socket -> deadline + E) followed
                # immediately by Probe 2 (pre-repoint discard proof on the exact same handle
                # with pool_pre_ping=False -> reconnect times out near P) while producer-pg
                # STILL points at paused pg-primary.
                probe_safety_s = bounds.stmt_max_elapsed_s + PROBE_SAFETY_EXTRA_S

                async def _run_single_probe(label: str) -> _FrozenProbeOutcome:
                    t0 = time.monotonic()
                    send_task = asyncio.create_task(probe_echo.send_async(label=label))
                    try:
                        res = await asyncio.wait_for(send_task, timeout=probe_safety_s)
                    except TimeoutError:
                        send_task.cancel()
                        await asyncio.gather(send_task, return_exceptions=True)
                        return _FrozenProbeOutcome(
                            elapsed_s=round(time.monotonic() - t0, 3),
                            timed_out=True,
                            succeeded=False,
                            failed_retryable=False,
                            outcome_kind=None,
                            cause_class='TimeoutError',
                        )
                    elapsed = round(time.monotonic() - t0, 3)
                    match res:
                        case Ok(ok_value=handle):
                            expected_task_ids.append(str(handle.task_id))
                            return _FrozenProbeOutcome(
                                elapsed_s=elapsed,
                                timed_out=False,
                                succeeded=True,
                                failed_retryable=False,
                                outcome_kind=None,
                                cause_class=None,
                            )
                        case Err(err_value=send_err):
                            if isinstance(send_err, TaskSendEnqueueFailed):
                                cls = classify_l26_send_error(
                                    is_enqueue_failed=True,
                                    retryable=send_err.retryable,
                                    cause=send_err.cause,
                                )
                            else:
                                cls = classify_l26_send_error(
                                    is_enqueue_failed=False,
                                    retryable=False,
                                    cause=send_err,
                                )
                            return _FrozenProbeOutcome(
                                elapsed_s=elapsed,
                                timed_out=False,
                                succeeded=False,
                                failed_retryable=cls.retryable,
                                outcome_kind=cls.kind,
                                cause_class=cls.cause_class,
                            )

                async def _run_frozen_probes() -> tuple[_FrozenProbeOutcome, _FrozenProbeOutcome | None]:
                    first = await _run_single_probe(f'l26_frozen_{run_id[-6:]}')
                    if first.timed_out or first.succeeded:
                        return first, None
                    second = await _run_single_probe(f'l26_discard_{run_id[-6:]}')
                    return first, second

                probe_task = asyncio.create_task(_run_frozen_probes())

                # Promote pg-standby to timeline 2 while pg-primary stays paused.
                promoted_ok, new_tl = await asyncio.to_thread(
                    promote_standby,
                    tier2_env.standby_direct_db_url,
                    wait_seconds=STANDBY_PROMOTE_WAIT_S,
                )
                post_in_rec, post_standby_timeline = await asyncio.to_thread(
                    fetch_node_role_and_timeline,
                    tier2_env.standby_direct_db_url,
                )
                standby_promoted_new_timeline = (
                    promoted_ok
                    and not post_in_rec
                    and new_tl > pre_primary_timeline
                    and post_standby_timeline > pre_primary_timeline
                )
                tier2_env.active_direct_db_url = tier2_env.standby_direct_db_url

                # Hold worker/reaper proxies on frozen pg-primary for target_worker_outage_s while
                # reading the held ends of both containers (each serves the held runs' queue).
                # Every sample is taken before the repoint below.
                repoint_worker_at = t_pause_mono + bounds.target_worker_outage_s
                while True:
                    held_read = await asyncio.to_thread(
                        scrape_held_ends_sample,
                        worker_metrics_client,
                        reaper_metrics_client,
                        started_s=round(time.monotonic() - t_pause_mono, 3),
                    )
                    match held_read:
                        case L26HeldEndsSample():
                            held_end_samples.append(held_read)
                        case HeldEndsScrapeFailed():
                            held_end_scrape_failures += 1
                            last_held_end_scrape_failure = f'{held_read.endpoint}: {held_read.cause}'
                        case _ as unreachable:
                            assert_never(unreachable)
                    rem = repoint_worker_at - time.monotonic()
                    if rem <= ZERO_SECONDS_S:
                        break
                    await asyncio.sleep(min(OUTAGE_POLL_S, rem))

                # Repoint worker & reaper proxies to promoted pg-standby (leave producer-pg on
                # frozen pg-primary until both Probe 1 and Probe 2 finish cleanly).
                worker_repointed = await asyncio.to_thread(
                    tier2_env.repoint_proxies,
                    WORKER_AND_REAPER_PROXIES,
                    upstream=STANDBY_UPSTREAM,
                    enabled=True,
                )
                actual_worker_outage_s = round(time.monotonic() - t_pause_mono, 3)

                # Wait for Probe 1 and Probe 2 to complete on producer-pg before repointing it.
                probe1_out, probe2_out = await probe_task
                frozen_stmt_elapsed_s = probe1_out.elapsed_s
                frozen_stmt_timed_out = probe1_out.timed_out
                frozen_stmt_succeeded = probe1_out.succeeded
                frozen_stmt_failed_retryable = probe1_out.failed_retryable
                frozen_stmt_outcome_kind = probe1_out.outcome_kind
                frozen_stmt_cause_class = probe1_out.cause_class
                if probe2_out is not None:
                    discard_probe_elapsed_s = probe2_out.elapsed_s
                    discard_probe_timed_out = probe2_out.timed_out
                    discard_probe_succeeded = probe2_out.succeeded
                    discard_probe_failed_retryable = probe2_out.failed_retryable
                    discard_probe_outcome_kind = probe2_out.outcome_kind
                    discard_probe_cause_class = probe2_out.cause_class

                # Now repoint producer-pg to promoted pg-standby and send immediately on the
                # EXACT SAME single-connection probe_app handle (reaches new primary on timeline 2).
                prod_repointed = await asyncio.to_thread(
                    tier2_env.repoint_proxies,
                    PRODUCER_PROXIES,
                    upstream=STANDBY_UPSTREAM,
                    enabled=True,
                )
                proxies_repointed_verified = worker_repointed and prod_repointed

                # Verify worker & reaper regain liveness locks with strictly newer generations
                # before waiting on post-repoint task execution.
                regain_timeout_s = bounds.regain_bound_s + REGAIN_WAIT_EXTRA_S
                w_post = await tier2_env.wait_worker_liveness_held(
                    worker_id,
                    db_url=tier2_env.standby_direct_db_url,
                    min_generation=(pre_worker_generation or 0) + 1,
                    timeout_s=regain_timeout_s,
                )
                r_post = await tier2_env.wait_worker_liveness_held(
                    reaper_id,
                    db_url=tier2_env.standby_direct_db_url,
                    min_generation=(pre_reaper_generation or 0) + 1,
                    timeout_s=regain_timeout_s,
                )
                liveness_regain_elapsed_s = round(time.monotonic() - t_pause_mono, 3)
                post_worker_lock_held = w_post.lock_held
                post_reaper_lock_held = r_post.lock_held
                post_worker_generation = w_post.generation
                post_reaper_generation = r_post.generation

                post_send = await probe_echo.send_async(label=post_repoint_label)
                if is_ok(post_send):
                    post_repoint_same_handle_send_ok = True
                    post_handle = post_send.ok_value
                    expected_task_ids.append(str(post_handle.task_id))
                    post_read, post_detail = await wait_task_handle_detail(
                        app,
                        post_handle,
                        timeout_s=PRE_FAILOVER_TASK_TIMEOUT_S,
                    )
                    post_repoint_task_completed = post_detail.task_row.status == 'COMPLETED'
                    post_repoint_task_exact = (
                        isinstance(post_read, Ok)
                        and isinstance(post_read.ok_value, Succeeded)
                        and post_read.ok_value.value == post_repoint_label
                    )

                # Verify pre-failover durable commits survived on promoted standby.
                p_plain = await _read_task_detail_retry(app, pre_completed_handle.task_id)
                pre_completed_task_preserved = p_plain is not None and p_plain.task_row.status == 'COMPLETED'

                p_keyed = await _read_task_detail_retry(app, pre_keyed_handle.task_id)
                replay_keyed = await fault_echo.with_options(idempotency_key=pre_keyed_key).send_async(
                    label=pre_keyed_label,
                )
                pre_keyed_send_preserved = (
                    p_keyed is not None
                    and p_keyed.task_row.status == 'COMPLETED'
                    and is_ok(replay_keyed)
                    and str(replay_keyed.ok_value.task_id) == str(pre_keyed_handle.task_id)
                )
                tier2_env.register_keyed_send(pre_keyed_key, [str(pre_keyed_handle.task_id)])

                p_wf = await _read_wf_detail_retry(app, pre_wf_handle.workflow_id)
                pre_completed_workflow_preserved = (
                    p_wf is not None
                    and p_wf.run.status == 'COMPLETED'
                    and len(p_wf.nodes) == L26_WF_NODE_COUNT
                )

                # Verify held-end tasks and in-flight workflow complete once with exact results.
                terminal_wait_s = max(
                    TERMINAL_WAIT_MIN_S,
                    timing.check_interval_s + TERMINAL_WAIT_MARGIN_S,
                )
                for lbl, handle in held_handles.items():
                    h_read, h_detail = await wait_task_handle_detail(
                        app,
                        handle,
                        timeout_s=terminal_wait_s,
                    )
                    if h_detail.task_row.status == 'COMPLETED':
                        held_tasks_completed_count += 1
                    if (
                        isinstance(h_read, Ok)
                        and isinstance(h_read.ok_value, Succeeded)
                        and h_read.ok_value.value == f'{lbl}:H'
                    ):
                        held_tasks_exact_result_count += 1
                    if len(h_detail.attempts) == 1:
                        held_tasks_single_attempt_count += 1
                    if h_detail.attempts and attempt_recorded_by_kind(h_detail.attempts[0].phases) == 'worker':
                        held_tasks_worker_recorded_count += 1

                wf_read, wf_detail = await wait_workflow_handle_detail(
                    app,
                    inflight_wf_handle,
                    timeout_s=terminal_wait_s,
                )
                wf_summary = await summarize_inflight_workflow_outcome(
                    wf_read,
                    wf_detail,
                    expected_output=f'{inflight_wf_label}:B',
                    read_node_detail=lambda wid, idx: _read_workflow_node_detail_retry(
                        app,
                        wid,
                        idx,
                    ),
                )
                inflight_wf_completed = wf_summary.completed
                inflight_wf_completed_nodes = wf_summary.completed_nodes
                inflight_wf_duplicate_node_runs = wf_summary.duplicate_node_runs
                inflight_wf_output_exact = wf_summary.output_exact

                # Confirm pg-primary remained paused the entire time and workers had 0 restarts.
                primary_after = await asyncio.to_thread(tier2_env.docker.inspect, 'pg-primary')
                primary_remained_paused = primary_after.paused and primary_after.restart_count == 0
                w_after = await asyncio.to_thread(tier2_env.docker.inspect, 'worker')
                r_after = await asyncio.to_thread(tier2_env.docker.inspect, 'reaper')
                worker_stayed_running = w_after.running
                worker_restart_count = w_after.restart_count - worker_restart_base
                reaper_stayed_running = r_after.running
                reaper_restart_count = r_after.restart_count - reaper_restart_base
            except _OPERATIONAL_ERRORS as exc:
                post_fault_error = f'{type(exc).__name__}: {exc}'
    finally:
        if probe_task is not None and not probe_task.done():
            probe_task.cancel()
            await asyncio.gather(probe_task, return_exceptions=True)
        for gate in (*held_gates.values(), inflight_wf_gate):
            try:
                tier2_env.write_gate(run_id, gate)
            except OSError as exc:
                cleanup_errors.append(f'L26 gate {gate}: {type(exc).__name__}: {exc}')
        if probe_app is not None:
            try:
                await probe_app.get_broker().close_async()
            except CLEANUP_OPERATIONAL_ERRORS as exc:
                cleanup_errors.append(f'L26 close probe_app: {type(exc).__name__}: {exc}')
        for svc in ('worker', 'reaper'):
            try:
                await asyncio.to_thread(
                    tier2_env.stop_service_recorded,
                    svc,
                    running_expectation=ExitExpectation.CLEAN_STOP,
                    spontaneous_expectation=ExitExpectation.CLEAN_OR_FAIL_CLOSED,
                )
            except CLEANUP_OPERATIONAL_ERRORS as exc:
                cleanup_errors.append(f'L26 stop {svc}: {type(exc).__name__}: {exc}')
        # Always unpause & stop pg-primary cleanly so teardown never leaves a paused container.
        try:
            await asyncio.to_thread(tier2_env.docker.ensure_stopped, 'pg-primary')
        except CLEANUP_OPERATIONAL_ERRORS as exc:
            cleanup_errors.append(f'L26 unpause/stop pg-primary: {type(exc).__name__}: {exc}')
        if standby_promoted_new_timeline:
            try:
                leftovers = await asyncio.to_thread(tier2_env.wait_worker_backends_gone)
                if leftovers:
                    cleanup_errors.append(f'L26 leftover worker backends: {leftovers}')
            except CLEANUP_OPERATIONAL_ERRORS as exc:
                cleanup_errors.append(f'L26 leftover backend check: {type(exc).__name__}: {exc}')

    held_ends_during_pause: L26HeldEndsDuringPause = (
        L26HeldEndsGatesNotWritten()
        if held_ends_due_s is None
        else summarize_l26_held_ends_during_pause(
            held_end_samples,
            failed_scrapes=held_end_scrape_failures,
            due_s=held_ends_due_s,
            expected=L26_TOTAL_HELD_ENDS,
        )
    )
    held_ends_label = describe_l26_held_ends_during_pause(held_ends_during_pause)
    obs = L26FrozenPrimaryObservation(
        setup_failed=setup_error is not None,
        post_fault_error=post_fault_error,
        pre_sync_primary_ready=pre_sync_primary_ready,
        pre_standby_flushed_to_primary=pre_standby_flushed_to_primary,
        pre_worker_lock_held=pre_worker_lock_held,
        pre_reaper_lock_held=pre_reaper_lock_held,
        pre_worker_generation=pre_worker_generation,
        pre_reaper_generation=pre_reaper_generation,
        pre_completed_task_ok=pre_completed_task_ok,
        pre_keyed_send_ok=pre_keyed_send_ok,
        pre_completed_workflow_ok=pre_completed_workflow_ok,
        held_tasks_started_before_fault=held_tasks_started_before_fault,
        inflight_wf_started_before_fault=inflight_wf_started_before_fault,
        primary_paused_proven=primary_paused_proven,
        primary_remained_paused=primary_remained_paused,
        standby_promoted_new_timeline=standby_promoted_new_timeline,
        pre_primary_timeline=pre_primary_timeline,
        post_standby_timeline=post_standby_timeline,
        proxies_repointed_verified=proxies_repointed_verified,
        held_ends_during_pause=held_ends_during_pause,
        held_ends_reachable_below_tolerance=bounds.held_ends_reachable_below_tolerance,
        actual_worker_outage_s=actual_worker_outage_s,
        target_worker_outage_s=bounds.target_worker_outage_s,
        outage_lower_bound_s=bounds.outage_lower_bound_s,
        outage_upper_bound_s=bounds.outage_upper_bound_s,
        regain_bound_s=bounds.regain_bound_s,
        stmt_min_elapsed_s=bounds.stmt_min_elapsed_s,
        stmt_max_elapsed_s=bounds.stmt_max_elapsed_s,
        frozen_stmt_elapsed_s=frozen_stmt_elapsed_s,
        frozen_stmt_timed_out=frozen_stmt_timed_out,
        frozen_stmt_succeeded=frozen_stmt_succeeded,
        frozen_stmt_failed_retryable=frozen_stmt_failed_retryable,
        frozen_stmt_outcome_kind=frozen_stmt_outcome_kind,
        frozen_stmt_cause_class=frozen_stmt_cause_class,
        discard_probe_min_elapsed_s=bounds.discard_probe_min_elapsed_s,
        discard_probe_max_elapsed_s=bounds.discard_probe_max_elapsed_s,
        discard_probe_elapsed_s=discard_probe_elapsed_s,
        discard_probe_timed_out=discard_probe_timed_out,
        discard_probe_succeeded=discard_probe_succeeded,
        discard_probe_failed_retryable=discard_probe_failed_retryable,
        discard_probe_outcome_kind=discard_probe_outcome_kind,
        discard_probe_cause_class=discard_probe_cause_class,
        post_repoint_same_handle_send_ok=post_repoint_same_handle_send_ok,
        post_repoint_task_completed=post_repoint_task_completed,
        post_repoint_task_exact=post_repoint_task_exact,
        pre_completed_task_preserved=pre_completed_task_preserved,
        pre_keyed_send_preserved=pre_keyed_send_preserved,
        pre_completed_workflow_preserved=pre_completed_workflow_preserved,
        expected_held_tasks=L26_HELD_TASK_COUNT,
        held_tasks_completed_count=held_tasks_completed_count,
        held_tasks_exact_result_count=held_tasks_exact_result_count,
        held_tasks_single_attempt_count=held_tasks_single_attempt_count,
        held_tasks_worker_recorded_count=held_tasks_worker_recorded_count,
        inflight_wf_completed=inflight_wf_completed,
        inflight_wf_completed_nodes=inflight_wf_completed_nodes,
        inflight_wf_duplicate_node_runs=inflight_wf_duplicate_node_runs,
        inflight_wf_output_exact=inflight_wf_output_exact,
        worker_stayed_running=worker_stayed_running,
        worker_restart_count=worker_restart_count,
        reaper_stayed_running=reaper_stayed_running,
        reaper_restart_count=reaper_restart_count,
        post_worker_lock_held=post_worker_lock_held,
        post_reaper_lock_held=post_reaper_lock_held,
        post_worker_generation=post_worker_generation,
        post_reaper_generation=post_reaper_generation,
        liveness_regain_elapsed_s=liveness_regain_elapsed_s,
    )
    decision = decide_l26_frozen_primary_verdict(obs)

    duration_s = round(time.monotonic() - started, 2)
    precondition_label = (
        f'Linux Docker host (Docker socket); PostgreSQL 16 sync streaming '
        f'(fsync=on, synchronous_commit=on, synchronous_standby_names={REQUIRED_SYNC_STANDBY_NAMES!r}); '
        f'profile={timing.name} (worker_outage={bounds.target_worker_outage_s:g}s < T={bounds.outage_upper_bound_s:g}s, '
        f'RB={bounds.regain_bound_s:g}s, probe_timeout={bounds.probe_pool_timeout_s}s, '
        f'stmt_bound=[{bounds.stmt_min_elapsed_s:g},{bounds.stmt_max_elapsed_s:g}]s, '
        f'discard_bound=[{bounds.discard_probe_min_elapsed_s:g},{bounds.discard_probe_max_elapsed_s:g}]s, '
        f'held_ends_due=gates+{bounds.held_ends_due_after_gates_s:g}s, '
        f'held_ends_reachable={bounds.held_ends_reachable_below_tolerance})'
    )
    cleanup_suffix = f'; cleanup_errors={cleanup_errors}' if cleanup_errors else ''
    err_prefix = (
        f'SETUP_FAILED: {setup_error}'
        if setup_error is not None
        else (f'INCONCLUSIVE (post-fault error): {post_fault_error}' if post_fault_error is not None else None)
    )
    p1_kind_label = frozen_stmt_outcome_kind.value if frozen_stmt_outcome_kind is not None else 'none'
    p2_kind_label = discard_probe_outcome_kind.value if discard_probe_outcome_kind is not None else 'none'
    summary = (
        f'{err_prefix} [reason={decision.reason}]{cleanup_suffix}'
        if err_prefix is not None
        else (
            f'paused={primary_remained_paused} timeline={pre_primary_timeline}->{post_standby_timeline} '
            f'outage={actual_worker_outage_s}s(<T={bounds.outage_upper_bound_s:g}s) '
            f'frozen_stmt={frozen_stmt_elapsed_s}s(to={frozen_stmt_timed_out},outcome={p1_kind_label},'
            f'cause={frozen_stmt_cause_class},retry_err={frozen_stmt_failed_retryable},ok={frozen_stmt_succeeded}) '
            f'discard_probe={discard_probe_elapsed_s}s(to={discard_probe_timed_out},outcome={p2_kind_label},'
            f'cause={discard_probe_cause_class},retry_err={discard_probe_failed_retryable},ok={discard_probe_succeeded}) '
            f'same_handle_post=(send={post_repoint_same_handle_send_ok},done={post_repoint_task_completed},'
            f'exact={post_repoint_task_exact}) pre_ok=({pre_completed_task_preserved},'
            f'{pre_keyed_send_preserved},{pre_completed_workflow_preserved}) '
            f'held={held_tasks_completed_count}/{L26_HELD_TASK_COUNT} held_ends_in_pause={held_ends_label} '
            f'wf={inflight_wf_completed}({inflight_wf_completed_nodes}/{L26_WF_NODE_COUNT},'
            f'dup={inflight_wf_duplicate_node_runs}) '
            f'worker_gen={pre_worker_generation}->{post_worker_generation} '
            f'reaper_gen={pre_reaper_generation}->{post_reaper_generation} '
            f'regain={liveness_regain_elapsed_s}s [reason={decision.reason}]{cleanup_suffix}'
        )
    )
    rec = RowRecord(
        row='L26',
        fault=(
            f'docker pause pg-primary (TCP alive; worker_outage={bounds.target_worker_outage_s:g}s), '
            f'promote pg-standby while pg-primary stays paused until cleanup, then repoint proxies'
        ),
        invariant=(
            'Isolated single-connection producer probe on frozen old primary ends within deadline + E '
            'and discards dead connection before repoint (worker statements in flight at pause are not '
            'separated from proxy repoint on fast); same handle reaches promoted new primary; zero lost '
            'commits, held ends and workflow complete once (held during pause proven on default-bounds), '
            'worker & reaper regain within RB with 0 restarts'
        ),
        clients='Python',
        precondition=precondition_label,
        verdict=decision.verdict,
        calibrated=is_default_bounds,
        summary=summary,
        duration_s=duration_s,
        invariants_ok=True,
        fault_proof=decision.fault_proof,
        doc_limit_ref=decision.doc_limit_ref,
        metrics={
            'profile': timing.name,
            'clocks': L26_CLOCK_DOCUMENTATION,
            'setup_error': setup_error,
            'post_fault_error': post_fault_error,
            'probe_pool_timeout_s': bounds.probe_pool_timeout_s,
            'stmt_min_elapsed_s': bounds.stmt_min_elapsed_s,
            'stmt_max_elapsed_s': bounds.stmt_max_elapsed_s,
            'discard_probe_min_elapsed_s': bounds.discard_probe_min_elapsed_s,
            'discard_probe_max_elapsed_s': bounds.discard_probe_max_elapsed_s,
            'outage_lower_bound_s': bounds.outage_lower_bound_s,
            'outage_upper_bound_s': bounds.outage_upper_bound_s,
            'held_ends_reachable_below_tolerance': bounds.held_ends_reachable_below_tolerance,
            'frozen_stmt_elapsed_s': frozen_stmt_elapsed_s,
            'frozen_stmt_timed_out': frozen_stmt_timed_out,
            'frozen_stmt_succeeded': frozen_stmt_succeeded,
            'frozen_stmt_failed_retryable': frozen_stmt_failed_retryable,
            'frozen_stmt_outcome_kind': p1_kind_label,
            'frozen_stmt_cause_class': frozen_stmt_cause_class,
            'discard_probe_elapsed_s': discard_probe_elapsed_s,
            'discard_probe_timed_out': discard_probe_timed_out,
            'discard_probe_succeeded': discard_probe_succeeded,
            'discard_probe_failed_retryable': discard_probe_failed_retryable,
            'discard_probe_outcome_kind': p2_kind_label,
            'discard_probe_cause_class': discard_probe_cause_class,
            'post_repoint_same_handle_send_ok': post_repoint_same_handle_send_ok,
            'post_repoint_task_completed': post_repoint_task_completed,
            'post_repoint_task_exact': post_repoint_task_exact,
            'primary_paused_proven': primary_paused_proven,
            'primary_remained_paused': primary_remained_paused,
            'pre_primary_timeline': pre_primary_timeline,
            'post_standby_timeline': post_standby_timeline,
            'actual_worker_outage_s': actual_worker_outage_s,
            'gates_written_s': gates_written_s,
            'held_ends_due_s': held_ends_due_s,
            'held_ends_due_after_gates_s': bounds.held_ends_due_after_gates_s,
            'held_ends_sample_before_s': bounds.held_ends_sample_before_s,
            'held_ends_during_pause': held_ends_label,
            'held_end_samples': len(held_end_samples),
            'held_end_changes': _held_end_changes(held_end_samples),
            'held_end_scrape_failures': held_end_scrape_failures,
            'last_held_end_scrape_failure': last_held_end_scrape_failure,
            'pre_worker_generation': pre_worker_generation,
            'post_worker_generation': post_worker_generation,
            'pre_reaper_generation': pre_reaper_generation,
            'post_reaper_generation': post_reaper_generation,
            'liveness_regain_elapsed_s': liveness_regain_elapsed_s,
            'verdict_reason': decision.reason,
            'cleanup_errors': cleanup_errors,
        },
    )

    if primary_paused_proven and not standby_promoted_new_timeline:
        tier2_env.capture_logs('L26')
        rec.invariants_ok = False
        tier2_env.reporter.record(rec)
        if tier2_env.assert_all_green:
            pytest.fail(
                f'L26 aborted before standby promotion: '
                f'post_fault_error={post_fault_error!r}, cleanup_errors={cleanup_errors}',
            )
    else:
        await tier2_env.verify_and_record_many(
            (rec,),
            log_prefix='L26',
            expected_task_ids=expected_task_ids,
            expected_workflow_ids=expected_workflow_ids,
            final_exit_expectation=ExitExpectation.CLEAN_STOP,
        )
    if cleanup_errors:
        pytest.fail(f'L26 cleanup errors beside verdict {rec.verdict.value}: {cleanup_errors}')
