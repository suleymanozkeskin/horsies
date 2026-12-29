"""Tier 2 Fault Rows L24 and L25: synchronous PostgreSQL failover below tolerance and past regain bound.

Per-cell manifest rows produced by this module:
- ``L24-no-loss`` (``sync-replication-no-loss/short-failover``): pairs an async control
  (``synchronous_standby_names=''`` with profile-derived latency toxic ``D`` on ``pg-repl``,
  ``D = min(2500 ms, end_write_deadline_ms - 350 ms)`` — ``650 ms`` on ``fast``, ``2500 ms`` on
  ``default-bounds`` — losing all 4 commit kinds) against synchronous failover (same toxic ``D``,
  where every claimed commit kind — plain send, keyed send, task end, workflow advance —
  independently waits ``>= 0.8 * D`` for synchronous standby flush and is hit by a fenced
  ``SIGKILL`` strictly inside ``[0, D)`` of its own ack, with ``pg_stat_replication`` verified
  right before each ``SIGKILL``) and proves zero commit loss plus held ends & phase-2 stored once.
  The held ends are read during the outage as ``perennial_finalize_held_ends`` summed over the
  ``worker`` and ``reaper`` containers, which both serve the held runs' queue.
- ``L24-deadline-below-rtt`` (``sync-replication-no-loss/short-failover``): installs latency toxic
  ``D_above = end_write_deadline_ms + 2500 ms`` (``3500 ms`` on ``fast``, ``32500 ms`` on
  ``default-bounds``) strictly above the profile's end-write deadline so ``perennial_complete_tasks_fused``
  cancels ``SyncRepWaitForLSN`` at ``WorkDeadline`` and replays; proves the worker never emits
  ``AttemptRecordCompleted`` for an un-replicated end, keeps the end held across fenced primary
  ``SIGKILL`` before ``D_above`` elapses, and completes the task once after standby promotion with
  zero worker restarts.
- ``L24-regain`` (``liveness-after-failover/regain``): proves worker and reaper survive and
  regain strictly newer liveness generations within ``RB`` across an outage in ``(O + margin, T)``.
  On ``fast`` (``T=8s <= O=17s``), reports ``INCONCLUSIVE`` when healthy because ``T`` cannot
  separate from ``O``.
- ``L24-owner-gone`` (``owner-gone-rule/failover``): repoints ``reaper`` + producer first while
  keeping ``worker`` partitioned past ``check_interval + margin`` (and inside ``(O + margin, T)``
  on ``default-bounds``), proves ``public.perennial_unheld_worker_owners`` executed on the promoted
  standby (``delta >= 1`` from a verified zero baseline with zero prior clients), and confirms
  zero ``OWNER_GONE`` recovery and worker liveness regain with a newer generation.
- ``L25-no-loss`` (``sync-replication-no-loss/long-failover``): paired async control + profile-derived
  latency-``D`` sync commit probes (plain send, keyed send, task end, workflow advance) across a
  long failover past ``exit_upper_bound_s``.
- ``L25-past-bound`` (``liveness-after-failover/past-bound``): proves worker holding only ended
  bodies self-stops with exit ``5`` inside derived ``[exit_lower_bound_s, exit_upper_bound_s]``
  (from 0.9.0 ``self_stop_after`` and ``beat_interval``) and peer reaper declares it dead after
  ``death_span`` and recovers both tasks as ``FAILED`` / ``ATTEMPT_LOST_WITH_WORKER`` strictly
  after worker exit ``5`` and strictly after ``pg_promoted_epoch + death_span`` on the promoted
  standby's single PostgreSQL clock.
"""

from __future__ import annotations

import asyncio
import http.client
import json
import time
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final, Literal, assert_never
from uuid import UUID

import psycopg
import pytest

import perennial

from faults.tier1.app import instance
from faults.tier1.app.instance import (
    ATTEMPT_COMPLETED_EVENTS_FILE,
    EVENTS_DIR_NAME,
    app,
    fault_echo,
    fault_l21_regain_finalize,
    fault_l36_wf_step_shared_async,
)
from faults.tier1.harness.compat_api import (
    Failed,
    Ok,
    ReadResult,
    Succeeded,
    TaskError,
    TaskHandle,
    WorkflowHandle,
    is_ok,
    send_task,
)
from faults.tier1.harness.db import fetch_pg_clock_epoch
from faults.tier1.harness.docker_ctl import ContainerState
from faults.tier1.harness.invariants import ExitExpectation
from faults.tier1.harness.metrics import (
    WorkerMetricsClient,
    parse_held_ends,
    parse_prometheus_counter_sum,
    parse_task_run_duration_count,
)
from faults.tier1.harness.public_api import (
    MIN_WAIT_SLICE_MS,
    TERMINAL_TASK_STATUSES,
    TERMINAL_WORKFLOW_STATUSES,
    TRANSIENT_READ_RETRY_S,
    MonitoringReadError,
    MonitoringReadErrorKind,
    TaskDetail,
    WorkflowRunDetail,
    count_live_tasks,
    db_uuid_of,
    read_task_detail,
    read_workflow_detail,
    task_attempt_started_epoch,
    task_terminal_epoch,
    worker_db_id_of,
)
from faults.tier1.harness.report import RowRecord
from faults.tier1.harness.verdicts import (
    RecoveryEvidenceKind,
    attempt_recorded_by_kind,
    classify_recovery_evidence,
    parse_docker_rfc3339_epoch,
    parse_owner_gone_lock_free_epoch,
)
from faults.tier2.app import instance as tier2_instance
from faults.tier2.harness.held_ends import (
    HeldEndsWaitNotRun,
    HeldEndsWaitResult,
    describe_held_ends_during_outage,
    held_ends_wait_record,
    summarize_held_ends_during_outage,
    wait_held_ends_count,
)
from faults.tier2.harness.observations import wait_task_read_bounded as _harness_wait_task_read_bounded
from faults.tier2.harness.replication import (
    PUBLIC_SCHEMA_NAME,
    REQUIRED_SYNC_STANDBY_NAMES,
    SYNC_STANDBY_APP_NAME,
    fetch_app_backend_pids,
    fetch_node_role_and_timeline,
    fetch_schema_plpgsql_function_calls,
    fetch_sync_replication_snapshot,
    fetch_worker_liveness_rows,
    find_replica_status,
    has_sync_rep_waiter_matching,
    is_async_primary_ready,
    is_standby_flushed_past_lsn,
    is_synchronous_primary_ready,
    liveness_by_worker_id,
    promote_standby,
    set_primary_synchronous_standby_names,
    wait_async_standby_ready,
)
from faults.tier2.harness.verdicts import (
    L24_REAPER_PROBES_MINIMUM,
    L24_TOLERANCE_MARGIN_S,
    AsyncControlObservation,
    L24DeadlineBelowRttObservation,
    L24Observation,
    L25Observation,
    L25TerminalOrder,
    SyncCommitBurstObservation,
    SyncReplLatencyBounds,
    classify_l25_terminal_order,
    decide_l24_deadline_below_rtt_verdict,
    decide_l24_no_loss_verdict,
    decide_l24_owner_gone_verdict,
    decide_l24_regain_verdict,
    decide_l25_no_loss_verdict,
    decide_l25_past_bound_verdict,
    derive_l24_deadline_below_rtt_bounds,
    derive_l24_outage_window,
    derive_l25_outage_window,
    derive_sync_repl_latency_bounds,
    evaluate_l25_owner_gone_bounds,
    is_primary_fence_intact,
    is_task_completed_before_restore,
)
from faults.tier2.tests.conftest import (
    CLEANUP_OPERATIONAL_ERRORS,
    STANDBY_UPSTREAM,
    TIER2_WORKER_CLIENT_APP_NAMES,
    Tier2FaultEnv,
)

ALL_PROXIES: Final[tuple[str, ...]] = (
    'worker-pg',
    'producer-pg',
    'worker-session-pg',
    'pg-repl',
    'reaper-pg',
    'reaper-session-pg',
)
WORKER_PROXIES: Final[tuple[str, ...]] = ('worker-pg', 'worker-session-pg')
PRODUCER_PROXIES: Final[tuple[str, ...]] = ('producer-pg',)
REAPER_AND_PRODUCER_PROXIES: Final[tuple[str, ...]] = (
    'reaper-pg',
    'reaper-session-pg',
    'producer-pg',
)

REPL_PROXY_NAME: Final = 'pg-repl'
REPL_LATENCY_TOXIC_NAME: Final = 'tier2_repl_latency'
UNHELD_OWNERS_FUNC_NAME: Final = 'perennial_unheld_worker_owners'

PRIMARY_KILL_WAIT_S: Final = 15.0
STANDBY_PROMOTE_WAIT_S: Final = 30
MARKER_READY_TIMEOUT_S: Final = 45.0
MARKER_RETURNING_TIMEOUT_S: Final = 25.0
HELD_ENDS_WAIT_TIMEOUT_S: Final = 15.0
HELD_ENDS_POLL_S: Final = 0.05
METRICS_SCRAPE_TIMEOUT_S: Final = 1.0
RESULT_WAIT_SLICE_MAX_MS: Final = 5_000
PRE_FAILOVER_TASK_TIMEOUT_S: Final = 30.0
PRE_FAILOVER_WORKFLOW_TIMEOUT_S: Final = 45.0
WORKFLOW_RESULT_WAIT_MS: Final = 10_000
FOLLOWUP_HEALTHCHECK_TIMEOUT_S: Final = 30.0
POST_SWITCH_READ_TIMEOUT_S: Final = 15.0
POST_PROMOTE_BURST_DRAIN_TIMEOUT_S: Final = 20.0
BURST_COMMIT_TIMEOUT_S: Final = 45.0
BURST_POLL_S: Final = 0.02
TERMINAL_WAIT_MIN_S: Final = 60.0
TERMINAL_WAIT_MARGIN_S: Final = 30.0
WORKFLOW_POLL_S: Final = 0.25
WORKFLOW_WAIT_TIMEOUT_S: Final = 90.0
HOLD_TIMEOUT_MIN_S: Final = 90.0
HOLD_TIMEOUT_MARGIN_S: Final = 45.0
ZERO_SECONDS_S: Final = 0.0

L24_HELD_TASK_COUNT: Final = 2
L24_TOTAL_HELD_ENDS: Final = L24_HELD_TASK_COUNT + 1  # +1 for inflight workflow step_a
L24_DIAMOND_NODE_COUNT: Final = 4
L24_BURST_WF_NODE_COUNT: Final = 2
L24_OUTAGE_POLL_S: Final = 0.2
L24_REGAIN_WAIT_EXTRA_S: Final = 15.0
L24_REAPER_PROBE_STATS_POLL_S: Final = 0.5

L25_HELD_TASK_COUNT: Final = 2
L25_TASK_NAME: Final = 'fault_l21_regain_finalize'
L25_EXIT_POLL_S: Final = 0.25
L25_RECOVERY_EXTRA_S: Final = 25.0

FINALIZE_RETRIES_METRIC: Final = 'perennial_end_path_retries_total'
FINALIZE_RESEND_CAUSE: Final = 'send_failed'
COMPLETE_TASKS_QUERY_SUBSTRING: Final = 'COMMIT'
DEADLINE_BELOW_RTT_SYNCREP_WAIT_TIMEOUT_S: Final = 15.0
DEADLINE_BELOW_RTT_ACK_POLL_TIMEOUT_S: Final = 15.0
DEADLINE_BELOW_RTT_TERMINAL_WAIT_MIN_S: Final = 60.0

_OPERATIONAL_ERRORS: Final[tuple[type[BaseException], ...]] = (
    MonitoringReadError,
    TimeoutError,
    psycopg.Error,
    OSError,
    http.client.HTTPException,
    RuntimeError,
    json.JSONDecodeError,
)
_METRICS_SCRAPE_ERRORS: Final[tuple[type[BaseException], ...]] = (
    OSError,
    http.client.HTTPException,
    TimeoutError,
    ValueError,
)
_STATS_PROBE_ERRORS: Final[tuple[type[BaseException], ...]] = (
    psycopg.Error,
    OSError,
    TimeoutError,
)

CLOCK_DOCUMENTATION: Final[dict[str, tuple[str, ...]]] = {
    'runner_monotonic': (
        'actual_outage_s',
        'actual_worker_outage_s',
        'liveness_regain_elapsed_s',
        'time_to_worker_exit_s',
        'reaper_probe_window_s',
        'elapsed_syncrep_to_kill_s',
        'sync_burst.*_ack_wait_s',
        'sync_burst.*_before_kill_s',
        'async_control.*_ack_wait_s',
        'held_end_changes[].started_s',
    ),
    'postgres_server_clock': (
        'pg_promoted_epoch',
        'pg_pre_restore_epoch',
        'pg_last_alive_epoch',
        'pg_worker_exit_epoch',
        'task.started_at',
        'task.terminal_at',
        'owner_gone.liveness_lock_free_since',
    ),
}


class _PreFaultSetupError(RuntimeError):
    """Raised when Tier 2 setup fails before fault injection."""


@dataclass(slots=True)
class _BurstStagedHandles:
    """Pre-staged tasks/workflow and burst-committed handles for the latency-D commit burst."""

    sync_end_handle: TaskHandle
    sync_end_tid: str
    sync_end_gate: str
    sync_wf_handle: WorkflowHandle
    sync_wf_uuid: UUID
    sync_wf_id: str
    sync_wf_gate: str
    burst_plain_handle: TaskHandle | None = None
    burst_plain_tid: str = ''
    burst_plain_label: str = ''
    burst_keyed_handle: TaskHandle | None = None
    burst_keyed_tid: str = ''
    burst_keyed_key: str = ''
    burst_keyed_label: str = ''


@dataclass(frozen=True, slots=True)
class _BurstAckTimestamps:
    """Monotonic ack durations and ack instants for the 4 commit kinds in the async control."""

    plain_wait_s: float
    keyed_wait_s: float
    end_wait_s: float
    wf_wait_s: float
    plain_ack_mono: float
    keyed_ack_mono: float
    end_ack_mono: float
    wf_ack_mono: float


@dataclass(frozen=True, slots=True)
class _WfAdvanceStaged:
    """Pre-staged 2-node shared-async workflow (step_a completed, step_b gated) for wf_advance proof."""

    sync_wf_handle: WorkflowHandle
    sync_wf_uuid: UUID
    sync_wf_id: str
    sync_wf_gate: str


@dataclass(frozen=True, slots=True)
class _SingleKindSyncProbeOutcome:
    """Independent latency-D sync commit + fenced SIGKILL + promotion proof for one commit kind."""

    kind: Literal['plain_send', 'keyed_send', 'task_end']
    error: str | None
    repl_latency_toxic_verified: bool
    ack_wait_s: float | None
    before_kill_s: float | None
    pre_kill_sync_ready: bool
    pre_kill_standby_flushed_to_primary: bool
    primary_killed_fenced: bool
    standby_promoted_new_timeline: bool
    survived: bool


@dataclass(frozen=True, slots=True)
class _PreFailoverSyncProbes:
    """Per-kind sync-kill proofs for plain_send, keyed_send, and task_end before main failover."""

    plain_send: _SingleKindSyncProbeOutcome
    keyed_send: _SingleKindSyncProbeOutcome
    task_end: _SingleKindSyncProbeOutcome


def _extract_error_code_str(err: TaskError[Any]) -> str:
    code = err.code
    return str(code.value) if hasattr(code, 'value') else str(code)


def _scrape_held_and_ended_bodies(
    client: WorkerMetricsClient,
    *,
    task_name: str,
) -> tuple[bool, int, int]:
    try:
        text = client.get_metrics_text()
        return True, parse_held_ends(text), parse_task_run_duration_count(text, task_name=task_name)
    except _METRICS_SCRAPE_ERRORS:
        return False, 0, 0


def _scrape_phase1_finalize_retries_and_held(client: WorkerMetricsClient) -> tuple[bool, int, int]:
    """Read ``perennial_end_path_retries_total{cause="send_failed"}`` and ``perennial_end_path_held_ends``."""
    try:
        text = client.get_metrics_text()
        retries = int(
            round(
                parse_prometheus_counter_sum(
                    text,
                    FINALIZE_RETRIES_METRIC,
                    labels={'cause': FINALIZE_RESEND_CAUSE},
                ),
            ),
        )
        return True, retries, parse_held_ends(text)
    except _METRICS_SCRAPE_ERRORS:
        return False, 0, 0


def _read_unheld_owners_calls_safe(db_url: str) -> tuple[bool, int, str | None]:
    """Read ``perennial.perennial_workers`` scan count (0.9.0 ``owner_gone.rs`` ``READ_LIVE_WORKERS``)."""
    try:
        with psycopg.connect(db_url, autocommit=True, connect_timeout=5) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT COALESCE(seq_scan, 0) + COALESCE(idx_scan, 0) "
                    "FROM pg_stat_user_tables "
                    "WHERE schemaname = 'perennial' AND relname = 'perennial_workers'",
                )
                row = cur.fetchone()
        if row is None:
            return False, 0, 'perennial.perennial_workers not found in pg_stat_user_tables'
        return True, int(row[0]), None
    except _STATS_PROBE_ERRORS as exc:
        return False, 0, f'{type(exc).__name__}: {exc}'


async def _wait_held_ends_and_bodies(
    client: WorkerMetricsClient,
    *,
    task_name: str,
    expected: int,
    timeout_s: float,
) -> tuple[bool, int, int]:
    deadline = time.monotonic() + timeout_s
    scraped_any = False
    max_held = 0
    max_ended = 0
    while True:
        ok, held, ended = await asyncio.to_thread(
            _scrape_held_and_ended_bodies,
            client,
            task_name=task_name,
        )
        if ok:
            scraped_any = True
            max_held = max(max_held, held)
            max_ended = max(max_ended, ended)
            if held >= expected and ended >= expected:
                return True, held, ended
        if time.monotonic() >= deadline:
            return scraped_any, max_held, max_ended
        await asyncio.sleep(HELD_ENDS_POLL_S)


async def _read_task_detail_retry(
    task_id: UUID,
    *,
    timeout_s: float = POST_SWITCH_READ_TIMEOUT_S,
) -> TaskDetail | None:
    """Retry transient ``MonitoringReadError(DATABASE_OPERATION_FAILED)`` while pool cycles after proxy switch."""
    deadline = time.monotonic() + timeout_s
    while True:
        try:
            return await read_task_detail(instance.app, task_id)
        except MonitoringReadError as exc:
            if (
                exc.kind is not MonitoringReadErrorKind.DATABASE_OPERATION_FAILED
                or time.monotonic() >= deadline
            ):
                raise
            await asyncio.sleep(TRANSIENT_READ_RETRY_S)


async def _read_workflow_detail_retry(
    workflow_id: UUID,
    *,
    timeout_s: float = POST_SWITCH_READ_TIMEOUT_S,
) -> WorkflowRunDetail | None:
    """Retry transient ``MonitoringReadError(DATABASE_OPERATION_FAILED)`` while pool cycles after proxy switch."""
    deadline = time.monotonic() + timeout_s
    while True:
        try:
            return await read_workflow_detail(instance.app, workflow_id)
        except MonitoringReadError as exc:
            if (
                exc.kind is not MonitoringReadErrorKind.DATABASE_OPERATION_FAILED
                or time.monotonic() >= deadline
            ):
                raise
            await asyncio.sleep(TRANSIENT_READ_RETRY_S)


async def _wait_task_read_bounded(
    handle: TaskHandle,
    *,
    timeout_s: float,
) -> tuple[ReadResult[Any, TaskError[Any]] | None, TaskDetail | None, bool]:
    """Wait boundedly via public ``TaskHandle.get_async`` and ``read_task_detail``."""
    outcome = await _harness_wait_task_read_bounded(
        instance.app,
        handle,
        timeout_s=timeout_s,
        read_retry_timeout_s=POST_SWITCH_READ_TIMEOUT_S,
        slice_max_ms=RESULT_WAIT_SLICE_MAX_MS,
        min_slice_ms=MIN_WAIT_SLICE_MS,
        retry_sleep_s=TRANSIENT_READ_RETRY_S,
    )
    return outcome.read, outcome.detail, outcome.timed_out


def _build_tier2_diamond_input(
    *,
    run_id: str,
    wf_label: str,
    step_a_gate: str,
    hold_timeout_s: float,
) -> tier2_instance.L24DiamondInput:
    return tier2_instance.L24DiamondInput(
        run_id=run_id,
        wf_label=wf_label,
        step_a_gate=step_a_gate,
        hold_timeout_s=hold_timeout_s,
    )


def _attempt_completed_event_seen(tier2_env: Tier2FaultEnv, task_id: str) -> bool:
    """Return True iff the worker has emitted ``AttemptRecordCompleted`` for ``task_id`` after PG commit ack."""
    events_path = tier2_env.shared_dir / EVENTS_DIR_NAME / ATTEMPT_COMPLETED_EVENTS_FILE
    if not events_path.is_file():
        return False
    try:
        text = events_path.read_text(encoding='utf-8')
    except OSError:
        return False
    for line in text.splitlines():
        if not line:
            continue
        try:
            payload = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(payload, dict) and payload.get('task_id') == task_id:
            return True
    return False


def _build_tier2_burst_input(
    *,
    run_id: str,
    wf_label: str,
    step_b_gate: str,
    hold_timeout_s: float,
) -> tier2_instance.L26PairInput:
    """2-node shared-async workflow input (step_a completes in setup -> step_b gated)."""
    return tier2_instance.L26PairInput(
        run_id=run_id,
        wf_label=wf_label,
        step_b_gate=step_b_gate,
        hold_timeout_s=hold_timeout_s,
    )


async def _read_node_task_detail(node_run_id: str | None) -> TaskDetail | None:
    """Read per-node attempt history through public ``read_task_detail``."""
    if node_run_id is None:
        return None
    return await _read_task_detail_retry(UUID(node_run_id))


async def _wait_workflow_terminal(
    workflow_id: UUID,
    *,
    timeout_s: float = WORKFLOW_WAIT_TIMEOUT_S,
) -> WorkflowRunDetail | None:
    deadline = time.monotonic() + timeout_s
    last_detail: WorkflowRunDetail | None = None
    while time.monotonic() < deadline:
        detail = await _read_workflow_detail_retry(workflow_id)
        last_detail = detail
        if detail is not None and detail.run.status in TERMINAL_WORKFLOW_STATUSES:
            return detail
        await asyncio.sleep(WORKFLOW_POLL_S)
    return last_detail


async def _install_repl_latency_proven(
    tier2_env: Tier2FaultEnv,
    *,
    latency_ms: int,
) -> bool:
    """Install downstream latency toxic of ``latency_ms`` (jitter=0) on ``pg-repl`` and verify read-back."""
    await asyncio.to_thread(tier2_env.toxiproxy.clear_toxics, REPL_PROXY_NAME)
    await asyncio.to_thread(
        tier2_env.toxiproxy.add_toxic,
        REPL_PROXY_NAME,
        name=REPL_LATENCY_TOXIC_NAME,
        toxic_type='latency',
        stream='downstream',
        attributes={'latency': latency_ms, 'jitter': 0},
    )
    proxy = await asyncio.to_thread(tier2_env.toxiproxy.get_proxy, REPL_PROXY_NAME)
    toxics = proxy.get('toxics', [])
    if not isinstance(toxics, list):
        return False
    return any(
        isinstance(t, dict)
        and t.get('name') == REPL_LATENCY_TOXIC_NAME
        and t.get('type') == 'latency'
        and t.get('stream') == 'downstream'
        and isinstance(t.get('attributes'), dict)
        and t['attributes'].get('latency') == latency_ms
        and t['attributes'].get('jitter') == 0
        for t in toxics
    )


async def _stage_burst_workload(
    tier2_env: Tier2FaultEnv,
    *,
    run_id: str,
    prefix: str,
    hold_timeout_s: float,
    expected_task_ids: list[str] | None = None,
    expected_workflow_ids: list[str] | None = None,
) -> _BurstStagedHandles:
    """Stage gated shared-async ``sync_end_task`` and 2-node ``sync_wf`` ready to commit on gate release."""
    end_label = f'{prefix}_end_{run_id[-6:]}'
    end_gate = f'{prefix}_end_go'
    sent_end = await send_task(
        fault_l36_wf_step_shared_async,
        run_id=run_id,
        wf_label=end_label,
        step='END',
        gate_name=end_gate,
        sleep_ms=0,
        hold_timeout_s=hold_timeout_s,
    )
    if not is_ok(sent_end):
        raise _PreFaultSetupError(f'{prefix} burst sync_end send failed: {sent_end}')
    end_handle = sent_end.ok_value
    end_tid = str(end_handle.task_id)
    if expected_task_ids is not None:
        expected_task_ids.append(end_tid)

    wf_label = f'{prefix}_wf_{run_id[-6:]}'
    wf_gate = f'{prefix}_wf_go'
    wf_res = await tier2_instance.app.start(
        tier2_instance.fault_l26_pair,
        _build_tier2_burst_input(
            run_id=run_id,
            wf_label=wf_label,
            step_b_gate=wf_gate,
            hold_timeout_s=hold_timeout_s,
        ),
    )
    if not isinstance(wf_res, perennial.Started):
        raise _PreFaultSetupError(f'{prefix} burst sync_wf start failed: {wf_res}')
    wf_handle = WorkflowHandle(wf_res.run)
    wf_id = str(wf_handle.workflow_id)
    wf_uuid = UUID(wf_id)
    if expected_workflow_ids is not None:
        expected_workflow_ids.append(wf_id)

    await tier2_env.wait_marker_async(
        run_id,
        f'{end_label}_END_ready.json',
        timeout_s=MARKER_READY_TIMEOUT_S,
    )
    await tier2_env.wait_marker_async(
        run_id,
        f'{wf_label}_B_ready.json',
        timeout_s=MARKER_READY_TIMEOUT_S,
    )
    staged_wf = await read_workflow_detail(instance.app, wf_uuid)
    if (
        staged_wf is None
        or staged_wf.run.status != 'ACTIVE'
        or len(staged_wf.nodes) < L24_BURST_WF_NODE_COUNT
        or staged_wf.nodes[0].node_status != 'COMPLETED'
    ):
        raise _PreFaultSetupError(f'{prefix} burst sync_wf ({wf_id}) not staged at step_b: {staged_wf}')
    return _BurstStagedHandles(
        sync_end_handle=end_handle,
        sync_end_tid=end_tid,
        sync_end_gate=end_gate,
        sync_wf_handle=wf_handle,
        sync_wf_uuid=wf_uuid,
        sync_wf_id=wf_id,
        sync_wf_gate=wf_gate,
    )


async def _execute_commit_burst(
    tier2_env: Tier2FaultEnv,
    *,
    run_id: str,
    prefix: str,
    staged: _BurstStagedHandles,
    wait_for_sync_flush: bool,
    expected_task_ids: list[str] | None = None,
    register_keyed: bool = False,
) -> _BurstAckTimestamps:
    """Commit all 4 claimed kinds sequentially while ``pg-repl`` latency toxic D is active.

    Running sequentially avoids PostgreSQL ``PreCommit_Notify`` lock contention between kinds so
    each individual wait measures that commit kind's own synchronous replication wait, and every
    commit waits for its writer's true commit acknowledgement (after ``SyncRepWaitForLSN``, not
    merely primary visibility after ``ProcArrayEndTransaction``).
    """
    plain_label = f'{prefix}_burst_plain:{run_id}'
    keyed_key = f'{prefix}_burst_key_{run_id}'
    keyed_label = f'{prefix}_burst_keyed:{run_id}'
    staged.burst_plain_label = plain_label
    staged.burst_keyed_key = keyed_key
    staged.burst_keyed_label = keyed_label

    async def _do_plain_send() -> tuple[float, float]:
        t0 = time.monotonic()
        res = await send_task(fault_echo, label=plain_label)
        t_ack = time.monotonic()
        if not is_ok(res):
            raise RuntimeError(f'{prefix} burst plain_send failed: {res}')
        staged.burst_plain_handle = res.ok_value
        staged.burst_plain_tid = str(res.ok_value.task_id)
        if expected_task_ids is not None:
            expected_task_ids.append(staged.burst_plain_tid)
        return round(t_ack - t0, 3), t_ack

    async def _do_keyed_send() -> tuple[float, float]:
        t0 = time.monotonic()
        res = await app.send_keyed(
            fault_echo,
            {'label': keyed_label},
            key=perennial.Once(keyed_key, keep=timedelta(hours=1)),
        )
        t_ack = time.monotonic()
        if not isinstance(res, perennial.Sent):
            raise RuntimeError(f'{prefix} burst keyed_send failed: {res}')
        staged.burst_keyed_handle = TaskHandle(res.run)
        staged.burst_keyed_tid = str(staged.burst_keyed_handle.task_id)
        if expected_task_ids is not None:
            expected_task_ids.append(staged.burst_keyed_tid)
        if register_keyed:
            async def _replay_probe() -> str:
                rep = await app.send_keyed(
                    fault_echo,
                    {'label': keyed_label},
                    key=perennial.Once(keyed_key, keep=timedelta(hours=1)),
                )
                if not isinstance(rep, perennial.AlreadySent):
                    raise RuntimeError(f'Keyed burst replay probe failed for {keyed_key!r}: {rep}')
                return db_uuid_of(rep.run)

            tier2_env.register_keyed_send(
                keyed_key,
                [staged.burst_keyed_tid],
                replay_probe=_replay_probe,
            )
        return round(t_ack - t0, 3), t_ack

    async def _do_task_end() -> tuple[float, float]:
        t0 = time.monotonic()
        tier2_env.write_gate(run_id, staged.sync_end_gate)
        deadline = t0 + BURST_COMMIT_TIMEOUT_S
        while time.monotonic() < deadline:
            if _attempt_completed_event_seen(tier2_env, staged.sync_end_tid):
                t_ack = time.monotonic()
                return round(t_ack - t0, 3), t_ack
            await asyncio.sleep(BURST_POLL_S)
        raise TimeoutError(
            f'{prefix} burst sync_end_task ({staged.sync_end_tid}) did not emit AttemptRecordCompleted '
            f'within {BURST_COMMIT_TIMEOUT_S}s',
        )

    async def _do_wf_advance() -> tuple[float, float]:
        t0 = time.monotonic()
        tier2_env.write_gate(run_id, staged.sync_wf_gate)
        deadline = t0 + BURST_COMMIT_TIMEOUT_S
        wf_commit_lsn: str | None = None
        while time.monotonic() < deadline:
            if wf_commit_lsn is None:
                detail = await read_workflow_detail(instance.app, staged.sync_wf_uuid)
                if detail is not None and detail.run.status == 'COMPLETED':
                    if not wait_for_sync_flush:
                        t_ack = time.monotonic()
                        return round(t_ack - t0, 3), t_ack
                    snap = await asyncio.to_thread(
                        fetch_sync_replication_snapshot,
                        tier2_env.primary_direct_db_url,
                    )
                    wf_commit_lsn = snap.current_wal_flush_lsn
                    if is_standby_flushed_past_lsn(
                        snap,
                        min_lsn=wf_commit_lsn,
                        standby_app_name=SYNC_STANDBY_APP_NAME,
                    ):
                        t_ack = time.monotonic()
                        return round(t_ack - t0, 3), t_ack
            else:
                snap = await asyncio.to_thread(
                    fetch_sync_replication_snapshot,
                    tier2_env.primary_direct_db_url,
                )
                if is_standby_flushed_past_lsn(
                    snap,
                    min_lsn=wf_commit_lsn,
                    standby_app_name=SYNC_STANDBY_APP_NAME,
                ):
                    t_ack = time.monotonic()
                    return round(t_ack - t0, 3), t_ack
            await asyncio.sleep(BURST_POLL_S)
        raise TimeoutError(
            f'{prefix} burst sync_wf ({staged.sync_wf_id}) did not commit workflow COMPLETED within '
            f'{BURST_COMMIT_TIMEOUT_S}s',
        )

    if wait_for_sync_flush:
        plain_wait_s, plain_ack_mono = await _do_plain_send()
        keyed_wait_s, keyed_ack_mono = await _do_keyed_send()
        end_wait_s, end_ack_mono = await _do_task_end()
        wf_wait_s, wf_ack_mono = await _do_wf_advance()
    else:
        (
            (plain_wait_s, plain_ack_mono),
            (keyed_wait_s, keyed_ack_mono),
            (end_wait_s, end_ack_mono),
            (wf_wait_s, wf_ack_mono),
        ) = await asyncio.gather(
            _do_plain_send(),
            _do_keyed_send(),
            _do_task_end(),
            _do_wf_advance(),
        )
    return _BurstAckTimestamps(
        plain_wait_s=plain_wait_s,
        keyed_wait_s=keyed_wait_s,
        end_wait_s=end_wait_s,
        wf_wait_s=wf_wait_s,
        plain_ack_mono=plain_ack_mono,
        keyed_ack_mono=keyed_ack_mono,
        end_ack_mono=end_ack_mono,
        wf_ack_mono=wf_ack_mono,
    )


async def _kill_and_fence_primary(tier2_env: Tier2FaultEnv) -> tuple[bool, ContainerState | None]:
    """Send ``SIGKILL`` to ``pg-primary`` and return ``(exited_fenced, exit_state)``."""
    await asyncio.to_thread(
        tier2_env.docker.kill,
        'pg-primary',
        signal_name='SIGKILL',
        allow_not_running=False,
    )
    exited = await asyncio.to_thread(
        tier2_env.docker.wait_exit,
        'pg-primary',
        timeout_s=PRIMARY_KILL_WAIT_S,
    )
    return (exited is not None and not exited.running), exited


async def _disable_proxies(
    tier2_env: Tier2FaultEnv,
    proxy_names: tuple[str, ...],
) -> bool:
    for name in proxy_names:
        await asyncio.to_thread(tier2_env.toxiproxy.set_enabled, name, False)
    states: list[bool] = []
    for name in proxy_names:
        proxy = await asyncio.to_thread(tier2_env.toxiproxy.get_proxy, name)
        states.append(not bool(proxy.get('enabled', True)))
    return all(states)


async def _verify_keyed_send_replay(
    *,
    key: str,
    label: str,
    expected_task_id: str,
) -> tuple[bool, str | None]:
    """Repeat a keyed send against the promoted standby and verify it replays ``expected_task_id``."""
    replayed = await app.send_keyed(
        fault_echo,
        {'label': label},
        key=perennial.Once(key, keep=timedelta(hours=1)),
    )
    if not isinstance(replayed, perennial.AlreadySent):
        return False, None
    replayed_id = db_uuid_of(replayed.run)
    return replayed_id == expected_task_id, replayed_id


async def _run_pre_failover_committed_echo(
    tier2_env: Tier2FaultEnv,
    *,
    label: str,
    idempotency_key: str | None,
    expected_task_ids: list[str],
) -> tuple[TaskHandle, str]:
    """Send and complete one echo task before failover; return ``(handle, task_id)``."""
    if idempotency_key is not None:
        raw_sent = await app.send_keyed(
            fault_echo,
            {'label': label},
            key=perennial.Once(idempotency_key, keep=timedelta(hours=1)),
        )
        if not isinstance(raw_sent, perennial.Sent):
            raise _PreFaultSetupError(f'pre-failover keyed send {label!r} failed: {raw_sent}')
        handle = TaskHandle(raw_sent.run)
    else:
        sent = await send_task(fault_echo, label=label)
        if not is_ok(sent):
            raise _PreFaultSetupError(f'pre-failover send {label!r} failed: {sent}')
        handle = sent.ok_value
    tid = str(handle.task_id)
    expected_task_ids.append(tid)
    read, detail, timed_out = await _wait_task_read_bounded(
        handle,
        timeout_s=PRE_FAILOVER_TASK_TIMEOUT_S,
    )
    if (
        timed_out
        or detail is None
        or detail.task_row.status != 'COMPLETED'
        or not (isinstance(read, Ok) and isinstance(read.ok_value, Succeeded) and read.ok_value.value == label)
    ):
        raise _PreFaultSetupError(
            f'pre-failover task {label!r} ({tid}) did not complete cleanly: read={read}, detail={detail}',
        )
    if idempotency_key is not None:
        async def _replay_probe() -> str:
            res = await app.send_keyed(
                fault_echo,
                {'label': label},
                key=perennial.Once(idempotency_key, keep=timedelta(hours=1)),
            )
            if not isinstance(res, perennial.AlreadySent):
                raise RuntimeError(f'Keyed replay probe failed for {idempotency_key!r}: {res}')
            return db_uuid_of(res.run)

        tier2_env.register_keyed_send(idempotency_key, [tid], replay_probe=_replay_probe)
    return handle, tid


async def _run_async_replication_control(
    tier2_env: Tier2FaultEnv,
    *,
    run_id: str,
    hold_timeout_s: float,
    repl_bounds: SyncReplLatencyBounds,
) -> AsyncControlObservation:
    """Paired async control (``synchronous_standby_names=''``, same profile-derived latency toxic D).

    Proves that under asynchronous replication with the identical latency toxic D and identical
    commit-then-SIGKILL sequence, all 4 commit kinds return fast (``< max_async_ack_wait_s``) and
    are lost on the promoted standby — separating sync replication from a caught-up async standby.
    """
    control_error: str | None = None
    async_primary_verified = False
    repl_latency_toxic_verified = False
    plain_wait_s: float | None = None
    keyed_wait_s: float | None = None
    end_wait_s: float | None = None
    wf_wait_s: float | None = None
    all_commits_within_d_of_kill = False
    primary_killed_fenced = False
    standby_promoted_new_timeline = False
    lost_plain_send = False
    lost_keyed_send = False
    lost_task_end = False
    lost_wf_advance = False
    staged: _BurstStagedHandles | None = None

    try:
        await asyncio.to_thread(
            set_primary_synchronous_standby_names,
            tier2_env.primary_direct_db_url,
            value='',
        )
        async_snap = await asyncio.to_thread(
            wait_async_standby_ready,
            tier2_env.primary_direct_db_url,
            standby_app_name=SYNC_STANDBY_APP_NAME,
        )
        async_primary_verified = is_async_primary_ready(
            async_snap,
            standby_app_name=SYNC_STANDBY_APP_NAME,
        )
        pre_tl = async_snap.timeline_id

        await tier2_env.start_worker_ready()
        staged = await _stage_burst_workload(
            tier2_env,
            run_id=run_id,
            prefix='async_ctrl',
            hold_timeout_s=hold_timeout_s,
        )
        repl_latency_toxic_verified = await _install_repl_latency_proven(
            tier2_env,
            latency_ms=repl_bounds.repl_latency_ms,
        )
        acks = await _execute_commit_burst(
            tier2_env,
            run_id=run_id,
            prefix='async_ctrl',
            staged=staged,
            wait_for_sync_flush=False,
        )
        plain_wait_s = acks.plain_wait_s
        keyed_wait_s = acks.keyed_wait_s
        end_wait_s = acks.end_wait_s
        wf_wait_s = acks.wf_wait_s

        # Disable all proxies while pg-primary is still reachable (~15 ms) so no racing
        # client reconnect wedges Toxiproxy proxy.stop() in net.Dial to a dead container IP,
        # then immediately SIGKILL pg-primary strictly inside [0, D).
        await _disable_proxies(tier2_env, ALL_PROXIES)
        t_kill_mono = time.monotonic()
        primary_killed_fenced, _ = await _kill_and_fence_primary(tier2_env)
        all_commits_within_d_of_kill = all(
            0.0 <= (t_kill_mono - ack_t) < repl_bounds.repl_latency_s
            for ack_t in (
                acks.plain_ack_mono,
                acks.keyed_ack_mono,
                acks.end_ack_mono,
                acks.wf_ack_mono,
            )
        )

        promoted_ok, new_tl = await asyncio.to_thread(
            promote_standby,
            tier2_env.standby_direct_db_url,
            wait_seconds=STANDBY_PROMOTE_WAIT_S,
        )
        post_in_rec, post_tl = await asyncio.to_thread(
            fetch_node_role_and_timeline,
            tier2_env.standby_direct_db_url,
        )
        standby_promoted_new_timeline = promoted_ok and not post_in_rec and new_tl > pre_tl and post_tl > pre_tl

        prod_repointed = await asyncio.to_thread(
            tier2_env.repoint_proxies,
            PRODUCER_PROXIES,
            upstream=STANDBY_UPSTREAM,
            enabled=True,
        )
        if not prod_repointed:
            raise RuntimeError('Async control producer-pg repoint read-back failed')

        assert staged.burst_plain_handle is not None and staged.burst_keyed_handle is not None
        plain_after = await _read_task_detail_retry(staged.burst_plain_handle.task_id)
        keyed_after = await _read_task_detail_retry(staged.burst_keyed_handle.task_id)
        end_after = await _read_task_detail_retry(staged.sync_end_handle.task_id)
        wf_after = await _read_workflow_detail_retry(staged.sync_wf_uuid)

        lost_plain_send = plain_after is None
        lost_keyed_send = keyed_after is None
        lost_task_end = end_after is None or end_after.task_row.status != 'COMPLETED'
        lost_wf_advance = wf_after is None or wf_after.run.status != 'COMPLETED'
    except (_PreFaultSetupError, *_OPERATIONAL_ERRORS) as exc:
        control_error = f'{type(exc).__name__}: {exc}'
    finally:
        if not primary_killed_fenced:
            try:
                await asyncio.to_thread(tier2_env.toxiproxy.clear_toxics, REPL_PROXY_NAME)
            except CLEANUP_OPERATIONAL_ERRORS:
                pass
        if staged is not None:
            for gate in (staged.sync_end_gate, staged.sync_wf_gate):
                try:
                    tier2_env.write_gate(run_id, gate)
                except OSError:
                    pass
        try:
            await asyncio.to_thread(tier2_env.docker.ensure_stopped, 'worker')
        except CLEANUP_OPERATIONAL_ERRORS:
            pass

    return AsyncControlObservation(
        control_executed=True,
        control_error=control_error,
        async_primary_verified=async_primary_verified,
        repl_latency_toxic_verified=repl_latency_toxic_verified,
        max_async_ack_wait_s=repl_bounds.max_async_ack_wait_s,
        plain_send_ack_wait_s=plain_wait_s,
        keyed_send_ack_wait_s=keyed_wait_s,
        task_end_ack_wait_s=end_wait_s,
        wf_advance_ack_wait_s=wf_wait_s,
        all_commits_within_d_of_kill=all_commits_within_d_of_kill,
        primary_killed_fenced=primary_killed_fenced,
        standby_promoted_new_timeline=standby_promoted_new_timeline,
        lost_plain_send=lost_plain_send,
        lost_keyed_send=lost_keyed_send,
        lost_task_end=lost_task_end,
        lost_wf_advance=lost_wf_advance,
    )


async def _stage_wf_advance_workload(
    tier2_env: Tier2FaultEnv,
    *,
    run_id: str,
    prefix: str,
    hold_timeout_s: float,
    expected_workflow_ids: list[str] | None = None,
) -> _WfAdvanceStaged:
    """Stage the 2-node shared-async workflow (step_a completed, step_b gated) for ``wf_advance`` proof."""
    wf_label = f'{prefix}_wf_{run_id[-6:]}'
    wf_gate = f'{prefix}_wf_go'
    wf_res = await tier2_instance.app.start(
        tier2_instance.fault_l26_pair,
        _build_tier2_burst_input(
            run_id=run_id,
            wf_label=wf_label,
            step_b_gate=wf_gate,
            hold_timeout_s=hold_timeout_s,
        ),
    )
    if not isinstance(wf_res, perennial.Started):
        raise _PreFaultSetupError(f'{prefix} burst sync_wf start failed: {wf_res}')
    wf_handle = WorkflowHandle(wf_res.run)
    wf_id = str(wf_handle.workflow_id)
    wf_uuid = UUID(wf_id)
    if expected_workflow_ids is not None:
        expected_workflow_ids.append(wf_id)

    await tier2_env.wait_marker_async(
        run_id,
        f'{wf_label}_B_ready.json',
        timeout_s=MARKER_READY_TIMEOUT_S,
    )
    staged_wf = await read_workflow_detail(instance.app, wf_uuid)
    if (
        staged_wf is None
        or staged_wf.run.status != 'ACTIVE'
        or len(staged_wf.nodes) < L24_BURST_WF_NODE_COUNT
        or staged_wf.nodes[0].node_status != 'COMPLETED'
    ):
        raise _PreFaultSetupError(f'{prefix} burst sync_wf ({wf_id}) not staged at step_b: {staged_wf}')
    return _WfAdvanceStaged(
        sync_wf_handle=wf_handle,
        sync_wf_uuid=wf_uuid,
        sync_wf_id=wf_id,
        sync_wf_gate=wf_gate,
    )


async def _execute_wf_advance_sync_commit(
    tier2_env: Tier2FaultEnv,
    *,
    run_id: str,
    prefix: str,
    staged: _WfAdvanceStaged,
) -> tuple[float, float]:
    """Release ``step_b`` under latency-D sync replication and wait for standby flush of its commit LSN."""
    t0 = time.monotonic()
    tier2_env.write_gate(run_id, staged.sync_wf_gate)
    deadline = t0 + BURST_COMMIT_TIMEOUT_S
    wf_commit_lsn: str | None = None
    while time.monotonic() < deadline:
        if wf_commit_lsn is None:
            detail = await read_workflow_detail(instance.app, staged.sync_wf_uuid)
            if detail is not None and detail.run.status == 'COMPLETED':
                snap = await asyncio.to_thread(
                    fetch_sync_replication_snapshot,
                    tier2_env.primary_direct_db_url,
                )
                wf_commit_lsn = snap.current_wal_flush_lsn
                if is_standby_flushed_past_lsn(
                    snap,
                    min_lsn=wf_commit_lsn,
                    standby_app_name=SYNC_STANDBY_APP_NAME,
                ):
                    t_ack = time.monotonic()
                    return round(t_ack - t0, 3), t_ack
        else:
            snap = await asyncio.to_thread(
                fetch_sync_replication_snapshot,
                tier2_env.primary_direct_db_url,
            )
            if is_standby_flushed_past_lsn(
                snap,
                min_lsn=wf_commit_lsn,
                standby_app_name=SYNC_STANDBY_APP_NAME,
            ):
                t_ack = time.monotonic()
                return round(t_ack - t0, 3), t_ack
        await asyncio.sleep(BURST_POLL_S)
    raise TimeoutError(
        f'{prefix} burst sync_wf ({staged.sync_wf_id}) did not commit workflow COMPLETED within '
        f'{BURST_COMMIT_TIMEOUT_S}s',
    )


async def _verify_wf_advance_survived(
    staged: _WfAdvanceStaged,
    *,
    wait_timeout_s: float,
) -> bool:
    """Verify the latency-D ``wf_advance`` commit survived on the promoted synchronous standby."""
    wf_detail = await _wait_workflow_terminal(staged.sync_wf_uuid, timeout_s=wait_timeout_s)
    wf_survived = (
        wf_detail is not None
        and wf_detail.run.status == 'COMPLETED'
        and len(wf_detail.nodes) == L24_BURST_WF_NODE_COUNT
        and all(n.node_status == 'COMPLETED' for n in wf_detail.nodes)
    )
    if wf_survived and wf_detail is not None:
        for wf_node in wf_detail.nodes:
            nd = await _read_node_task_detail(wf_node.run_id)
            if nd is None or len(nd.attempts) != 1:
                return False
    return wf_survived


async def _run_single_kind_sync_probe(
    tier2_env: Tier2FaultEnv,
    *,
    run_id: str,
    prefix: str,
    kind: Literal['plain_send', 'keyed_send', 'task_end'],
    hold_timeout_s: float,
    repl_bounds: SyncReplLatencyBounds,
) -> _SingleKindSyncProbeOutcome:
    """Prove one commit kind waits >= D under sync replication and survives a fenced SIGKILL inside [0, D).

    Because every Perennial write kind invokes ``pg_notify`` inside its committing transaction,
    PostgreSQL's ``PreCommit_Notify`` holds ``LockSharedObject(DatabaseRelationId, 0, AccessExclusiveLock)``
    across ``SyncRepWaitForLSN`` and strictly serializes concurrent notifying commits by ``D`` each.
    Giving each kind its own latency-``D`` commit followed immediately by fenced ``SIGKILL`` proves
    ``0 <= before_kill_s < D`` independently for every claimed kind.
    """
    error: str | None = None
    repl_latency_toxic_verified = False
    ack_wait_s: float | None = None
    before_kill_s: float | None = None
    pre_kill_sync_ready = False
    pre_kill_standby_flushed_to_primary = False
    primary_killed_fenced = False
    standby_promoted_new_timeline = False
    survived = False
    end_gate: str | None = None

    try:
        pre_snap = await asyncio.to_thread(
            fetch_sync_replication_snapshot,
            tier2_env.primary_direct_db_url,
        )
        if not is_synchronous_primary_ready(
            pre_snap,
            standby_app_name=SYNC_STANDBY_APP_NAME,
            expected_sync_standby_names=REQUIRED_SYNC_STANDBY_NAMES,
        ):
            raise _PreFaultSetupError(f'{prefix} {kind} probe sync primary not ready: {pre_snap}')
        pre_tl = pre_snap.timeline_id

        # Warm the runner's broker pool on the freshly reset primary before installing latency D.
        await _read_task_detail_retry(UUID(int=0))

        handle: TaskHandle | None = None
        expected_label = f'{prefix}_{kind}:{run_id}'
        keyed_key = f'{prefix}_{kind}_key_{run_id}'

        if kind == 'task_end':
            await tier2_env.start_worker_ready()
            end_label = f'{prefix}_end_{run_id[-6:]}'
            end_gate = f'{prefix}_end_go'
            sent_end = await send_task(
                fault_l36_wf_step_shared_async,
                run_id=run_id,
                wf_label=end_label,
                step='END',
                gate_name=end_gate,
                sleep_ms=0,
                hold_timeout_s=hold_timeout_s,
            )
            if not is_ok(sent_end):
                raise _PreFaultSetupError(f'{prefix} {kind} probe stage send failed: {sent_end}')
            handle = sent_end.ok_value
            await tier2_env.wait_marker_async(
                run_id,
                f'{end_label}_END_ready.json',
                timeout_s=MARKER_READY_TIMEOUT_S,
            )

        pre_commit_snap = await asyncio.to_thread(
            fetch_sync_replication_snapshot,
            tier2_env.primary_direct_db_url,
        )
        repl_latency_toxic_verified = await _install_repl_latency_proven(
            tier2_env,
            latency_ms=repl_bounds.repl_latency_ms,
        )

        t0 = time.monotonic()
        if kind == 'plain_send':
            res = await send_task(fault_echo, label=expected_label)
            t_ack = time.monotonic()
            if not is_ok(res):
                raise RuntimeError(f'{prefix} plain_send probe failed: {res}')
            handle = res.ok_value
            ack_wait_s = round(t_ack - t0, 3)
        elif kind == 'keyed_send':
            res = await app.send_keyed(
                fault_echo,
                {'label': expected_label},
                key=perennial.Once(keyed_key, keep=timedelta(hours=1)),
            )
            t_ack = time.monotonic()
            if not isinstance(res, perennial.Sent):
                raise RuntimeError(f'{prefix} keyed_send probe failed: {res}')
            handle = TaskHandle(res.run)
            ack_wait_s = round(t_ack - t0, 3)
        elif kind == 'task_end':
            assert handle is not None and end_gate is not None
            end_tid = str(handle.task_id)
            tier2_env.write_gate(run_id, end_gate)
            deadline = t0 + BURST_COMMIT_TIMEOUT_S
            t_ack = 0.0
            while time.monotonic() < deadline:
                if _attempt_completed_event_seen(tier2_env, end_tid):
                    t_ack = time.monotonic()
                    break
                await asyncio.sleep(BURST_POLL_S)
            if t_ack <= 0.0:
                raise TimeoutError(
                    f'{prefix} task_end probe ({end_tid}) did not emit AttemptRecordCompleted '
                    f'within {BURST_COMMIT_TIMEOUT_S}s',
                )
            ack_wait_s = round(t_ack - t0, 3)
        else:
            assert_never(kind)

        pre_kill_snap = await asyncio.to_thread(
            fetch_sync_replication_snapshot,
            tier2_env.primary_direct_db_url,
        )
        pre_kill_sync_ready = is_synchronous_primary_ready(
            pre_kill_snap,
            standby_app_name=SYNC_STANDBY_APP_NAME,
            expected_sync_standby_names=REQUIRED_SYNC_STANDBY_NAMES,
        )
        pre_kill_standby_flushed_to_primary = is_standby_flushed_past_lsn(
            pre_kill_snap,
            min_lsn=pre_commit_snap.current_wal_flush_lsn,
            standby_app_name=SYNC_STANDBY_APP_NAME,
        )

        await _disable_proxies(tier2_env, ALL_PROXIES)
        t_kill_mono = time.monotonic()
        primary_killed_fenced, _ = await _kill_and_fence_primary(tier2_env)
        before_kill_s = round(t_kill_mono - t_ack, 3)

        promoted_ok, new_tl = await asyncio.to_thread(
            promote_standby,
            tier2_env.standby_direct_db_url,
            wait_seconds=STANDBY_PROMOTE_WAIT_S,
        )
        post_in_rec, post_tl = await asyncio.to_thread(
            fetch_node_role_and_timeline,
            tier2_env.standby_direct_db_url,
        )
        standby_promoted_new_timeline = (
            promoted_ok and not post_in_rec and new_tl > pre_tl and post_tl > pre_tl
        )
        tier2_env.active_direct_db_url = tier2_env.standby_direct_db_url

        assert handle is not None
        if kind in ('plain_send', 'keyed_send'):
            repointed = await asyncio.to_thread(
                tier2_env.repoint_proxies,
                PRODUCER_PROXIES + WORKER_PROXIES,
                upstream=STANDBY_UPSTREAM,
                enabled=True,
            )
            if not repointed:
                raise RuntimeError(f'{prefix} {kind} probe proxy repoint failed')
            present_before_worker = await _read_task_detail_retry(handle.task_id)
            if present_before_worker is None:
                survived = False
            else:
                await tier2_env.start_worker_ready()
                read, detail, timed_out = await _wait_task_read_bounded(
                    handle,
                    timeout_s=PRE_FAILOVER_TASK_TIMEOUT_S,
                )
                base_ok = (
                    not timed_out
                    and detail is not None
                    and detail.task_row.status == 'COMPLETED'
                    and len(detail.attempts) == 1
                    and isinstance(read, Ok)
                    and isinstance(read.ok_value, Succeeded)
                    and read.ok_value.value == expected_label
                )
                if kind == 'keyed_send':
                    replay_ok, _ = await _verify_keyed_send_replay(
                        key=keyed_key,
                        label=expected_label,
                        expected_task_id=str(handle.task_id),
                    )
                    survived = base_ok and replay_ok
                else:
                    survived = base_ok
        else:
            repointed = await asyncio.to_thread(
                tier2_env.repoint_proxies,
                PRODUCER_PROXIES,
                upstream=STANDBY_UPSTREAM,
                enabled=True,
            )
            if not repointed:
                raise RuntimeError(f'{prefix} task_end probe producer-pg repoint failed')
            end_detail = await _read_task_detail_retry(handle.task_id)
            survived = (
                end_detail is not None
                and end_detail.task_row.status == 'COMPLETED'
                and len(end_detail.attempts) == 1
            )
    except (_PreFaultSetupError, *_OPERATIONAL_ERRORS) as exc:
        error = f'{type(exc).__name__}: {exc}'
    finally:
        if not primary_killed_fenced:
            try:
                await asyncio.to_thread(tier2_env.toxiproxy.clear_toxics, REPL_PROXY_NAME)
            except CLEANUP_OPERATIONAL_ERRORS:
                pass
        if end_gate is not None:
            try:
                tier2_env.write_gate(run_id, end_gate)
            except OSError:
                pass
        try:
            await asyncio.to_thread(tier2_env.docker.ensure_stopped, 'worker')
        except CLEANUP_OPERATIONAL_ERRORS:
            pass

    return _SingleKindSyncProbeOutcome(
        kind=kind,
        error=error,
        repl_latency_toxic_verified=repl_latency_toxic_verified,
        ack_wait_s=ack_wait_s,
        before_kill_s=before_kill_s,
        pre_kill_sync_ready=pre_kill_sync_ready,
        pre_kill_standby_flushed_to_primary=pre_kill_standby_flushed_to_primary,
        primary_killed_fenced=primary_killed_fenced,
        standby_promoted_new_timeline=standby_promoted_new_timeline,
        survived=survived,
    )


async def _run_pre_failover_sync_kind_probes(
    tier2_env: Tier2FaultEnv,
    *,
    run_id: str,
    prefix: str,
    hold_timeout_s: float,
    repl_bounds: SyncReplLatencyBounds,
) -> _PreFailoverSyncProbes:
    """Run independent per-kind latency-D sync-kill proofs for plain_send, keyed_send, and task_end."""
    plain_probe = await _run_single_kind_sync_probe(
        tier2_env,
        run_id=f'{run_id}_plain',
        prefix=f'{prefix}_plain',
        kind='plain_send',
        hold_timeout_s=hold_timeout_s,
        repl_bounds=repl_bounds,
    )
    tier2_env.reset_fault_state()
    await tier2_env.reset_replication_cluster()

    keyed_probe = await _run_single_kind_sync_probe(
        tier2_env,
        run_id=f'{run_id}_keyed',
        prefix=f'{prefix}_keyed',
        kind='keyed_send',
        hold_timeout_s=hold_timeout_s,
        repl_bounds=repl_bounds,
    )
    tier2_env.reset_fault_state()
    await tier2_env.reset_replication_cluster()

    end_probe = await _run_single_kind_sync_probe(
        tier2_env,
        run_id=f'{run_id}_end',
        prefix=f'{prefix}_end',
        kind='task_end',
        hold_timeout_s=hold_timeout_s,
        repl_bounds=repl_bounds,
    )
    tier2_env.reset_fault_state()
    await tier2_env.reset_replication_cluster()

    return _PreFailoverSyncProbes(
        plain_send=plain_probe,
        keyed_send=keyed_probe,
        task_end=end_probe,
    )


# --------------------------------------------------------------------------- #
# L24: Synchronous failover shorter than declared tolerance (3 per-cell rows)
# --------------------------------------------------------------------------- #


@pytest.mark.fault_row('L24-no-loss')
@pytest.mark.fault_row('L24-regain')
@pytest.mark.fault_row('L24-owner-gone')
@pytest.mark.asyncio(loop_scope='session')
async def test_l24_sync_failover_below_tolerance(tier2_env: Tier2FaultEnv) -> None:
    """L24 per-cell rows: ``L24-no-loss``, ``L24-regain``, ``L24-owner-gone``."""
    started = time.monotonic()
    timing = tier2_env.timing
    is_default_bounds = timing.name == 'default-bounds'
    window = derive_l24_outage_window(timing)
    repl_bounds = derive_sync_repl_latency_bounds(timing)
    hold_timeout_s = max(HOLD_TIMEOUT_MIN_S, window.nominal_outage_s + HOLD_TIMEOUT_MARGIN_S)

    run_id = tier2_env.new_run_id('l24')
    case_id = 'l24_short_failover'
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

    # 0. Paired async control on fresh timeline-1 cluster, then independent per-kind sync-kill
    #    probes (plain_send, keyed_send, task_end), leaving a fresh sync cluster for main failover.
    async_ctrl = await _run_async_replication_control(
        tier2_env,
        run_id=f'{run_id}_async',
        hold_timeout_s=hold_timeout_s,
        repl_bounds=repl_bounds,
    )
    tier2_env.reset_fault_state()
    await tier2_env.reset_replication_cluster()

    sync_probes = await _run_pre_failover_sync_kind_probes(
        tier2_env,
        run_id=f'{run_id}_sync',
        prefix='l24',
        hold_timeout_s=hold_timeout_s,
        repl_bounds=repl_bounds,
    )

    setup_error: str | None = None
    post_fault_error: str | None = None

    pre_sync_primary_ready = False
    pre_primary_timeline = 0
    pre_standby_in_recovery = False
    worker_id = ''
    reaper_id = ''
    pre_worker_lock_held = False
    pre_reaper_lock_held = False
    pre_worker_generation: int | None = None
    pre_reaper_generation: int | None = None
    worker_restart_base = 0
    reaper_restart_base = 0

    pre_echo_handle: TaskHandle | None = None
    pre_echo_label = f'l24_pre_echo:{run_id}'
    pre_keyed_handle: TaskHandle | None = None
    pre_keyed_tid = ''
    pre_keyed_key = f'l24_key_{run_id}'
    pre_keyed_label = f'l24_pre_keyed:{run_id}'
    pre_wf_uuid: UUID | None = None
    pre_wf_id = ''
    pre_wf_label = f'l24_pre_{run_id[-6:]}'
    inflight_wf_uuid: UUID | None = None
    inflight_wf_id = ''
    inflight_wf_label = f'l24_live_{run_id[-6:]}'
    wf_staged: _WfAdvanceStaged | None = None

    pre_completed_task_ok = False
    pre_keyed_send_ok = False
    pre_completed_workflow_ok = False
    held_tasks_started_before_fault = False
    inflight_wf_step_a_started_before_fault = False
    held_handles: list[TaskHandle] = []
    expected_held_payloads: dict[str, str] = {}

    wf_repl_latency_toxic_verified = False
    wf_ack_wait_s: float | None = None
    wf_before_kill_s: float | None = None
    wf_pre_kill_sync_ready = False
    wf_pre_kill_standby_flushed_to_primary = False
    pre_kill_flush_lsn: str | None = None
    pre_kill_primary_flush_lsn: str | None = None
    burst_wf_survived = False

    primary_killed_fenced = False
    primary_kill_state: ContainerState | None = None
    primary_remained_fenced = False
    standby_promoted = False
    post_standby_in_recovery = True
    post_standby_timeline = 0
    proxies_disabled_during_outage = False
    reaper_proxies_repointed_verified = False
    worker_proxies_repointed_verified = False
    held_ends_wait: HeldEndsWaitResult | HeldEndsWaitNotRun = HeldEndsWaitNotRun()
    actual_outage_s: float | None = None
    pg_pre_restore_epoch: float | None = None

    reaper_probe_window_s: float | None = None
    reaper_unheld_owners_track_enabled = False
    reaper_unheld_owners_baseline_zero = False
    reaper_unheld_owners_baseline_clients_zero = False
    reaper_unheld_owners_calls_delta = 0
    reaper_unheld_owners_stats_error: str | None = None

    worker_stayed_running = False
    worker_restart_delta = 0
    reaper_stayed_running = False
    reaper_restart_delta = 0
    worker_regained_new_generation = False
    reaper_regained_new_generation = False
    post_worker_generation: int | None = None
    post_reaper_generation: int | None = None
    liveness_regain_elapsed_s: float | None = None

    pre_completed_task_preserved = False
    pre_keyed_send_preserved = False
    pre_completed_workflow_preserved = False
    held_tasks_completed_count = 0
    held_tasks_exact_result_count = 0
    held_tasks_single_attempt_count = 0
    held_tasks_worker_recorded_count = 0
    held_tasks_owner_gone_count = 0
    held_tasks_completed_before_restore_count = 0
    terminal_epochs_proven = True

    inflight_wf_completed = False
    inflight_wf_completed_nodes = 0
    inflight_wf_duplicate_node_runs = 0
    inflight_wf_join_output_exact = False
    followup_healthcheck_ok = False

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
            pre_sync_primary_ready = is_synchronous_primary_ready(
                primary_snap,
                standby_app_name=SYNC_STANDBY_APP_NAME,
            )
            pre_primary_timeline = primary_snap.timeline_id
            pre_standby_in_recovery = standby_in_rec
            if not pre_sync_primary_ready or not pre_standby_in_recovery:
                raise _PreFaultSetupError(
                    f'Sync replication not ready: primary={primary_snap}, standby_in_recovery={standby_in_rec}',
                )

            # 2. Start worker alone first, commit pre-failover echo + keyed send + completed workflow.
            worker_id = await tier2_env.start_worker_ready()
            worker_restart_base = (await asyncio.to_thread(tier2_env.docker.inspect, 'worker')).restart_count

            pre_echo_handle, _ = await _run_pre_failover_committed_echo(
                tier2_env,
                label=pre_echo_label,
                idempotency_key=None,
                expected_task_ids=expected_task_ids,
            )
            pre_completed_task_ok = True

            pre_keyed_handle, pre_keyed_tid = await _run_pre_failover_committed_echo(
                tier2_env,
                label=pre_keyed_label,
                idempotency_key=pre_keyed_key,
                expected_task_ids=expected_task_ids,
            )
            pre_keyed_send_ok = True

            pre_wf_res = await tier2_instance.app.start(
                tier2_instance.fault_l24_diamond,
                _build_tier2_diamond_input(
                    run_id=run_id,
                    wf_label=pre_wf_label,
                    step_a_gate='',
                    hold_timeout_s=hold_timeout_s,
                ),
            )
            if not isinstance(pre_wf_res, perennial.Started):
                raise _PreFaultSetupError(f'pre-failover workflow start failed: {pre_wf_res}')
            pre_wf_id = db_uuid_of(pre_wf_res.run)
            pre_wf_uuid = UUID(pre_wf_id)
            expected_workflow_ids.append(pre_wf_id)
            pre_wf_detail = await _wait_workflow_terminal(
                pre_wf_uuid,
                timeout_s=PRE_FAILOVER_WORKFLOW_TIMEOUT_S,
            )
            if pre_wf_detail is None or pre_wf_detail.run.status != 'COMPLETED':
                raise _PreFaultSetupError(
                    f'pre-failover workflow {pre_wf_id} did not complete: {pre_wf_detail}',
                )
            pre_completed_workflow_ok = True

            # 3. Enqueue 2 ISOLATED held-end tasks + gated diamond workflow + burst shared-async tasks.
            for idx in range(L24_HELD_TASK_COUNT):
                sent = await send_task(
                    fault_l21_regain_finalize,
                    run_id=run_id,
                    case_id=case_id,
                    item_idx=idx,
                    hold_timeout_s=hold_timeout_s,
                )
                if not is_ok(sent):
                    raise _PreFaultSetupError(f'held-end send[{idx}] failed: {sent}')
                handle = sent.ok_value
                held_handles.append(handle)
                tid = str(handle.task_id)
                expected_task_ids.append(tid)
                expected_held_payloads[tid] = f'l21_ok:{case_id}:{idx}'

            inflight_wf_res = await tier2_instance.app.start(
                tier2_instance.fault_l24_diamond,
                _build_tier2_diamond_input(
                    run_id=run_id,
                    wf_label=inflight_wf_label,
                    step_a_gate=f'{case_id}_wf_go',
                    hold_timeout_s=hold_timeout_s,
                ),
            )
            if not isinstance(inflight_wf_res, perennial.Started):
                raise _PreFaultSetupError(f'in-flight workflow start failed: {inflight_wf_res}')
            inflight_wf_id = db_uuid_of(inflight_wf_res.run)
            inflight_wf_uuid = UUID(inflight_wf_id)
            expected_workflow_ids.append(inflight_wf_id)

            for idx in range(L24_HELD_TASK_COUNT):
                await tier2_env.wait_marker_async(
                    run_id,
                    f'{case_id}_{idx:02d}_ready.json',
                    timeout_s=MARKER_READY_TIMEOUT_S,
                )
            step_a_marker = await tier2_env.wait_marker_async(
                run_id,
                f'{inflight_wf_label}_A_ready.json',
                timeout_s=MARKER_READY_TIMEOUT_S,
            )
            step_a_tid = UUID(str(step_a_marker['task_id']))

            wf_staged = await _stage_wf_advance_workload(
                tier2_env,
                run_id=run_id,
                prefix='l24',
                hold_timeout_s=hold_timeout_s,
                expected_workflow_ids=expected_workflow_ids,
            )

            # Prove all 3 held-end attempts started on primary before fault.
            pg_before_fault = await asyncio.to_thread(
                fetch_pg_clock_epoch,
                tier2_env.primary_direct_db_url,
            )
            held_starts: list[float] = []
            for handle in held_handles:
                detail = await read_task_detail(instance.app, handle.task_id)
                att_start = task_attempt_started_epoch(detail) if detail is not None else None
                if att_start is None:
                    raise _PreFaultSetupError(f'held task {handle.task_id} missing started_at')
                held_starts.append(att_start)
            step_a_detail = await read_task_detail(instance.app, step_a_tid)
            step_a_start = task_attempt_started_epoch(step_a_detail) if step_a_detail is not None else None
            if step_a_start is None:
                raise _PreFaultSetupError(f'workflow step_a {step_a_tid} missing started_at')
            held_tasks_started_before_fault = all(ep < pg_before_fault for ep in held_starts)
            inflight_wf_step_a_started_before_fault = step_a_start < pg_before_fault

            # 4. Start peer reaper (with zero PENDING tasks left) and record liveness generations.
            reaper_id = await tier2_env.start_reaper_ready()
            reaper_restart_base = (await asyncio.to_thread(tier2_env.docker.inspect, 'reaper')).restart_count

            liveness_before = liveness_by_worker_id(
                await asyncio.to_thread(fetch_worker_liveness_rows, tier2_env.primary_direct_db_url),
            )
            w_row = liveness_before.get(str(worker_db_id_of(worker_id)))
            r_row = liveness_before.get(str(worker_db_id_of(reaper_id)))
            if w_row is None or not w_row.lock_held or r_row is None or not r_row.lock_held:
                raise _PreFaultSetupError(
                    f'Missing pre-failover liveness locks: worker={w_row}, reaper={r_row}',
                )
            pre_worker_lock_held = w_row.lock_held
            pre_reaper_lock_held = r_row.lock_held
            pre_worker_generation = w_row.generation
            pre_reaper_generation = r_row.generation
        except (_PreFaultSetupError, *_OPERATIONAL_ERRORS) as exc:
            setup_error = f'{type(exc).__name__}: {exc}'

        if setup_error is None:
            # 5. Mark fault injected BEFORE installing latency toxic D / killing primary.
            tier2_env.mark_fault_injected(
                f'L24 sync failover (nominal={window.nominal_outage_s:g}s, '
                f'O={window.regain_overhead_s:g}s, T={window.outage_tolerance_s:g}s)',
            )
            try:
                assert wf_staged is not None
                pre_burst_snap = await asyncio.to_thread(
                    fetch_sync_replication_snapshot,
                    tier2_env.primary_direct_db_url,
                )
                wf_repl_latency_toxic_verified = await _install_repl_latency_proven(
                    tier2_env,
                    latency_ms=repl_bounds.repl_latency_ms,
                )
                wf_ack_wait_s, wf_ack_mono = await _execute_wf_advance_sync_commit(
                    tier2_env,
                    run_id=run_id,
                    prefix='l24',
                    staged=wf_staged,
                )

                # Read pg_stat_replication right before SIGKILL with exact standby name & flush LSN.
                pre_kill_snap = await asyncio.to_thread(
                    fetch_sync_replication_snapshot,
                    tier2_env.primary_direct_db_url,
                )
                wf_pre_kill_sync_ready = is_synchronous_primary_ready(
                    pre_kill_snap,
                    standby_app_name=SYNC_STANDBY_APP_NAME,
                    expected_sync_standby_names=REQUIRED_SYNC_STANDBY_NAMES,
                )
                wf_pre_kill_standby_flushed_to_primary = is_standby_flushed_past_lsn(
                    pre_kill_snap,
                    min_lsn=pre_burst_snap.current_wal_flush_lsn,
                    standby_app_name=SYNC_STANDBY_APP_NAME,
                )
                pre_kill_replica = find_replica_status(
                    pre_kill_snap,
                    standby_app_name=SYNC_STANDBY_APP_NAME,
                )
                pre_kill_flush_lsn = pre_kill_replica.flush_lsn if pre_kill_replica is not None else None
                pre_kill_primary_flush_lsn = pre_kill_snap.current_wal_flush_lsn

                # Disable all proxies while pg-primary is still reachable (~15 ms) so no racing
                # worker/reaper reconnect wedges Toxiproxy proxy.stop() in net.Dial to a dead IP,
                # then immediately SIGKILL primary strictly inside [0, D) of wf_advance ack.
                t_outage_start_mono = time.monotonic()
                proxies_disabled_during_outage = await _disable_proxies(tier2_env, ALL_PROXIES)
                t_kill_mono = time.monotonic()
                primary_killed_fenced, primary_kill_state = await _kill_and_fence_primary(tier2_env)
                wf_before_kill_s = round(t_kill_mono - wf_ack_mono, 3)

                # Release all 3 held-end bodies while DB is unreachable.
                tier2_env.write_gate(run_id, f'{case_id}_go')
                tier2_env.write_gate(run_id, f'{case_id}_wf_go')
                for idx in range(L24_HELD_TASK_COUNT):
                    await tier2_env.wait_marker_async(
                        run_id,
                        f'{case_id}_{idx:02d}_returning.json',
                        timeout_s=MARKER_RETURNING_TIMEOUT_S,
                    )
                await tier2_env.wait_marker_async(
                    run_id,
                    f'{inflight_wf_label}_A_returning.json',
                    timeout_s=MARKER_RETURNING_TIMEOUT_S,
                )
                held_ends_wait = await wait_held_ends_count(
                    worker_metrics_client,
                    reaper_metrics_client,
                    outage_start_mono=t_outage_start_mono,
                    expected=L24_TOTAL_HELD_ENDS,
                    timeout_s=HELD_ENDS_WAIT_TIMEOUT_S,
                    poll_s=HELD_ENDS_POLL_S,
                )

                # Promote synchronous standby without forcing CHECKPOINT.
                promoted_ok, new_tl = await asyncio.to_thread(
                    promote_standby,
                    tier2_env.standby_direct_db_url,
                    wait_seconds=STANDBY_PROMOTE_WAIT_S,
                )
                post_standby_in_recovery, post_standby_timeline = await asyncio.to_thread(
                    fetch_node_role_and_timeline,
                    tier2_env.standby_direct_db_url,
                )
                standby_promoted = (
                    promoted_ok
                    and not post_standby_in_recovery
                    and new_tl > pre_primary_timeline
                    and post_standby_timeline > pre_primary_timeline
                )
                tier2_env.active_direct_db_url = tier2_env.standby_direct_db_url

                # Verify zero worker/reaper clients and zero baseline calls on promoted standby
                # BEFORE repointing reaper + producer proxies first while keeping worker cut.
                pre_reaper_clients = await asyncio.to_thread(
                    fetch_app_backend_pids,
                    tier2_env.standby_direct_db_url,
                    app_names=TIER2_WORKER_CLIENT_APP_NAMES,
                )
                reaper_unheld_owners_baseline_clients_zero = len(pre_reaper_clients) == 0
                en_base, calls_before, err_base = await asyncio.to_thread(
                    _read_unheld_owners_calls_safe,
                    tier2_env.standby_direct_db_url,
                )
                reaper_unheld_owners_track_enabled = en_base
                reaper_unheld_owners_baseline_zero = err_base is None and calls_before == 0
                if err_base is not None:
                    reaper_unheld_owners_stats_error = f'baseline: {err_base}'

                reaper_proxies_repointed_verified = await asyncio.to_thread(
                    tier2_env.repoint_proxies,
                    REAPER_AND_PRODUCER_PROXIES,
                    upstream=STANDBY_UPSTREAM,
                    enabled=True,
                )

                assert pre_worker_generation is not None and pre_reaper_generation is not None
                regain_wait_s = window.regain_bound_s + L24_REGAIN_WAIT_EXTRA_S
                try:
                    r_after_row = await tier2_env.wait_worker_liveness_held(
                        reaper_id,
                        db_url=tier2_env.standby_direct_db_url,
                        min_generation=pre_reaper_generation + 1,
                        timeout_s=regain_wait_s,
                    )
                    post_reaper_generation = r_after_row.generation
                    reaper_regained_new_generation = (
                        r_after_row.lock_held and r_after_row.generation > pre_reaper_generation
                    )
                except TimeoutError:
                    reaper_regained_new_generation = False
                t_reaper_regained_mono = time.monotonic()

                # Hold worker proxies cut across the derived outage window while reaper probes unheld owners.
                worker_stayed_running = True
                reaper_stayed_running = True
                nominal_restore_target = t_outage_start_mono + window.nominal_outage_s
                max_restore_target = (
                    t_outage_start_mono + window.outage_tolerance_s - L24_TOLERANCE_MARGIN_S
                    if window.tolerance_separable
                    else nominal_restore_target
                )
                last_stats_poll_mono = 0.0
                calls_during_cut = calls_before
                while True:
                    w_st = await asyncio.to_thread(tier2_env.docker.inspect, 'worker')
                    r_st = await asyncio.to_thread(tier2_env.docker.inspect, 'reaper')
                    if not w_st.running:
                        worker_stayed_running = False
                    if not r_st.running:
                        reaper_stayed_running = False

                    now_mono = time.monotonic()
                    if now_mono - last_stats_poll_mono >= L24_REAPER_PROBE_STATS_POLL_S:
                        last_stats_poll_mono = now_mono
                        en_now, calls_now, err_now = await asyncio.to_thread(
                            _read_unheld_owners_calls_safe,
                            tier2_env.standby_direct_db_url,
                        )
                        if err_now is not None and reaper_unheld_owners_stats_error is None:
                            reaper_unheld_owners_stats_error = f'poll: {err_now}'
                        elif err_now is None:
                            reaper_unheld_owners_track_enabled = reaper_unheld_owners_track_enabled and en_now
                            calls_during_cut = max(calls_during_cut, calls_now)

                    if now_mono >= nominal_restore_target:
                        if not window.tolerance_separable or (calls_during_cut - calls_before) >= L24_REAPER_PROBES_MINIMUM:
                            break
                        if now_mono >= max_restore_target:
                            break
                    remaining = max_restore_target - now_mono
                    if remaining <= ZERO_SECONDS_S:
                        break
                    await asyncio.sleep(min(L24_OUTAGE_POLL_S, remaining))

                # Final unheld-owners sample right BEFORE repointing worker proxies.
                en_end, calls_end, err_end = await asyncio.to_thread(
                    _read_unheld_owners_calls_safe,
                    tier2_env.standby_direct_db_url,
                )
                if err_end is not None and reaper_unheld_owners_stats_error is None:
                    reaper_unheld_owners_stats_error = f'before_worker_restore: {err_end}'
                elif err_end is None:
                    reaper_unheld_owners_track_enabled = reaper_unheld_owners_track_enabled and en_end
                    calls_during_cut = max(calls_during_cut, calls_end)
                reaper_unheld_owners_calls_delta = calls_during_cut - calls_before
                reaper_probe_window_s = round(time.monotonic() - t_reaper_regained_mono, 3)

                pg_pre_restore_epoch = await asyncio.to_thread(
                    fetch_pg_clock_epoch,
                    tier2_env.standby_direct_db_url,
                )
                worker_proxies_repointed_verified = await asyncio.to_thread(
                    tier2_env.repoint_proxies,
                    WORKER_PROXIES,
                    upstream=STANDBY_UPSTREAM,
                    enabled=True,
                )
                actual_outage_s = round(time.monotonic() - t_outage_start_mono, 3)

                # 6. Wait for worker to regain its liveness lock with a strictly newer generation.
                try:
                    w_after_row = await tier2_env.wait_worker_liveness_held(
                        worker_id,
                        db_url=tier2_env.standby_direct_db_url,
                        min_generation=pre_worker_generation + 1,
                        timeout_s=regain_wait_s,
                    )
                    post_worker_generation = w_after_row.generation
                    worker_regained_new_generation = (
                        w_after_row.lock_held and w_after_row.generation > pre_worker_generation
                    )
                except TimeoutError:
                    worker_regained_new_generation = False

                if worker_regained_new_generation and reaper_regained_new_generation:
                    liveness_regain_elapsed_s = round(time.monotonic() - t_outage_start_mono, 3)

                # 7. Verify the latency-D wf_advance commit + pre-failover commits survived on promoted standby.
                terminal_wait_s = max(TERMINAL_WAIT_MIN_S, timing.check_interval_s + TERMINAL_WAIT_MARGIN_S)
                burst_wf_survived = await _verify_wf_advance_survived(
                    wf_staged,
                    wait_timeout_s=terminal_wait_s,
                )

                assert pre_echo_handle is not None and pre_keyed_handle is not None
                pre_echo_after = await _read_task_detail_retry(pre_echo_handle.task_id)
                pre_completed_task_preserved = (
                    pre_echo_after is not None
                    and pre_echo_after.task_row.status == 'COMPLETED'
                    and len(pre_echo_after.attempts) == 1
                )
                pre_keyed_replayed_ok, _ = await _verify_keyed_send_replay(
                    key=pre_keyed_key,
                    label=pre_keyed_label,
                    expected_task_id=pre_keyed_tid,
                )
                pre_keyed_detail = await _read_task_detail_retry(pre_keyed_handle.task_id)
                pre_keyed_send_preserved = (
                    pre_keyed_replayed_ok
                    and pre_keyed_detail is not None
                    and pre_keyed_detail.task_row.status == 'COMPLETED'
                    and len(pre_keyed_detail.attempts) == 1
                )
                assert pre_wf_uuid is not None and inflight_wf_uuid is not None
                pre_wf_after = await _read_workflow_detail_retry(pre_wf_uuid)
                pre_completed_workflow_preserved = (
                    pre_wf_after is not None
                    and pre_wf_after.run.status == 'COMPLETED'
                    and len(pre_wf_after.nodes) == L24_DIAMOND_NODE_COUNT
                )

                # 8. Verify both held-end tasks commit once after restore on promoted standby.
                for handle in held_handles:
                    tid = str(handle.task_id)
                    expected_val = expected_held_payloads[tid]
                    read, detail, timed_out = await _wait_task_read_bounded(
                        handle,
                        timeout_s=terminal_wait_s,
                    )
                    if timed_out or detail is None:
                        terminal_epochs_proven = False
                        continue
                    if detail.task_row.status == 'COMPLETED':
                        held_tasks_completed_count += 1
                    if isinstance(read, Ok) and isinstance(read.ok_value, Succeeded) and read.ok_value.value == expected_val:
                        held_tasks_exact_result_count += 1
                    if len(detail.attempts) == 1:
                        held_tasks_single_attempt_count += 1
                        if attempt_recorded_by_kind(detail.attempts[0].phases) == 'worker':
                            held_tasks_worker_recorded_count += 1
                    if isinstance(read, Ok) and isinstance(read.ok_value, Failed):
                        err_data = read.ok_value.error.data if isinstance(read.ok_value.error.data, dict) else None
                        if classify_recovery_evidence(
                            _extract_error_code_str(read.ok_value.error),
                            err_data,
                        ) is RecoveryEvidenceKind.OWNER_GONE:
                            held_tasks_owner_gone_count += 1
                    term_epoch = task_terminal_epoch(detail)
                    if term_epoch is None:
                        terminal_epochs_proven = False
                    elif pg_pre_restore_epoch is not None and is_task_completed_before_restore(
                        term_epoch,
                        pg_pre_restore_epoch,
                    ):
                        held_tasks_completed_before_restore_count += 1

                # 9. Verify in-flight diamond workflow completes phase-2 on promoted standby with 1 attempt per node.
                inflight_wf_after = await _wait_workflow_terminal(
                    inflight_wf_uuid,
                    timeout_s=WORKFLOW_WAIT_TIMEOUT_S,
                )
                if inflight_wf_after is not None:
                    inflight_wf_completed = inflight_wf_after.run.status == 'COMPLETED'
                    for wf_node in inflight_wf_after.nodes:
                        if wf_node.node_status == 'COMPLETED':
                            inflight_wf_completed_nodes += 1
                        node_detail = await _read_node_task_detail(wf_node.run_id)
                        if node_detail is None or len(node_detail.attempts) != 1:
                            inflight_wf_duplicate_node_runs += 1
                    expected_join = f'{inflight_wf_label}:joined:{inflight_wf_label}:B+{inflight_wf_label}:C'
                    wf_result = await WorkflowHandle(inflight_wf_res.run).get_async(wait_ms=WORKFLOW_RESULT_WAIT_MS)
                    inflight_wf_join_output_exact = (
                        is_ok(wf_result)
                        and isinstance(wf_result.ok_value, Succeeded)
                        and wf_result.ok_value.value == expected_join
                    )

                # 10. Verify fresh post-failover task succeeds on promoted standby.
                try:
                    hc_tid = await tier2_env.wait_healthcheck(timeout_s=FOLLOWUP_HEALTHCHECK_TIMEOUT_S)
                    expected_task_ids.append(hc_tid)
                    followup_healthcheck_ok = True
                except TimeoutError:
                    followup_healthcheck_ok = False

                # 11. Final container checks (old primary fence intact, worker & reaper still running).
                primary_after = await asyncio.to_thread(tier2_env.docker.inspect, 'pg-primary')
                primary_remained_fenced = is_primary_fence_intact(primary_kill_state, primary_after)
                worker_after = await asyncio.to_thread(tier2_env.docker.inspect, 'worker')
                reaper_after = await asyncio.to_thread(tier2_env.docker.inspect, 'reaper')
                worker_stayed_running = worker_stayed_running and worker_after.running
                reaper_stayed_running = reaper_stayed_running and reaper_after.running
                worker_restart_delta = worker_after.restart_count - worker_restart_base
                reaper_restart_delta = reaper_after.restart_count - reaper_restart_base
            except _OPERATIONAL_ERRORS as exc:
                post_fault_error = f'{type(exc).__name__}: {exc}'
    finally:
        if not primary_killed_fenced:
            try:
                await asyncio.to_thread(tier2_env.toxiproxy.clear_toxics, REPL_PROXY_NAME)
            except CLEANUP_OPERATIONAL_ERRORS as exc:
                cleanup_errors.append(f'L24 clear pg-repl toxics: {type(exc).__name__}: {exc}')
        gates_to_release = [f'{case_id}_go', f'{case_id}_wf_go']
        if wf_staged is not None:
            gates_to_release.append(wf_staged.sync_wf_gate)
        for gate in gates_to_release:
            try:
                tier2_env.write_gate(run_id, gate)
            except OSError as exc:
                cleanup_errors.append(f'L24 gate {gate}: {type(exc).__name__}: {exc}')
        for svc in ('reaper', 'worker'):
            try:
                await asyncio.to_thread(
                    tier2_env.stop_service_recorded,
                    svc,
                    running_expectation=ExitExpectation.CLEAN_STOP,
                    spontaneous_expectation=ExitExpectation.CLEAN_OR_FAIL_CLOSED,
                )
            except CLEANUP_OPERATIONAL_ERRORS as exc:
                cleanup_errors.append(f'L24 stop {svc}: {type(exc).__name__}: {exc}')
        if not (primary_killed_fenced and not standby_promoted):
            try:
                leftovers = await asyncio.to_thread(tier2_env.wait_worker_backends_gone)
                if leftovers:
                    cleanup_errors.append(f'L24 leftover worker/reaper backends: {leftovers}')
            except CLEANUP_OPERATIONAL_ERRORS as exc:
                cleanup_errors.append(f'L24 leftover backend check: {type(exc).__name__}: {exc}')

    all_repl_toxic_verified = (
        sync_probes.plain_send.repl_latency_toxic_verified
        and sync_probes.keyed_send.repl_latency_toxic_verified
        and sync_probes.task_end.repl_latency_toxic_verified
        and wf_repl_latency_toxic_verified
    )
    all_pre_kill_sync_ready = (
        sync_probes.plain_send.pre_kill_sync_ready
        and sync_probes.keyed_send.pre_kill_sync_ready
        and sync_probes.task_end.pre_kill_sync_ready
        and wf_pre_kill_sync_ready
    )
    all_pre_kill_flushed = (
        sync_probes.plain_send.pre_kill_standby_flushed_to_primary
        and sync_probes.keyed_send.pre_kill_standby_flushed_to_primary
        and sync_probes.task_end.pre_kill_standby_flushed_to_primary
        and wf_pre_kill_standby_flushed_to_primary
    )
    all_sync_kills_fenced_and_promoted = (
        sync_probes.plain_send.error is None
        and sync_probes.plain_send.primary_killed_fenced
        and sync_probes.plain_send.standby_promoted_new_timeline
        and sync_probes.keyed_send.error is None
        and sync_probes.keyed_send.primary_killed_fenced
        and sync_probes.keyed_send.standby_promoted_new_timeline
        and sync_probes.task_end.error is None
        and sync_probes.task_end.primary_killed_fenced
        and sync_probes.task_end.standby_promoted_new_timeline
    )
    sync_burst = SyncCommitBurstObservation(
        repl_latency_toxic_ms=repl_bounds.repl_latency_ms,
        repl_latency_toxic_verified=all_repl_toxic_verified,
        min_sync_ack_wait_s=repl_bounds.min_sync_ack_wait_s,
        plain_send_ack_wait_s=sync_probes.plain_send.ack_wait_s,
        keyed_send_ack_wait_s=sync_probes.keyed_send.ack_wait_s,
        task_end_ack_wait_s=sync_probes.task_end.ack_wait_s,
        wf_advance_ack_wait_s=wf_ack_wait_s,
        plain_send_before_kill_s=sync_probes.plain_send.before_kill_s,
        keyed_send_before_kill_s=sync_probes.keyed_send.before_kill_s,
        task_end_before_kill_s=sync_probes.task_end.before_kill_s,
        wf_advance_before_kill_s=wf_before_kill_s,
        pre_kill_sync_ready=all_pre_kill_sync_ready,
        pre_kill_standby_flushed_to_primary=all_pre_kill_flushed,
        pre_kill_flush_lsn=pre_kill_flush_lsn,
        pre_kill_primary_flush_lsn=pre_kill_primary_flush_lsn,
        plain_send_survived=sync_probes.plain_send.survived,
        keyed_send_survived=sync_probes.keyed_send.survived,
        task_end_survived=sync_probes.task_end.survived,
        wf_advance_survived=burst_wf_survived,
        all_sync_kills_fenced_and_promoted=all_sync_kills_fenced_and_promoted,
    )
    held_ends_during_outage = summarize_held_ends_during_outage(
        held_ends_wait,
        expected=L24_TOTAL_HELD_ENDS,
    )
    held_ends_label = describe_held_ends_during_outage(held_ends_during_outage)
    obs = L24Observation(
        expected_held_tasks=L24_HELD_TASK_COUNT,
        regain_overhead_s=window.regain_overhead_s,
        outage_tolerance_s=window.outage_tolerance_s,
        outage_lower_bound_s=window.outage_lower_bound_s,
        outage_upper_bound_s=window.outage_upper_bound_s,
        regain_bound_s=window.regain_bound_s,
        tolerance_separable=window.tolerance_separable,
        actual_outage_s=actual_outage_s,
        pre_sync_primary_ready=pre_sync_primary_ready,
        pre_primary_timeline=pre_primary_timeline,
        pre_standby_in_recovery=pre_standby_in_recovery,
        pre_worker_lock_held=pre_worker_lock_held,
        pre_reaper_lock_held=pre_reaper_lock_held,
        pre_worker_generation=pre_worker_generation,
        pre_reaper_generation=pre_reaper_generation,
        pre_completed_task_ok=pre_completed_task_ok,
        pre_keyed_send_ok=pre_keyed_send_ok,
        pre_completed_workflow_ok=pre_completed_workflow_ok,
        held_tasks_started_before_fault=held_tasks_started_before_fault,
        inflight_wf_step_a_started_before_fault=inflight_wf_step_a_started_before_fault,
        sync_burst=sync_burst,
        async_control=async_ctrl,
        primary_killed_fenced=primary_killed_fenced,
        primary_remained_fenced=primary_remained_fenced,
        standby_promoted=standby_promoted,
        post_standby_in_recovery=post_standby_in_recovery,
        post_standby_timeline=post_standby_timeline,
        proxies_disabled_during_outage=proxies_disabled_during_outage,
        reaper_proxies_repointed_verified=reaper_proxies_repointed_verified,
        worker_proxies_repointed_verified=worker_proxies_repointed_verified,
        held_ends_during_outage=held_ends_during_outage,
        reaper_min_probe_window_s=window.reaper_min_probe_window_s,
        reaper_probe_window_s=reaper_probe_window_s,
        reaper_unheld_owners_track_enabled=reaper_unheld_owners_track_enabled,
        reaper_unheld_owners_baseline_zero=reaper_unheld_owners_baseline_zero,
        reaper_unheld_owners_baseline_clients_zero=reaper_unheld_owners_baseline_clients_zero,
        reaper_unheld_owners_calls_delta=reaper_unheld_owners_calls_delta,
        reaper_unheld_owners_stats_error=reaper_unheld_owners_stats_error,
        worker_stayed_running=worker_stayed_running,
        worker_restart_count=worker_restart_delta,
        reaper_stayed_running=reaper_stayed_running,
        reaper_restart_count=reaper_restart_delta,
        worker_regained_new_generation=worker_regained_new_generation,
        reaper_regained_new_generation=reaper_regained_new_generation,
        post_worker_generation=post_worker_generation,
        post_reaper_generation=post_reaper_generation,
        liveness_regain_elapsed_s=liveness_regain_elapsed_s,
        pre_completed_task_preserved=pre_completed_task_preserved,
        pre_keyed_send_preserved=pre_keyed_send_preserved,
        pre_completed_workflow_preserved=pre_completed_workflow_preserved,
        held_tasks_completed_count=held_tasks_completed_count,
        held_tasks_exact_result_count=held_tasks_exact_result_count,
        held_tasks_single_attempt_count=held_tasks_single_attempt_count,
        held_tasks_worker_recorded_count=held_tasks_worker_recorded_count,
        held_tasks_owner_gone_count=held_tasks_owner_gone_count,
        held_tasks_completed_before_restore_count=held_tasks_completed_before_restore_count,
        terminal_epochs_proven=terminal_epochs_proven,
        inflight_wf_completed=inflight_wf_completed,
        inflight_wf_expected_nodes=L24_DIAMOND_NODE_COUNT,
        inflight_wf_completed_nodes=inflight_wf_completed_nodes,
        inflight_wf_duplicate_node_runs=inflight_wf_duplicate_node_runs,
        inflight_wf_join_output_exact=inflight_wf_join_output_exact,
        followup_healthcheck_ok=followup_healthcheck_ok,
        setup_failed=setup_error is not None,
        post_fault_error=post_fault_error,
    )

    dec_no_loss = decide_l24_no_loss_verdict(obs)
    dec_regain = decide_l24_regain_verdict(obs)
    dec_owner_gone = decide_l24_owner_gone_verdict(obs)

    duration_s = round(time.monotonic() - started, 2)
    precondition_label = (
        f'Linux Docker host (Docker socket); PostgreSQL sync streaming '
        f'(fsync=on, synchronous_commit=on, synchronous_standby_names={REQUIRED_SYNC_STANDBY_NAMES!r}, '
        f'track_functions=pl); profile={timing.name} '
        f'(O={window.regain_overhead_s:g}s, T={window.outage_tolerance_s:g}s, '
        f'RB={window.regain_bound_s:g}s, check_interval={timing.check_interval_s:g}s)'
    )
    shared_metrics: dict[str, Any] = {
        'profile': timing.name,
        'clocks': CLOCK_DOCUMENTATION,
        'setup_error': setup_error,
        'post_fault_error': post_fault_error,
        'pre_primary_timeline': pre_primary_timeline,
        'post_standby_timeline': post_standby_timeline,
        'primary_remained_fenced': primary_remained_fenced,
        'actual_outage_s': actual_outage_s,
        'regain_overhead_s': window.regain_overhead_s,
        'outage_tolerance_s': window.outage_tolerance_s,
        'regain_bound_s': window.regain_bound_s,
        'tolerance_separable': window.tolerance_separable,
        'held_ends_during_outage': held_ends_label,
        **held_ends_wait_record(held_ends_wait),
        'pre_worker_generation': pre_worker_generation,
        'post_worker_generation': post_worker_generation,
        'pre_reaper_generation': pre_reaper_generation,
        'post_reaper_generation': post_reaper_generation,
        'liveness_regain_elapsed_s': liveness_regain_elapsed_s,
        'reaper_probe_window_s': reaper_probe_window_s,
        'reaper_min_probe_window_s': window.reaper_min_probe_window_s,
        'reaper_unheld_owners_calls_delta': reaper_unheld_owners_calls_delta,
        'reaper_unheld_owners_stats_error': reaper_unheld_owners_stats_error,
        'sync_burst': {
            'end_write_deadline_ms': repl_bounds.end_write_deadline_ms,
            'repl_latency_toxic_ms': repl_bounds.repl_latency_ms,
            'min_sync_ack_wait_s': repl_bounds.min_sync_ack_wait_s,
            'repl_latency_toxic_verified': sync_burst.repl_latency_toxic_verified,
            'all_sync_kills_fenced_and_promoted': sync_burst.all_sync_kills_fenced_and_promoted,
            'probe_errors': {
                'plain_send': sync_probes.plain_send.error,
                'keyed_send': sync_probes.keyed_send.error,
                'task_end': sync_probes.task_end.error,
            },
            'ack_waits_s': {
                'plain_send': sync_burst.plain_send_ack_wait_s,
                'keyed_send': sync_burst.keyed_send_ack_wait_s,
                'task_end': sync_burst.task_end_ack_wait_s,
                'wf_advance': sync_burst.wf_advance_ack_wait_s,
            },
            'before_kill_s': {
                'plain_send': sync_burst.plain_send_before_kill_s,
                'keyed_send': sync_burst.keyed_send_before_kill_s,
                'task_end': sync_burst.task_end_before_kill_s,
                'wf_advance': sync_burst.wf_advance_before_kill_s,
            },
            'pre_kill_sync_ready': sync_burst.pre_kill_sync_ready,
            'pre_kill_standby_flushed_to_primary': sync_burst.pre_kill_standby_flushed_to_primary,
            'pre_kill_flush_lsn': pre_kill_flush_lsn,
            'pre_kill_primary_flush_lsn': pre_kill_primary_flush_lsn,
            'survived': {
                'plain_send': sync_burst.plain_send_survived,
                'keyed_send': sync_burst.keyed_send_survived,
                'task_end': sync_burst.task_end_survived,
                'wf_advance': sync_burst.wf_advance_survived,
            },
        },
        'async_control': {
            'max_async_ack_wait_s': repl_bounds.max_async_ack_wait_s,
            'control_error': async_ctrl.control_error,
            'async_primary_verified': async_ctrl.async_primary_verified,
            'repl_latency_toxic_verified': async_ctrl.repl_latency_toxic_verified,
            'ack_waits_s': {
                'plain_send': async_ctrl.plain_send_ack_wait_s,
                'keyed_send': async_ctrl.keyed_send_ack_wait_s,
                'task_end': async_ctrl.task_end_ack_wait_s,
                'wf_advance': async_ctrl.wf_advance_ack_wait_s,
            },
            'all_commits_within_d_of_kill': async_ctrl.all_commits_within_d_of_kill,
            'lost': {
                'plain_send': async_ctrl.lost_plain_send,
                'keyed_send': async_ctrl.lost_keyed_send,
                'task_end': async_ctrl.lost_task_end,
                'wf_advance': async_ctrl.lost_wf_advance,
            },
        },
        'cleanup_errors': cleanup_errors,
    }

    cleanup_suffix = f'; cleanup_errors={cleanup_errors}' if cleanup_errors else ''
    err_prefix = (
        f'SETUP_FAILED: {setup_error}'
        if setup_error is not None
        else (f'INCONCLUSIVE (post-fault error): {post_fault_error}' if post_fault_error is not None else None)
    )

    no_loss_summary = (
        f'{err_prefix} [reason={dec_no_loss.reason}]{cleanup_suffix}'
        if err_prefix is not None
        else (
            f'timeline={pre_primary_timeline}->{post_standby_timeline} fenced={primary_remained_fenced} '
            f'repl_D={repl_bounds.repl_latency_ms}ms sync_waits=({sync_burst.plain_send_ack_wait_s},'
            f'{sync_burst.keyed_send_ack_wait_s},{sync_burst.task_end_ack_wait_s},'
            f'{sync_burst.wf_advance_ack_wait_s})s async_lost=({async_ctrl.lost_plain_send},'
            f'{async_ctrl.lost_keyed_send},{async_ctrl.lost_task_end},{async_ctrl.lost_wf_advance}) '
            f'before_kill=({sync_burst.plain_send_before_kill_s},{sync_burst.keyed_send_before_kill_s},'
            f'{sync_burst.task_end_before_kill_s},{sync_burst.wf_advance_before_kill_s})s '
            f'survived=({sync_burst.plain_send_survived},{sync_burst.keyed_send_survived},'
            f'{sync_burst.task_end_survived},{sync_burst.wf_advance_survived}) '
            f'held_ok={held_tasks_completed_count}/{L24_HELD_TASK_COUNT} '
            f'held_ends={held_ends_label} '
            f'wf_ok={inflight_wf_completed}({inflight_wf_completed_nodes}/{L24_DIAMOND_NODE_COUNT},dup={inflight_wf_duplicate_node_runs}) '
            f'[reason={dec_no_loss.reason}]{cleanup_suffix}'
        )
    )
    regain_summary = (
        f'{err_prefix} [reason={dec_regain.reason}]{cleanup_suffix}'
        if err_prefix is not None
        else (
            f'timeline={pre_primary_timeline}->{post_standby_timeline} '
            f'outage={actual_outage_s}s(O={window.regain_overhead_s:g}s,T={window.outage_tolerance_s:g}s,sep={window.tolerance_separable}) '
            f'worker_gen={pre_worker_generation}->{post_worker_generation} '
            f'reaper_gen={pre_reaper_generation}->{post_reaper_generation} '
            f'regain={liveness_regain_elapsed_s}s(<=RB={window.regain_bound_s:g}s) hc={followup_healthcheck_ok} '
            f'[reason={dec_regain.reason}]{cleanup_suffix}'
        )
    )
    owner_gone_summary = (
        f'{err_prefix} [reason={dec_owner_gone.reason}]{cleanup_suffix}'
        if err_prefix is not None
        else (
            f'timeline={pre_primary_timeline}->{post_standby_timeline} '
            f'outage={actual_outage_s}s(O={window.regain_overhead_s:g}s,T={window.outage_tolerance_s:g}s,sep={window.tolerance_separable}) '
            f'reaper_probe={reaper_probe_window_s}s '
            f'unheld_owners_delta={reaper_unheld_owners_calls_delta}(>={L24_REAPER_PROBES_MINIMUM}) owner_gone={held_tasks_owner_gone_count} '
            f'worker_gen={pre_worker_generation}->{post_worker_generation} '
            f'[reason={dec_owner_gone.reason}]{cleanup_suffix}'
        )
    )

    rec_no_loss = RowRecord(
        row='L24-no-loss',
        fault=(
            f'SIGKILL sync primary (fenced) strictly within D={repl_bounds.repl_latency_s:g}s '
            f'(< end_write_deadline={repl_bounds.end_write_deadline_ms}ms) of every '
            f'claimed commit kind (plain send, keyed send, task end, workflow advance) under pg-repl '
            f'latency toxic D + paired async control (synchronous_standby_names="")'
        ),
        invariant=(
            f'Zero lost sync commits across failover (each of 4 kinds waits >= '
            f'{repl_bounds.min_sync_ack_wait_s:g}s and survives; paired async control acks < '
            f'{repl_bounds.max_async_ack_wait_s:g}s and loses 4/4); held ends and in-flight '
            f'diamond workflow commit once on promoted standby after restore'
        ),
        clients='Python',
        precondition=precondition_label,
        verdict=dec_no_loss.verdict,
        calibrated=is_default_bounds,
        summary=no_loss_summary,
        duration_s=duration_s,
        invariants_ok=True,
        fault_proof=dec_no_loss.fault_proof,
        doc_limit_ref=dec_no_loss.doc_limit_ref,
        metrics={**shared_metrics, 'verdict_reason': dec_no_loss.reason},
    )
    rec_regain = RowRecord(
        row='L24-regain',
        fault=(
            f'SIGKILL sync primary (fenced), promote pg_standby, switch worker proxies after '
            f'derived {window.nominal_outage_s:g}s (O={window.regain_overhead_s:g}s, T={window.outage_tolerance_s:g}s)'
        ),
        invariant=(
            'Worker and reaper survive without restart and regain liveness locks with strictly '
            'greater generations within derived RB; fast profile reports INCONCLUSIVE when healthy '
            'because T <= O'
        ),
        clients='Python',
        precondition=precondition_label,
        verdict=dec_regain.verdict,
        calibrated=is_default_bounds,
        summary=regain_summary,
        duration_s=duration_s,
        invariants_ok=True,
        fault_proof=dec_regain.fault_proof,
        doc_limit_ref=dec_regain.doc_limit_ref,
        metrics={**shared_metrics, 'verdict_reason': dec_regain.reason},
    )
    rec_owner_gone = RowRecord(
        row='L24-owner-gone',
        fault=(
            f'SIGKILL sync primary (fenced), promote pg_standby, repoint reaper first and hold '
            f'worker cut for derived {window.nominal_outage_s:g}s (> check_interval={timing.check_interval_s:g}s)'
        ),
        invariant=(
            'Reaper runs public.perennial_unheld_worker_owners (delta >= 1 on promoted standby) while '
            'worker is cut yet triggers zero OWNER_GONE recovery; worker regains with a newer '
            'generation; fast profile reports INCONCLUSIVE when healthy because T <= O'
        ),
        clients='Python',
        precondition=precondition_label,
        verdict=dec_owner_gone.verdict,
        calibrated=is_default_bounds,
        summary=owner_gone_summary,
        duration_s=duration_s,
        invariants_ok=True,
        fault_proof=dec_owner_gone.fault_proof,
        doc_limit_ref=dec_owner_gone.doc_limit_ref,
        metrics={**shared_metrics, 'verdict_reason': dec_owner_gone.reason},
    )

    if primary_killed_fenced and not standby_promoted:
        tier2_env.capture_logs('L24')
        for rec in (rec_no_loss, rec_regain, rec_owner_gone):
            rec.invariants_ok = False
            tier2_env.reporter.record(rec)
        if tier2_env.assert_all_green:
            pytest.fail(
                f'L24 aborted before standby promotion: post_fault_error={post_fault_error!r}, '
                f'cleanup_errors={cleanup_errors}',
            )
    else:
        await tier2_env.verify_and_record_many(
            (rec_no_loss, rec_regain, rec_owner_gone),
            log_prefix='L24',
            expected_task_ids=expected_task_ids,
            expected_workflow_ids=expected_workflow_ids,
            final_exit_expectation=ExitExpectation.CLEAN_STOP,
        )
    if cleanup_errors:
        pytest.fail(
            f'L24 cleanup errors beside verdicts '
            f'({rec_no_loss.verdict.value}, {rec_regain.verdict.value}, {rec_owner_gone.verdict.value}): '
            f'{cleanup_errors}',
        )


# --------------------------------------------------------------------------- #
# L25: Synchronous failover longer than derived liveness regain bound (2 rows)
# --------------------------------------------------------------------------- #


@pytest.mark.fault_row('L25-no-loss')
@pytest.mark.fault_row('L25-past-bound')
@pytest.mark.asyncio(loop_scope='session')
async def test_l25_sync_failover_past_regain_bound(tier2_env: Tier2FaultEnv) -> None:
    """L25 per-cell rows: ``L25-no-loss``, ``L25-past-bound``."""
    started = time.monotonic()
    timing = tier2_env.timing
    is_default_bounds = timing.name == 'default-bounds'
    window = derive_l25_outage_window(timing)
    repl_bounds = derive_sync_repl_latency_bounds(timing)
    hold_timeout_s = max(HOLD_TIMEOUT_MIN_S, window.nominal_outage_s + HOLD_TIMEOUT_MARGIN_S)

    run_id = tier2_env.new_run_id('l25')
    case_id = 'l25_long_failover'
    expected_task_ids: list[str] = []
    expected_workflow_ids: list[str] = []
    cleanup_errors: list[str] = []
    metrics_client = WorkerMetricsClient(
        tier2_env.worker_metrics_url,
        timeout_s=METRICS_SCRAPE_TIMEOUT_S,
    )

    # 0. Paired async control on fresh timeline-1 cluster, then independent per-kind sync-kill
    #    probes (plain_send, keyed_send, task_end), leaving a fresh sync cluster for main failover.
    async_ctrl = await _run_async_replication_control(
        tier2_env,
        run_id=f'{run_id}_async',
        hold_timeout_s=hold_timeout_s,
        repl_bounds=repl_bounds,
    )
    tier2_env.reset_fault_state()
    await tier2_env.reset_replication_cluster()

    sync_probes = await _run_pre_failover_sync_kind_probes(
        tier2_env,
        run_id=f'{run_id}_sync',
        prefix='l25',
        hold_timeout_s=hold_timeout_s,
        repl_bounds=repl_bounds,
    )

    setup_error: str | None = None
    post_fault_error: str | None = None

    pre_sync_primary_ready = False
    pre_primary_timeline = 0
    pre_standby_in_recovery = False
    worker_id = ''
    reaper_id = ''
    pre_worker_lock_held = False
    pre_reaper_lock_held = False
    pre_worker_generation: int | None = None
    pre_reaper_generation: int | None = None
    worker_restart_base = 0
    reaper_restart_base = 0

    pre_echo_handle: TaskHandle | None = None
    pre_echo_label = f'l25_pre_echo:{run_id}'
    pre_keyed_handle: TaskHandle | None = None
    pre_keyed_tid = ''
    pre_keyed_key = f'l25_key_{run_id}'
    pre_keyed_label = f'l25_pre_keyed:{run_id}'
    pre_wf_uuid: UUID | None = None
    pre_wf_id = ''
    pre_wf_label = f'l25_pre_{run_id[-6:]}'
    wf_staged: _WfAdvanceStaged | None = None
    pre_completed_task_ok = False
    pre_keyed_send_ok = False
    pre_completed_workflow_ok = False

    held_handles: list[TaskHandle] = []
    held_task_ids: list[str] = []
    held_tasks_started_before_fault = False
    returning_markers_match_sent = False

    wf_repl_latency_toxic_verified = False
    wf_ack_wait_s: float | None = None
    wf_before_kill_s: float | None = None
    wf_pre_kill_sync_ready = False
    wf_pre_kill_standby_flushed_to_primary = False
    pre_kill_flush_lsn: str | None = None
    pre_kill_primary_flush_lsn: str | None = None
    burst_wf_survived = False

    primary_killed_fenced = False
    primary_kill_state: ContainerState | None = None
    primary_remained_fenced = False
    standby_promoted = False
    post_standby_in_recovery = True
    post_standby_timeline = 0
    pg_promoted_epoch: float | None = None
    worker_proxies_disabled_during_outage = False
    reaper_proxies_repointed_verified = False
    worker_proxies_repointed_verified = False
    reaper_repointed_and_regained_lock = False
    post_reaper_generation: int | None = None
    metrics_scraped_before_exit = False
    held_ends_before_exit = 0
    ended_bodies_count_before_exit = 0
    live_tasks_at_fault = 0
    actual_worker_outage_s: float | None = None

    worker_exited_during_fault = False
    worker_exit_state: ContainerState | None = None
    worker_exit_code: int | None = None
    worker_restart_delta = 0
    time_to_worker_exit_s: float | None = None
    docker_exit_elapsed_s: float | None = None
    pg_last_alive_epoch: float | None = None
    pg_worker_exit_epoch: float | None = None

    peer_recovered_while_worker_alive = False
    recovered_before_exit_count = 0
    recovered_in_ambiguous_exit_slice_count = 0
    recovered_after_exit_count = 0
    terminal_epochs_proven = True
    never_recovered_count = 0
    recovered_count = 0
    worker_crashed_count = 0
    single_attempt_tasks_count = 0
    recovery_recorded_tasks_count = 0
    owner_gone_evidence_count = 0
    owner_gone_lock_free_epochs_parsed_count = 0
    owner_gone_lock_free_after_promotion_count = 0
    owner_gone_not_eligible_before_exit_count = 0
    owner_gone_terminal_after_span_count = 0
    owner_gone_terminal_after_promotion_span_count = 0
    beat_age_evidence_count = 0
    evidence_kinds: list[RecoveryEvidenceKind] = []
    task_summaries: list[dict[str, Any]] = []

    pre_completed_task_preserved = False
    pre_keyed_send_preserved = False
    pre_completed_workflow_preserved = False
    reaper_running_after = False
    reaper_restart_delta = 0

    try:
        try:
            # 1. Verify synchronous replication preconditions.
            primary_snap = await asyncio.to_thread(
                fetch_sync_replication_snapshot,
                tier2_env.primary_direct_db_url,
            )
            standby_in_rec, _ = await asyncio.to_thread(
                fetch_node_role_and_timeline,
                tier2_env.standby_direct_db_url,
            )
            pre_sync_primary_ready = is_synchronous_primary_ready(
                primary_snap,
                standby_app_name=SYNC_STANDBY_APP_NAME,
            )
            pre_primary_timeline = primary_snap.timeline_id
            pre_standby_in_recovery = standby_in_rec
            if not pre_sync_primary_ready or not pre_standby_in_recovery:
                raise _PreFaultSetupError(
                    f'Sync replication not ready: primary={primary_snap}, standby_in_recovery={standby_in_rec}',
                )

            # 2. Start worker alone first, commit pre-failover echo + keyed send + completed workflow.
            worker_id = await tier2_env.start_worker_ready()
            worker_restart_base = (await asyncio.to_thread(tier2_env.docker.inspect, 'worker')).restart_count

            pre_echo_handle, _ = await _run_pre_failover_committed_echo(
                tier2_env,
                label=pre_echo_label,
                idempotency_key=None,
                expected_task_ids=expected_task_ids,
            )
            pre_completed_task_ok = True

            pre_keyed_handle, pre_keyed_tid = await _run_pre_failover_committed_echo(
                tier2_env,
                label=pre_keyed_label,
                idempotency_key=pre_keyed_key,
                expected_task_ids=expected_task_ids,
            )
            pre_keyed_send_ok = True

            pre_wf_res = await tier2_instance.app.start(
                tier2_instance.fault_l24_diamond,
                _build_tier2_diamond_input(
                    run_id=run_id,
                    wf_label=pre_wf_label,
                    step_a_gate='',
                    hold_timeout_s=hold_timeout_s,
                ),
            )
            if not isinstance(pre_wf_res, perennial.Started):
                raise _PreFaultSetupError(f'pre-failover workflow start failed: {pre_wf_res}')
            pre_wf_id = db_uuid_of(pre_wf_res.run)
            pre_wf_uuid = UUID(pre_wf_id)
            expected_workflow_ids.append(pre_wf_id)
            pre_wf_detail = await _wait_workflow_terminal(
                pre_wf_uuid,
                timeout_s=PRE_FAILOVER_WORKFLOW_TIMEOUT_S,
            )
            if pre_wf_detail is None or pre_wf_detail.run.status != 'COMPLETED':
                raise _PreFaultSetupError(
                    f'pre-failover workflow {pre_wf_id} did not complete: {pre_wf_detail}',
                )
            pre_completed_workflow_ok = True

            # 3. Enqueue 2 ISOLATED held-end tasks on worker + stage burst shared-async tasks.
            for idx in range(L25_HELD_TASK_COUNT):
                sent = await send_task(
                    fault_l21_regain_finalize,
                    run_id=run_id,
                    case_id=case_id,
                    item_idx=idx,
                    hold_timeout_s=hold_timeout_s,
                )
                if not is_ok(sent):
                    raise _PreFaultSetupError(f'held-end send[{idx}] failed: {sent}')
                handle = sent.ok_value
                held_handles.append(handle)
                tid = str(handle.task_id)
                held_task_ids.append(tid)
                expected_task_ids.append(tid)

            for idx in range(L25_HELD_TASK_COUNT):
                await tier2_env.wait_marker_async(
                    run_id,
                    f'{case_id}_{idx:02d}_ready.json',
                    timeout_s=MARKER_READY_TIMEOUT_S,
                )

            wf_staged = await _stage_wf_advance_workload(
                tier2_env,
                run_id=run_id,
                prefix='l25',
                hold_timeout_s=hold_timeout_s,
                expected_workflow_ids=expected_workflow_ids,
            )

            pg_before_fault = await asyncio.to_thread(
                fetch_pg_clock_epoch,
                tier2_env.primary_direct_db_url,
            )
            started_epochs: list[float] = []
            for handle in held_handles:
                detail = await read_task_detail(instance.app, handle.task_id)
                att_start = task_attempt_started_epoch(detail) if detail is not None else None
                if att_start is None:
                    raise _PreFaultSetupError(f'held task {handle.task_id} missing started_at')
                started_epochs.append(att_start)
            held_tasks_started_before_fault = (
                len(started_epochs) == L25_HELD_TASK_COUNT
                and all(ep < pg_before_fault for ep in started_epochs)
            )

            # 4. Start peer reaper with zero PENDING tasks left; record liveness generations.
            reaper_id = await tier2_env.start_reaper_ready()
            reaper_restart_base = (await asyncio.to_thread(tier2_env.docker.inspect, 'reaper')).restart_count

            liveness_before = liveness_by_worker_id(
                await asyncio.to_thread(fetch_worker_liveness_rows, tier2_env.primary_direct_db_url),
            )
            w_row = liveness_before.get(str(worker_db_id_of(worker_id)))
            r_row = liveness_before.get(str(worker_db_id_of(reaper_id)))
            if w_row is None or not w_row.lock_held or r_row is None or not r_row.lock_held:
                raise _PreFaultSetupError(
                    f'Missing pre-failover liveness locks: worker={w_row}, reaper={r_row}',
                )
            pre_worker_lock_held = w_row.lock_held
            pre_reaper_lock_held = r_row.lock_held
            pre_worker_generation = w_row.generation
            pre_reaper_generation = r_row.generation
        except (_PreFaultSetupError, *_OPERATIONAL_ERRORS) as exc:
            setup_error = f'{type(exc).__name__}: {exc}'

        if setup_error is None:
            # 5. Mark fault injected BEFORE installing latency toxic D / killing primary.
            tier2_env.mark_fault_injected(
                f'L25 sync failover > exit_upper={window.exit_upper_bound_s:g}s (held ends only)',
            )
            try:
                assert wf_staged is not None
                pre_burst_snap = await asyncio.to_thread(
                    fetch_sync_replication_snapshot,
                    tier2_env.primary_direct_db_url,
                )
                wf_repl_latency_toxic_verified = await _install_repl_latency_proven(
                    tier2_env,
                    latency_ms=repl_bounds.repl_latency_ms,
                )
                wf_ack_wait_s, wf_ack_mono = await _execute_wf_advance_sync_commit(
                    tier2_env,
                    run_id=run_id,
                    prefix='l25',
                    staged=wf_staged,
                )

                pre_kill_snap = await asyncio.to_thread(
                    fetch_sync_replication_snapshot,
                    tier2_env.primary_direct_db_url,
                )
                wf_pre_kill_sync_ready = is_synchronous_primary_ready(
                    pre_kill_snap,
                    standby_app_name=SYNC_STANDBY_APP_NAME,
                    expected_sync_standby_names=REQUIRED_SYNC_STANDBY_NAMES,
                )
                wf_pre_kill_standby_flushed_to_primary = is_standby_flushed_past_lsn(
                    pre_kill_snap,
                    min_lsn=pre_burst_snap.current_wal_flush_lsn,
                    standby_app_name=SYNC_STANDBY_APP_NAME,
                )
                pre_kill_replica = find_replica_status(
                    pre_kill_snap,
                    standby_app_name=SYNC_STANDBY_APP_NAME,
                )
                pre_kill_flush_lsn = pre_kill_replica.flush_lsn if pre_kill_replica is not None else None
                pre_kill_primary_flush_lsn = pre_kill_snap.current_wal_flush_lsn

                # Disable all proxies while pg-primary is still reachable (~15 ms) so no racing
                # worker/reaper reconnect wedges Toxiproxy proxy.stop() in net.Dial to a dead IP,
                # then immediately SIGKILL primary strictly inside [0, D) of wf_advance ack.
                t_outage_start_mono = time.monotonic()
                t_outage_start_wall = time.time()
                worker_proxies_disabled_during_outage = await _disable_proxies(tier2_env, ALL_PROXIES)
                t_kill_mono = time.monotonic()
                primary_killed_fenced, primary_kill_state = await _kill_and_fence_primary(tier2_env)
                wf_before_kill_s = round(t_kill_mono - wf_ack_mono, 3)

                # Immediately release task bodies so ONLY held ends remain in worker (isolates exit 79).
                tier2_env.write_gate(run_id, f'{case_id}_go')
                returning_markers: list[dict[str, Any]] = []
                for idx in range(L25_HELD_TASK_COUNT):
                    ret_marker = await tier2_env.wait_marker_async(
                        run_id,
                        f'{case_id}_{idx:02d}_returning.json',
                        timeout_s=MARKER_RETURNING_TIMEOUT_S,
                    )
                    returning_markers.append(ret_marker)
                returning_markers_match_sent = {
                    str(m.get('task_id')) for m in returning_markers
                } == set(held_task_ids)

                (
                    metrics_scraped_before_exit,
                    held_ends_before_exit,
                    ended_bodies_count_before_exit,
                ) = await _wait_held_ends_and_bodies(
                    metrics_client,
                    task_name=L25_TASK_NAME,
                    expected=L25_HELD_TASK_COUNT,
                    timeout_s=HELD_ENDS_WAIT_TIMEOUT_S,
                )

                # Promote synchronous standby without forcing CHECKPOINT and capture
                # independent promotion epoch on PostgreSQL's clock BEFORE repointing reaper.
                promoted_ok, new_tl = await asyncio.to_thread(
                    promote_standby,
                    tier2_env.standby_direct_db_url,
                    wait_seconds=STANDBY_PROMOTE_WAIT_S,
                )
                post_standby_in_recovery, post_standby_timeline = await asyncio.to_thread(
                    fetch_node_role_and_timeline,
                    tier2_env.standby_direct_db_url,
                )
                standby_promoted = (
                    promoted_ok
                    and not post_standby_in_recovery
                    and new_tl > pre_primary_timeline
                    and post_standby_timeline > pre_primary_timeline
                )
                pg_promoted_epoch = await asyncio.to_thread(
                    fetch_pg_clock_epoch,
                    tier2_env.standby_direct_db_url,
                )
                tier2_env.active_direct_db_url = tier2_env.standby_direct_db_url

                reaper_proxies_repointed_verified = await asyncio.to_thread(
                    tier2_env.repoint_proxies,
                    REAPER_AND_PRODUCER_PROXIES,
                    upstream=STANDBY_UPSTREAM,
                    enabled=True,
                )

                # Wait for reaper to regain its liveness lock on promoted standby.
                assert pre_reaper_generation is not None
                try:
                    r_after_row = await tier2_env.wait_worker_liveness_held(
                        reaper_id,
                        db_url=tier2_env.standby_direct_db_url,
                        min_generation=pre_reaper_generation + 1,
                        timeout_s=window.regain_bound_s,
                    )
                    post_reaper_generation = r_after_row.generation
                    reaper_repointed_and_regained_lock = (
                        r_after_row.lock_held and r_after_row.generation > pre_reaper_generation
                    )
                except TimeoutError:
                    reaper_repointed_and_regained_lock = False

                # Verify wf_advance survived on promoted standby; live_tasks_at_fault reflects
                # strictly the 2 partitioned held-end tasks.
                burst_wf_survived = await _verify_wf_advance_survived(
                    wf_staged,
                    wait_timeout_s=POST_PROMOTE_BURST_DRAIN_TIMEOUT_S,
                )
                live_tasks_at_fault = await count_live_tasks(instance.app)

                # Read PostgreSQL clock BEFORE docker.inspect('worker'), keeping it only when running=True.
                cutoff_mono = t_outage_start_mono + window.exit_wait_cutoff_s
                while True:
                    sample_pg_epoch = await asyncio.to_thread(
                        fetch_pg_clock_epoch,
                        tier2_env.standby_direct_db_url,
                    )
                    st = await asyncio.to_thread(tier2_env.docker.inspect, 'worker')
                    if not st.running:
                        worker_exited_during_fault = True
                        worker_exit_state = st
                        time_to_worker_exit_s = round(time.monotonic() - t_outage_start_mono, 2)
                        pg_worker_exit_epoch = await asyncio.to_thread(
                            fetch_pg_clock_epoch,
                            tier2_env.standby_direct_db_url,
                        )
                        docker_finished = parse_docker_rfc3339_epoch(st.finished_at)
                        if docker_finished is not None:
                            docker_exit_elapsed_s = round(docker_finished - t_outage_start_wall, 3)
                        break

                    pg_last_alive_epoch = sample_pg_epoch
                    if not peer_recovered_while_worker_alive:
                        for handle in held_handles:
                            detail = await _read_task_detail_retry(handle.task_id)
                            if detail is not None and detail.task_row.status in TERMINAL_TASK_STATUSES:
                                peer_recovered_while_worker_alive = True
                                break

                    remaining = cutoff_mono - time.monotonic()
                    if remaining <= ZERO_SECONDS_S:
                        break
                    await asyncio.sleep(min(L25_EXIT_POLL_S, remaining))

                # Keep worker proxies disabled until full derived nominal_outage_s (>= exit_upper_bound_s).
                remaining_outage = (t_outage_start_mono + window.nominal_outage_s) - time.monotonic()
                if remaining_outage > ZERO_SECONDS_S:
                    await asyncio.sleep(remaining_outage)
                actual_worker_outage_s = round(time.monotonic() - t_outage_start_mono, 2)
                worker_proxies_repointed_verified = await asyncio.to_thread(
                    tier2_env.repoint_proxies,
                    WORKER_PROXIES,
                    upstream=STANDBY_UPSTREAM,
                    enabled=True,
                )

                worker_after_state = (
                    worker_exit_state
                    if worker_exit_state is not None
                    else await asyncio.to_thread(tier2_env.docker.inspect, 'worker')
                )
                worker_exit_code = worker_exit_state.exit_code if worker_exit_state is not None else None
                worker_restart_delta = worker_after_state.restart_count - worker_restart_base
                if worker_exit_state is not None:
                    tier2_env.record_worker_exit(
                        'worker',
                        worker_exit_state,
                        expectation=ExitExpectation.FAIL_CLOSED,
                    )

                # 6. Wait for peer reaper OWNER_GONE recovery on promoted standby.
                recovery_wait_s = (
                    max(window.owner_gone_span_s, timing.running_stale_s)
                    + timing.check_interval_s
                    + L25_RECOVERY_EXTRA_S
                )
                for handle in held_handles:
                    tid = str(handle.task_id)
                    read, detail, timed_out = await _wait_task_read_bounded(
                        handle,
                        timeout_s=recovery_wait_s,
                    )
                    if timed_out or detail is None:
                        never_recovered_count += 1
                        terminal_epochs_proven = False
                        task_summaries.append({'task_id': tid, 'status': 'TIMEOUT'})
                        continue

                    status = detail.task_row.status
                    attempts_count = len(detail.attempts)
                    rec_by = attempt_recorded_by_kind(detail.attempts[0].phases) if detail.attempts else None
                    term_epoch = task_terminal_epoch(detail)

                    if status in TERMINAL_TASK_STATUSES:
                        recovered_count += 1
                    if term_epoch is None:
                        terminal_epochs_proven = False
                    elif pg_worker_exit_epoch is not None:
                        order = classify_l25_terminal_order(
                            term_epoch,
                            pg_last_alive_epoch=pg_last_alive_epoch,
                            pg_worker_exit_epoch=pg_worker_exit_epoch,
                        )
                        match order:
                            case L25TerminalOrder.BEFORE_EXIT:
                                recovered_before_exit_count += 1
                            case L25TerminalOrder.AFTER_EXIT:
                                recovered_after_exit_count += 1
                            case L25TerminalOrder.AMBIGUOUS_EXIT_SLICE:
                                recovered_in_ambiguous_exit_slice_count += 1
                            case _ as unreachable:
                                assert_never(unreachable)

                    error_code: str | None = detail.task_row.error_code
                    error_data: dict[str, Any] | None = None
                    if isinstance(read, Ok) and isinstance(read.ok_value, Failed):
                        task_err = read.ok_value.error
                        error_code = _extract_error_code_str(task_err)
                        if isinstance(task_err.data, dict):
                            error_data = task_err.data

                    evidence = classify_recovery_evidence(error_code, error_data)
                    evidence_kinds.append(evidence)
                    if status == 'FAILED' and error_code == 'ATTEMPT_LOST_WITH_WORKER':
                        worker_crashed_count += 1
                    if attempts_count == 1:
                        single_attempt_tasks_count += 1
                    if attempts_count == 1 and rec_by == 'recovery':
                        recovery_recorded_tasks_count += 1

                    # In 0.9.0 OwnerDeathTracker declares death via perennial_workers.dead_at after
                    # death_span with unchanged beat_count and emits ATTEMPT_LOST_WITH_WORKER
                    # (no liveness_lock_free_since field in TaskError.data and no beat-age path).
                    dead_at_epoch: float | None = None
                    if status == 'FAILED' and error_code == 'ATTEMPT_LOST_WITH_WORKER' and worker_id:
                        try:
                            with psycopg.connect(
                                tier2_env.standby_direct_db_url,
                                autocommit=True,
                                connect_timeout=5,
                            ) as dead_conn:
                                with dead_conn.cursor() as dead_cur:
                                    dead_cur.execute(
                                        'SELECT EXTRACT(EPOCH FROM dead_at)::double precision '
                                        'FROM perennial.perennial_workers WHERE worker_id = %s',
                                        (worker_db_id_of(worker_id),),
                                    )
                                    dead_row = dead_cur.fetchone()
                                    if dead_row is not None and dead_row[0] is not None:
                                        dead_at_epoch = float(dead_row[0])
                        except _STATS_PROBE_ERRORS:
                            dead_at_epoch = None

                    lock_free_epoch: float | None = None
                    lock_free_to_terminal_s: float | None = None
                    promoted_to_terminal_s: float | None = None
                    if dead_at_epoch is not None and pg_promoted_epoch is not None:
                        owner_gone_evidence_count += 1
                        lock_free_epoch = pg_promoted_epoch
                        owner_gone_lock_free_epochs_parsed_count += 1
                        if term_epoch is not None and pg_worker_exit_epoch is not None:
                            bounds = evaluate_l25_owner_gone_bounds(
                                lock_free_epoch=lock_free_epoch,
                                term_epoch=term_epoch,
                                pg_promoted_epoch=pg_promoted_epoch,
                                pg_worker_exit_epoch=pg_worker_exit_epoch,
                                owner_gone_span_s=window.owner_gone_span_s,
                            )
                            lock_free_to_terminal_s = round(dead_at_epoch - pg_promoted_epoch, 3)
                            promoted_to_terminal_s = round(term_epoch - pg_promoted_epoch, 3)
                            if bounds.lock_free_after_promotion:
                                owner_gone_lock_free_after_promotion_count += 1
                            if bounds.eligible_after_exit:
                                owner_gone_not_eligible_before_exit_count += 1
                            if bounds.terminal_after_lock_free_span:
                                owner_gone_terminal_after_span_count += 1
                            if bounds.terminal_after_promotion_span:
                                owner_gone_terminal_after_promotion_span_count += 1
                    elif evidence is RecoveryEvidenceKind.OWNER_GONE:
                        owner_gone_evidence_count += 1
                        lock_free_epoch = parse_owner_gone_lock_free_epoch(error_data)
                        if lock_free_epoch is not None:
                            owner_gone_lock_free_epochs_parsed_count += 1
                            if (
                                term_epoch is not None
                                and pg_promoted_epoch is not None
                                and pg_worker_exit_epoch is not None
                            ):
                                bounds = evaluate_l25_owner_gone_bounds(
                                    lock_free_epoch=lock_free_epoch,
                                    term_epoch=term_epoch,
                                    pg_promoted_epoch=pg_promoted_epoch,
                                    pg_worker_exit_epoch=pg_worker_exit_epoch,
                                    owner_gone_span_s=window.owner_gone_span_s,
                                )
                                lock_free_to_terminal_s = round(term_epoch - lock_free_epoch, 3)
                                promoted_to_terminal_s = round(term_epoch - pg_promoted_epoch, 3)
                                if bounds.lock_free_after_promotion:
                                    owner_gone_lock_free_after_promotion_count += 1
                                if bounds.eligible_after_exit:
                                    owner_gone_not_eligible_before_exit_count += 1
                                if bounds.terminal_after_lock_free_span:
                                    owner_gone_terminal_after_span_count += 1
                                if bounds.terminal_after_promotion_span:
                                    owner_gone_terminal_after_promotion_span_count += 1
                    elif evidence is RecoveryEvidenceKind.BEAT_AGE:
                        beat_age_evidence_count += 1

                    task_summaries.append(
                        {
                            'task_id': tid,
                            'status': status,
                            'error_code': error_code,
                            'evidence': evidence.value,
                            'attempts': attempts_count,
                            'recorded_by': rec_by,
                            'delta_after_worker_exit_s': (
                                round(term_epoch - pg_worker_exit_epoch, 3)
                                if (term_epoch is not None and pg_worker_exit_epoch is not None)
                                else None
                            ),
                            'lock_free_to_terminal_s': lock_free_to_terminal_s,
                            'promoted_to_terminal_s': promoted_to_terminal_s,
                        },
                    )

                # 7. Verify pre-failover commits survived on promoted standby.
                assert pre_echo_handle is not None and pre_keyed_handle is not None and pre_wf_uuid is not None
                pre_echo_after = await _read_task_detail_retry(pre_echo_handle.task_id)
                pre_completed_task_preserved = (
                    pre_echo_after is not None
                    and pre_echo_after.task_row.status == 'COMPLETED'
                    and len(pre_echo_after.attempts) == 1
                )
                pre_keyed_replayed_ok, _ = await _verify_keyed_send_replay(
                    key=pre_keyed_key,
                    label=pre_keyed_label,
                    expected_task_id=pre_keyed_tid,
                )
                pre_keyed_detail = await _read_task_detail_retry(pre_keyed_handle.task_id)
                pre_keyed_send_preserved = (
                    pre_keyed_replayed_ok
                    and pre_keyed_detail is not None
                    and pre_keyed_detail.task_row.status == 'COMPLETED'
                    and len(pre_keyed_detail.attempts) == 1
                )
                pre_wf_after = await _read_workflow_detail_retry(pre_wf_uuid)
                pre_completed_workflow_preserved = (
                    pre_wf_after is not None
                    and pre_wf_after.run.status == 'COMPLETED'
                    and len(pre_wf_after.nodes) == L24_DIAMOND_NODE_COUNT
                )

                # 8. Final container checks.
                primary_after = await asyncio.to_thread(tier2_env.docker.inspect, 'pg-primary')
                primary_remained_fenced = is_primary_fence_intact(primary_kill_state, primary_after)
                reaper_after = await asyncio.to_thread(tier2_env.docker.inspect, 'reaper')
                reaper_running_after = reaper_after.running
                reaper_restart_delta = reaper_after.restart_count - reaper_restart_base
            except _OPERATIONAL_ERRORS as exc:
                post_fault_error = f'{type(exc).__name__}: {exc}'
    finally:
        if not primary_killed_fenced:
            try:
                await asyncio.to_thread(tier2_env.toxiproxy.clear_toxics, REPL_PROXY_NAME)
            except CLEANUP_OPERATIONAL_ERRORS as exc:
                cleanup_errors.append(f'L25 clear pg-repl toxics: {type(exc).__name__}: {exc}')
        gates_to_release = [f'{case_id}_go']
        if wf_staged is not None:
            gates_to_release.append(wf_staged.sync_wf_gate)
        for gate in gates_to_release:
            try:
                tier2_env.write_gate(run_id, gate)
            except OSError as exc:
                cleanup_errors.append(f'L25 gate {gate}: {type(exc).__name__}: {exc}')
        for svc, spont in (
            ('reaper', ExitExpectation.CLEAN_STOP),
            (
                'worker',
                ExitExpectation.CLEAN_OR_FAIL_CLOSED
                if setup_error is not None or post_fault_error is not None
                else ExitExpectation.FAIL_CLOSED,
            ),
        ):
            try:
                await asyncio.to_thread(
                    tier2_env.stop_service_recorded,
                    svc,
                    running_expectation=ExitExpectation.CLEAN_STOP,
                    spontaneous_expectation=spont,
                )
            except CLEANUP_OPERATIONAL_ERRORS as exc:
                cleanup_errors.append(f'L25 stop {svc}: {type(exc).__name__}: {exc}')
        if not (primary_killed_fenced and not standby_promoted):
            try:
                leftovers = await asyncio.to_thread(tier2_env.wait_worker_backends_gone)
                if leftovers:
                    cleanup_errors.append(f'L25 leftover worker/reaper backends: {leftovers}')
            except CLEANUP_OPERATIONAL_ERRORS as exc:
                cleanup_errors.append(f'L25 leftover backend check: {type(exc).__name__}: {exc}')

    all_repl_toxic_verified = (
        sync_probes.plain_send.repl_latency_toxic_verified
        and sync_probes.keyed_send.repl_latency_toxic_verified
        and sync_probes.task_end.repl_latency_toxic_verified
        and wf_repl_latency_toxic_verified
    )
    all_pre_kill_sync_ready = (
        sync_probes.plain_send.pre_kill_sync_ready
        and sync_probes.keyed_send.pre_kill_sync_ready
        and sync_probes.task_end.pre_kill_sync_ready
        and wf_pre_kill_sync_ready
    )
    all_pre_kill_flushed = (
        sync_probes.plain_send.pre_kill_standby_flushed_to_primary
        and sync_probes.keyed_send.pre_kill_standby_flushed_to_primary
        and sync_probes.task_end.pre_kill_standby_flushed_to_primary
        and wf_pre_kill_standby_flushed_to_primary
    )
    all_sync_kills_fenced_and_promoted = (
        sync_probes.plain_send.error is None
        and sync_probes.plain_send.primary_killed_fenced
        and sync_probes.plain_send.standby_promoted_new_timeline
        and sync_probes.keyed_send.error is None
        and sync_probes.keyed_send.primary_killed_fenced
        and sync_probes.keyed_send.standby_promoted_new_timeline
        and sync_probes.task_end.error is None
        and sync_probes.task_end.primary_killed_fenced
        and sync_probes.task_end.standby_promoted_new_timeline
    )
    sync_burst = SyncCommitBurstObservation(
        repl_latency_toxic_ms=repl_bounds.repl_latency_ms,
        repl_latency_toxic_verified=all_repl_toxic_verified,
        min_sync_ack_wait_s=repl_bounds.min_sync_ack_wait_s,
        plain_send_ack_wait_s=sync_probes.plain_send.ack_wait_s,
        keyed_send_ack_wait_s=sync_probes.keyed_send.ack_wait_s,
        task_end_ack_wait_s=sync_probes.task_end.ack_wait_s,
        wf_advance_ack_wait_s=wf_ack_wait_s,
        plain_send_before_kill_s=sync_probes.plain_send.before_kill_s,
        keyed_send_before_kill_s=sync_probes.keyed_send.before_kill_s,
        task_end_before_kill_s=sync_probes.task_end.before_kill_s,
        wf_advance_before_kill_s=wf_before_kill_s,
        pre_kill_sync_ready=all_pre_kill_sync_ready,
        pre_kill_standby_flushed_to_primary=all_pre_kill_flushed,
        pre_kill_flush_lsn=pre_kill_flush_lsn,
        pre_kill_primary_flush_lsn=pre_kill_primary_flush_lsn,
        plain_send_survived=sync_probes.plain_send.survived,
        keyed_send_survived=sync_probes.keyed_send.survived,
        task_end_survived=sync_probes.task_end.survived,
        wf_advance_survived=burst_wf_survived,
        all_sync_kills_fenced_and_promoted=all_sync_kills_fenced_and_promoted,
    )
    obs = L25Observation(
        expected_held_tasks=L25_HELD_TASK_COUNT,
        regain_bound_s=window.regain_bound_s,
        owner_gone_span_s=window.owner_gone_span_s,
        exit_lower_bound_s=window.exit_lower_bound_s,
        exit_upper_bound_s=window.exit_upper_bound_s,
        actual_worker_outage_s=actual_worker_outage_s,
        pre_sync_primary_ready=pre_sync_primary_ready,
        pre_primary_timeline=pre_primary_timeline,
        pre_standby_in_recovery=pre_standby_in_recovery,
        pre_worker_lock_held=pre_worker_lock_held,
        pre_reaper_lock_held=pre_reaper_lock_held,
        pre_worker_generation=pre_worker_generation,
        pre_reaper_generation=pre_reaper_generation,
        pre_completed_task_ok=pre_completed_task_ok,
        pre_keyed_send_ok=pre_keyed_send_ok,
        pre_completed_workflow_ok=pre_completed_workflow_ok,
        held_tasks_started_before_fault=held_tasks_started_before_fault,
        returning_markers_match_sent=returning_markers_match_sent,
        sync_burst=sync_burst,
        async_control=async_ctrl,
        primary_killed_fenced=primary_killed_fenced,
        primary_remained_fenced=primary_remained_fenced,
        standby_promoted=standby_promoted,
        post_standby_in_recovery=post_standby_in_recovery,
        post_standby_timeline=post_standby_timeline,
        pg_promoted_epoch=pg_promoted_epoch,
        worker_proxies_disabled_during_outage=worker_proxies_disabled_during_outage,
        reaper_proxies_repointed_verified=reaper_proxies_repointed_verified,
        worker_proxies_repointed_verified=worker_proxies_repointed_verified,
        reaper_repointed_and_regained_lock=reaper_repointed_and_regained_lock,
        post_reaper_generation=post_reaper_generation,
        metrics_scraped_before_exit=metrics_scraped_before_exit,
        held_ends_before_exit=held_ends_before_exit,
        ended_bodies_count_before_exit=ended_bodies_count_before_exit,
        live_tasks_at_fault=live_tasks_at_fault,
        worker_exited_during_fault=worker_exited_during_fault,
        worker_exit_code=worker_exit_code,
        worker_restart_count=worker_restart_delta,
        time_to_worker_exit_s=time_to_worker_exit_s,
        pg_worker_exit_epoch=pg_worker_exit_epoch,
        peer_recovered_while_worker_alive=peer_recovered_while_worker_alive,
        recovered_before_exit_count=recovered_before_exit_count,
        recovered_in_ambiguous_exit_slice_count=recovered_in_ambiguous_exit_slice_count,
        recovered_after_exit_count=recovered_after_exit_count,
        terminal_epochs_proven=terminal_epochs_proven,
        never_recovered_count=never_recovered_count,
        recovered_count=recovered_count,
        worker_crashed_count=worker_crashed_count,
        single_attempt_tasks_count=single_attempt_tasks_count,
        recovery_recorded_tasks_count=recovery_recorded_tasks_count,
        owner_gone_evidence_count=owner_gone_evidence_count,
        owner_gone_lock_free_epochs_parsed_count=owner_gone_lock_free_epochs_parsed_count,
        owner_gone_lock_free_after_promotion_count=owner_gone_lock_free_after_promotion_count,
        owner_gone_not_eligible_before_exit_count=owner_gone_not_eligible_before_exit_count,
        owner_gone_terminal_after_span_count=owner_gone_terminal_after_span_count,
        owner_gone_terminal_after_promotion_span_count=owner_gone_terminal_after_promotion_span_count,
        beat_age_evidence_count=beat_age_evidence_count,
        evidence_kinds=tuple(evidence_kinds),
        pre_completed_task_preserved=pre_completed_task_preserved,
        pre_keyed_send_preserved=pre_keyed_send_preserved,
        pre_completed_workflow_preserved=pre_completed_workflow_preserved,
        reaper_running_after=reaper_running_after,
        reaper_restart_count=reaper_restart_delta,
        setup_failed=setup_error is not None,
        post_fault_error=post_fault_error,
    )

    dec_no_loss = decide_l25_no_loss_verdict(obs)
    dec_past_bound = decide_l25_past_bound_verdict(obs)

    duration_s = round(time.monotonic() - started, 2)
    precondition_label = (
        f'Linux Docker host (Docker socket); PostgreSQL sync streaming '
        f'(fsync=on, synchronous_commit=on, synchronous_standby_names={REQUIRED_SYNC_STANDBY_NAMES!r}); '
        f'profile={timing.name} (RB={window.regain_bound_s:g}s, '
        f'owner_gone_span={window.owner_gone_span_s:g}s, '
        f'exit_bounds=[{window.exit_lower_bound_s:g},{window.exit_upper_bound_s:g}]s)'
    )
    shared_metrics: dict[str, Any] = {
        'profile': timing.name,
        'clocks': CLOCK_DOCUMENTATION,
        'setup_error': setup_error,
        'post_fault_error': post_fault_error,
        'pre_primary_timeline': pre_primary_timeline,
        'post_standby_timeline': post_standby_timeline,
        'pg_promoted_epoch': pg_promoted_epoch,
        'primary_remained_fenced': primary_remained_fenced,
        'actual_worker_outage_s': actual_worker_outage_s,
        'regain_bound_s': window.regain_bound_s,
        'owner_gone_span_s': window.owner_gone_span_s,
        'exit_lower_bound_s': window.exit_lower_bound_s,
        'exit_upper_bound_s': window.exit_upper_bound_s,
        'worker_exit_code': worker_exit_code,
        'time_to_worker_exit_s': time_to_worker_exit_s,
        'docker_exit_elapsed_s': docker_exit_elapsed_s,
        'pre_reaper_generation': pre_reaper_generation,
        'post_reaper_generation': post_reaper_generation,
        'owner_gone_evidence_count': owner_gone_evidence_count,
        'owner_gone_lock_free_after_promotion_count': owner_gone_lock_free_after_promotion_count,
        'owner_gone_terminal_after_span_count': owner_gone_terminal_after_span_count,
        'owner_gone_terminal_after_promotion_span_count': owner_gone_terminal_after_promotion_span_count,
        'recovered_after_exit_count': recovered_after_exit_count,
        'recovered_before_exit_count': recovered_before_exit_count,
        'recovered_in_ambiguous_exit_slice_count': recovered_in_ambiguous_exit_slice_count,
        'beat_age_evidence_count': beat_age_evidence_count,
        'tasks': task_summaries,
        'sync_burst': {
            'end_write_deadline_ms': repl_bounds.end_write_deadline_ms,
            'repl_latency_toxic_ms': repl_bounds.repl_latency_ms,
            'min_sync_ack_wait_s': repl_bounds.min_sync_ack_wait_s,
            'repl_latency_toxic_verified': sync_burst.repl_latency_toxic_verified,
            'all_sync_kills_fenced_and_promoted': sync_burst.all_sync_kills_fenced_and_promoted,
            'probe_errors': {
                'plain_send': sync_probes.plain_send.error,
                'keyed_send': sync_probes.keyed_send.error,
                'task_end': sync_probes.task_end.error,
            },
            'ack_waits_s': {
                'plain_send': sync_burst.plain_send_ack_wait_s,
                'keyed_send': sync_burst.keyed_send_ack_wait_s,
                'task_end': sync_burst.task_end_ack_wait_s,
                'wf_advance': sync_burst.wf_advance_ack_wait_s,
            },
            'before_kill_s': {
                'plain_send': sync_burst.plain_send_before_kill_s,
                'keyed_send': sync_burst.keyed_send_before_kill_s,
                'task_end': sync_burst.task_end_before_kill_s,
                'wf_advance': sync_burst.wf_advance_before_kill_s,
            },
            'pre_kill_sync_ready': sync_burst.pre_kill_sync_ready,
            'pre_kill_standby_flushed_to_primary': sync_burst.pre_kill_standby_flushed_to_primary,
            'pre_kill_flush_lsn': pre_kill_flush_lsn,
            'pre_kill_primary_flush_lsn': pre_kill_primary_flush_lsn,
            'survived': {
                'plain_send': sync_burst.plain_send_survived,
                'keyed_send': sync_burst.keyed_send_survived,
                'task_end': sync_burst.task_end_survived,
                'wf_advance': sync_burst.wf_advance_survived,
            },
        },
        'async_control': {
            'max_async_ack_wait_s': repl_bounds.max_async_ack_wait_s,
            'control_error': async_ctrl.control_error,
            'async_primary_verified': async_ctrl.async_primary_verified,
            'repl_latency_toxic_verified': async_ctrl.repl_latency_toxic_verified,
            'ack_waits_s': {
                'plain_send': async_ctrl.plain_send_ack_wait_s,
                'keyed_send': async_ctrl.keyed_send_ack_wait_s,
                'task_end': async_ctrl.task_end_ack_wait_s,
                'wf_advance': async_ctrl.wf_advance_ack_wait_s,
            },
            'all_commits_within_d_of_kill': async_ctrl.all_commits_within_d_of_kill,
            'lost': {
                'plain_send': async_ctrl.lost_plain_send,
                'keyed_send': async_ctrl.lost_keyed_send,
                'task_end': async_ctrl.lost_task_end,
                'wf_advance': async_ctrl.lost_wf_advance,
            },
        },
        'cleanup_errors': cleanup_errors,
    }

    cleanup_suffix = f'; cleanup_errors={cleanup_errors}' if cleanup_errors else ''
    err_prefix = (
        f'SETUP_FAILED: {setup_error}'
        if setup_error is not None
        else (f'INCONCLUSIVE (post-fault error): {post_fault_error}' if post_fault_error is not None else None)
    )

    no_loss_summary = (
        f'{err_prefix} [reason={dec_no_loss.reason}]{cleanup_suffix}'
        if err_prefix is not None
        else (
            f'timeline={pre_primary_timeline}->{post_standby_timeline} fenced={primary_remained_fenced} '
            f'repl_D={repl_bounds.repl_latency_ms}ms sync_waits=({sync_burst.plain_send_ack_wait_s},'
            f'{sync_burst.keyed_send_ack_wait_s},{sync_burst.task_end_ack_wait_s},'
            f'{sync_burst.wf_advance_ack_wait_s})s async_lost=({async_ctrl.lost_plain_send},'
            f'{async_ctrl.lost_keyed_send},{async_ctrl.lost_task_end},{async_ctrl.lost_wf_advance}) '
            f'before_kill=({sync_burst.plain_send_before_kill_s},{sync_burst.keyed_send_before_kill_s},'
            f'{sync_burst.task_end_before_kill_s},{sync_burst.wf_advance_before_kill_s})s '
            f'survived=({sync_burst.plain_send_survived},{sync_burst.keyed_send_survived},'
            f'{sync_burst.task_end_survived},{sync_burst.wf_advance_survived}) '
            f'pre_preserved=({pre_completed_task_preserved},{pre_keyed_send_preserved},{pre_completed_workflow_preserved}) '
            f'[reason={dec_no_loss.reason}]{cleanup_suffix}'
        )
    )
    past_bound_summary = (
        f'{err_prefix} [reason={dec_past_bound.reason}]{cleanup_suffix}'
        if err_prefix is not None
        else (
            f'timeline={pre_primary_timeline}->{post_standby_timeline} '
            f'outage={actual_worker_outage_s}s(>=exit_upper={window.exit_upper_bound_s:g}s) '
            f'held_only={held_ends_before_exit}/{live_tasks_at_fault} '
            f'exit={worker_exit_code}@{time_to_worker_exit_s}s '
            f'(bound=[{window.exit_lower_bound_s:g},{window.exit_upper_bound_s:g}]s) '
            f'reaper_gen={pre_reaper_generation}->{post_reaper_generation} '
            f'owner_gone={owner_gone_evidence_count}/{L25_HELD_TASK_COUNT} '
            f'(after_exit={recovered_after_exit_count}, after_prom_span={owner_gone_terminal_after_promotion_span_count}, '
            f'beat_age={beat_age_evidence_count}) [reason={dec_past_bound.reason}]{cleanup_suffix}'
        )
    )

    rec_no_loss = RowRecord(
        row='L25-no-loss',
        fault=(
            f'SIGKILL sync primary (fenced) strictly within D={repl_bounds.repl_latency_s:g}s '
            f'(< end_write_deadline={repl_bounds.end_write_deadline_ms}ms) of every '
            f'claimed commit kind (plain send, keyed send, task end, workflow advance) + long worker '
            f'partition ({window.nominal_outage_s:g}s >= exit_upper={window.exit_upper_bound_s:g}s) '
            f'+ paired async control'
        ),
        invariant=(
            f'Zero lost sync commits across long failover (each of 4 kinds waits >= '
            f'{repl_bounds.min_sync_ack_wait_s:g}s and survives; paired async control acks < '
            f'{repl_bounds.max_async_ack_wait_s:g}s and loses 4/4); pre-failover workflow/tasks '
            f'preserved and partitioned held-end tasks accounted for with 1 attempt each'
        ),
        clients='Python',
        precondition=precondition_label,
        verdict=dec_no_loss.verdict,
        calibrated=is_default_bounds,
        summary=no_loss_summary,
        duration_s=duration_s,
        invariants_ok=True,
        fault_proof=dec_no_loss.fault_proof,
        doc_limit_ref=dec_no_loss.doc_limit_ref,
        metrics={**shared_metrics, 'verdict_reason': dec_no_loss.reason},
    )
    rec_past_bound = RowRecord(
        row='L25-past-bound',
        fault=(
            f'SIGKILL sync primary (fenced), promote pg_standby, partition worker for derived '
            f'{window.nominal_outage_s:g}s (>= exit_upper={window.exit_upper_bound_s:g}s) with '
            f'{L25_HELD_TASK_COUNT} ISOLATED held ends only'
        ),
        invariant=(
            'Worker self-stops with exit 5 within derived [exit_lower, exit_upper] (from 0.9.0 '
            'self_stop_after and beat_interval); repointed peer reaper declares it dead after '
            'death_span and recovers both tasks as FAILED/ATTEMPT_LOST_WITH_WORKER (1 attempt, '
            'recorded by recovery) strictly after worker exit 5 and after pg_promoted_epoch + death_span'
        ),
        clients='Python',
        precondition=precondition_label,
        verdict=dec_past_bound.verdict,
        calibrated=is_default_bounds,
        summary=past_bound_summary,
        duration_s=duration_s,
        invariants_ok=True,
        fault_proof=dec_past_bound.fault_proof,
        doc_limit_ref=dec_past_bound.doc_limit_ref,
        metrics={**shared_metrics, 'verdict_reason': dec_past_bound.reason},
    )

    if primary_killed_fenced and not standby_promoted:
        tier2_env.capture_logs('L25')
        for rec in (rec_no_loss, rec_past_bound):
            rec.invariants_ok = False
            tier2_env.reporter.record(rec)
        if tier2_env.assert_all_green:
            pytest.fail(
                f'L25 aborted before standby promotion: post_fault_error={post_fault_error!r}, '
                f'cleanup_errors={cleanup_errors}',
            )
    else:
        await tier2_env.verify_and_record_many(
            (rec_no_loss, rec_past_bound),
            log_prefix='L25',
            expected_task_ids=expected_task_ids,
            expected_workflow_ids=expected_workflow_ids,
            final_exit_expectation=(
                ExitExpectation.CLEAN_OR_FAIL_CLOSED
                if setup_error is not None or post_fault_error is not None
                else ExitExpectation.FAIL_CLOSED
            ),
        )
    if cleanup_errors:
        pytest.fail(
            f'L25 cleanup errors beside verdicts '
            f'({rec_no_loss.verdict.value}, {rec_past_bound.verdict.value}): {cleanup_errors}',
        )


# --------------------------------------------------------------------------- #
# L24-deadline-below-rtt: sync replication RTT D > profile end-write deadline
# --------------------------------------------------------------------------- #


@pytest.mark.fault_row('L24-deadline-below-rtt')
@pytest.mark.asyncio(loop_scope='session')
async def test_l24_deadline_below_rtt_no_acknowledged_loss(tier2_env: Tier2FaultEnv) -> None:
    """L24 sub-case: D strictly above profile end-write deadline triggers cancel + replay without acknowledged loss."""
    started = time.monotonic()
    timing = tier2_env.timing
    is_default_bounds = timing.name == 'default-bounds'
    bounds = derive_l24_deadline_below_rtt_bounds(timing)
    hold_timeout_s = max(HOLD_TIMEOUT_MIN_S, bounds.repl_latency_s + HOLD_TIMEOUT_MARGIN_S)

    run_id = tier2_env.new_run_id('l24_drtt')
    end_label = f'l24_drtt_{run_id[-6:]}'
    end_gate = 'l24_drtt_go'
    expected_result = f'{end_label}:END'
    expected_task_ids: list[str] = []
    cleanup_errors: list[str] = []
    metrics_client = WorkerMetricsClient(
        tier2_env.worker_metrics_url,
        timeout_s=METRICS_SCRAPE_TIMEOUT_S,
    )

    setup_error: str | None = None
    post_fault_error: str | None = None

    pre_sync_primary_ready = False
    pre_primary_timeline = 0
    worker_restart_base = 0
    baseline_retries = 0
    end_handle: TaskHandle | None = None
    end_tid = ''

    repl_latency_toxic_verified = False
    syncrep_wait_observed = False
    t_first_syncrep_mono: float | None = None
    elapsed_syncrep_to_kill_s: float | None = None
    metrics_scraped_pre_kill = False
    finalize_retries_delta = 0
    held_ends_pre_kill = 0
    ack_before_kill = False

    primary_killed_fenced = False
    primary_kill_state: ContainerState | None = None
    primary_remained_fenced = False
    standby_promoted_new_timeline = False
    post_standby_timeline = 0
    pre_repoint_completed = False
    proxy_repoint_verified = False
    worker_alive_zero_restarts = False

    final_completed = False
    final_result_exact = False
    final_attempt_count = 0
    final_recorded_by_recovery = False
    ack_after_promotion = False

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

            # 2. Start worker and stage one gated SHARED_ASYNC task.
            await tier2_env.start_worker_ready()
            worker_restart_base = (await asyncio.to_thread(tier2_env.docker.inspect, 'worker')).restart_count

            sent_end = await send_task(
                fault_l36_wf_step_shared_async,
                run_id=run_id,
                wf_label=end_label,
                step='END',
                gate_name=end_gate,
                sleep_ms=0,
                hold_timeout_s=hold_timeout_s,
            )
            if not is_ok(sent_end):
                raise _PreFaultSetupError(f'L24-deadline-below-rtt stage send failed: {sent_end}')
            end_handle = sent_end.ok_value
            end_tid = str(end_handle.task_id)
            expected_task_ids.append(end_tid)

            await tier2_env.wait_marker_async(
                run_id,
                f'{end_label}_END_ready.json',
                timeout_s=MARKER_READY_TIMEOUT_S,
            )

            base_ok, base_retries, _ = await asyncio.to_thread(
                _scrape_phase1_finalize_retries_and_held,
                metrics_client,
            )
            if not base_ok:
                raise _PreFaultSetupError('Baseline scrape of worker /metrics failed')
            baseline_retries = base_retries

            # Warm runner broker pool before installing latency D_above.
            await _read_task_detail_retry(end_handle.task_id)
        except (_PreFaultSetupError, *_OPERATIONAL_ERRORS) as exc:
            setup_error = f'{type(exc).__name__}: {exc}'

        if setup_error is None:
            tier2_env.mark_fault_injected(
                f'L24-deadline-below-rtt (deadline={bounds.end_write_deadline_ms}ms < '
                f'D={bounds.repl_latency_ms}ms, observe={bounds.observe_after_syncrep_s:g}s)',
            )
            try:
                assert end_handle is not None
                repl_latency_toxic_verified = await _install_repl_latency_proven(
                    tier2_env,
                    latency_ms=bounds.repl_latency_ms,
                )
                tier2_env.write_gate(run_id, end_gate)

                # Wait for perennial_complete_tasks_fused to enter SyncRepWaitForLSN on primary.
                syncrep_deadline = time.monotonic() + DEADLINE_BELOW_RTT_SYNCREP_WAIT_TIMEOUT_S
                while time.monotonic() < syncrep_deadline:
                    if await asyncio.to_thread(
                        has_sync_rep_waiter_matching,
                        tier2_env.primary_direct_db_url,
                        query_substring=COMPLETE_TASKS_QUERY_SUBSTRING,
                    ):
                        t_first_syncrep_mono = time.monotonic()
                        syncrep_wait_observed = True
                        break
                    if _attempt_completed_event_seen(tier2_env, end_tid):
                        ack_before_kill = True
                        break
                    await asyncio.sleep(BURST_POLL_S)

                # Observe across WorkDeadline cancel + 0.5 s replay backoff + replay execution,
                # breaking immediately if AttemptRecordCompleted is emitted prematurely before D.
                if syncrep_wait_observed and t_first_syncrep_mono is not None:
                    observe_until = t_first_syncrep_mono + bounds.observe_after_syncrep_s
                    while True:
                        if _attempt_completed_event_seen(tier2_env, end_tid):
                            ack_before_kill = True
                        ok_now, retries_now, held_now = await asyncio.to_thread(
                            _scrape_phase1_finalize_retries_and_held,
                            metrics_client,
                        )
                        if ok_now:
                            metrics_scraped_pre_kill = True
                            finalize_retries_delta = max(
                                finalize_retries_delta,
                                retries_now - baseline_retries,
                            )
                            held_ends_pre_kill = held_now
                        if ack_before_kill:
                            break
                        remaining = observe_until - time.monotonic()
                        if remaining <= ZERO_SECONDS_S:
                            break
                        await asyncio.sleep(min(HELD_ENDS_POLL_S, remaining))

                    if _attempt_completed_event_seen(tier2_env, end_tid):
                        ack_before_kill = True
                    ok_final, retries_final, held_final = await asyncio.to_thread(
                        _scrape_phase1_finalize_retries_and_held,
                        metrics_client,
                    )
                    if ok_final:
                        metrics_scraped_pre_kill = True
                        finalize_retries_delta = max(
                            finalize_retries_delta,
                            retries_final - baseline_retries,
                        )
                        held_ends_pre_kill = held_final

                # Disable all proxies while primary is reachable, then SIGKILL primary strictly < D.
                await _disable_proxies(tier2_env, ALL_PROXIES)
                t_kill_mono = time.monotonic()
                primary_killed_fenced, primary_kill_state = await _kill_and_fence_primary(tier2_env)
                if t_first_syncrep_mono is not None:
                    elapsed_syncrep_to_kill_s = round(t_kill_mono - t_first_syncrep_mono, 3)

                # Promote synchronous standby without forcing CHECKPOINT.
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

                # Repoint producer-pg ONLY first to inspect standby state BEFORE worker reconnects.
                prod_repointed = await asyncio.to_thread(
                    tier2_env.repoint_proxies,
                    PRODUCER_PROXIES,
                    upstream=STANDBY_UPSTREAM,
                    enabled=True,
                )
                if not prod_repointed:
                    raise RuntimeError('L24-deadline-below-rtt producer-pg repoint read-back failed')
                pre_repoint_detail = await _read_task_detail_retry(end_handle.task_id)
                pre_repoint_completed = (
                    pre_repoint_detail is not None
                    and pre_repoint_detail.task_row.status == 'COMPLETED'
                )

                # Now repoint worker proxies so the surviving worker flushes its held end once.
                worker_repointed = await asyncio.to_thread(
                    tier2_env.repoint_proxies,
                    WORKER_PROXIES,
                    upstream=STANDBY_UPSTREAM,
                    enabled=True,
                )
                proxy_repoint_verified = prod_repointed and worker_repointed

                terminal_wait_s = max(
                    DEADLINE_BELOW_RTT_TERMINAL_WAIT_MIN_S,
                    timing.check_interval_s + TERMINAL_WAIT_MARGIN_S,
                )
                read, detail, timed_out = await _wait_task_read_bounded(
                    end_handle,
                    timeout_s=terminal_wait_s,
                )
                if not timed_out and detail is not None:
                    final_completed = detail.task_row.status == 'COMPLETED'
                    final_result_exact = (
                        isinstance(read, Ok)
                        and isinstance(read.ok_value, Succeeded)
                        and read.ok_value.value == expected_result
                    )
                    final_attempt_count = len(detail.attempts)
                    final_recorded_by_recovery = bool(
                        detail.attempts
                        and attempt_recorded_by_kind(detail.attempts[0].phases) == 'recovery',
                    )

                ack_deadline = time.monotonic() + DEADLINE_BELOW_RTT_ACK_POLL_TIMEOUT_S
                while time.monotonic() < ack_deadline:
                    if _attempt_completed_event_seen(tier2_env, end_tid):
                        ack_after_promotion = True
                        break
                    await asyncio.sleep(BURST_POLL_S)

                primary_after = await asyncio.to_thread(tier2_env.docker.inspect, 'pg-primary')
                primary_remained_fenced = is_primary_fence_intact(primary_kill_state, primary_after)
                worker_after = await asyncio.to_thread(tier2_env.docker.inspect, 'worker')
                worker_alive_zero_restarts = (
                    worker_after.running and (worker_after.restart_count - worker_restart_base) == 0
                )
            except _OPERATIONAL_ERRORS as exc:
                post_fault_error = f'{type(exc).__name__}: {exc}'
    finally:
        if not primary_killed_fenced:
            try:
                await asyncio.to_thread(tier2_env.toxiproxy.clear_toxics, REPL_PROXY_NAME)
            except CLEANUP_OPERATIONAL_ERRORS as exc:
                cleanup_errors.append(f'L24-deadline-below-rtt clear pg-repl toxics: {type(exc).__name__}: {exc}')
        try:
            tier2_env.write_gate(run_id, end_gate)
        except OSError as exc:
            cleanup_errors.append(f'L24-deadline-below-rtt gate {end_gate}: {type(exc).__name__}: {exc}')
        try:
            await asyncio.to_thread(
                tier2_env.stop_service_recorded,
                'worker',
                running_expectation=ExitExpectation.CLEAN_STOP,
                spontaneous_expectation=ExitExpectation.CLEAN_OR_FAIL_CLOSED,
            )
        except CLEANUP_OPERATIONAL_ERRORS as exc:
            cleanup_errors.append(f'L24-deadline-below-rtt stop worker: {type(exc).__name__}: {exc}')
        if not (primary_killed_fenced and not standby_promoted_new_timeline):
            try:
                leftovers = await asyncio.to_thread(tier2_env.wait_worker_backends_gone)
                if leftovers:
                    cleanup_errors.append(f'L24-deadline-below-rtt leftover worker backends: {leftovers}')
            except CLEANUP_OPERATIONAL_ERRORS as exc:
                cleanup_errors.append(f'L24-deadline-below-rtt leftover backend check: {type(exc).__name__}: {exc}')

    obs = L24DeadlineBelowRttObservation(
        setup_failed=setup_error is not None,
        post_fault_error=post_fault_error,
        pre_sync_primary_ready=pre_sync_primary_ready,
        end_write_deadline_ms=bounds.end_write_deadline_ms,
        repl_latency_ms=bounds.repl_latency_ms,
        repl_latency_toxic_verified=repl_latency_toxic_verified,
        syncrep_wait_observed=syncrep_wait_observed,
        elapsed_syncrep_to_kill_s=elapsed_syncrep_to_kill_s,
        metrics_scraped_pre_kill=metrics_scraped_pre_kill,
        finalize_retries_delta=finalize_retries_delta,
        held_ends_pre_kill=held_ends_pre_kill,
        ack_before_kill=ack_before_kill,
        primary_killed_fenced=primary_killed_fenced,
        primary_remained_fenced=primary_remained_fenced,
        standby_promoted_new_timeline=standby_promoted_new_timeline,
        pre_primary_timeline=pre_primary_timeline,
        post_standby_timeline=post_standby_timeline,
        pre_repoint_completed=pre_repoint_completed,
        proxy_repoint_verified=proxy_repoint_verified,
        worker_alive_zero_restarts=worker_alive_zero_restarts,
        final_completed=final_completed,
        final_result_exact=final_result_exact,
        final_attempt_count=final_attempt_count,
        final_recorded_by_recovery=final_recorded_by_recovery,
        ack_after_promotion=ack_after_promotion,
    )
    decision = decide_l24_deadline_below_rtt_verdict(obs)

    duration_s = round(time.monotonic() - started, 2)
    precondition_label = (
        f'Linux Docker host (Docker socket); PostgreSQL sync streaming '
        f'(fsync=on, synchronous_commit=on, synchronous_standby_names={REQUIRED_SYNC_STANDBY_NAMES!r}); '
        f'profile={timing.name} (end_write_deadline={bounds.end_write_deadline_ms}ms < '
        f'repl_D={bounds.repl_latency_ms}ms, observe={bounds.observe_after_syncrep_s:g}s)'
    )
    cleanup_suffix = f'; cleanup_errors={cleanup_errors}' if cleanup_errors else ''
    err_prefix = (
        f'SETUP_FAILED: {setup_error}'
        if setup_error is not None
        else (f'INCONCLUSIVE (post-fault error): {post_fault_error}' if post_fault_error is not None else None)
    )
    summary = (
        f'{err_prefix} [reason={decision.reason}]{cleanup_suffix}'
        if err_prefix is not None
        else (
            f'timeline={pre_primary_timeline}->{post_standby_timeline} fenced={primary_remained_fenced} '
            f'deadline={bounds.end_write_deadline_ms}ms<repl_D={bounds.repl_latency_ms}ms '
            f'syncrep_to_kill={elapsed_syncrep_to_kill_s}s retries_delta={finalize_retries_delta} '
            f'held_pre_kill={held_ends_pre_kill} ack_before_kill={ack_before_kill} '
            f'pre_repoint_completed={pre_repoint_completed} '
            f'final_completed={final_completed}(att={final_attempt_count},exact={final_result_exact},'
            f'recovery={final_recorded_by_recovery}) worker_alive={worker_alive_zero_restarts} '
            f'ack_after_prom={ack_after_promotion} [reason={decision.reason}]{cleanup_suffix}'
        )
    )
    rec = RowRecord(
        row='L24-deadline-below-rtt',
        fault=(
            f'Install pg-repl latency D={bounds.repl_latency_s:g}s strictly above profile '
            f'end_write_deadline={bounds.end_write_deadline_s:g}s so perennial_complete_tasks_fused '
            f'cancels SyncRepWaitForLSN and replays, then SIGKILL & fence sync primary strictly < D'
        ),
        invariant=(
            'Worker never emits AttemptRecordCompleted for an un-replicated end across '
            'WorkDeadline cancel + replay; end stays held (held_ends >= 1, retries_delta >= 1) '
            'and completes once with exact result after standby promotion with 0 worker restarts'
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
            'clocks': CLOCK_DOCUMENTATION,
            'setup_error': setup_error,
            'post_fault_error': post_fault_error,
            'end_write_deadline_ms': bounds.end_write_deadline_ms,
            'repl_latency_ms': bounds.repl_latency_ms,
            'observe_after_syncrep_s': bounds.observe_after_syncrep_s,
            'repl_latency_toxic_verified': repl_latency_toxic_verified,
            'syncrep_wait_observed': syncrep_wait_observed,
            'elapsed_syncrep_to_kill_s': elapsed_syncrep_to_kill_s,
            'metrics_scraped_pre_kill': metrics_scraped_pre_kill,
            'finalize_retries_delta': finalize_retries_delta,
            'held_ends_pre_kill': held_ends_pre_kill,
            'ack_before_kill': ack_before_kill,
            'pre_primary_timeline': pre_primary_timeline,
            'post_standby_timeline': post_standby_timeline,
            'primary_remained_fenced': primary_remained_fenced,
            'pre_repoint_completed': pre_repoint_completed,
            'proxy_repoint_verified': proxy_repoint_verified,
            'worker_alive_zero_restarts': worker_alive_zero_restarts,
            'final_completed': final_completed,
            'final_result_exact': final_result_exact,
            'final_attempt_count': final_attempt_count,
            'final_recorded_by_recovery': final_recorded_by_recovery,
            'ack_after_promotion': ack_after_promotion,
            'verdict_reason': decision.reason,
            'cleanup_errors': cleanup_errors,
        },
    )

    if primary_killed_fenced and not standby_promoted_new_timeline:
        tier2_env.capture_logs('L24-deadline-below-rtt')
        rec.invariants_ok = False
        tier2_env.reporter.record(rec)
        if tier2_env.assert_all_green:
            pytest.fail(
                f'L24-deadline-below-rtt aborted before standby promotion: '
                f'post_fault_error={post_fault_error!r}, cleanup_errors={cleanup_errors}',
            )
    else:
        await tier2_env.verify_and_record_many(
            (rec,),
            log_prefix='L24-deadline-below-rtt',
            expected_task_ids=expected_task_ids,
            final_exit_expectation=ExitExpectation.CLEAN_STOP,
        )
    if cleanup_errors:
        pytest.fail(
            f'L24-deadline-below-rtt cleanup errors beside verdict {rec.verdict.value}: '
            f'{cleanup_errors}',
        )
