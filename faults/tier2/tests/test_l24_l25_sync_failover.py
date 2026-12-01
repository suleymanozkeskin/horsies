"""Tier 2 Fault Rows L24 and L25: synchronous PostgreSQL failover below tolerance and past regain bound.

- ``L24`` (``owner-gone-rule/failover``, ``sync-replication-no-loss/short-failover``,
  ``liveness-after-failover/regain``): ``SIGKILL`` the synchronous primary (staying dead/fenced),
  promote the streaming synchronous standby (``fsync=on``, ``synchronous_commit=on``,
  ``synchronous_standby_names='FIRST 1 (pg_standby)'``), hold client proxies disabled for
  ``6s`` (``fast``) / ``45s`` (``default-bounds``) — strictly below declared ``T`` (``8s`` / ``60s``)
  — then repoint all proxies to the promoted standby. Proves zero lost commits (pre-failover send,
  keyed send replay, completed task, completed workflow), held ends committed once after failover,
  in-flight diamond workflow phase-2 advancement on the new primary, zero exit 77/79, zero
  ``OWNER_GONE`` recovery, and both ``worker`` and ``reaper`` regaining their liveness locks with
  strictly newer generations within ``RB``.
- ``L25`` (``sync-replication-no-loss/long-failover``, ``liveness-after-failover/past-bound``):
  ``SIGKILL`` the synchronous primary (fenced), promote the synchronous standby, reconnect ``reaper``
  and producer to the promoted standby while keeping ``worker`` partitioned past ``RB``
  (``35s`` ``fast`` / ``120s`` ``default-bounds``) while ``worker`` holds ONLY finished ends
  (zero running child bodies). Strictly proves:
  (a) ``worker`` exits ``79`` (``LIVENESS_LOCK_LOST_EXIT_CODE``) within
      ``[RB - LIVENESS_PROBE_INTERVAL - margin, RB + WATCH_INTERVAL + margin]``;
  (b) peer ``reaper`` recovers both held-end tasks via ``OWNER_GONE`` strictly AFTER worker exit
      ``79`` on the promoted standby's single PostgreSQL clock and strictly AFTER ``RB + 15s``,
      never before;
  (c) zero pre-failover commits lost on the promoted standby.
"""

from __future__ import annotations

import asyncio
import time
from typing import Any, Final, assert_never
from uuid import UUID

import psycopg
import pytest

from horsies import (
    Err,
    Failed,
    Ok,
    OnError,
    ReadDatabaseError,
    ReadResult,
    ReadWaitTimeout,
    Succeeded,
    TaskError,
    TaskHandle,
    TaskNode,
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

from faults.tier1.app import instance
from faults.tier1.app.config import (
    LIVENESS_PROBE_INTERVAL_MS,
    LIVENESS_WATCH_INTERVAL_MS,
)
from faults.tier1.app.instance import (
    app,
    fault_echo,
    fault_l21_regain_finalize,
    fault_l36_wf_join,
    fault_l36_wf_step_isolated,
)
from faults.tier1.harness.db import fetch_pg_clock_epoch
from faults.tier1.harness.docker_ctl import ContainerState
from faults.tier1.harness.invariants import ExitExpectation
from faults.tier1.harness.metrics import (
    WorkerMetricsClient,
    parse_held_ends,
    parse_task_run_duration_count,
)
from faults.tier1.harness.public_api import (
    MIN_WAIT_SLICE_MS,
    TERMINAL_TASK_STATUSES,
    TERMINAL_WORKFLOW_STATUSES,
    TRANSIENT_READ_RETRY_S,
    MonitoringReadError,
    MonitoringReadErrorKind,
    count_live_tasks,
    read_task_detail,
    read_workflow_detail,
    task_attempt_started_epoch,
    task_terminal_epoch,
)
from faults.tier1.harness.report import RowRecord
from faults.tier1.harness.verdicts import (
    RecoveryEvidenceKind,
    attempt_recorded_by_kind,
    classify_recovery_evidence,
    parse_docker_rfc3339_epoch,
    parse_owner_gone_lock_free_epoch,
)
from faults.tier2.harness.replication import (
    SYNC_STANDBY_APP_NAME,
    fetch_node_role_and_timeline,
    fetch_sync_replication_snapshot,
    fetch_worker_liveness_rows,
    is_synchronous_primary_ready,
    liveness_by_worker_id,
    promote_standby,
)
from faults.tier2.harness.verdicts import (
    L24Observation,
    L25Observation,
    decide_l24_verdict,
    decide_l25_verdict,
)
from faults.tier2.tests.conftest import (
    STANDBY_UPSTREAM,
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
CLIENT_PROXIES: Final[tuple[str, ...]] = (
    'worker-pg',
    'producer-pg',
    'worker-session-pg',
    'reaper-pg',
    'reaper-session-pg',
)
WORKER_PROXIES: Final[tuple[str, ...]] = ('worker-pg', 'worker-session-pg')
REAPER_AND_PRODUCER_PROXIES: Final[tuple[str, ...]] = (
    'reaper-pg',
    'reaper-session-pg',
    'producer-pg',
)

DB_CLOCK_SKEW_S: Final = 0.5
PRIMARY_KILL_WAIT_S: Final = 15.0
STANDBY_PROMOTE_WAIT_S: Final = 30
MARKER_READY_TIMEOUT_S: Final = 45.0
MARKER_RETURNING_TIMEOUT_S: Final = 25.0
HELD_ENDS_WAIT_TIMEOUT_S: Final = 15.0
HELD_ENDS_POLL_S: Final = 0.05
METRICS_SCRAPE_TIMEOUT_S: Final = 1.0
RESULT_WAIT_SLICE_MAX_MS: Final = 5_000
TERMINAL_WAIT_MIN_S: Final = 60.0
TERMINAL_WAIT_MARGIN_S: Final = 30.0
WORKFLOW_POLL_S: Final = 0.25
WORKFLOW_WAIT_TIMEOUT_S: Final = 90.0
HOLD_TIMEOUT_MIN_S: Final = 90.0
HOLD_TIMEOUT_MARGIN_S: Final = 45.0
ZERO_SECONDS_S: Final = 0.0

# L24 short synchronous failover constants (below T: fast 6s < 8s, default-bounds 45s < 60s).
L24_HELD_TASK_COUNT: Final = 2
L24_TOTAL_HELD_ENDS: Final = L24_HELD_TASK_COUNT + 1  # +1 for inflight workflow step_a
L24_DIAMOND_NODE_COUNT: Final = 4
L24_OUTAGE_FAST_S: Final = 6.0
L24_OUTAGE_DEFAULT_S: Final = 45.0
L24_OUTAGE_LOWER_SLACK_S: Final = 0.25
L24_OUTAGE_POLL_S: Final = 0.2
L24_REGAIN_WAIT_EXTRA_S: Final = 15.0

# L25 long synchronous failover constants (past RB: fast 35s > 25s, default-bounds 120s > 95s).
L25_HELD_TASK_COUNT: Final = 2
L25_TASK_NAME: Final = 'fault_l21_regain_finalize'
L25_OUTAGE_FAST_S: Final = 35.0
L25_OUTAGE_DEFAULT_S: Final = 120.0
L25_LIVENESS_PROBE_INTERVAL_S: Final = LIVENESS_PROBE_INTERVAL_MS / 1_000.0
L25_LIVENESS_WATCH_INTERVAL_S: Final = LIVENESS_WATCH_INTERVAL_MS / 1_000.0
L25_EARLY_EXIT_MARGIN_S: Final = 1.0
L25_EXIT_POLL_LAG_BOUND_S: Final = 1.0
L25_EXIT_UPPER_MARGIN_S: Final = 1.5
L25_EXIT_POLL_S: Final = 0.25
L25_EXIT_WAIT_EXTRA_S: Final = 15.0
L25_RECOVERY_EXTRA_S: Final = 25.0
L25_OWNER_GONE_SPAN_TOLERANCE_S: Final = 1.0

_OPERATIONAL_ERRORS: Final[tuple[type[BaseException], ...]] = (
    MonitoringReadError,
    TimeoutError,
    psycopg.Error,
    OSError,
    RuntimeError,
)


class _PreFaultSetupError(RuntimeError):
    """Raised when Tier 2 setup fails before fault injection."""


def _extract_error_code_str(err: TaskError[Any]) -> str:
    code = err.code
    return str(code.value) if hasattr(code, 'value') else str(code)


def _scrape_held_ends(client: WorkerMetricsClient) -> tuple[bool, int]:
    try:
        return True, parse_held_ends(client.get_metrics_text())
    except Exception:
        return False, 0


def _scrape_held_and_ended_bodies(
    client: WorkerMetricsClient,
    *,
    task_name: str,
) -> tuple[bool, int, int]:
    try:
        text = client.get_metrics_text()
        return True, parse_held_ends(text), parse_task_run_duration_count(text, task_name=task_name)
    except Exception:
        return False, 0, 0


async def _wait_held_ends_count(
    client: WorkerMetricsClient,
    *,
    expected: int,
    timeout_s: float,
) -> tuple[bool, int]:
    deadline = time.monotonic() + timeout_s
    scraped_any = False
    max_seen = 0
    while True:
        ok, count = await asyncio.to_thread(_scrape_held_ends, client)
        if ok:
            scraped_any = True
            max_seen = max(max_seen, count)
            if count >= expected:
                return True, max_seen
        if time.monotonic() >= deadline:
            return scraped_any, max_seen
        await asyncio.sleep(HELD_ENDS_POLL_S)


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


async def _wait_task_read_bounded(
    handle: TaskHandle[Any, Any],
    *,
    timeout_s: float,
) -> tuple[ReadResult[Any, TaskError[Any]] | None, TaskDetail | None, bool]:
    """Wait boundedly via public ``TaskHandle.get_async`` and ``read_task_detail``."""
    deadline = time.monotonic() + timeout_s
    last_read: ReadResult[Any, TaskError[Any]] | None = None
    while True:
        remaining_s = deadline - time.monotonic()
        if remaining_s <= ZERO_SECONDS_S:
            detail = await read_task_detail(instance.app, handle.task_id)
            if detail is not None and detail.task_row.status in TERMINAL_TASK_STATUSES:
                return last_read, detail, False
            return last_read, detail, True
        wait_ms = min(RESULT_WAIT_SLICE_MAX_MS, max(MIN_WAIT_SLICE_MS, int(remaining_s * 1_000)))
        read = await handle.get_async(wait_ms=wait_ms)
        last_read = read
        match read:
            case Ok():
                detail = await read_task_detail(instance.app, handle.task_id)
                return read, detail, False
            case Err(err_value=ReadWaitTimeout()):
                detail = await read_task_detail(instance.app, handle.task_id)
                if detail is not None and detail.task_row.status in TERMINAL_TASK_STATUSES:
                    return read, detail, False
            case Err(err_value=ReadDatabaseError()):
                await asyncio.sleep(
                    min(TRANSIENT_READ_RETRY_S, max(ZERO_SECONDS_S, deadline - time.monotonic())),
                )
            case Err():
                detail = await read_task_detail(instance.app, handle.task_id)
                if detail is not None and detail.task_row.status in TERMINAL_TASK_STATUSES:
                    return read, detail, False
                return read, detail, True


def _build_tier2_diamond_workflow(
    *,
    run_id: str,
    wf_label: str,
    step_a_gate: str,
    hold_timeout_s: float,
) -> WorkflowSpec[str]:
    node_a = TaskNode(
        function=fault_l36_wf_step_isolated,
        kwargs={
            'run_id': run_id,
            'wf_label': wf_label,
            'step': 'A',
            'gate_name': step_a_gate,
            'sleep_ms': 0,
            'hold_timeout_s': hold_timeout_s,
        },
        node_id='step_a',
    )
    node_b = TaskNode(
        function=fault_l36_wf_step_isolated,
        kwargs={
            'run_id': run_id,
            'wf_label': wf_label,
            'step': 'B',
            'gate_name': '',
            'sleep_ms': 0,
            'hold_timeout_s': hold_timeout_s,
        },
        waits_for=[node_a],
        node_id='step_b',
    )
    node_c = TaskNode(
        function=fault_l36_wf_step_isolated,
        kwargs={
            'run_id': run_id,
            'wf_label': wf_label,
            'step': 'C',
            'gate_name': '',
            'sleep_ms': 0,
            'hold_timeout_s': hold_timeout_s,
        },
        waits_for=[node_a],
        node_id='step_c',
    )
    node_d = TaskNode(
        function=fault_l36_wf_join,
        kwargs={'wf_label': wf_label},
        waits_for=[node_b, node_c],
        args_from={'left': node_b, 'right': node_c},
        node_id='step_d',
    )
    return app.workflow(
        name=f'fault_tier2_{wf_label}',
        nodes=[node_a, node_b, node_c, node_d],
        on_error=OnError.FAIL,
        output=node_d,
        definition_key=f'fault_tier2.{wf_label}.v1',
    )


async def _read_workflow_node_detail(
    workflow_id: str,
    node_index: int,
) -> WorkflowNodeDetail | None:
    """Read per-node detail and attempt history through ``horsies.monitoring.get_workflow_node``."""
    result = await get_workflow_node(instance.app, workflow_id, node_index)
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
                f'get_workflow_node({workflow_id}, {node_index}) history contract violation: {err.message}',
            )
        case _ as unreachable:
            assert_never(unreachable)


async def _wait_workflow_terminal(
    workflow_id: UUID,
    *,
    timeout_s: float = WORKFLOW_WAIT_TIMEOUT_S,
) -> WorkflowRunDetail | None:
    deadline = time.monotonic() + timeout_s
    last_detail: WorkflowRunDetail | None = None
    while time.monotonic() < deadline:
        detail = await read_workflow_detail(instance.app, workflow_id)
        last_detail = detail
        if detail is not None and detail.run.status in TERMINAL_WORKFLOW_STATUSES:
            return detail
        await asyncio.sleep(WORKFLOW_POLL_S)
    return last_detail


async def _kill_and_fence_primary(tier2_env: Tier2FaultEnv) -> bool:
    """Send ``SIGKILL`` to ``pg-primary`` and wait for exit so the old primary is fenced."""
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
    return exited is not None and not exited.running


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
    replayed = await fault_echo.with_options(idempotency_key=key).send_async(label=label)
    if not is_ok(replayed):
        return False, None
    replayed_id = str(replayed.ok_value.task_id)
    return replayed_id == expected_task_id, replayed_id


async def _run_pre_failover_committed_echo(
    tier2_env: Tier2FaultEnv,
    *,
    label: str,
    idempotency_key: str | None,
    expected_task_ids: list[str],
) -> tuple[TaskHandle[Any, Any], str]:
    """Send and complete one echo task before failover; return ``(handle, task_id)``."""
    if idempotency_key is not None:
        sent = await fault_echo.with_options(idempotency_key=idempotency_key).send_async(label=label)
    else:
        sent = await fault_echo.send_async(label=label)
    if not is_ok(sent):
        raise _PreFaultSetupError(f'pre-failover send {label!r} failed: {sent}')
    handle = sent.ok_value
    tid = str(handle.task_id)
    expected_task_ids.append(tid)
    read, detail, timed_out = await _wait_task_read_bounded(handle, timeout_s=30.0)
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
            res = await fault_echo.with_options(idempotency_key=idempotency_key).send_async(label=label)
            if not is_ok(res):
                raise RuntimeError(f'Keyed replay probe failed for {idempotency_key!r}: {res}')
            return str(res.ok_value.task_id)

        tier2_env.register_keyed_send(idempotency_key, [tid], replay_probe=_replay_probe)
    return handle, tid


# --------------------------------------------------------------------------- #
# L24: Synchronous failover shorter than declared tolerance
# --------------------------------------------------------------------------- #


@pytest.mark.fault_row('L24')
@pytest.mark.asyncio(loop_scope='session')
async def test_l24_sync_failover_below_tolerance(tier2_env: Tier2FaultEnv) -> None:
    """Fault Row L24 (``owner-gone-rule/failover``, ``sync-replication-no-loss/short-failover``, ``liveness-after-failover/regain``)."""
    started = time.monotonic()
    timing = tier2_env.timing
    is_default_bounds = timing.name == 'default-bounds'
    nominal_outage_s = L24_OUTAGE_DEFAULT_S if is_default_bounds else L24_OUTAGE_FAST_S
    outage_tolerance_s = timing.outage_tolerance_s
    regain_bound_s = timing.liveness_regain_bound_s
    outage_lower_bound_s = nominal_outage_s - L24_OUTAGE_LOWER_SLACK_S
    hold_timeout_s = max(HOLD_TIMEOUT_MIN_S, nominal_outage_s + HOLD_TIMEOUT_MARGIN_S)

    fault_label = (
        f'SIGKILL synchronous primary (fenced), promote pg_standby, switch proxies after '
        f'{nominal_outage_s:g}s (< T={outage_tolerance_s:g}s)'
    )
    invariant_label = (
        'Zero lost pre-failover commits (send, keyed replay, task end, workflow), held ends '
        'stored once on promoted standby, in-flight workflow phase-2 completes once per node, '
        'no exit 77/79, no OWNER_GONE recovery, worker & reaper regain liveness with new generations'
    )
    precondition_label = (
        f'PostgreSQL 16 sync streaming (fsync=on, synchronous_commit=on, '
        f'synchronous_standby_names=FIRST 1 ({SYNC_STANDBY_APP_NAME})); profile={timing.name} '
        f'(T={outage_tolerance_s:g}s, RB={regain_bound_s:g}s)'
    )

    run_id = tier2_env.new_run_id('l24')
    case_id = 'l24_short_failover'
    expected_task_ids: list[str] = []
    expected_workflow_ids: list[str] = []
    cleanup_errors: list[str] = []
    metrics_client = WorkerMetricsClient(
        tier2_env.worker_metrics_url,
        timeout_s=METRICS_SCRAPE_TIMEOUT_S,
    )

    tier2_env.clear_fault_injected()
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

    pre_echo_handle: TaskHandle[Any, Any] | None = None
    pre_echo_label = f'l24_pre_echo:{run_id}'
    pre_keyed_handle: TaskHandle[Any, Any] | None = None
    pre_keyed_tid = ''
    pre_keyed_key = f'l24_key_{run_id}'
    pre_keyed_label = f'l24_pre_keyed:{run_id}'
    pre_wf_uuid: UUID | None = None
    pre_wf_id = ''
    pre_wf_label = f'l24_pre_{run_id[-6:]}'
    inflight_wf_uuid: UUID | None = None
    inflight_wf_id = ''
    inflight_wf_label = f'l24_live_{run_id[-6:]}'

    pre_completed_task_ok = False
    pre_keyed_send_ok = False
    pre_completed_workflow_ok = False
    held_tasks_started_before_fault = False
    inflight_wf_step_a_started_before_fault = False
    held_handles: list[TaskHandle[Any, Any]] = []
    expected_held_payloads: dict[str, str] = {}

    primary_killed_fenced = False
    primary_remained_fenced = False
    standby_promoted = False
    post_standby_in_recovery = True
    post_standby_timeline = 0
    proxies_disabled_during_outage = False
    proxies_repointed_to_standby = False
    metrics_scraped_during_outage = False
    held_ends_observed_during_outage = 0
    actual_outage_s: float | None = None
    pg_pre_restore_epoch: float | None = None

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

            pre_wf_spec = _build_tier2_diamond_workflow(
                run_id=run_id,
                wf_label=pre_wf_label,
                step_a_gate='',
                hold_timeout_s=hold_timeout_s,
            )
            pre_wf_res = await pre_wf_spec.start_async()
            if not is_ok(pre_wf_res):
                raise _PreFaultSetupError(f'pre-failover workflow start failed: {pre_wf_res}')
            pre_wf_uuid = pre_wf_res.ok_value.workflow_id
            pre_wf_id = str(pre_wf_uuid)
            expected_workflow_ids.append(pre_wf_id)
            pre_wf_detail = await _wait_workflow_terminal(pre_wf_uuid, timeout_s=45.0)
            if pre_wf_detail is None or pre_wf_detail.run.status != 'COMPLETED':
                raise _PreFaultSetupError(
                    f'pre-failover workflow {pre_wf_id} did not complete: {pre_wf_detail}',
                )
            pre_completed_workflow_ok = True

            # 3. Enqueue 2 ISOLATED held-end tasks + start gated in-flight diamond workflow on worker.
            for idx in range(L24_HELD_TASK_COUNT):
                sent = await fault_l21_regain_finalize.send_async(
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

            inflight_wf_spec = _build_tier2_diamond_workflow(
                run_id=run_id,
                wf_label=inflight_wf_label,
                step_a_gate=f'{case_id}_wf_go',
                hold_timeout_s=hold_timeout_s,
            )
            inflight_wf_res = await inflight_wf_spec.start_async()
            if not is_ok(inflight_wf_res):
                raise _PreFaultSetupError(f'in-flight workflow start failed: {inflight_wf_res}')
            inflight_wf_uuid = inflight_wf_res.ok_value.workflow_id
            inflight_wf_id = str(inflight_wf_uuid)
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

            # Prove all 3 attempts started on primary before fault.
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

            # 4. Now start peer reaper (with zero PENDING tasks left) and record liveness generations.
            reaper_id = await tier2_env.start_reaper_ready()
            reaper_restart_base = (await asyncio.to_thread(tier2_env.docker.inspect, 'reaper')).restart_count

            liveness_before = liveness_by_worker_id(
                await asyncio.to_thread(fetch_worker_liveness_rows, tier2_env.primary_direct_db_url),
            )
            w_row = liveness_before.get(worker_id)
            r_row = liveness_before.get(reaper_id)
            if w_row is None or not w_row.lock_held or r_row is None or not r_row.lock_held:
                raise _PreFaultSetupError(
                    f'Missing pre-failover liveness locks: worker={w_row}, reaper={r_row}',
                )
            pre_worker_lock_held = w_row.lock_held
            pre_reaper_lock_held = r_row.lock_held
            pre_worker_generation = w_row.generation
            pre_reaper_generation = r_row.generation
        except AssertionError:
            raise
        except (_PreFaultSetupError, MonitoringReadError, Exception) as exc:
            setup_error = f'{type(exc).__name__}: {exc}'

        if setup_error is None:
            # 5. Inject synchronous failover: SIGKILL primary, disable all proxies, hold < T.
            t_outage_start_mono = time.monotonic()
            primary_killed_fenced = await _kill_and_fence_primary(tier2_env)
            proxies_disabled_during_outage = await _disable_proxies(tier2_env, ALL_PROXIES)
            tier2_env.mark_fault_injected(
                f'L24 sync failover ({nominal_outage_s:g}s < T={outage_tolerance_s:g}s)',
            )

            try:
                # Release all 3 task bodies into HeldEnds while DB is unreachable.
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
                metrics_scraped_during_outage, held_ends_observed_during_outage = (
                    await _wait_held_ends_count(
                        metrics_client,
                        expected=L24_TOTAL_HELD_ENDS,
                        timeout_s=HELD_ENDS_WAIT_TIMEOUT_S,
                    )
                )

                # Promote synchronous standby directly while client proxies stay closed.
                promoted_ok, new_tl = await asyncio.to_thread(
                    promote_standby,
                    tier2_env.standby_direct_db_url,
                    wait_seconds=STANDBY_PROMOTE_WAIT_S,
                )
                post_standby_in_recovery, post_standby_timeline = await asyncio.to_thread(
                    fetch_node_role_and_timeline,
                    tier2_env.standby_direct_db_url,
                )
                standby_promoted = promoted_ok and not post_standby_in_recovery and new_tl > pre_primary_timeline
                tier2_env.active_direct_db_url = tier2_env.standby_direct_db_url

                # Hold remainder of short failover outage window and monitor worker/reaper survival.
                worker_stayed_running = True
                reaper_stayed_running = True
                restore_target = t_outage_start_mono + nominal_outage_s
                while True:
                    w_st = await asyncio.to_thread(tier2_env.docker.inspect, 'worker')
                    r_st = await asyncio.to_thread(tier2_env.docker.inspect, 'reaper')
                    if not w_st.running:
                        worker_stayed_running = False
                    if not r_st.running:
                        reaper_stayed_running = False
                    remaining = restore_target - time.monotonic()
                    if remaining <= ZERO_SECONDS_S:
                        break
                    await asyncio.sleep(min(L24_OUTAGE_POLL_S, remaining))

                pg_pre_restore_epoch = await asyncio.to_thread(
                    fetch_pg_clock_epoch,
                    tier2_env.standby_direct_db_url,
                )

                # Switch all client proxies to promoted pg-standby.
                await asyncio.to_thread(
                    tier2_env.repoint_proxies,
                    CLIENT_PROXIES,
                    upstream=STANDBY_UPSTREAM,
                    enabled=True,
                )
                proxies_repointed_to_standby = True
                actual_outage_s = round(time.monotonic() - t_outage_start_mono, 3)

                # 6. Wait for both worker and reaper to regain liveness locks with new generations.
                regain_wait_s = regain_bound_s + L24_REGAIN_WAIT_EXTRA_S
                assert pre_worker_generation is not None and pre_reaper_generation is not None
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

                if worker_regained_new_generation and reaper_regained_new_generation:
                    liveness_regain_elapsed_s = round(time.monotonic() - t_outage_start_mono, 3)

                # 7. Verify pre-failover commits survived on promoted standby.
                assert pre_echo_handle is not None and pre_keyed_handle is not None
                pre_echo_after = await read_task_detail(instance.app, pre_echo_handle.task_id)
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
                pre_keyed_detail = await read_task_detail(instance.app, pre_keyed_handle.task_id)
                pre_keyed_send_preserved = (
                    pre_keyed_replayed_ok
                    and pre_keyed_detail is not None
                    and pre_keyed_detail.task_row.status == 'COMPLETED'
                    and len(pre_keyed_detail.attempts) == 1
                )
                assert pre_wf_uuid is not None and inflight_wf_uuid is not None
                pre_wf_after = await read_workflow_detail(instance.app, pre_wf_uuid)
                pre_completed_workflow_preserved = (
                    pre_wf_after is not None
                    and pre_wf_after.run.status == 'COMPLETED'
                    and len(pre_wf_after.nodes) == L24_DIAMOND_NODE_COUNT
                )

                # 8. Verify both held-end tasks commit once after restore on promoted standby.
                terminal_wait_s = max(TERMINAL_WAIT_MIN_S, timing.check_interval_s + TERMINAL_WAIT_MARGIN_S)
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
                    elif pg_pre_restore_epoch is not None and term_epoch < (pg_pre_restore_epoch - DB_CLOCK_SKEW_S):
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
                        node_detail = await _read_workflow_node_detail(
                            inflight_wf_id,
                            wf_node.node_index,
                        )
                        if node_detail is None or len(node_detail.attempts) != 1:
                            inflight_wf_duplicate_node_runs += 1
                    expected_join = f'{inflight_wf_label}:joined:{inflight_wf_label}:B+{inflight_wf_label}:C'
                    wf_result = await inflight_wf_res.ok_value.get_async(wait_ms=10_000)
                    inflight_wf_join_output_exact = (
                        is_ok(wf_result)
                        and isinstance(wf_result.ok_value, Succeeded)
                        and wf_result.ok_value.value == expected_join
                    )

                # 10. Verify fresh post-failover task succeeds on promoted standby.
                try:
                    hc_tid = await tier2_env.wait_healthcheck(timeout_s=30.0)
                    expected_task_ids.append(hc_tid)
                    followup_healthcheck_ok = True
                except TimeoutError:
                    followup_healthcheck_ok = False

                # 11. Final container checks (old primary fenced, worker & reaper still running).
                primary_after = await asyncio.to_thread(tier2_env.docker.inspect, 'pg-primary')
                primary_remained_fenced = not primary_after.running
                worker_after = await asyncio.to_thread(tier2_env.docker.inspect, 'worker')
                reaper_after = await asyncio.to_thread(tier2_env.docker.inspect, 'reaper')
                worker_stayed_running = worker_stayed_running and worker_after.running
                reaper_stayed_running = reaper_stayed_running and reaper_after.running
                worker_restart_delta = worker_after.restart_count - worker_restart_base
                reaper_restart_delta = reaper_after.restart_count - reaper_restart_base
            except _OPERATIONAL_ERRORS as exc:
                post_fault_error = f'{type(exc).__name__}: {exc}'
    finally:
        tier2_env.write_gate(run_id, f'{case_id}_go')
        tier2_env.write_gate(run_id, f'{case_id}_wf_go')
        for svc in ('reaper', 'worker'):
            try:
                await asyncio.to_thread(
                    tier2_env.stop_service_recorded,
                    svc,
                    running_expectation=ExitExpectation.CLEAN_STOP,
                    spontaneous_expectation=ExitExpectation.CLEAN_OR_FAIL_CLOSED,
                )
            except Exception as exc:
                cleanup_errors.append(f'L24 stop {svc}: {type(exc).__name__}: {exc}')

    obs = L24Observation(
        expected_held_tasks=L24_HELD_TASK_COUNT,
        outage_tolerance_s=outage_tolerance_s,
        outage_lower_bound_s=outage_lower_bound_s,
        regain_bound_s=regain_bound_s,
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
        primary_killed_fenced=primary_killed_fenced,
        primary_remained_fenced=primary_remained_fenced,
        standby_promoted=standby_promoted,
        post_standby_in_recovery=post_standby_in_recovery,
        post_standby_timeline=post_standby_timeline,
        proxies_disabled_during_outage=proxies_disabled_during_outage,
        proxies_repointed_to_standby=proxies_repointed_to_standby,
        metrics_scraped_during_outage=metrics_scraped_during_outage,
        held_ends_observed_during_outage=held_ends_observed_during_outage,
        expected_total_held_ends_during_outage=L24_TOTAL_HELD_ENDS,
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
    decision = decide_l24_verdict(obs)

    if setup_error is not None:
        summary = f'SETUP_FAILED: {setup_error}'
    elif post_fault_error is not None:
        summary = f'INCONCLUSIVE (post-fault harness error): {post_fault_error}'
    else:
        summary = (
            f'timeline={pre_primary_timeline}->{post_standby_timeline} '
            f'fenced={primary_remained_fenced} outage={actual_outage_s}s(<T={outage_tolerance_s:g}s) '
            f'held={held_ends_observed_during_outage}/{L24_TOTAL_HELD_ENDS} '
            f'worker_gen={pre_worker_generation}->{post_worker_generation} '
            f'reaper_gen={pre_reaper_generation}->{post_reaper_generation} '
            f'regain={liveness_regain_elapsed_s}s(<=RB={regain_bound_s:g}s) '
            f'pre_preserved=({pre_completed_task_preserved},{pre_keyed_send_preserved},{pre_completed_workflow_preserved}) '
            f'held_ok={held_tasks_completed_count}/{L24_HELD_TASK_COUNT} '
            f'wf_ok={inflight_wf_completed}({inflight_wf_completed_nodes}/{L24_DIAMOND_NODE_COUNT},dup={inflight_wf_duplicate_node_runs}) '
            f'hc={followup_healthcheck_ok}'
        )
    if cleanup_errors:
        summary = f'{summary}; cleanup_errors={cleanup_errors}'

    record = RowRecord(
        row='L24',
        fault=fault_label,
        invariant=invariant_label,
        clients='Python',
        precondition=precondition_label,
        verdict=decision.verdict,
        calibrated=is_default_bounds,
        summary=summary,
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        fault_proof=decision.fault_proof,
        doc_limit_ref=decision.doc_limit_ref,
        metrics={
            'profile': timing.name,
            'setup_error': setup_error,
            'post_fault_error': post_fault_error,
            'pre_primary_timeline': pre_primary_timeline,
            'post_standby_timeline': post_standby_timeline,
            'primary_remained_fenced': primary_remained_fenced,
            'actual_outage_s': actual_outage_s,
            'outage_tolerance_s': outage_tolerance_s,
            'regain_bound_s': regain_bound_s,
            'held_ends_observed_during_outage': held_ends_observed_during_outage,
            'pre_worker_generation': pre_worker_generation,
            'post_worker_generation': post_worker_generation,
            'pre_reaper_generation': pre_reaper_generation,
            'post_reaper_generation': post_reaper_generation,
            'liveness_regain_elapsed_s': liveness_regain_elapsed_s,
            'worker_stayed_running': worker_stayed_running,
            'reaper_stayed_running': reaper_stayed_running,
            'pre_completed_task_preserved': pre_completed_task_preserved,
            'pre_keyed_send_preserved': pre_keyed_send_preserved,
            'pre_completed_workflow_preserved': pre_completed_workflow_preserved,
            'held_tasks_completed_count': held_tasks_completed_count,
            'held_tasks_owner_gone_count': held_tasks_owner_gone_count,
            'inflight_wf_completed': inflight_wf_completed,
            'inflight_wf_completed_nodes': inflight_wf_completed_nodes,
            'inflight_wf_duplicate_node_runs': inflight_wf_duplicate_node_runs,
            'inflight_wf_join_output_exact': inflight_wf_join_output_exact,
            'followup_healthcheck_ok': followup_healthcheck_ok,
            'cleanup_errors': cleanup_errors,
        },
    )
    await tier2_env.verify_and_record(
        record,
        expected_task_ids=expected_task_ids,
        expected_workflow_ids=expected_workflow_ids,
        final_exit_expectation=ExitExpectation.CLEAN_STOP,
    )
    if cleanup_errors:
        pytest.fail(f'L24 cleanup errors beside verdict {record.verdict.value}: {cleanup_errors}')


# --------------------------------------------------------------------------- #
# L25: Synchronous failover longer than derived liveness regain bound
# --------------------------------------------------------------------------- #


@pytest.mark.fault_row('L25')
@pytest.mark.asyncio(loop_scope='session')
async def test_l25_sync_failover_past_regain_bound(tier2_env: Tier2FaultEnv) -> None:
    """Fault Row L25 (``sync-replication-no-loss/long-failover``, ``liveness-after-failover/past-bound``)."""
    started = time.monotonic()
    timing = tier2_env.timing
    is_default_bounds = timing.name == 'default-bounds'
    nominal_outage_s = L25_OUTAGE_DEFAULT_S if is_default_bounds else L25_OUTAGE_FAST_S
    regain_bound_s = timing.liveness_regain_bound_s
    owner_gone_span_s = timing.owner_gone_span_s
    exit_lower_bound_s = round(
        max(0.0, regain_bound_s - L25_LIVENESS_PROBE_INTERVAL_S - L25_EARLY_EXIT_MARGIN_S),
        2,
    )
    exit_upper_bound_s = round(
        regain_bound_s
        + L25_LIVENESS_WATCH_INTERVAL_S
        + L25_EXIT_POLL_LAG_BOUND_S
        + L25_EXIT_UPPER_MARGIN_S,
        2,
    )
    exit_wait_cutoff_s = max(nominal_outage_s, regain_bound_s + L25_EXIT_WAIT_EXTRA_S)
    hold_timeout_s = max(HOLD_TIMEOUT_MIN_S, nominal_outage_s + HOLD_TIMEOUT_MARGIN_S)

    fault_label = (
        f'SIGKILL synchronous primary (fenced), promote pg_standby, partition worker for '
        f'{nominal_outage_s:g}s (> RB={regain_bound_s:g}s) with {L25_HELD_TASK_COUNT} ISOLATED held ends only'
    )
    invariant_label = (
        'Worker exits 79 within RB; peer reaper recovers tasks via OWNER_GONE strictly after '
        'worker exit 79 and after RB + 15s (never before); zero pre-failover commits lost'
    )
    precondition_label = (
        f'PostgreSQL 16 sync streaming (fsync=on, synchronous_commit=on, '
        f'synchronous_standby_names=FIRST 1 ({SYNC_STANDBY_APP_NAME})); profile={timing.name} '
        f'(RB={regain_bound_s:g}s, owner_gone_span={owner_gone_span_s:g}s)'
    )

    run_id = tier2_env.new_run_id('l25')
    case_id = 'l25_long_failover'
    expected_task_ids: list[str] = []
    cleanup_errors: list[str] = []
    metrics_client = WorkerMetricsClient(
        tier2_env.worker_metrics_url,
        timeout_s=METRICS_SCRAPE_TIMEOUT_S,
    )

    tier2_env.clear_fault_injected()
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

    pre_echo_handle: TaskHandle[Any, Any] | None = None
    pre_echo_label = f'l25_pre_echo:{run_id}'
    pre_keyed_handle: TaskHandle[Any, Any] | None = None
    pre_keyed_tid = ''
    pre_keyed_key = f'l25_key_{run_id}'
    pre_keyed_label = f'l25_pre_keyed:{run_id}'
    pre_completed_task_ok = False
    pre_keyed_send_ok = False

    held_handles: list[TaskHandle[Any, Any]] = []
    held_task_ids: list[str] = []
    held_tasks_started_before_fault = False
    returning_markers_match_sent = False

    primary_killed_fenced = False
    primary_remained_fenced = False
    standby_promoted = False
    post_standby_in_recovery = True
    post_standby_timeline = 0
    worker_proxies_disabled_during_outage = False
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
    owner_gone_not_eligible_before_exit_count = 0
    owner_gone_terminal_after_span_count = 0
    beat_age_evidence_count = 0
    evidence_kinds: list[RecoveryEvidenceKind] = []
    task_summaries: list[dict[str, Any]] = []

    pre_completed_task_preserved = False
    pre_keyed_send_preserved = False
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

            # 2. Start worker alone first, commit pre-failover echo + keyed send.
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

            # 3. Enqueue 2 ISOLATED held-end tasks on worker (the ONLY live tasks at fault).
            for idx in range(L25_HELD_TASK_COUNT):
                sent = await fault_l21_regain_finalize.send_async(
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
            w_row = liveness_before.get(worker_id)
            r_row = liveness_before.get(reaper_id)
            if w_row is None or not w_row.lock_held or r_row is None or not r_row.lock_held:
                raise _PreFaultSetupError(
                    f'Missing pre-failover liveness locks: worker={w_row}, reaper={r_row}',
                )
            pre_worker_lock_held = w_row.lock_held
            pre_reaper_lock_held = r_row.lock_held
            pre_worker_generation = w_row.generation
            pre_reaper_generation = r_row.generation
        except AssertionError:
            raise
        except (_PreFaultSetupError, MonitoringReadError, Exception) as exc:
            setup_error = f'{type(exc).__name__}: {exc}'

        if setup_error is None:
            # 5. Inject long synchronous failover: SIGKILL primary, disable all proxies.
            t_outage_start_mono = time.monotonic()
            t_outage_start_wall = time.time()
            primary_killed_fenced = await _kill_and_fence_primary(tier2_env)
            worker_proxies_disabled_during_outage = await _disable_proxies(tier2_env, ALL_PROXIES)
            tier2_env.mark_fault_injected(
                f'L25 sync failover > RB={regain_bound_s:g}s (held ends only)',
            )

            try:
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

                # Promote synchronous standby and reconnect ONLY reaper + producer to pg-standby.
                promoted_ok, new_tl = await asyncio.to_thread(
                    promote_standby,
                    tier2_env.standby_direct_db_url,
                    wait_seconds=STANDBY_PROMOTE_WAIT_S,
                )
                post_standby_in_recovery, post_standby_timeline = await asyncio.to_thread(
                    fetch_node_role_and_timeline,
                    tier2_env.standby_direct_db_url,
                )
                standby_promoted = promoted_ok and not post_standby_in_recovery and new_tl > pre_primary_timeline
                tier2_env.active_direct_db_url = tier2_env.standby_direct_db_url

                await asyncio.to_thread(
                    tier2_env.repoint_proxies,
                    REAPER_AND_PRODUCER_PROXIES,
                    upstream=STANDBY_UPSTREAM,
                    enabled=True,
                )

                # Wait for reaper to regain its own liveness lock on promoted standby.
                assert pre_reaper_generation is not None
                try:
                    r_after_row = await tier2_env.wait_worker_liveness_held(
                        reaper_id,
                        db_url=tier2_env.standby_direct_db_url,
                        min_generation=pre_reaper_generation + 1,
                        timeout_s=regain_bound_s,
                    )
                    post_reaper_generation = r_after_row.generation
                    reaper_repointed_and_regained_lock = (
                        r_after_row.lock_held and r_after_row.generation > pre_reaper_generation
                    )
                except TimeoutError:
                    reaper_repointed_and_regained_lock = False

                live_tasks_at_fault = await count_live_tasks(instance.app)

                # Poll worker exit and ensure peer reaper never recovers early while worker is alive.
                cutoff_mono = t_outage_start_mono + exit_wait_cutoff_s
                while True:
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

                    pg_last_alive_epoch = await asyncio.to_thread(
                        fetch_pg_clock_epoch,
                        tier2_env.standby_direct_db_url,
                    )
                    if not peer_recovered_while_worker_alive:
                        for handle in held_handles:
                            detail = await read_task_detail(instance.app, handle.task_id)
                            if detail is not None and detail.task_row.status in TERMINAL_TASK_STATUSES:
                                peer_recovered_while_worker_alive = True
                                break

                    remaining = cutoff_mono - time.monotonic()
                    if remaining <= ZERO_SECONDS_S:
                        break
                    await asyncio.sleep(min(L25_EXIT_POLL_S, remaining))

                # Keep worker proxies disabled until full nominal_outage_s has elapsed, then switch to standby.
                remaining_outage = (t_outage_start_mono + nominal_outage_s) - time.monotonic()
                if remaining_outage > ZERO_SECONDS_S:
                    await asyncio.sleep(remaining_outage)
                actual_worker_outage_s = round(time.monotonic() - t_outage_start_mono, 2)
                await asyncio.to_thread(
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
                    max(owner_gone_span_s, timing.running_stale_s)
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
                        if pg_last_alive_epoch is not None and term_epoch <= pg_last_alive_epoch:
                            recovered_before_exit_count += 1
                        elif term_epoch > pg_worker_exit_epoch:
                            recovered_after_exit_count += 1
                        else:
                            recovered_in_ambiguous_exit_slice_count += 1

                    error_code: str | None = detail.task_row.error_code
                    error_data: dict[str, Any] | None = None
                    if isinstance(read, Ok) and isinstance(read.ok_value, Failed):
                        task_err = read.ok_value.error
                        error_code = _extract_error_code_str(task_err)
                        if isinstance(task_err.data, dict):
                            error_data = task_err.data

                    evidence = classify_recovery_evidence(error_code, error_data)
                    evidence_kinds.append(evidence)
                    if status == 'FAILED' and error_code == 'WORKER_CRASHED':
                        worker_crashed_count += 1
                    if attempts_count == 1:
                        single_attempt_tasks_count += 1
                    if attempts_count == 1 and rec_by == 'recovery':
                        recovery_recorded_tasks_count += 1

                    lock_free_epoch: float | None = None
                    lock_free_to_terminal_s: float | None = None
                    if evidence is RecoveryEvidenceKind.OWNER_GONE:
                        owner_gone_evidence_count += 1
                        lock_free_epoch = parse_owner_gone_lock_free_epoch(error_data)
                        if lock_free_epoch is not None:
                            owner_gone_lock_free_epochs_parsed_count += 1
                            eligible_epoch = lock_free_epoch + owner_gone_span_s
                            if pg_worker_exit_epoch is not None and eligible_epoch > pg_worker_exit_epoch:
                                owner_gone_not_eligible_before_exit_count += 1
                            if term_epoch is not None:
                                lock_free_to_terminal_s = round(term_epoch - lock_free_epoch, 3)
                                if term_epoch >= (eligible_epoch - L25_OWNER_GONE_SPAN_TOLERANCE_S):
                                    owner_gone_terminal_after_span_count += 1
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
                        },
                    )

                # 7. Verify pre-failover commits survived on promoted standby.
                assert pre_echo_handle is not None and pre_keyed_handle is not None
                pre_echo_after = await read_task_detail(instance.app, pre_echo_handle.task_id)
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
                pre_keyed_detail = await read_task_detail(instance.app, pre_keyed_handle.task_id)
                pre_keyed_send_preserved = (
                    pre_keyed_replayed_ok
                    and pre_keyed_detail is not None
                    and pre_keyed_detail.task_row.status == 'COMPLETED'
                    and len(pre_keyed_detail.attempts) == 1
                )

                # 8. Final container checks.
                primary_after = await asyncio.to_thread(tier2_env.docker.inspect, 'pg-primary')
                primary_remained_fenced = not primary_after.running
                reaper_after = await asyncio.to_thread(tier2_env.docker.inspect, 'reaper')
                reaper_running_after = reaper_after.running
                reaper_restart_delta = reaper_after.restart_count - reaper_restart_base
            except _OPERATIONAL_ERRORS as exc:
                post_fault_error = f'{type(exc).__name__}: {exc}'
    finally:
        tier2_env.write_gate(run_id, f'{case_id}_go')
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
            except Exception as exc:
                cleanup_errors.append(f'L25 stop {svc}: {type(exc).__name__}: {exc}')

    obs = L25Observation(
        expected_held_tasks=L25_HELD_TASK_COUNT,
        regain_bound_s=regain_bound_s,
        owner_gone_span_s=owner_gone_span_s,
        exit_lower_bound_s=exit_lower_bound_s,
        exit_upper_bound_s=exit_upper_bound_s,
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
        held_tasks_started_before_fault=held_tasks_started_before_fault,
        returning_markers_match_sent=returning_markers_match_sent,
        primary_killed_fenced=primary_killed_fenced,
        primary_remained_fenced=primary_remained_fenced,
        standby_promoted=standby_promoted,
        post_standby_in_recovery=post_standby_in_recovery,
        post_standby_timeline=post_standby_timeline,
        worker_proxies_disabled_during_outage=worker_proxies_disabled_during_outage,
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
        owner_gone_not_eligible_before_exit_count=owner_gone_not_eligible_before_exit_count,
        owner_gone_terminal_after_span_count=owner_gone_terminal_after_span_count,
        beat_age_evidence_count=beat_age_evidence_count,
        evidence_kinds=tuple(evidence_kinds),
        pre_completed_task_preserved=pre_completed_task_preserved,
        pre_keyed_send_preserved=pre_keyed_send_preserved,
        reaper_running_after=reaper_running_after,
        reaper_restart_count=reaper_restart_delta,
        setup_failed=setup_error is not None,
        post_fault_error=post_fault_error,
    )
    decision = decide_l25_verdict(obs)

    if setup_error is not None:
        summary = f'SETUP_FAILED: {setup_error}'
    elif post_fault_error is not None:
        summary = f'INCONCLUSIVE (post-fault harness error): {post_fault_error}'
    else:
        summary = (
            f'timeline={pre_primary_timeline}->{post_standby_timeline} '
            f'fenced={primary_remained_fenced} outage={actual_worker_outage_s}s(>RB={regain_bound_s:g}s) '
            f'held_only={held_ends_before_exit}/{live_tasks_at_fault} '
            f'exit={worker_exit_code}@{time_to_worker_exit_s}s '
            f'(bound=[{exit_lower_bound_s:g},{exit_upper_bound_s:g}]s) '
            f'reaper_gen={pre_reaper_generation}->{post_reaper_generation} '
            f'owner_gone={owner_gone_evidence_count}/{L25_HELD_TASK_COUNT} '
            f'(after_exit={recovered_after_exit_count}, after_span={owner_gone_terminal_after_span_count}, '
            f'beat_age={beat_age_evidence_count}) '
            f'pre_preserved=({pre_completed_task_preserved},{pre_keyed_send_preserved})'
        )
    if cleanup_errors:
        summary = f'{summary}; cleanup_errors={cleanup_errors}'

    record = RowRecord(
        row='L25',
        fault=fault_label,
        invariant=invariant_label,
        clients='Python',
        precondition=precondition_label,
        verdict=decision.verdict,
        calibrated=is_default_bounds,
        summary=summary,
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        fault_proof=decision.fault_proof,
        doc_limit_ref=decision.doc_limit_ref,
        metrics={
            'profile': timing.name,
            'setup_error': setup_error,
            'post_fault_error': post_fault_error,
            'pre_primary_timeline': pre_primary_timeline,
            'post_standby_timeline': post_standby_timeline,
            'primary_remained_fenced': primary_remained_fenced,
            'actual_worker_outage_s': actual_worker_outage_s,
            'regain_bound_s': regain_bound_s,
            'owner_gone_span_s': owner_gone_span_s,
            'exit_lower_bound_s': exit_lower_bound_s,
            'exit_upper_bound_s': exit_upper_bound_s,
            'worker_exit_code': worker_exit_code,
            'time_to_worker_exit_s': time_to_worker_exit_s,
            'docker_exit_elapsed_s': docker_exit_elapsed_s,
            'pre_reaper_generation': pre_reaper_generation,
            'post_reaper_generation': post_reaper_generation,
            'owner_gone_evidence_count': owner_gone_evidence_count,
            'owner_gone_terminal_after_span_count': owner_gone_terminal_after_span_count,
            'recovered_after_exit_count': recovered_after_exit_count,
            'recovered_before_exit_count': recovered_before_exit_count,
            'recovered_in_ambiguous_exit_slice_count': recovered_in_ambiguous_exit_slice_count,
            'beat_age_evidence_count': beat_age_evidence_count,
            'pre_completed_task_preserved': pre_completed_task_preserved,
            'pre_keyed_send_preserved': pre_keyed_send_preserved,
            'tasks': task_summaries,
            'cleanup_errors': cleanup_errors,
        },
    )
    await tier2_env.verify_and_record(
        record,
        expected_task_ids=expected_task_ids,
        final_exit_expectation=(
            ExitExpectation.CLEAN_OR_FAIL_CLOSED
            if setup_error is not None or post_fault_error is not None
            else ExitExpectation.FAIL_CLOSED
        ),
    )
    if cleanup_errors:
        pytest.fail(f'L25 cleanup errors beside verdict {record.verdict.value}: {cleanup_errors}')
