"""Tier 2 Fault Row L26: frozen old primary (``docker pause``, TCP alive) during failover.

Proves ``P13/frozen-old-primary`` (calibrated on ``default-bounds``):
- ``pg-primary`` is frozen with ``docker pause`` while client proxies remain enabled and TCP
  sockets remain alive (no RST/EOF from the old primary).
- Two clients with one connection each (``pool_size=1``) reach ``producer-pg`` through a relay of
  the harness that counts their connections. ``producer-pg`` still points at the paused primary.
  1. A send waits on the open connection. The core sends no cancel for a statement that can write:
     the send ends at its deadline (30 s) with an unknown outcome. Its connection keeps its place in
     the pool, because the server can still commit.
  2. The next send of that client waits for the place, ends at ``acquire_timeout``, and opens no new
     connection. The connection with no answer is not used again.
  3. A read of the other client ends within its deadline + E. Its connection leaves the pool: the
     next call opens one new connection, which the paused server does not answer.
- ``pg-standby`` is promoted to timeline 2 while ``pg-primary`` stays paused throughout the row
  until cleanup.
- The repoint of ``producer-pg`` closes the old connections. Then the client of the sends reaches the
  new primary, and its task completes on timeline 2. The row does not cover an old primary whose
  connections stay open after the move: that client waits for its place until they close.
- All pre-failover synchronous commits (plain task, keyed send + replay, completed workflow)
  are preserved on timeline 2, all held ends (2 tasks + 1 in-flight workflow) complete once
  with exact results (proven held during the pause on ``default-bounds``: every read of
  ``perennial_finalize_held_ends`` summed over the ``worker`` and ``reaper`` containers, both of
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
from datetime import timedelta
from typing import Any, Final
from urllib.parse import urlsplit, urlunsplit
from uuid import UUID

import psycopg
import pytest

import perennial

from faults.tier1.app import instance as tier1_instance
from faults.tier1.app.instance import (
    app,
    fault_echo,
    fault_l36_wf_step_shared_async,
)
from faults.tier1.harness.compat_api import (
    Ok,
    ReadResult,
    Succeeded,
    TaskError,
    TaskHandle,
    WorkflowHandle,
    is_ok,
    send_task,
)
from faults.tier1.harness.invariants import ExitExpectation
from faults.tier1.harness.metrics import WorkerMetricsClient
from faults.tier1.harness.public_api import (
    MonitoringReadError,
    TaskDetail,
    WorkflowRunDetail,
    db_uuid_of,
    read_task_detail,
    read_workflow_detail,
    wait_task_handle_detail,
    wait_workflow_handle_detail,
)
from faults.tier1.harness.report import RowRecord
from faults.tier1.harness.verdicts import attempt_recorded_by_kind
from faults.tier2.app import instance as tier2_instance
from faults.tier2.harness.held_ends import (
    HeldEndsSample,
    HeldEndsScrapeFailed,
    describe_scrape_failure,
    held_end_changes,
    scrape_held_ends_sample,
)
from faults.tier2.harness.pgbouncer import PgBouncerCancelRouter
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
    classify_l26_send_outcome,
    decide_l26_frozen_primary_verdict,
    derive_l26_frozen_primary_bounds,
    derive_l26_held_ends_due_s,
    describe_l26_held_ends_during_pause,
    summarize_l26_held_ends_during_pause,
)
from faults.tier2.harness.replication import WorkerLivenessRow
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

L26_CLOCK_DOCUMENTATION: Final[dict[str, tuple[str, ...]]] = {
    'runner_monotonic': (
        'actual_worker_outage_s',
        'frozen_stmt_elapsed_s',
        'second_send_elapsed_s',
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
    new_connections: int


def _build_l26_input(
    *,
    run_id: str,
    wf_label: str,
    step_b_gate: str,
    hold_timeout_s: float,
) -> tier2_instance.L26PairInput:
    return tier2_instance.L26PairInput(
        run_id=run_id,
        wf_label=wf_label,
        step_b_gate=step_b_gate,
        hold_timeout_s=hold_timeout_s,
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


async def _read_task_detail_retry(target_app: perennial.AsyncPerennial, task_id: Any) -> TaskDetail | None:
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


async def _read_wf_detail_retry(target_app: perennial.AsyncPerennial, workflow_id: Any) -> WorkflowRunDetail | None:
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


@dataclass(frozen=True, slots=True)
class InflightWorkflowOutcomeSummary:
    """Summary extracted from ``WorkflowHandle.get_async``, ``WorkflowRunDetail``, and node task attempts."""

    completed: bool
    completed_nodes: int
    duplicate_node_runs: int
    output_exact: bool


async def summarize_inflight_workflow_outcome(
    wf_read: ReadResult[Any, TaskError],
    wf_detail: WorkflowRunDetail,
    *,
    expected_output: str,
    read_node_task: Callable[[str], Awaitable[TaskDetail | None]],
) -> InflightWorkflowOutcomeSummary:
    """Extract L26's in-flight workflow checks from public ``perennial`` workflow models."""
    completed = wf_detail.run.status == 'COMPLETED'
    completed_nodes = sum(
        1 for node in wf_detail.nodes if node.node_status == 'COMPLETED'
    )
    duplicate_node_runs = 0
    for node in wf_detail.nodes:
        if node.run_id is None:
            duplicate_node_runs += 1
            continue
        node_task = await read_node_task(node.run_id)
        if node_task is None or len(node_task.attempts) != 1:
            duplicate_node_runs += 1
    output_exact = (
        isinstance(wf_read, perennial.Completed)
        and wf_read.value == expected_output
    )
    return InflightWorkflowOutcomeSummary(
        completed=completed,
        completed_nodes=completed_nodes,
        duplicate_node_runs=duplicate_node_runs,
        output_exact=output_exact,
    )



def _relay_to(db_url: str) -> PgBouncerCancelRouter:
    """A relay that counts the connections to the server of ``db_url``; a cancel request goes there too."""
    at = urlsplit(db_url)
    if at.hostname is None or at.port is None:
        raise _PreFaultSetupError(f'no host and port in the URL of the producer proxy: {at.netloc}')
    return PgBouncerCancelRouter(query_host=at.hostname, query_port=at.port, cancel_host=at.hostname, cancel_port=at.port)


async def _one_connection_app(
    db_url: str,
    relay: PgBouncerCancelRouter,
    *,
    acquire_timeout_s: float,
) -> perennial.AsyncPerennial:
    """A client with one connection, through ``relay``."""
    port = await relay.start()
    at = urlsplit(db_url)
    login = at.netloc.rpartition('@')[0]
    created = perennial.AsyncPerennial.create(
        tier1_instance.definitions,
        database=perennial.Database(
            url=urlunsplit(at._replace(netloc=f'{login}@127.0.0.1:{port}')),
            pool_size=1,
            acquire_timeout=timedelta(seconds=acquire_timeout_s),
        ),
        give_up_after=timedelta(0),
    )
    if not isinstance(created, perennial.Ok):
        raise _PreFaultSetupError(f'create refused: {created.error}')
    return created.value


async def _probe(
    call: Callable[[], Awaitable[object]],
    relay: PgBouncerCancelRouter,
    *,
    safety_s: float,
) -> tuple[_FrozenProbeOutcome, object]:
    """One call on the paused primary: how it ended, and how many connections it opened."""
    began, connections = time.monotonic(), relay.query_connections_opened
    try:
        outcome = await asyncio.wait_for(call(), timeout=safety_s)
    except TimeoutError:
        ended = _FrozenProbeOutcome(
            elapsed_s=round(time.monotonic() - began, 3),
            timed_out=True,
            succeeded=False,
            failed_retryable=False,
            outcome_kind=None,
            cause_class='TimeoutError',
            new_connections=relay.query_connections_opened - connections,
        )
        return ended, None
    succeeded = isinstance(outcome, (perennial.Sent, perennial.Found))
    sorted_out = None if succeeded else classify_l26_send_outcome(outcome)
    ended = _FrozenProbeOutcome(
        elapsed_s=round(time.monotonic() - began, 3),
        timed_out=False,
        succeeded=succeeded,
        failed_retryable=sorted_out is not None and sorted_out.retryable,
        outcome_kind=None if sorted_out is None else sorted_out.kind,
        cause_class=None if sorted_out is None else sorted_out.cause_class,
        new_connections=relay.query_connections_opened - connections,
    )
    return ended, outcome


@dataclass(frozen=True, slots=True)
class _FrozenProbes:
    """The four calls on the paused primary. ``None``: the call before it ended in no answer to build on."""

    first_send: _FrozenProbeOutcome
    second_send: _FrozenProbeOutcome | None
    read: _FrozenProbeOutcome
    after_read: _FrozenProbeOutcome | None


async def _probes_and_regain[P, R](
    probes: Awaitable[P],
    wait_regain: Callable[[], Awaitable[R]],
    *,
    since_mono: float,
) -> tuple[P, R, float]:
    """Run the probes and the wait for the regain beside each other. The time is the one at which the regain was seen."""

    async def _timed() -> tuple[R, float]:
        regained = await wait_regain()
        return regained, round(time.monotonic() - since_mono, 3)

    probed, (regained, elapsed_s) = await asyncio.gather(probes, _timed())
    return probed, regained, elapsed_s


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

    probe_app: perennial.AsyncPerennial | None = None
    worker_id = ''
    reaper_id = ''
    worker_restart_base = 0
    reaper_restart_base = 0
    pre_completed_handle: TaskHandle | None = None
    pre_keyed_handle: TaskHandle | None = None
    pre_wf_handle: WorkflowHandle | None = None
    held_handles: dict[str, TaskHandle] = {}
    inflight_wf_handle: WorkflowHandle | None = None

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
    held_end_samples: list[HeldEndsSample] = []
    held_end_scrape_failures = 0
    last_held_end_scrape_failure: str | None = None
    actual_worker_outage_s: float | None = None

    frozen_stmt_elapsed_s: float | None = None
    frozen_stmt_timed_out = False
    frozen_stmt_succeeded = False
    frozen_stmt_failed_retryable = False
    frozen_stmt_outcome_kind: L26FrozenStmtOutcomeKind | None = None
    frozen_stmt_cause_class: str | None = None
    second_send_elapsed_s: float | None = None
    second_send_timed_out = False
    second_send_succeeded = False
    second_send_failed_retryable = False
    second_send_outcome_kind: L26FrozenStmtOutcomeKind | None = None
    second_send_cause_class: str | None = None
    post_repoint_same_handle_send_ok = False
    post_repoint_task_completed = False
    post_repoint_task_exact = False
    second_send_new_connections = -1
    probes: _FrozenProbes | None = None
    read_app: perennial.AsyncPerennial | None = None
    send_relay: PgBouncerCancelRouter | None = None
    read_relay: PgBouncerCancelRouter | None = None
    probe_task: asyncio.Task[_FrozenProbes] | None = None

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
            sent_plain = await send_task(fault_echo, label=f'l26_plain_{run_id[-6:]}')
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

            sent_keyed = await app.send_keyed(
                fault_echo,
                {'label': pre_keyed_label},
                key=perennial.Once(pre_keyed_key, keep=timedelta(hours=1)),
            )
            if not isinstance(sent_keyed, perennial.Sent):
                raise _PreFaultSetupError(f'pre-failover keyed send failed: {sent_keyed}')
            pre_keyed_handle = TaskHandle(sent_keyed.run)
            expected_task_ids.append(str(pre_keyed_handle.task_id))
            _, keyed_detail = await wait_task_handle_detail(
                app,
                pre_keyed_handle,
                timeout_s=PRE_FAILOVER_TASK_TIMEOUT_S,
            )
            pre_keyed_send_ok = keyed_detail.task_row.status == 'COMPLETED'

            pre_wf_label = f'l26_prewf_{run_id[-6:]}'
            started_pre_wf = await tier2_instance.app.start(
                tier2_instance.fault_l26_pair,
                _build_l26_input(
                    run_id=run_id,
                    wf_label=pre_wf_label,
                    step_b_gate='',
                    hold_timeout_s=hold_timeout_s,
                ),
            )
            if not isinstance(started_pre_wf, perennial.Started):
                raise _PreFaultSetupError(f'pre-failover workflow start failed: {started_pre_wf}')
            pre_wf_handle = WorkflowHandle(started_pre_wf.run)
            expected_workflow_ids.append(str(pre_wf_handle.workflow_id))
            _, pre_wf_detail = await wait_workflow_handle_detail(
                tier2_instance.app,
                pre_wf_handle,
                timeout_s=PRE_FAILOVER_WF_TIMEOUT_S,
            )
            pre_completed_workflow_ok = pre_wf_detail.run.status == 'COMPLETED'

            # 4. Stage 2 gated SHARED_ASYNC held-end tasks + 1 gated 2-node workflow (step_b gated).
            for lbl in held_labels:
                sent_h = await send_task(
                    fault_l36_wf_step_shared_async,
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

            started_inf = await tier2_instance.app.start(
                tier2_instance.fault_l26_pair,
                _build_l26_input(
                    run_id=run_id,
                    wf_label=inflight_wf_label,
                    step_b_gate=inflight_wf_gate,
                    hold_timeout_s=hold_timeout_s,
                ),
            )
            if not isinstance(started_inf, perennial.Started):
                raise _PreFaultSetupError(f'L26 inflight workflow start failed: {started_inf}')
            inflight_wf_handle = WorkflowHandle(started_inf.run)
            expected_workflow_ids.append(str(inflight_wf_handle.workflow_id))
            await tier2_env.wait_marker_async(
                run_id,
                f'{inflight_wf_label}_B_ready.json',
                timeout_s=MARKER_READY_TIMEOUT_S,
            )
            inflight_wf_started_before_fault = True

            # 5. Build and warm a single-connection (pool_size=1) producer handle over producer-pg
            #    for the sends and one for the reads, each with one open connection before the pause.
            send_relay = _relay_to(tier2_env.producer_proxy_db_url)
            read_relay = _relay_to(tier2_env.producer_proxy_db_url)
            probe_app = await _one_connection_app(
                tier2_env.producer_proxy_db_url, send_relay, acquire_timeout_s=bounds.probe_pool_timeout_s
            )
            read_app = await _one_connection_app(
                tier2_env.producer_proxy_db_url, read_relay, acquire_timeout_s=bounds.probe_pool_timeout_s
            )
            warmup_send = await probe_app.send(fault_echo, {'label': f'l26_warmup_{run_id[-6:]}'})
            if not isinstance(warmup_send, perennial.Sent):
                raise _PreFaultSetupError(f'probe_app warmup send failed: {warmup_send}')
            warmup_handle = TaskHandle(warmup_send.run)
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

            warm_read = await read_app.state(warmup_handle.ref)
            if not isinstance(warm_read, perennial.Found):
                raise _PreFaultSetupError(f'the warm-up read failed: {warm_read!r}')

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
                assert probe_app is not None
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

                # Two calls of each client, one after the other, while producer-pg still points at the
                # paused primary.
                probe_safety_s = bounds.stmt_max_elapsed_s + PROBE_SAFETY_EXTRA_S

                assert read_app is not None and send_relay is not None and read_relay is not None

                async def _two_calls(
                    call: Callable[[str], Awaitable[object]],
                    relay: PgBouncerCancelRouter,
                ) -> tuple[_FrozenProbeOutcome, _FrozenProbeOutcome | None]:
                    first, outcome = await _probe(lambda: call('first'), relay, safety_s=probe_safety_s)
                    if isinstance(outcome, perennial.Sent):
                        expected_task_ids.append(db_uuid_of(outcome.run))
                    if first.timed_out or first.succeeded:
                        return first, None
                    second, outcome = await _probe(lambda: call('second'), relay, safety_s=probe_safety_s)
                    if isinstance(outcome, perennial.Sent):
                        expected_task_ids.append(db_uuid_of(outcome.run))
                    return first, second

                async def _run_frozen_probes() -> _FrozenProbes:
                    (send, next_send), (read, next_read) = await asyncio.gather(
                        _two_calls(
                            lambda name: probe_app.send(fault_echo, {'label': f'l26_{name}_{run_id[-6:]}'}),
                            send_relay,
                        ),
                        _two_calls(lambda _name: read_app.state(warmup_handle.ref), read_relay),
                    )
                    return _FrozenProbes(first_send=send, second_send=next_send, read=read, after_read=next_read)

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
                        case HeldEndsSample():
                            held_end_samples.append(held_read)
                        case HeldEndsScrapeFailed():
                            held_end_scrape_failures += 1
                            last_held_end_scrape_failure = describe_scrape_failure(held_read)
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

                # The workers regain their locks while the frozen statement still waits, so the regain is read beside
                # it. A read after the statement gives the time of the statement, which is longer than a fast regain.
                regain_timeout_s = bounds.regain_bound_s + REGAIN_WAIT_EXTRA_S

                async def _wait_both_locks() -> tuple[WorkerLivenessRow, WorkerLivenessRow]:
                    return await asyncio.gather(
                        tier2_env.wait_worker_liveness_held(
                            worker_id,
                            db_url=tier2_env.standby_direct_db_url,
                            min_generation=(pre_worker_generation or 0) + 1,
                            timeout_s=regain_timeout_s,
                        ),
                        tier2_env.wait_worker_liveness_held(
                            reaper_id,
                            db_url=tier2_env.standby_direct_db_url,
                            min_generation=(pre_reaper_generation or 0) + 1,
                            timeout_s=regain_timeout_s,
                        ),
                    )

                # Wait for the four calls on producer-pg before repointing it.
                probes, (w_post, r_post), liveness_regain_elapsed_s = await _probes_and_regain(
                    probe_task,
                    _wait_both_locks,
                    since_mono=t_pause_mono,
                )
                probe1_out, probe2_out = probes.first_send, probes.second_send
                frozen_stmt_elapsed_s = probe1_out.elapsed_s
                frozen_stmt_timed_out = probe1_out.timed_out
                frozen_stmt_succeeded = probe1_out.succeeded
                frozen_stmt_failed_retryable = probe1_out.failed_retryable
                frozen_stmt_outcome_kind = probe1_out.outcome_kind
                frozen_stmt_cause_class = probe1_out.cause_class
                if probe2_out is not None:
                    second_send_elapsed_s = probe2_out.elapsed_s
                    second_send_timed_out = probe2_out.timed_out
                    second_send_succeeded = probe2_out.succeeded
                    second_send_failed_retryable = probe2_out.failed_retryable
                    second_send_outcome_kind = probe2_out.outcome_kind
                    second_send_cause_class = probe2_out.cause_class
                    second_send_new_connections = probe2_out.new_connections

                # Now repoint producer-pg to promoted pg-standby and send immediately on the
                # EXACT SAME single-connection probe_app handle (reaches new primary on timeline 2).
                prod_repointed = await asyncio.to_thread(
                    tier2_env.repoint_proxies,
                    PRODUCER_PROXIES,
                    upstream=STANDBY_UPSTREAM,
                    enabled=True,
                )
                proxies_repointed_verified = worker_repointed and prod_repointed

                post_worker_lock_held = w_post.lock_held
                post_reaper_lock_held = r_post.lock_held
                post_worker_generation = w_post.generation
                post_reaper_generation = r_post.generation

                post_send = await probe_app.send(fault_echo, {'label': post_repoint_label})
                if isinstance(post_send, perennial.Sent):
                    post_repoint_same_handle_send_ok = True
                    post_handle = TaskHandle(post_send.run)
                    expected_task_ids.append(str(post_handle.task_id))
                    post_read, post_detail = await wait_task_handle_detail(
                        app,
                        post_handle,
                        timeout_s=PRE_FAILOVER_TASK_TIMEOUT_S,
                    )
                    post_repoint_task_completed = post_detail.task_row.status == 'COMPLETED'
                    post_repoint_task_exact = (
                        isinstance(post_read, perennial.Completed)
                        and post_read.value == post_repoint_label
                    )

                # Verify pre-failover durable commits survived on promoted standby.
                p_plain = await _read_task_detail_retry(app, pre_completed_handle.ref)
                pre_completed_task_preserved = p_plain is not None and p_plain.task_row.status == 'COMPLETED'

                p_keyed = await _read_task_detail_retry(app, pre_keyed_handle.ref)
                replay_keyed = await app.send_keyed(
                    fault_echo,
                    {'label': pre_keyed_label},
                    key=perennial.Once(pre_keyed_key, keep=timedelta(hours=1)),
                )
                pre_keyed_send_preserved = (
                    p_keyed is not None
                    and p_keyed.task_row.status == 'COMPLETED'
                    and isinstance(replay_keyed, perennial.AlreadySent)
                    and db_uuid_of(replay_keyed.run) == str(pre_keyed_handle.task_id)
                )
                tier2_env.register_keyed_send(pre_keyed_key, [str(pre_keyed_handle.task_id)])

                p_wf = await _read_wf_detail_retry(tier2_instance.app, pre_wf_handle.ref)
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
                        isinstance(h_read, perennial.Completed)
                        and h_read.value == f'{lbl}:H'
                    ):
                        held_tasks_exact_result_count += 1
                    if len(h_detail.attempts) == 1:
                        held_tasks_single_attempt_count += 1
                    if h_detail.attempts and attempt_recorded_by_kind(h_detail.attempts[0].phases) == 'worker':
                        held_tasks_worker_recorded_count += 1

                wf_read, wf_detail = await wait_workflow_handle_detail(
                    tier2_instance.app,
                    inflight_wf_handle,
                    timeout_s=terminal_wait_s,
                )
                wf_summary = await summarize_inflight_workflow_outcome(
                    wf_read,
                    wf_detail,
                    expected_output=f'{inflight_wf_label}:B',
                    read_node_task=lambda rid: _read_task_detail_retry(
                        app,
                        UUID(rid),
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
        for name, client in (('send', probe_app), ('read', read_app)):
            if client is None:
                continue
            try:
                await client.close()
            except CLEANUP_OPERATIONAL_ERRORS as exc:
                cleanup_errors.append(f'L26 close the {name} client: {type(exc).__name__}: {exc}')
        for relay in (send_relay, read_relay):
            if relay is not None:
                await relay.stop()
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
    after_read = None if probes is None else probes.after_read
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
        second_send_min_elapsed_s=bounds.second_send_min_elapsed_s,
        second_send_max_elapsed_s=bounds.second_send_max_elapsed_s,
        second_send_elapsed_s=second_send_elapsed_s,
        second_send_timed_out=second_send_timed_out,
        second_send_succeeded=second_send_succeeded,
        second_send_failed_retryable=second_send_failed_retryable,
        second_send_outcome_kind=second_send_outcome_kind,
        second_send_cause_class=second_send_cause_class,
        second_send_new_connections=second_send_new_connections,
        first_send_max_elapsed_s=bounds.first_send_max_elapsed_s,
        read_elapsed_s=None if probes is None else probes.read.elapsed_s,
        read_failed_retryable=probes is not None and probes.read.failed_retryable,
        read_outcome_kind=None if probes is None else probes.read.outcome_kind,
        after_read_elapsed_s=None if after_read is None else after_read.elapsed_s,
        after_read_failed_retryable=after_read is not None and after_read.failed_retryable,
        after_read_new_connections=-1 if after_read is None else after_read.new_connections,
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
        f'Linux Docker host (Docker socket); PostgreSQL sync streaming '
        f'(fsync=on, synchronous_commit=on, synchronous_standby_names={REQUIRED_SYNC_STANDBY_NAMES!r}); '
        f'profile={timing.name} (worker_outage={bounds.target_worker_outage_s:g}s < T={bounds.outage_upper_bound_s:g}s, '
        f'RB={bounds.regain_bound_s:g}s, probe_timeout={bounds.probe_pool_timeout_s}s, '
        f'stmt_bound=[{bounds.stmt_min_elapsed_s:g},{bounds.stmt_max_elapsed_s:g}]s, '
        f'discard_bound=[{bounds.second_send_min_elapsed_s:g},{bounds.second_send_max_elapsed_s:g}]s, '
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
    p2_kind_label = second_send_outcome_kind.value if second_send_outcome_kind is not None else 'none'
    summary = (
        f'{err_prefix} [reason={decision.reason}]{cleanup_suffix}'
        if err_prefix is not None
        else (
            f'paused={primary_remained_paused} timeline={pre_primary_timeline}->{post_standby_timeline} '
            f'outage={actual_worker_outage_s}s(<T={bounds.outage_upper_bound_s:g}s) '
            f'frozen_stmt={frozen_stmt_elapsed_s}s(to={frozen_stmt_timed_out},outcome={p1_kind_label},'
            f'cause={frozen_stmt_cause_class},retry_err={frozen_stmt_failed_retryable},ok={frozen_stmt_succeeded}) '
            f'second_send={second_send_elapsed_s}s(to={second_send_timed_out},outcome={p2_kind_label},'
            f'cause={second_send_cause_class},retry_err={second_send_failed_retryable},ok={second_send_succeeded},'
            f'new_conns={second_send_new_connections}) read={probes} '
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
            'On the frozen old primary a send ends at its deadline with an unknown outcome and no cancel, its '
            'connection keeps its place, and the next send opens no connection; a read ends within deadline + E '
            'and its connection leaves the pool; after the repoint the same client reaches the new primary; zero lost '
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
            'second_send_min_elapsed_s': bounds.second_send_min_elapsed_s,
            'second_send_max_elapsed_s': bounds.second_send_max_elapsed_s,
            'outage_lower_bound_s': bounds.outage_lower_bound_s,
            'outage_upper_bound_s': bounds.outage_upper_bound_s,
            'held_ends_reachable_below_tolerance': bounds.held_ends_reachable_below_tolerance,
            'frozen_stmt_elapsed_s': frozen_stmt_elapsed_s,
            'frozen_stmt_timed_out': frozen_stmt_timed_out,
            'frozen_stmt_succeeded': frozen_stmt_succeeded,
            'frozen_stmt_failed_retryable': frozen_stmt_failed_retryable,
            'frozen_stmt_outcome_kind': p1_kind_label,
            'frozen_stmt_cause_class': frozen_stmt_cause_class,
            'second_send_elapsed_s': second_send_elapsed_s,
            'second_send_timed_out': second_send_timed_out,
            'second_send_succeeded': second_send_succeeded,
            'second_send_failed_retryable': second_send_failed_retryable,
            'second_send_outcome_kind': p2_kind_label,
            'second_send_cause_class': second_send_cause_class,
            'second_send_new_connections': second_send_new_connections,
            'frozen_calls': str(probes),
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
            'held_end_changes': held_end_changes(held_end_samples),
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
