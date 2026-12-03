"""Shared durability invariant checker executed after every fault row.

Checks all six shared invariants:

1. Each sent task has zero live rows in ``horsies_tasks`` and exactly one
   terminal row in ``horsies_task_history`` (and no duplicate ``task_id`` exists
   anywhere in ``horsies_task_history``).
2. Attempts per task (read through ``horsies.monitoring.get_task_detail`` with
   bounded retry for transient DB blips) are bounded by ``max_retries + 1`` with
   dense numbering ``1..=N``.
3. No two attempts of one task both write to the fenced external table
   (``fault_fenced_committed``).
4. No graph node stays non-terminal after its run is terminal; no ``ACTIVE``
   graph run remains with all nodes terminal after one reaper cycle; no
   unresolved ``horsies_run_phase2_pending`` or
   ``horsies_run_recovery_failures`` rows remain once settled. The check reads
   only runs of form ``GRAPH`` and skips runs whose build stage is
   ``AWAITING_BUILD`` (they have no node rows yet).
5. Every worker/reaper exit code matches its expected lifecycle set:
   ``CLEAN_STOP`` (``{0}``), ``FAIL_CLOSED`` (``{1, 77, 79}``),
   ``CLEAN_OR_FAIL_CLOSED`` (``{0, 1, 77, 79}``), or ``INJECTED_SIGKILL``
   (``{137}``).
6. Every keyed send has at most one task (verified via observed handle IDs and
   optional public same-key replay probe) and every recurring schedule's
   ``ScheduleStateInfo`` (read via public ``horsies.monitoring.list_schedules``)
   points to an existing task.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass, field
from enum import Enum
from typing import Final, assert_never
from uuid import UUID

import psycopg
from psycopg.rows import dict_row

from horsies import Err, Horsies, Ok
from horsies.monitoring import (
    MonitoringQueryDatabaseOperationFailed,
    MonitoringQueryHistoryContractViolation,
    ScheduleStateInfo,
    TaskDetail,
    TaskDetailNotFound,
    get_task_detail,
    list_schedules,
)

WORKFLOW_TERMINAL: Final[tuple[str, ...]] = ('COMPLETED', 'FAILED', 'CANCELLED', 'EXPIRED')
# Runs that invariant 4 reads: graph runs, except runs that wait for their graph to be built
# (an awaiting-build run has no node rows). The SQL alias of ``horsies_runs`` is ``w``.
INV4_GRAPH_RUN_FILTER: Final = "w.form = 'GRAPH' AND w.build_stage IS DISTINCT FROM 'AWAITING_BUILD'"
NODE_TERMINAL: Final[tuple[str, ...]] = ('COMPLETED', 'FAILED', 'SKIPPED')

CLEAN_STOP_EXIT_CODES: Final[frozenset[int]] = frozenset({0})
FAIL_CLOSED_EXIT_CODES: Final[frozenset[int]] = frozenset({1, 77, 79})
DOCUMENTED_WORKER_EXIT_CODES: Final[frozenset[int]] = (
    CLEAN_STOP_EXIT_CODES | FAIL_CLOSED_EXIT_CODES
)
SIGKILL_EXIT_CODE: Final = 137
RELEASE_LINE_SUPERSEDED_EXIT_CODE: Final = 82
BOOT_REFUSED_EXIT_CODE: Final = 1

INV2_READ_MAX_ATTEMPTS: Final = 4
INV2_READ_RETRY_DELAY_S: Final = 0.5


class HarnessCheckError(RuntimeError):
    """Raised when an invariant check itself cannot reach the database after bounded retries."""


class ExitExpectation(str, Enum):
    """Allowed worker/reaper exit code set for a specific observed stop."""

    CLEAN_STOP = 'CLEAN_STOP'
    FAIL_CLOSED = 'FAIL_CLOSED'
    CLEAN_OR_FAIL_CLOSED = 'CLEAN_OR_FAIL_CLOSED'
    INJECTED_SIGKILL = 'INJECTED_SIGKILL'
    # A worker that an advance of the release line superseded (drained, or refused at its start
    # because its line is draining or migrating): exit 82.
    SUPERSEDED = 'SUPERSEDED'
    # A worker refused at its start with an exit of 1 (a newer line that the database does not
    # admit yet, or a database before the release line).
    BOOT_REFUSED = 'BOOT_REFUSED'


@dataclass(frozen=True, slots=True)
class WorkerExitObservation:
    service: str
    exit_code: int
    expectation: ExitExpectation = ExitExpectation.CLEAN_OR_FAIL_CLOSED


@dataclass(frozen=True, slots=True)
class KeyedSendCheck:
    key_label: str
    observed_task_ids: tuple[str, ...]
    replay_probe: Callable[[], Awaitable[str]] | None = None


@dataclass(slots=True)
class InvariantReport:
    checked_task_count: int = 0
    checked_workflow_count: int = 0
    checked_fenced_task_count: int = 0
    checked_worker_exit_count: int = 0
    checked_keyed_send_count: int = 0
    checked_schedule_count: int = 0
    violations: list[str] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return len(self.violations) == 0


def check_worker_exits(
    worker_exits: Sequence[WorkerExitObservation],
) -> list[str]:
    """Validate observed worker exit codes against invariant 5. Pure."""
    violations: list[str] = []
    for obs in worker_exits:
        match obs.expectation:
            case ExitExpectation.CLEAN_STOP:
                if obs.exit_code not in CLEAN_STOP_EXIT_CODES:
                    violations.append(
                        f'INV-5 clean stop for {obs.service!r} produced exit_code={obs.exit_code} '
                        f'(expected {sorted(CLEAN_STOP_EXIT_CODES)})',
                    )
            case ExitExpectation.FAIL_CLOSED:
                if obs.exit_code not in FAIL_CLOSED_EXIT_CODES:
                    violations.append(
                        f'INV-5 fail-closed exit for {obs.service!r} produced '
                        f'exit_code={obs.exit_code} '
                        f'(expected {sorted(FAIL_CLOSED_EXIT_CODES)})',
                    )
            case ExitExpectation.CLEAN_OR_FAIL_CLOSED:
                if obs.exit_code not in DOCUMENTED_WORKER_EXIT_CODES:
                    violations.append(
                        f'INV-5 undocumented exit code for {obs.service!r}: '
                        f'exit_code={obs.exit_code} '
                        f'(documented={sorted(DOCUMENTED_WORKER_EXIT_CODES)})',
                    )
            case ExitExpectation.INJECTED_SIGKILL:
                if obs.exit_code != SIGKILL_EXIT_CODE:
                    violations.append(
                        f'INV-5 injected SIGKILL for {obs.service!r} produced '
                        f'exit_code={obs.exit_code} (expected {SIGKILL_EXIT_CODE})',
                    )
            case ExitExpectation.SUPERSEDED:
                if obs.exit_code != RELEASE_LINE_SUPERSEDED_EXIT_CODE:
                    violations.append(
                        f'INV-5 superseded worker {obs.service!r} produced '
                        f'exit_code={obs.exit_code} (expected {RELEASE_LINE_SUPERSEDED_EXIT_CODE})',
                    )
            case ExitExpectation.BOOT_REFUSED:
                if obs.exit_code != BOOT_REFUSED_EXIT_CODE:
                    violations.append(
                        f'INV-5 refused start of {obs.service!r} produced '
                        f'exit_code={obs.exit_code} (expected {BOOT_REFUSED_EXIT_CODE})',
                    )
            case _ as unreachable:
                assert_never(unreachable)
    return violations


def evaluate_inv1_task_counts(
    *,
    duplicate_history_counts: Sequence[tuple[str, int]],
    both_live_and_history_ids: Sequence[str],
    expected_counts: Sequence[tuple[str, int, int]],
    allowed_live: frozenset[str] = frozenset(),
) -> list[str]:
    """Pure evaluator for INV-1 task uniqueness and terminal-once rules."""
    violations: list[str] = []
    for tid, cnt in duplicate_history_counts:
        violations.append(f'INV-1 duplicate history rows for task_id={tid} (count={cnt})')
    for tid in both_live_and_history_ids:
        violations.append(
            f'INV-1 task_id={tid} exists in BOTH horsies_tasks and horsies_task_history',
        )
    for tid, live_cnt, hist_cnt in expected_counts:
        if tid in allowed_live:
            continue
        if live_cnt != 0:
            violations.append(
                f'INV-1 expected task_id={tid} still present in horsies_tasks (live_cnt={live_cnt})',
            )
        if hist_cnt != 1:
            violations.append(
                f'INV-1 expected task_id={tid} has {hist_cnt} terminal history rows (expected 1)',
            )
    return violations


def evaluate_inv4_workflows(
    *,
    non_terminal_nodes_of_terminal_wfs: Sequence[tuple[str, str, str, int, str]],
    active_runs_with_all_terminal_nodes: Sequence[str],
    expected_workflow_ids: Sequence[str],
    seen_workflow_statuses: dict[str, str],
    unresolved_phase2_rows: Sequence[tuple[str, str, int]],
    recovery_failure_rows: Sequence[tuple[str, str, int]],
) -> list[str]:
    """Pure evaluator for INV-4 workflow consistency (strict: no draining-node exemption)."""
    violations: list[str] = []
    for wf_id, wf_status, node_id, task_idx, node_status in non_terminal_nodes_of_terminal_wfs:
        violations.append(
            f'INV-4 terminal workflow {wf_id} ({wf_status}) has non-terminal node '
            f'{node_id} (idx={task_idx}, status={node_status})',
        )
    for wf_id in active_runs_with_all_terminal_nodes:
        violations.append(f'INV-4 workflow {wf_id} is still ACTIVE with all nodes terminal')
    for wid in expected_workflow_ids:
        if wid not in seen_workflow_statuses:
            violations.append(f'INV-4 expected workflow {wid} missing from horsies_runs')
        elif seen_workflow_statuses[wid] not in WORKFLOW_TERMINAL:
            violations.append(
                f'INV-4 expected workflow {wid} is non-terminal ({seen_workflow_statuses[wid]})',
            )
    for wf_id, task_id, attempts in unresolved_phase2_rows:
        violations.append(
            f'INV-4 unresolved phase2_pending row for workflow={wf_id} '
            f'task={task_id} (attempts={attempts})',
        )
    for wf_id, last_case, passes in recovery_failure_rows:
        violations.append(
            f'INV-4 workflow_recovery_failures row for workflow={wf_id} '
            f'case={last_case} passes={passes}',
        )
    return violations


def evaluate_inv6_keyed_and_schedules(
    *,
    keyed_results: Sequence[tuple[str, Sequence[str], str | None]],
    schedules: Sequence[ScheduleStateInfo],
    existing_schedule_task_ids: frozenset[str],
) -> list[str]:
    """Pure evaluator for INV-6 keyed uniqueness and public ``ScheduleStateInfo`` checks."""
    violations: list[str] = []
    for key_label, observed_ids, replayed_id in keyed_results:
        distinct_ids = sorted(set(observed_ids))
        if len(distinct_ids) != 1:
            violations.append(
                f'INV-6 keyed send {key_label!r} produced {len(distinct_ids)} '
                f'distinct task ids: {distinct_ids}',
            )
            continue
        if replayed_id is not None and replayed_id != distinct_ids[0]:
            violations.append(
                f'INV-6 keyed send {key_label!r} replay returned task_id={replayed_id} '
                f'(expected {distinct_ids[0]})',
            )
    for sched in schedules:
        if sched.last_task_id is None:
            continue
        ltid = str(sched.last_task_id)
        if sched.run_count < 1:
            violations.append(
                f'INV-6 schedule {sched.schedule_name!r} has last_task_id={ltid} '
                f'but run_count={sched.run_count}',
            )
        if ltid not in existing_schedule_task_ids:
            violations.append(
                f'INV-6 schedule {sched.schedule_name!r} last_task_id={ltid} '
                'was not found via public horsies.monitoring.get_task_detail',
            )
    return violations


async def _get_task_detail_with_retry(
    app: Horsies,
    task_id: UUID,
    *,
    max_attempts: int = INV2_READ_MAX_ATTEMPTS,
    retry_delay_s: float = INV2_READ_RETRY_DELAY_S,
) -> TaskDetail | TaskDetailNotFound | MonitoringQueryHistoryContractViolation:
    """Call public ``get_task_detail`` with bounded retries on transient DB errors."""
    last_db_err: str | None = None
    for attempt in range(max_attempts):
        result = await get_task_detail(app, task_id)
        match result:
            case Ok(ok_value=TaskDetail() as detail):
                return detail
            case Ok(ok_value=TaskDetailNotFound() as not_found):
                return not_found
            case Err(err_value=MonitoringQueryHistoryContractViolation() as contract_err):
                return contract_err
            case Err(err_value=MonitoringQueryDatabaseOperationFailed() as db_err):
                last_db_err = db_err.message
                if attempt + 1 < max_attempts:
                    await asyncio.sleep(retry_delay_s)
            case _ as unreachable:
                assert_never(unreachable)
    raise HarnessCheckError(
        f'INV-2 monitoring get_task_detail({task_id}) failed after {max_attempts} attempts: '
        f'{last_db_err}',
    )


async def _list_schedules_with_retry(
    app: Horsies,
    *,
    max_attempts: int = INV2_READ_MAX_ATTEMPTS,
    retry_delay_s: float = INV2_READ_RETRY_DELAY_S,
) -> list[ScheduleStateInfo]:
    """Call public ``list_schedules`` with bounded retries on transient DB errors."""
    last_db_err: str | None = None
    for attempt in range(max_attempts):
        result = await list_schedules(app)
        match result:
            case Ok(ok_value=states):
                return list(states)
            case Err(err_value=MonitoringQueryHistoryContractViolation() as err):
                raise HarnessCheckError(
                    f'INV-6 list_schedules history contract violation: {err.message}',
                )
            case Err(err_value=MonitoringQueryDatabaseOperationFailed() as db_err):
                last_db_err = db_err.message
                if attempt + 1 < max_attempts:
                    await asyncio.sleep(retry_delay_s)
            case _ as unreachable:
                assert_never(unreachable)
    raise HarnessCheckError(
        f'INV-6 monitoring list_schedules() failed after {max_attempts} attempts: {last_db_err}',
    )


async def check_all_invariants(
    app: Horsies,
    db_url: str,
    *,
    expected_task_ids: Sequence[str] | None = None,
    expected_workflow_ids: Sequence[str] | None = None,
    allow_live_task_ids: set[str] | None = None,
    worker_exits: Sequence[WorkerExitObservation] = (),
    keyed_send_checks: Sequence[KeyedSendCheck] = (),
    reaper_settle_s: float = 0.0,
) -> InvariantReport:
    """Run all six shared invariants and return an ``InvariantReport``."""
    if reaper_settle_s > 0.0:
        await asyncio.sleep(reaper_settle_s)

    report = InvariantReport()
    allowed_live = frozenset(allow_live_task_ids or ())
    history_task_ids: list[str] = []

    with psycopg.connect(db_url, row_factory=dict_row, autocommit=True) as conn:
        with conn.cursor() as cur:
            # 1a. Global uniqueness in horsies_task_history (partitioned table has no global PK).
            cur.execute(
                """
                SELECT task_id::text AS task_id, COUNT(*) AS cnt
                FROM horsies_task_history
                GROUP BY task_id
                HAVING COUNT(*) > 1
                """,
            )
            dup_hist = [(str(r['task_id']), int(r['cnt'])) for r in cur.fetchall()]

            # 1b. No task exists in both live horsies_tasks and horsies_task_history.
            cur.execute(
                """
                SELECT t.id::text AS task_id
                FROM horsies_tasks t
                JOIN horsies_task_history h ON h.task_id = t.id
                """,
            )
            both_ids = [str(r['task_id']) for r in cur.fetchall()]

            # 1c. Every expected sent task_id has exactly 1 terminal history row and 0 live rows.
            expected_counts: list[tuple[str, int, int]] = []
            if expected_task_ids is not None:
                for tid in expected_task_ids:
                    cur.execute(
                        'SELECT COUNT(*) AS cnt FROM horsies_tasks WHERE id = %s::uuid',
                        (tid,),
                    )
                    live_row = cur.fetchone()
                    live_cnt = int(live_row['cnt']) if live_row is not None else 0
                    cur.execute(
                        'SELECT COUNT(*) AS cnt FROM horsies_task_history WHERE task_id = %s::uuid',
                        (tid,),
                    )
                    hist_row = cur.fetchone()
                    hist_cnt = int(hist_row['cnt']) if hist_row is not None else 0
                    expected_counts.append((tid, live_cnt, hist_cnt))

            report.violations.extend(
                evaluate_inv1_task_counts(
                    duplicate_history_counts=dup_hist,
                    both_live_and_history_ids=both_ids,
                    expected_counts=expected_counts,
                    allowed_live=allowed_live,
                ),
            )

            # Distinct archived task IDs for public monitoring check in INV-2.
            cur.execute('SELECT DISTINCT task_id::text AS task_id FROM horsies_task_history')
            history_task_ids = [str(r['task_id']) for r in cur.fetchall()]

            # 3. Fenced external table: no two attempts of one task both commit.
            cur.execute(
                """
                SELECT task_id::text AS task_id, COUNT(*) AS cnt,
                       array_agg(attempt ORDER BY id) AS attempts
                FROM fault_fenced_committed
                GROUP BY task_id
                """,
            )
            fenced_rows = cur.fetchall()
            report.checked_fenced_task_count = len(fenced_rows)
            for frow in fenced_rows:
                if int(frow['cnt']) > 1:
                    report.violations.append(
                        f'INV-3 fenced table double-write for task_id={frow["task_id"]}: '
                        f'count={frow["cnt"]}, attempts={frow["attempts"]}',
                    )
            cur.execute(
                """
                SELECT c.task_id::text AS task_id, c.attempt, s.committed_attempt
                FROM fault_fenced_committed c
                LEFT JOIN fault_fenced_state s ON s.task_id = c.task_id
                WHERE s.committed_attempt IS DISTINCT FROM c.attempt
                """,
            )
            for mrow in cur.fetchall():
                report.violations.append(
                    f'INV-3 fenced commit mismatch for task_id={mrow["task_id"]}: '
                    f'committed row attempt={mrow["attempt"]} vs state committed_attempt={mrow["committed_attempt"]}',
                )

            # 4. Workflow consistency (strict, no draining-node exemption).
            cur.execute(
                f'SELECT COUNT(*) AS cnt FROM horsies_runs w WHERE {INV4_GRAPH_RUN_FILTER}',
            )
            wf_cnt_row = cur.fetchone()
            report.checked_workflow_count = int(wf_cnt_row['cnt']) if wf_cnt_row is not None else 0

            cur.execute(
                f"""
                SELECT w.id::text AS run_id, w.status AS run_status,
                       n.node_index, n.node_id, n.status AS node_status
                FROM horsies_runs w
                JOIN horsies_graph_nodes n ON n.run_id = w.id
                WHERE {INV4_GRAPH_RUN_FILTER}
                  AND w.status = ANY(%s)
                  AND NOT (n.status = ANY(%s))
                """,
                (list(WORKFLOW_TERMINAL), list(NODE_TERMINAL)),
            )
            non_term_nodes = [
                (
                    str(r['run_id']),
                    str(r['run_status']),
                    str(r['node_id']),
                    int(r['node_index']),
                    str(r['node_status']),
                )
                for r in cur.fetchall()
            ]

            cur.execute(
                f"""
                SELECT w.id::text AS run_id
                FROM horsies_runs w
                WHERE {INV4_GRAPH_RUN_FILTER}
                  AND w.status = 'ACTIVE'
                  AND EXISTS (SELECT 1 FROM horsies_graph_nodes n WHERE n.run_id = w.id)
                  AND NOT EXISTS (
                      SELECT 1
                      FROM horsies_graph_nodes n
                      WHERE n.run_id = w.id
                        AND NOT (n.status = ANY(%s))
                  )
                """,
                (list(NODE_TERMINAL),),
            )
            stuck_active_runs = [str(r['run_id']) for r in cur.fetchall()]

            wf_id_list = list(expected_workflow_ids) if expected_workflow_ids else []
            seen_wfs: dict[str, str] = {}
            unresolved_p2: list[tuple[str, str, int]] = []
            recovery_failures: list[tuple[str, str, int]] = []
            if wf_id_list:
                cur.execute(
                    f"""
                    SELECT w.id::text AS run_id, w.status
                    FROM horsies_runs w
                    WHERE {INV4_GRAPH_RUN_FILTER}
                      AND w.id = ANY(%s::uuid[])
                    """,
                    (wf_id_list,),
                )
                seen_wfs = {str(r['run_id']): str(r['status']) for r in cur.fetchall()}

                cur.execute(
                    """
                    SELECT task_id::text AS task_id, run_id::text AS run_id, attempt_count
                    FROM horsies_run_phase2_pending
                    WHERE run_id = ANY(%s::uuid[])
                    """,
                    (wf_id_list,),
                )
                unresolved_p2 = [
                    (str(r['run_id']), str(r['task_id']), int(r['attempt_count']))
                    for r in cur.fetchall()
                ]

                cur.execute(
                    """
                    SELECT run_id::text AS run_id, last_case, failed_passes
                    FROM horsies_run_recovery_failures
                    WHERE run_id = ANY(%s::uuid[])
                    """,
                    (wf_id_list,),
                )
                recovery_failures = [
                    (str(r['run_id']), str(r['last_case']), int(r['failed_passes']))
                    for r in cur.fetchall()
                ]

            report.violations.extend(
                evaluate_inv4_workflows(
                    non_terminal_nodes_of_terminal_wfs=non_term_nodes,
                    active_runs_with_all_terminal_nodes=stuck_active_runs,
                    expected_workflow_ids=wf_id_list,
                    seen_workflow_statuses=seen_wfs,
                    unresolved_phase2_rows=unresolved_p2,
                    recovery_failure_rows=recovery_failures,
                ),
            )

    # 2. Attempts per task <= max_retries + 1 and dense 1..=N via public monitoring API.
    report.checked_task_count = len(history_task_ids)
    for tid in history_task_ids:
        detail_or_err = await _get_task_detail_with_retry(app, UUID(tid))
        match detail_or_err:
            case TaskDetail() as detail:
                nums = [a.attempt for a in detail.attempts]
                max_allowed = detail.task_row.max_retries + 1
                if len(nums) > max_allowed:
                    report.violations.append(
                        f'INV-2 task_id={tid} recorded {len(nums)} attempts > '
                        f'max_retries+1 ({max_allowed})',
                    )
                expected_dense = list(range(1, len(nums) + 1))
                if nums != expected_dense:
                    report.violations.append(
                        f'INV-2 task_id={tid} non-dense attempt numbers {nums} '
                        f'(expected {expected_dense})',
                    )
            case TaskDetailNotFound(reason=reason):
                report.violations.append(
                    f'INV-2 task_id={tid} present in history but absent from get_task_detail '
                    f'(reason={reason.value})',
                )
            case MonitoringQueryHistoryContractViolation() as err:
                report.violations.append(
                    f'INV-2 history contract violation for task_id={tid}: {err.message}',
                )
            case _ as unreachable:
                assert_never(unreachable)

    # 5. Worker exit codes.
    report.checked_worker_exit_count = len(worker_exits)
    report.violations.extend(check_worker_exits(worker_exits))

    # 6. Keyed send uniqueness + schedule states via public monitoring API (zero internal SQL).
    report.checked_keyed_send_count = len(keyed_send_checks)
    keyed_results: list[tuple[str, Sequence[str], str | None]] = []
    for kcheck in keyed_send_checks:
        replayed_id: str | None = None
        if kcheck.replay_probe is not None:
            replayed_id = await kcheck.replay_probe()
        keyed_results.append((kcheck.key_label, kcheck.observed_task_ids, replayed_id))

    schedules = await _list_schedules_with_retry(app)
    report.checked_schedule_count = len(schedules)
    existing_sched_ids: set[str] = set()
    for sched in schedules:
        if sched.last_task_id is None:
            continue
        detail_or_err = await _get_task_detail_with_retry(app, sched.last_task_id)
        if isinstance(detail_or_err, TaskDetail):
            existing_sched_ids.add(str(sched.last_task_id))

    report.violations.extend(
        evaluate_inv6_keyed_and_schedules(
            keyed_results=keyed_results,
            schedules=schedules,
            existing_schedule_task_ids=frozenset(existing_sched_ids),
        ),
    )

    return report


def evaluate_client_inv2_details(
    *,
    client_label: str,
    expected_task_ids: Sequence[str],
    public_details_by_id: dict[str, dict[str, object] | None],
) -> list[str]:
    """Evaluate INV-2 (bounded, dense attempt numbers) from normalized client public details. Pure."""
    violations: list[str] = []
    for tid in expected_task_ids:
        detail = public_details_by_id.get(tid)
        if detail is None:
            violations.append(
                f'[{client_label}] INV-2 task_id={tid} missing from public get_task_detail',
            )
            continue
        raw_attempts = detail.get('attempts')
        raw_max_retries = detail.get('max_retries')
        if (
            not isinstance(raw_attempts, list)
            or not isinstance(raw_max_retries, int)
            or isinstance(raw_max_retries, bool)
        ):
            violations.append(
                f'[{client_label}] INV-2 task_id={tid} malformed public detail payload',
            )
            continue
        nums: list[int] = []
        malformed_attempt = False
        for a in raw_attempts:
            if not isinstance(a, dict) or 'attempt' not in a:
                malformed_attempt = True
                break
            raw_num = a['attempt']
            if not isinstance(raw_num, int) or isinstance(raw_num, bool):
                malformed_attempt = True
                break
            nums.append(raw_num)
        if malformed_attempt:
            violations.append(
                f'[{client_label}] INV-2 task_id={tid} malformed attempt entry in public detail',
            )
            continue
        max_allowed = raw_max_retries + 1
        if len(nums) > max_allowed:
            violations.append(
                f'[{client_label}] INV-2 task_id={tid} recorded {len(nums)} attempts > '
                f'max_retries+1 ({max_allowed})',
            )
        expected_dense = list(range(1, len(nums) + 1))
        if nums != expected_dense:
            violations.append(
                f'[{client_label}] INV-2 task_id={tid} non-dense attempt numbers {nums} '
                f'(expected {expected_dense})',
            )
    return violations


def check_client_db_invariants(
    db_url: str,
    *,
    client_label: str,
    expected_task_ids: Sequence[str],
    public_details_by_id: dict[str, dict[str, object] | None],
) -> list[str]:
    """Check INV-1, INV-2 (from client public ``TaskDetail``), and INV-3 on an isolated client DB."""
    violations: list[str] = []

    with psycopg.connect(db_url, row_factory=dict_row, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT task_id::text AS task_id, COUNT(*) AS cnt
                FROM horsies_task_history
                GROUP BY task_id
                HAVING COUNT(*) > 1
                """,
            )
            dup_hist = [(str(r['task_id']), int(r['cnt'])) for r in cur.fetchall()]

            cur.execute(
                """
                SELECT t.id::text AS task_id
                FROM horsies_tasks t
                JOIN horsies_task_history h ON h.task_id = t.id
                """,
            )
            both_ids = [str(r['task_id']) for r in cur.fetchall()]

            expected_counts: list[tuple[str, int, int]] = []
            for tid in expected_task_ids:
                cur.execute(
                    'SELECT COUNT(*) AS cnt FROM horsies_tasks WHERE id = %s::uuid',
                    (tid,),
                )
                live_row = cur.fetchone()
                live_cnt = int(live_row['cnt']) if live_row is not None else 0
                cur.execute(
                    'SELECT COUNT(*) AS cnt FROM horsies_task_history WHERE task_id = %s::uuid',
                    (tid,),
                )
                hist_row = cur.fetchone()
                hist_cnt = int(hist_row['cnt']) if hist_row is not None else 0
                expected_counts.append((tid, live_cnt, hist_cnt))

            for msg in evaluate_inv1_task_counts(
                duplicate_history_counts=dup_hist,
                both_live_and_history_ids=both_ids,
                expected_counts=expected_counts,
            ):
                violations.append(f'[{client_label}] {msg}')

            cur.execute(
                """
                SELECT task_id::text AS task_id, COUNT(*) AS cnt,
                       array_agg(attempt ORDER BY id) AS attempts
                FROM fault_fenced_committed
                GROUP BY task_id
                """,
            )
            for frow in cur.fetchall():
                if int(frow['cnt']) > 1:
                    violations.append(
                        f'[{client_label}] INV-3 fenced table double-write for '
                        f'task_id={frow["task_id"]}: count={frow["cnt"]}, '
                        f'attempts={frow["attempts"]}',
                    )

            cur.execute(
                """
                SELECT c.task_id::text AS task_id, c.attempt, s.committed_attempt
                FROM fault_fenced_committed c
                LEFT JOIN fault_fenced_state s ON s.task_id = c.task_id
                WHERE s.committed_attempt IS DISTINCT FROM c.attempt
                """,
            )
            for mrow in cur.fetchall():
                violations.append(
                    f'[{client_label}] INV-3 fenced commit mismatch for '
                    f'task_id={mrow["task_id"]}: committed row attempt={mrow["attempt"]} '
                    f'vs state committed_attempt={mrow["committed_attempt"]}',
                )

    violations.extend(
        evaluate_client_inv2_details(
            client_label=client_label,
            expected_task_ids=expected_task_ids,
            public_details_by_id=public_details_by_id,
        ),
    )

    return violations
