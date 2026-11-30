"""Shared durability invariant checker executed after every fault row.

Checks all six shared invariants:

1. Each sent task has zero live rows in ``horsies_tasks`` and exactly one
   terminal row in ``horsies_task_history`` (and no duplicate ``task_id`` exists
   anywhere in ``horsies_task_history``).
2. Attempts per task (read through ``horsies.monitoring.get_task_detail``) are
   bounded by ``max_retries + 1`` with dense numbering ``1..=N``.
3. No two attempts of one task both write to the fenced external table
   (``fault_fenced_committed``).
4. No workflow node stays non-terminal after its workflow is terminal; no
   ``RUNNING`` workflow remains with all nodes terminal after one reaper cycle;
   no unresolved ``horsies_workflow_phase2_pending`` or
   ``horsies_workflow_recovery_failures`` rows remain once settled.
5. Every spontaneous worker exit code is in the documented exit set
   (``0, 1, 2, 77, 79, 82``); an intentional ``SIGKILL`` injection must report
   exit ``137``.
6. Every keyed send has at most one task in the key window, and every schedule
   slot has at most one task.
"""

from __future__ import annotations

import asyncio
from collections.abc import Sequence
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
    TaskDetail,
    TaskDetailNotFound,
    get_task_detail,
)

WORKFLOW_TERMINAL: Final[tuple[str, ...]] = ('COMPLETED', 'FAILED', 'CANCELLED', 'EXPIRED')
NODE_TERMINAL: Final[tuple[str, ...]] = ('COMPLETED', 'FAILED', 'SKIPPED')
DOCUMENTED_WORKER_EXIT_CODES: Final[frozenset[int]] = frozenset({0, 1, 2, 77, 79, 82})
SIGKILL_EXIT_CODE: Final = 137


class ExitExpectation(str, Enum):
    """Whether a worker exit occurred on its own or from an injected SIGKILL."""

    DOCUMENTED = 'DOCUMENTED'
    INJECTED_SIGKILL = 'INJECTED_SIGKILL'


@dataclass(frozen=True, slots=True)
class WorkerExitObservation:
    service: str
    exit_code: int
    expectation: ExitExpectation = ExitExpectation.DOCUMENTED


@dataclass(frozen=True, slots=True)
class KeyedSendCheck:
    key_label: str
    observed_task_ids: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class ScheduleSlotCheck:
    schedule_name: str
    task_name: str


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
            case ExitExpectation.DOCUMENTED:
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
            case _ as unreachable:
                assert_never(unreachable)
    return violations


async def check_all_invariants(
    app: Horsies,
    db_url: str,
    *,
    expected_task_ids: Sequence[str] | None = None,
    expected_workflow_ids: Sequence[str] | None = None,
    allow_live_task_ids: set[str] | None = None,
    worker_exits: Sequence[WorkerExitObservation] = (),
    keyed_send_checks: Sequence[KeyedSendCheck] = (),
    schedule_slot_checks: Sequence[ScheduleSlotCheck] = (),
    reaper_settle_s: float = 0.0,
) -> InvariantReport:
    """Run all six shared invariants and return an ``InvariantReport``."""
    if reaper_settle_s > 0.0:
        await asyncio.sleep(reaper_settle_s)

    report = InvariantReport()
    allowed_live = allow_live_task_ids or set()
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
            for row in cur.fetchall():
                report.violations.append(
                    f'INV-1 duplicate history rows for task_id={row["task_id"]} (count={row["cnt"]})',
                )

            # 1b. No task exists in both live horsies_tasks and horsies_task_history.
            cur.execute(
                """
                SELECT t.id::text AS task_id
                FROM horsies_tasks t
                JOIN horsies_task_history h ON h.task_id = t.id
                """,
            )
            for row in cur.fetchall():
                report.violations.append(
                    f'INV-1 task_id={row["task_id"]} exists in BOTH horsies_tasks and horsies_task_history',
                )

            # 1c. Every expected sent task_id has exactly 1 terminal history row and 0 live rows.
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
                    if tid in allowed_live:
                        continue
                    if live_cnt != 0:
                        report.violations.append(
                            f'INV-1 expected task_id={tid} still present in horsies_tasks (live_cnt={live_cnt})',
                        )
                    if hist_cnt != 1:
                        report.violations.append(
                            f'INV-1 expected task_id={tid} has {hist_cnt} terminal history rows (expected 1)',
                        )

            # Collect distinct archived task IDs for public monitoring check in INV-2.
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

            # 4a. No workflow node stays non-terminal after its workflow is terminal.
            cur.execute('SELECT COUNT(*) AS cnt FROM horsies_workflows')
            wf_cnt_row = cur.fetchone()
            report.checked_workflow_count = int(wf_cnt_row['cnt']) if wf_cnt_row is not None else 0

            cur.execute(
                """
                SELECT w.id::text AS workflow_id, w.status AS wf_status,
                       n.task_index, n.node_id, n.status AS node_status
                FROM horsies_workflows w
                JOIN horsies_workflow_tasks n ON n.workflow_id = w.id
                WHERE w.status = ANY(%s)
                  AND NOT (n.status = ANY(%s))
                """,
                (list(WORKFLOW_TERMINAL), list(NODE_TERMINAL)),
            )
            for wrow in cur.fetchall():
                report.violations.append(
                    f'INV-4 terminal workflow {wrow["workflow_id"]} ({wrow["wf_status"]}) '
                    f'has non-terminal node {wrow["node_id"]} (idx={wrow["task_index"]}, '
                    f'status={wrow["node_status"]})',
                )

            # 4b. No RUNNING workflow with all nodes terminal.
            cur.execute(
                """
                SELECT w.id::text AS workflow_id
                FROM horsies_workflows w
                WHERE w.status = 'RUNNING'
                  AND EXISTS (SELECT 1 FROM horsies_workflow_tasks n WHERE n.workflow_id = w.id)
                  AND NOT EXISTS (
                      SELECT 1
                      FROM horsies_workflow_tasks n
                      WHERE n.workflow_id = w.id
                        AND NOT (n.status = ANY(%s))
                  )
                """,
                (list(NODE_TERMINAL),),
            )
            for wrow in cur.fetchall():
                report.violations.append(
                    f'INV-4 workflow {wrow["workflow_id"]} is still RUNNING with all nodes terminal',
                )

            # 4c. Expected workflows all terminal and no leftover phase-2 pending/recovery failure rows.
            if expected_workflow_ids:
                wf_id_list = list(expected_workflow_ids)
                cur.execute(
                    """
                    SELECT id::text AS workflow_id, status
                    FROM horsies_workflows
                    WHERE id = ANY(%s::uuid[])
                    """,
                    (wf_id_list,),
                )
                seen_wfs = {str(r['workflow_id']): str(r['status']) for r in cur.fetchall()}
                for wid in wf_id_list:
                    if wid not in seen_wfs:
                        report.violations.append(
                            f'INV-4 expected workflow {wid} missing from horsies_workflows',
                        )
                    elif seen_wfs[wid] not in WORKFLOW_TERMINAL:
                        report.violations.append(
                            f'INV-4 expected workflow {wid} is non-terminal ({seen_wfs[wid]})',
                        )

                cur.execute(
                    """
                    SELECT task_id::text AS task_id, workflow_id::text AS workflow_id, attempt_count
                    FROM horsies_workflow_phase2_pending
                    WHERE workflow_id = ANY(%s::uuid[])
                    """,
                    (wf_id_list,),
                )
                for prow in cur.fetchall():
                    report.violations.append(
                        f'INV-4 unresolved phase2_pending row for workflow={prow["workflow_id"]} '
                        f'task={prow["task_id"]} (attempts={prow["attempt_count"]})',
                    )

                cur.execute(
                    """
                    SELECT workflow_id::text AS workflow_id, last_case, failed_passes
                    FROM horsies_workflow_recovery_failures
                    WHERE workflow_id = ANY(%s::uuid[])
                    """,
                    (wf_id_list,),
                )
                for rrow in cur.fetchall():
                    report.violations.append(
                        f'INV-4 workflow_recovery_failures row for workflow={rrow["workflow_id"]} '
                        f'case={rrow["last_case"]} passes={rrow["failed_passes"]}',
                    )

            # 6a. Keyed sends: at most one task per idempotency key in the key window.
            cur.execute(
                """
                SELECT encode(idempotency_key_digest, 'hex') AS digest_hex, COUNT(*) AS cnt
                FROM horsies_tasks
                WHERE idempotency_key_digest IS NOT NULL
                GROUP BY idempotency_key_digest
                HAVING COUNT(*) > 1
                """,
            )
            for krow in cur.fetchall():
                report.violations.append(
                    f'INV-6 duplicate live tasks for idempotency_key_digest={krow["digest_hex"]} '
                    f'(count={krow["cnt"]})',
                )

            cur.execute(
                """
                SELECT encode(r.idempotency_key_digest, 'hex') AS digest_hex,
                       r.task_id::text AS reserved_task_id,
                       t.id::text AS live_task_id
                FROM horsies_key_reservations r
                JOIN horsies_tasks t ON t.idempotency_key_digest = r.idempotency_key_digest
                WHERE t.id <> r.task_id
                """,
            )
            for krow in cur.fetchall():
                report.violations.append(
                    f'INV-6 live task {krow["live_task_id"]} conflicts with key reservation '
                    f'task {krow["reserved_task_id"]} for digest={krow["digest_hex"]}',
                )

            cur.execute(
                """
                SELECT encode(r.idempotency_key_digest, 'hex') AS digest_hex,
                       r.task_id::text AS task_id,
                       r.disposition,
                       EXISTS (SELECT 1 FROM horsies_tasks t WHERE t.id = r.task_id) AS has_live,
                       (SELECT COUNT(*) FROM horsies_task_history h WHERE h.task_id = r.task_id) AS hist_cnt
                FROM horsies_key_reservations r
                WHERE r.disposition = 'LIVE' OR r.expires_at > NOW()
                """,
            )
            active_reservations = cur.fetchall()
            reserved_task_ids = {str(r['task_id']) for r in active_reservations}
            for rrow in active_reservations:
                tid = str(rrow['task_id'])
                disp = str(rrow['disposition'])
                has_live = bool(rrow['has_live'])
                hist_cnt = int(rrow['hist_cnt'])
                if disp == 'LIVE' and not has_live:
                    report.violations.append(
                        f'INV-6 LIVE key reservation digest={rrow["digest_hex"]} points to missing live task {tid}',
                    )
                if disp == 'TERMINAL' and (has_live or hist_cnt > 1):
                    report.violations.append(
                        f'INV-6 TERMINAL key reservation digest={rrow["digest_hex"]} task={tid} '
                        f'has has_live={has_live}, hist_cnt={hist_cnt}',
                    )

            report.checked_keyed_send_count = len(keyed_send_checks)
            for check in keyed_send_checks:
                distinct_ids = sorted(set(check.observed_task_ids))
                if len(distinct_ids) != 1:
                    report.violations.append(
                        f'INV-6 keyed send {check.key_label!r} produced {len(distinct_ids)} '
                        f'distinct task ids: {distinct_ids}',
                    )
                elif distinct_ids[0] not in reserved_task_ids:
                    report.violations.append(
                        f'INV-6 keyed send {check.key_label!r} task {distinct_ids[0]} '
                        'has no active row in horsies_key_reservations',
                    )

            # 6b. Schedule slots: every schedule slot has at most one task.
            cur.execute(
                """
                SELECT schedule_name, last_task_id::text AS last_task_id
                FROM horsies_schedule_state
                WHERE last_task_id IS NOT NULL
                """,
            )
            sched_states = cur.fetchall()
            report.checked_schedule_count = len(sched_states) + len(schedule_slot_checks)
            for srow in sched_states:
                ltid = str(srow['last_task_id'])
                cur.execute(
                    """
                    SELECT
                        (SELECT COUNT(*) FROM horsies_tasks WHERE id = %s::uuid)
                        + (SELECT COUNT(*) FROM horsies_task_history WHERE task_id = %s::uuid) AS total
                    """,
                    (ltid, ltid),
                )
                cnt_row = cur.fetchone()
                total = int(cnt_row['total']) if cnt_row is not None else 0
                if total != 1:
                    report.violations.append(
                        f'INV-6 schedule {srow["schedule_name"]!r} last_task_id={ltid} '
                        f'has {total} rows across live+history (expected 1)',
                    )

            for scheck in schedule_slot_checks:
                cur.execute(
                    """
                    WITH all_slot_tasks AS (
                        SELECT id AS task_id, sent_at
                        FROM horsies_tasks
                        WHERE task_name = %s
                        UNION ALL
                        SELECT task_id, sent_at
                        FROM horsies_task_history
                        WHERE task_name = %s
                    )
                    SELECT sent_at,
                           COUNT(*) AS cnt,
                           array_agg(task_id::text ORDER BY task_id) AS task_ids,
                           horsies_schedule_slot_task_id(%s, sent_at)::text AS expected_slot_id
                    FROM all_slot_tasks
                    GROUP BY sent_at
                    """,
                    (scheck.task_name, scheck.task_name, scheck.schedule_name),
                )
                for srow in cur.fetchall():
                    cnt = int(srow['cnt'])
                    task_ids = list(srow['task_ids'])
                    expected_slot_id = str(srow['expected_slot_id'])
                    if cnt > 1 or task_ids != [expected_slot_id]:
                        report.violations.append(
                            f'INV-6 schedule {scheck.schedule_name!r} slot {srow["sent_at"]} '
                            f'has count={cnt} task_ids={task_ids} (expected [{expected_slot_id}])',
                        )

    # 2. Attempts per task <= max_retries + 1 and dense 1..=N via public monitoring API.
    report.checked_task_count = len(history_task_ids)
    for tid in history_task_ids:
        detail_res = await get_task_detail(app, UUID(tid))
        match detail_res:
            case Ok(ok_value=TaskDetail() as detail):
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
            case Ok(ok_value=TaskDetailNotFound(reason=reason)):
                report.violations.append(
                    f'INV-2 task_id={tid} present in history but absent from get_task_detail '
                    f'(reason={reason.value})',
                )
            case Err(err_value=MonitoringQueryHistoryContractViolation() as err):
                report.violations.append(
                    f'INV-2 history contract violation for task_id={tid}: {err.message}',
                )
            case Err(err_value=MonitoringQueryDatabaseOperationFailed() as err):
                report.violations.append(
                    f'INV-2 monitoring query failed for task_id={tid}: {err.message}',
                )
            case _ as unreachable:
                assert_never(unreachable)

    # 5. Worker exit codes.
    report.checked_worker_exit_count = len(worker_exits)
    report.violations.extend(check_worker_exits(worker_exits))

    return report
