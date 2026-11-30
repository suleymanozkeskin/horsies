"""Shared SQL invariant checker executed after every Tier 1 fault test.

Implements the four durability invariants specified in
``roadmap/durable-execution/horsies-durability-audit.md`` §6:

1. Each sent task has zero live rows in ``horsies_tasks`` and exactly one
   terminal row in ``horsies_task_history`` (and no duplicate ``task_id`` exists
   anywhere in ``horsies_task_history``).
2. Attempts per task are bounded by ``max_retries + 1`` with dense numbering
   ``1..=N``.
3. No two attempts of one task both write to the fenced external table
   (``fault_fenced_committed``).
4. No workflow node stays non-terminal after its workflow is terminal; no
   ``RUNNING`` workflow remains with all nodes terminal after one reaper cycle;
   no unresolved ``horsies_workflow_phase2_pending`` or
   ``horsies_workflow_recovery_failures`` rows remain once settled.
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field

import psycopg
from psycopg.rows import dict_row

from faults.tier1.harness.db import decode_attempt_snapshot

WORKFLOW_TERMINAL = ('COMPLETED', 'FAILED', 'CANCELLED', 'EXPIRED')
NODE_TERMINAL = ('COMPLETED', 'FAILED', 'SKIPPED')


@dataclass(slots=True)
class InvariantReport:
    checked_task_count: int = 0
    checked_workflow_count: int = 0
    checked_fenced_task_count: int = 0
    violations: list[str] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return len(self.violations) == 0


def check_all_invariants(
    db_url: str,
    *,
    expected_task_ids: list[str] | None = None,
    expected_workflow_ids: list[str] | None = None,
    allow_live_task_ids: set[str] | None = None,
    reaper_settle_s: float = 0.0,
) -> InvariantReport:
    """Run all shared invariants against PostgreSQL and return an ``InvariantReport``."""
    if reaper_settle_s > 0.0:
        time.sleep(reaper_settle_s)

    report = InvariantReport()
    allowed_live = allow_live_task_ids or set()

    with psycopg.connect(db_url, row_factory=dict_row, autocommit=True) as conn:
        with conn.cursor() as cur:
            # 1a. Global uniqueness in horsies_task_history (partitioned table has no global PK).
            cur.execute(
                """
                SELECT task_id::text AS task_id, COUNT(*) AS cnt
                FROM horsies_task_history
                GROUP BY task_id
                HAVING COUNT(*) > 1
                """
            )
            for row in cur.fetchall():
                report.violations.append(
                    f'INV-1 duplicate history rows for task_id={row["task_id"]} (count={row["cnt"]})'
                )

            # 1b. No task exists in both live horsies_tasks and horsies_task_history.
            cur.execute(
                """
                SELECT t.id::text AS task_id
                FROM horsies_tasks t
                JOIN horsies_task_history h ON h.task_id = t.id
                """
            )
            for row in cur.fetchall():
                report.violations.append(
                    f'INV-1 task_id={row["task_id"]} exists in BOTH horsies_tasks and horsies_task_history'
                )

            # 1c. Every expected sent task_id has exactly 1 terminal history row and 0 live rows.
            if expected_task_ids is not None:
                for tid in expected_task_ids:
                    cur.execute(
                        'SELECT COUNT(*) AS cnt FROM horsies_tasks WHERE id = %s::uuid',
                        (tid,),
                    )
                    live_cnt = int(cur.fetchone()['cnt'])
                    cur.execute(
                        'SELECT COUNT(*) AS cnt FROM horsies_task_history WHERE task_id = %s::uuid',
                        (tid,),
                    )
                    hist_cnt = int(cur.fetchone()['cnt'])
                    if tid in allowed_live:
                        continue
                    if live_cnt != 0:
                        report.violations.append(
                            f'INV-1 expected task_id={tid} still present in horsies_tasks (live_cnt={live_cnt})'
                        )
                    if hist_cnt != 1:
                        report.violations.append(
                            f'INV-1 expected task_id={tid} has {hist_cnt} terminal history rows (expected 1)'
                        )

            # 2. Attempts per task <= max_retries + 1 and dense 1..=N.
            cur.execute(
                """
                SELECT task_id::text AS task_id, max_retries, retry_count, status,
                       terminalization_kind, attempt_snapshot
                FROM horsies_task_history
                """
            )
            history_rows = cur.fetchall()
            report.checked_task_count = len(history_rows)
            for hrow in history_rows:
                tid = str(hrow['task_id'])
                max_retries = int(hrow['max_retries'])
                try:
                    attempts = decode_attempt_snapshot(hrow['attempt_snapshot'])
                except Exception as exc:
                    report.violations.append(
                        f'INV-2 failed to decode attempt_snapshot for task_id={tid}: {exc}'
                    )
                    continue
                nums = [int(a['attempt']) for a in attempts]
                max_allowed = max_retries + 1
                if len(nums) > max_allowed:
                    report.violations.append(
                        f'INV-2 task_id={tid} recorded {len(nums)} attempts > max_retries+1 ({max_allowed})'
                    )
                expected_dense = list(range(1, len(nums) + 1))
                if nums != expected_dense:
                    report.violations.append(
                        f'INV-2 task_id={tid} non-dense attempt numbers {nums} (expected {expected_dense})'
                    )

            # 3. Fenced external table: no two attempts of one task both commit.
            cur.execute(
                """
                SELECT task_id::text AS task_id, COUNT(*) AS cnt,
                       array_agg(attempt ORDER BY id) AS attempts
                FROM fault_fenced_committed
                GROUP BY task_id
                """
            )
            fenced_rows = cur.fetchall()
            report.checked_fenced_task_count = len(fenced_rows)
            for frow in fenced_rows:
                if int(frow['cnt']) > 1:
                    report.violations.append(
                        f'INV-3 fenced table double-write for task_id={frow["task_id"]}: '
                        f'count={frow["cnt"]}, attempts={frow["attempts"]}'
                    )
            cur.execute(
                """
                SELECT c.task_id::text AS task_id, c.attempt, s.committed_attempt
                FROM fault_fenced_committed c
                LEFT JOIN fault_fenced_state s ON s.task_id = c.task_id
                WHERE s.committed_attempt IS DISTINCT FROM c.attempt
                """
            )
            for mrow in cur.fetchall():
                report.violations.append(
                    f'INV-3 fenced commit mismatch for task_id={mrow["task_id"]}: '
                    f'committed row attempt={mrow["attempt"]} vs state committed_attempt={mrow["committed_attempt"]}'
                )

            # 4a. No workflow node stays non-terminal after its workflow is terminal.
            cur.execute('SELECT COUNT(*) AS cnt FROM horsies_workflows')
            report.checked_workflow_count = int(cur.fetchone()['cnt'])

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
                    f'status={wrow["node_status"]})'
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
                    f'INV-4 workflow {wrow["workflow_id"]} is still RUNNING with all nodes terminal'
                )

            # 4c. Expected workflows all terminal and no leftover phase-2 pending/recovery failure rows.
            if expected_workflow_ids:
                cur.execute(
                    """
                    SELECT id::text AS workflow_id, status
                    FROM horsies_workflows
                    WHERE id = ANY(%s::uuid[])
                    """,
                    (expected_workflow_ids,),
                )
                seen_wfs = {str(r['workflow_id']): str(r['status']) for r in cur.fetchall()}
                for wid in expected_workflow_ids:
                    if wid not in seen_wfs:
                        report.violations.append(f'INV-4 expected workflow {wid} missing from horsies_workflows')
                    elif seen_wfs[wid] not in WORKFLOW_TERMINAL:
                        report.violations.append(
                            f'INV-4 expected workflow {wid} is non-terminal ({seen_wfs[wid]})'
                        )

                cur.execute(
                    """
                    SELECT task_id::text AS task_id, workflow_id::text AS workflow_id, attempt_count
                    FROM horsies_workflow_phase2_pending
                    WHERE workflow_id = ANY(%s::uuid[])
                    """,
                    (expected_workflow_ids,),
                )
                for prow in cur.fetchall():
                    report.violations.append(
                        f'INV-4 unresolved phase2_pending row for workflow={prow["workflow_id"]} '
                        f'task={prow["task_id"]} (attempts={prow["attempt_count"]})'
                    )

                cur.execute(
                    """
                    SELECT workflow_id::text AS workflow_id, last_case, failed_passes
                    FROM horsies_workflow_recovery_failures
                    WHERE workflow_id = ANY(%s::uuid[])
                    """,
                    (expected_workflow_ids,),
                )
                for rrow in cur.fetchall():
                    report.violations.append(
                        f'INV-4 workflow_recovery_failures row for workflow={rrow["workflow_id"]} '
                        f'case={rrow["last_case"]} passes={rrow["failed_passes"]}'
                    )

    return report
