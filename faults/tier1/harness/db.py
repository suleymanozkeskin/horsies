"""Direct PostgreSQL control and inspection helpers for the Tier 1 harness.

Always connects directly to ``postgres:5432`` (bypassing Toxiproxy) so test
setup, cleanup, fault injection (L16/L17), and post-test invariant checks are
unaffected by proxy faults on worker or producer paths.
"""

from __future__ import annotations

import json
import time
from dataclasses import dataclass
from typing import Any

import psycopg
from psycopg.rows import dict_row


EXTERNAL_TABLES_DDL = """
CREATE TABLE IF NOT EXISTS fault_fenced_state (
    task_id uuid PRIMARY KEY,
    fencing_token integer NOT NULL,
    owner_attempt integer NOT NULL,
    owner_host text NOT NULL,
    committed boolean NOT NULL,
    committed_attempt integer,
    updated_at timestamp with time zone NOT NULL
);

CREATE TABLE IF NOT EXISTS fault_fenced_committed (
    id bigserial PRIMARY KEY,
    task_id uuid NOT NULL,
    attempt integer NOT NULL,
    fencing_token integer NOT NULL,
    case_id text NOT NULL,
    worker_host text NOT NULL,
    written_at timestamp with time zone NOT NULL
);

CREATE TABLE IF NOT EXISTS fault_fenced_refusals (
    id bigserial PRIMARY KEY,
    task_id uuid NOT NULL,
    attempt integer NOT NULL,
    fencing_token integer NOT NULL,
    case_id text NOT NULL,
    worker_host text NOT NULL,
    refused_at timestamp with time zone NOT NULL
);

CREATE TABLE IF NOT EXISTS fault_unfenced_writes (
    id bigserial PRIMARY KEY,
    task_id uuid NOT NULL,
    attempt integer NOT NULL,
    case_id text NOT NULL,
    note text NOT NULL,
    worker_host text NOT NULL,
    written_at timestamp with time zone NOT NULL
);
"""


@dataclass(frozen=True, slots=True)
class HistoryTaskRow:
    task_id: str
    task_name: str
    status: str
    terminalization_kind: str
    retry_count: int
    max_retries: int
    error_code: str | None
    final_failed_reason: str | None
    attempts: list[dict[str, Any]]
    terminal_at_epoch: float | None = None


def wait_postgres(db_url: str, *, timeout_s: float = 45.0) -> None:
    deadline = time.monotonic() + timeout_s
    last_err: Exception | None = None
    while time.monotonic() < deadline:
        try:
            with psycopg.connect(db_url, connect_timeout=3, autocommit=True) as conn:
                with conn.cursor() as cur:
                    cur.execute('SELECT 1')
                    cur.fetchone()
            return
        except Exception as exc:
            last_err = exc
            time.sleep(0.3)
    raise RuntimeError(f'PostgreSQL did not become ready within {timeout_s}s: {last_err}')


def ensure_external_tables(db_url: str) -> None:
    with psycopg.connect(db_url, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(EXTERNAL_TABLES_DDL)


def truncate_all(db_url: str) -> None:
    """Truncate Horsies runtime/history tables and external fault tables between tests."""
    with psycopg.connect(db_url, autocommit=False) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                TRUNCATE
                    horsies_tasks,
                    horsies_task_history,
                    horsies_workflow_tasks,
                    horsies_workflows,
                    horsies_workflow_phase2_pending,
                    horsies_workflow_phase2_quarantine,
                    horsies_workflow_recovery_failures,
                    horsies_workflow_events,
                    horsies_schedule_state,
                    horsies_heartbeats,
                    horsies_worker_states,
                    horsies_worker_liveness,
                    horsies_key_reservations,
                    fault_fenced_state,
                    fault_fenced_committed,
                    fault_fenced_refusals,
                    fault_unfenced_writes
                CASCADE
                """
            )
        conn.commit()


def decode_attempt_snapshot(raw: bytes | memoryview) -> list[dict[str, Any]]:
    """Decode ``horsies_task_history.attempt_snapshot`` (version 2 ``[attempts, open]``)."""
    payload = json.loads(bytes(raw).decode('utf-8'))
    if not isinstance(payload, list):
        raise ValueError(f'Unexpected attempt_snapshot JSON type: {type(payload).__name__}')
    # Version 2 format: [attempts_list, open_record_or_null]
    if len(payload) == 2 and isinstance(payload[0], list):
        entries = payload[0]
    else:
        entries = payload
    parsed: list[dict[str, Any]] = []
    for item in entries:
        if not isinstance(item, list) or len(item) < 12:
            raise ValueError(f'Unexpected attempt entry shape: {item!r}')
        parsed.append(
            {
                'attempt': int(item[0]),
                'outcome': str(item[1]),
                'will_retry': bool(item[2]),
                'started_at_us': item[3],
                'finished_at_us': item[4],
                'error_code': item[5],
                'error_message': item[6],
                'failed_reason': item[7],
                'worker_id': item[8],
                'recorded_by': item[19] if len(item) > 19 else None,
            }
        )
    return parsed


def fetch_history_rows(
    db_url: str,
    *,
    task_ids: list[str] | None = None,
) -> list[HistoryTaskRow]:
    with psycopg.connect(db_url, row_factory=dict_row, autocommit=True) as conn:
        with conn.cursor() as cur:
            if task_ids is not None:
                cur.execute(
                    """
                    SELECT
                        task_id::text AS task_id,
                        task_name,
                        status,
                        terminalization_kind,
                        retry_count,
                        max_retries,
                        error_code,
                        final_failed_reason,
                        attempt_snapshot,
                        EXTRACT(EPOCH FROM terminal_at)::double precision AS terminal_at_epoch
                    FROM horsies_task_history
                    WHERE task_id = ANY(%s::uuid[])
                    ORDER BY terminal_at, task_id
                    """,
                    (task_ids,),
                )
            else:
                cur.execute(
                    """
                    SELECT
                        task_id::text AS task_id,
                        task_name,
                        status,
                        terminalization_kind,
                        retry_count,
                        max_retries,
                        error_code,
                        final_failed_reason,
                        attempt_snapshot,
                        EXTRACT(EPOCH FROM terminal_at)::double precision AS terminal_at_epoch
                    FROM horsies_task_history
                    ORDER BY terminal_at, task_id
                    """
                )
            rows = cur.fetchall()
    return [
        HistoryTaskRow(
            task_id=str(r['task_id']),
            task_name=str(r['task_name']),
            status=str(r['status']),
            terminalization_kind=str(r['terminalization_kind']),
            retry_count=int(r['retry_count']),
            max_retries=int(r['max_retries']),
            error_code=r['error_code'],
            final_failed_reason=r['final_failed_reason'],
            attempts=decode_attempt_snapshot(r['attempt_snapshot']),
            terminal_at_epoch=(
                float(r['terminal_at_epoch']) if r['terminal_at_epoch'] is not None else None
            ),
        )
        for r in rows
    ]


def fetch_live_tasks(
    db_url: str,
    *,
    task_ids: list[str] | None = None,
) -> list[dict[str, Any]]:
    with psycopg.connect(db_url, row_factory=dict_row, autocommit=True) as conn:
        with conn.cursor() as cur:
            if task_ids is not None:
                cur.execute(
                    """
                    SELECT
                        id::text AS task_id,
                        task_name,
                        status,
                        claimed_by_worker_id,
                        EXTRACT(EPOCH FROM claimed_at)::double precision AS claimed_at_epoch,
                        claim_expires_at,
                        started_at,
                        finalizing_at,
                        retry_count,
                        max_retries
                    FROM horsies_tasks
                    WHERE id = ANY(%s::uuid[])
                    """,
                    (task_ids,),
                )
            else:
                cur.execute(
                    """
                    SELECT
                        id::text AS task_id,
                        task_name,
                        status,
                        claimed_by_worker_id,
                        EXTRACT(EPOCH FROM claimed_at)::double precision AS claimed_at_epoch,
                        claim_expires_at,
                        started_at,
                        finalizing_at,
                        retry_count,
                        max_retries
                    FROM horsies_tasks
                    """
                )
            return list(cur.fetchall())


def count_tasks_matching_input(db_url: str, *, task_name: str, substring: str) -> dict[str, int]:
    """Count matching rows across both live and history tables (used by L9)."""
    with psycopg.connect(db_url, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT COUNT(*) FROM horsies_tasks
                WHERE task_name = %s AND input LIKE %s
                """,
                (task_name, f'%{substring}%'),
            )
            live_cnt = int(cur.fetchone()[0])
            cur.execute(
                """
                SELECT COUNT(*) FROM horsies_task_history
                WHERE task_name = %s
                """,
                (task_name,),
            )
            hist_cnt = int(cur.fetchone()[0])
            return {'live': live_cnt, 'history_total_for_task_name': hist_cnt}


def fetch_task_ids_by_name(db_url: str, *, task_name: str) -> list[str]:
    with psycopg.connect(db_url, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT id::text FROM horsies_tasks WHERE task_name = %s
                UNION
                SELECT task_id::text FROM horsies_task_history WHERE task_name = %s
                """,
                (task_name, task_name),
            )
            return [str(row[0]) for row in cur.fetchall()]


def fetch_external_write_summary(db_url: str, task_id: str) -> dict[str, Any]:
    with psycopg.connect(db_url, row_factory=dict_row, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                'SELECT * FROM fault_fenced_state WHERE task_id = %s::uuid',
                (task_id,),
            )
            state = cur.fetchone()
            cur.execute(
                'SELECT attempt, fencing_token, case_id, worker_host FROM fault_fenced_committed '
                'WHERE task_id = %s::uuid ORDER BY id',
                (task_id,),
            )
            committed = list(cur.fetchall())
            cur.execute(
                'SELECT attempt, fencing_token, case_id, worker_host FROM fault_fenced_refusals '
                'WHERE task_id = %s::uuid ORDER BY id',
                (task_id,),
            )
            refusals = list(cur.fetchall())
            cur.execute(
                'SELECT attempt, case_id, note, worker_host FROM fault_unfenced_writes '
                'WHERE task_id = %s::uuid ORDER BY id',
                (task_id,),
            )
            unfenced = list(cur.fetchall())
    return {
        'state': dict(state) if state is not None else None,
        'committed': [dict(r) for r in committed],
        'refusals': [dict(r) for r in refusals],
        'unfenced': [dict(r) for r in unfenced],
    }


def wait_for_worker_hostname_in_states(
    db_url: str,
    *,
    hostname: str,
    since_epoch: float,
    timeout_s: float = 35.0,
) -> str:
    """Wait until a worker on ``hostname`` publishes a state snapshot after ``since_epoch``."""
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        with psycopg.connect(db_url, autocommit=True) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT worker_id
                    FROM horsies_worker_states
                    WHERE hostname = %s
                      AND snapshot_at >= to_timestamp(%s)
                    ORDER BY snapshot_at DESC
                    LIMIT 1
                    """,
                    (hostname, since_epoch),
                )
                row = cur.fetchone()
        if row is not None:
            return str(row[0])
        time.sleep(0.25)
    raise RuntimeError(
        f'Worker on hostname={hostname!r} did not publish horsies_worker_states within {timeout_s}s'
    )


def wait_for_app_connection(
    db_url: str,
    *,
    application_name: str,
    since_epoch: float | None = None,
    timeout_s: float = 30.0,
) -> list[int]:
    """Wait until at least one Postgres backend with ``application_name`` is connected."""
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        with psycopg.connect(db_url, autocommit=True) as conn:
            with conn.cursor() as cur:
                if since_epoch is not None:
                    cur.execute(
                        """
                        SELECT pid
                        FROM pg_stat_activity
                        WHERE application_name = %s
                          AND pid <> pg_backend_pid()
                          AND backend_start >= to_timestamp(%s)
                        """,
                        (application_name, since_epoch),
                    )
                else:
                    cur.execute(
                        """
                        SELECT pid
                        FROM pg_stat_activity
                        WHERE application_name = %s AND pid <> pg_backend_pid()
                        """,
                        (application_name,),
                    )
                pids = [int(r[0]) for r in cur.fetchall()]
        if pids:
            return pids
        time.sleep(0.2)
    raise RuntimeError(
        f'No PostgreSQL connection with application_name={application_name!r} within {timeout_s}s'
    )


def find_worker_listen_backends(
    db_url: str,
    *,
    session_app_name: str = 'fault_worker_session',
    require_listen_query: bool = False,
) -> list[dict[str, Any]]:
    """Find the worker's non-advisory-lock session backends (optionally strictly LISTEN)."""
    listen_clause = "AND a.query ILIKE 'LISTEN %%'" if require_listen_query else ''
    with psycopg.connect(db_url, row_factory=dict_row, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                f"""
                SELECT a.pid, a.state, a.query, a.application_name
                FROM pg_stat_activity a
                WHERE a.application_name = %s
                  AND a.pid <> pg_backend_pid()
                  {listen_clause}
                  AND NOT EXISTS (
                      SELECT 1
                      FROM pg_locks l
                      WHERE l.pid = a.pid AND l.locktype = 'advisory'
                  )
                ORDER BY a.pid
                """,
                (session_app_name,),
            )
            return [dict(r) for r in cur.fetchall()]


def fetch_workflow_progress(db_url: str, workflow_ids: list[str]) -> dict[str, int]:
    """Snapshot mid-flight workflow/node/phase-2 state across ``workflow_ids``."""
    with psycopg.connect(db_url, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT COUNT(*)
                FROM horsies_workflows
                WHERE id = ANY(%s::uuid[]) AND status = 'RUNNING'
                """,
                (workflow_ids,),
            )
            running_wfs = int(cur.fetchone()[0])
            cur.execute(
                """
                SELECT
                    COUNT(*) FILTER (WHERE status = 'COMPLETED') AS completed_nodes,
                    COUNT(*) FILTER (
                        WHERE status NOT IN ('COMPLETED', 'FAILED', 'CANCELLED', 'SKIPPED')
                    ) AS incomplete_nodes
                FROM horsies_workflow_tasks
                WHERE workflow_id = ANY(%s::uuid[])
                """,
                (workflow_ids,),
            )
            completed_nodes, incomplete_nodes = cur.fetchone()
            cur.execute(
                """
                SELECT COUNT(*)
                FROM horsies_workflow_phase2_pending
                WHERE workflow_id = ANY(%s::uuid[])
                """,
                (workflow_ids,),
            )
            phase2_pending = int(cur.fetchone()[0])
    return {
        'running_workflows': running_wfs,
        'completed_nodes': int(completed_nodes),
        'incomplete_nodes': int(incomplete_nodes),
        'phase2_pending': phase2_pending,
    }


def terminate_backends(db_url: str, pids: list[int]) -> list[tuple[int, bool]]:
    results: list[tuple[int, bool]] = []
    with psycopg.connect(db_url, autocommit=True) as conn:
        with conn.cursor() as cur:
            for pid in pids:
                cur.execute('SELECT pg_terminate_backend(%s)', (pid,))
                ok = bool(cur.fetchone()[0])
                results.append((pid, ok))
    return results


def wait_for_tasks_terminal(
    db_url: str,
    task_ids: list[str],
    *,
    timeout_s: float,
    poll_s: float = 0.25,
) -> list[HistoryTaskRow]:
    """Poll ``horsies_task_history`` until every task in ``task_ids`` is terminal."""
    expected = set(task_ids)
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        rows = fetch_history_rows(db_url, task_ids=task_ids)
        seen = {r.task_id for r in rows}
        if expected.issubset(seen):
            return rows
        time.sleep(poll_s)
    rows = fetch_history_rows(db_url, task_ids=task_ids)
    missing = sorted(expected - {r.task_id for r in rows})
    live = fetch_live_tasks(db_url, task_ids=missing)
    raise TimeoutError(
        f'Tasks did not reach terminal history within {timeout_s}s; '
        f'missing={missing}, live={live}'
    )


def wait_for_workflows_terminal(
    db_url: str,
    workflow_ids: list[str],
    *,
    timeout_s: float,
    poll_s: float = 0.3,
) -> list[dict[str, Any]]:
    expected = set(workflow_ids)
    terminal = {'COMPLETED', 'FAILED', 'CANCELLED', 'EXPIRED'}
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        with psycopg.connect(db_url, row_factory=dict_row, autocommit=True) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT id::text AS workflow_id, name, status, error, result
                    FROM horsies_workflows
                    WHERE id = ANY(%s::uuid[])
                    """,
                    (workflow_ids,),
                )
                rows = [dict(r) for r in cur.fetchall()]
        if len(rows) == len(expected) and all(r['status'] in terminal for r in rows):
            return rows
        time.sleep(poll_s)
    with psycopg.connect(db_url, row_factory=dict_row, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT id::text AS workflow_id, status FROM horsies_workflows
                WHERE id = ANY(%s::uuid[])
                """,
                (workflow_ids,),
            )
            wf_rows = [dict(r) for r in cur.fetchall()]
            cur.execute('SELECT COUNT(*) AS cnt FROM horsies_workflow_phase2_pending')
            p2_cnt = cur.fetchone()['cnt']
    raise TimeoutError(
        f'Workflows did not reach terminal within {timeout_s}s: '
        f'workflows={wf_rows}, phase2_pending={p2_cnt}'
    )
