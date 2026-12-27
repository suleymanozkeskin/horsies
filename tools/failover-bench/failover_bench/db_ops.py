"""In-network PostgreSQL operations for failover measurement orchestration.

Runs inside the ``admin`` container on the private failover bridge network so no
PostgreSQL port is exposed on the host. Reuses ``faults.tier2.harness.replication`` for
replication checks and promotion and ``faults.tier1.harness.invariants`` for post-failover
durability verification.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
import time
from datetime import timedelta
from pathlib import Path
from typing import Any, Final

import psycopg
from psycopg import sql as pg_sql

import horsies
from faults.tier1.harness.db import ensure_external_tables
from faults.tier1.harness.invariants import check_all_invariants
from faults.tier2.harness.replication import (
    REQUIRED_SYNC_STANDBY_NAMES,
    SYNC_STANDBY_APP_NAME,
    fetch_node_role_and_timeline,
    fetch_sync_replication_snapshot,
    is_synchronous_primary_ready,
    promote_standby,
    wait_sync_standby_ready,
)
from failover_bench.net_blackhole import SilentCutBroken, SilentCutProven, probe_tcp_silent
from failover_bench.workload import WorkflowInput, build_client_app, failover_seq_10

CONNECT_TIMEOUT_S: Final[int] = 5
POLL_INTERVAL_S: Final[float] = 0.5
DRAIN_POLL_INTERVAL_S: Final[float] = 1.0
WARMUP_WAIT_S: Final[float] = 30.0
WORKFLOW_COMPLETED_STATE: Final[int] = 7
TASK_COMPLETED_OUTCOME: Final[int] = 1

_WORKFLOW_STATE_NAMES: Final[dict[int, str]] = {
    1: 'ACTIVE',
    2: 'PAUSED',
    3: 'QUARANTINED',
    4: 'ENDING',
    5: 'ENDING_QUARANTINED',
    6: 'PAUSED_QUARANTINED',
    7: 'COMPLETED',
    8: 'FAILED',
    9: 'CANCELLED',
    10: 'EXPIRED',
}

_TASK_OUTCOME_NAMES: Final[dict[int, str]] = {
    1: 'COMPLETED',
    2: 'FAILED',
    3: 'CANCELLED',
    4: 'EXPIRED',
}


def _cmd_wait_sync_ready(args: argparse.Namespace) -> dict[str, Any]:
    snap = wait_sync_standby_ready(
        args.db_url,
        standby_app_name=args.standby_app,
        expected_sync_standby_names=args.expected_sync_names,
        timeout_s=args.timeout_s,
    )
    return {
        'in_recovery': snap.in_recovery,
        'timeline_id': snap.timeline_id,
        'fsync': snap.fsync,
        'synchronous_commit': snap.synchronous_commit,
        'synchronous_standby_names': snap.synchronous_standby_names,
        'ready': is_synchronous_primary_ready(
            snap,
            standby_app_name=args.standby_app,
            expected_sync_standby_names=args.expected_sync_names,
        ),
    }


def _cmd_wait_schema_and_workers(args: argparse.Namespace) -> dict[str, Any]:
    deadline = time.monotonic() + float(args.timeout_s)
    last_err = ''
    live_workers = 0
    while time.monotonic() < deadline:
        try:
            with psycopg.connect(args.db_url, connect_timeout=CONNECT_TIMEOUT_S, autocommit=True) as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        "SELECT EXISTS (SELECT 1 FROM information_schema.tables "
                        "WHERE table_schema = 'horsies' AND table_name = 'horsies_workers')",
                    )
                    has_table = cur.fetchone()
                    if has_table is not None and bool(has_table[0]):
                        cur.execute(
                            'SELECT COUNT(*)::int FROM horsies.horsies_workers '
                            'WHERE dead_at IS NULL AND stopped_at IS NULL AND beat_count >= 1',
                        )
                        row = cur.fetchone()
                        live_workers = int(row[0]) if row is not None and row[0] is not None else 0
                        if live_workers >= int(args.min_workers):
                            return {'ready': True, 'live_workers': live_workers}
        except psycopg.Error as exc:
            last_err = f'{type(exc).__name__}: {exc}'
        time.sleep(POLL_INTERVAL_S)
    raise TimeoutError(
        f'expected {args.min_workers} live workers within {args.timeout_s}s '
        f'(saw {live_workers}, last_err={last_err})',
    )


async def _warmup_async(db_url: str) -> dict[str, Any]:
    app = build_client_app(db_url=db_url, pool_size=4)
    try:
        started = await app.start(failover_seq_10, WorkflowInput(req_id='warmup-seq10'))
        if not isinstance(started, horsies.Started):
            raise RuntimeError(f'warmup start refused: {started}')
        result = await app.wait(started.run, max_wait=timedelta(seconds=WARMUP_WAIT_S))
        if not isinstance(result, horsies.Completed):
            raise RuntimeError(f'warmup workflow did not complete: {result}')
        return {'warmup_ok': True, 'payload_bytes': len(result.value.encode('utf-8'))}
    finally:
        await app.close()


def _cmd_warmup(args: argparse.Namespace) -> dict[str, Any]:
    return asyncio.run(_warmup_async(args.db_url))


def _cmd_promote(args: argparse.Namespace) -> dict[str, Any]:
    t_start_mono = time.monotonic()
    promoted, new_timeline = promote_standby(args.db_url, wait_seconds=int(args.wait_s))
    in_recovery, verified_timeline = fetch_node_role_and_timeline(args.db_url)
    t_end_mono = time.monotonic()
    if in_recovery:
        raise RuntimeError(f'standby remained in recovery after pg_promote (timeline={verified_timeline})')
    return {
        'promoted': promoted,
        'timeline_id': verified_timeline,
        'promote_returned_timeline': new_timeline,
        't_promote_start_mono': round(t_start_mono, 6),
        't_promote_end_mono': round(t_end_mono, 6),
    }


def _cmd_create_slot(args: argparse.Namespace) -> dict[str, Any]:
    with psycopg.connect(args.db_url, connect_timeout=CONNECT_TIMEOUT_S, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                'SELECT EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = %s)',
                (args.slot,),
            )
            row = cur.fetchone()
            existed = row is not None and bool(row[0])
            if not existed:
                cur.execute('SELECT pg_create_physical_replication_slot(%s)', (args.slot,))
    return {'slot': args.slot, 'created': not existed}


def _cmd_enable_sync_rejoined(args: argparse.Namespace) -> dict[str, Any]:
    """Wait for the rebuilt standby to stream, then turn synchronous standby enforcement back on."""
    standby_app = str(args.standby_app)
    expected_ssn = f'FIRST 1 ({standby_app})'
    deadline = time.monotonic() + float(args.timeout_s)
    streaming = False
    while time.monotonic() < deadline:
        try:
            snap = fetch_sync_replication_snapshot(args.db_url)
            for replica in snap.replicas:
                if replica.application_name == standby_app and replica.state == 'streaming':
                    streaming = True
                    break
            if streaming:
                break
        except psycopg.Error:
            pass
        time.sleep(POLL_INTERVAL_S)
    if not streaming:
        raise TimeoutError(f'rebuilt standby {standby_app!r} did not start streaming within {args.timeout_s}s')

    with psycopg.connect(args.db_url, connect_timeout=CONNECT_TIMEOUT_S, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                pg_sql.SQL('ALTER SYSTEM SET synchronous_standby_names = {}').format(
                    pg_sql.Literal(expected_ssn),
                ),
            )
            cur.execute('SELECT pg_reload_conf()')

    remaining = max(5.0, deadline - time.monotonic())
    snap = wait_sync_standby_ready(
        args.db_url,
        standby_app_name=standby_app,
        expected_sync_standby_names=expected_ssn,
        timeout_s=remaining,
    )
    return {
        'rejoined': True,
        'timeline_id': snap.timeline_id,
        'synchronous_standby_names': snap.synchronous_standby_names,
        't_rejoined_mono': round(time.monotonic(), 6),
    }


def _read_submitted_uuids(attempts_path: Path) -> tuple[list[str], list[str], list[str], list[str]]:
    """Return ``(all_durable, acked_durable, all_task, acked_task)`` UUID lists from ``attempts.jsonl``."""
    all_durable: set[str] = set()
    acked_durable: set[str] = set()
    all_task: set[str] = set()
    acked_task: set[str] = set()
    if not attempts_path.exists():
        return [], [], [], []
    with attempts_path.open('r', encoding='utf-8') as fh:
        for line in fh:
            stripped = line.strip()
            if not stripped:
                continue
            row = json.loads(stripped)
            uid = str(row.get('run_uuid', ''))
            if not uid:
                continue
            stream = str(row['stream'])
            acked = str(row['outcome']) == 'accepted'
            if stream == 'durable':
                all_durable.add(uid)
                if acked:
                    acked_durable.add(uid)
            elif stream == 'task':
                all_task.add(uid)
                if acked:
                    acked_task.add(uid)
    return sorted(all_durable), sorted(acked_durable), sorted(all_task), sorted(acked_task)


def _count_open_runs(conn: psycopg.Connection[Any], durable_ids: list[str], task_ids: list[str]) -> tuple[int, int]:
    open_durable = 0
    open_task = 0
    with conn.cursor() as cur:
        if durable_ids:
            cur.execute(
                'SELECT COUNT(*)::int FROM horsies.horsies_workflow_runs '
                'WHERE id = ANY(%s::uuid[]) AND state < 7',
                (durable_ids,),
            )
            row = cur.fetchone()
            open_durable = int(row[0]) if row is not None and row[0] is not None else 0
        if task_ids:
            cur.execute(
                'SELECT COUNT(*)::int FROM horsies.horsies_task_runs t '
                'WHERE t.id = ANY(%s::uuid[]) '
                'AND NOT EXISTS (SELECT 1 FROM horsies.horsies_task_run_ends e WHERE e.task_run_id = t.id)',
                (task_ids,),
            )
            row = cur.fetchone()
            open_task = int(row[0]) if row is not None and row[0] is not None else 0
    return open_durable, open_task


def _fetch_outcomes_and_facts(
    conn: psycopg.Connection[Any],
    durable_ids: list[str],
    task_ids: list[str],
) -> tuple[dict[str, Any], dict[str, int]]:
    durable_rows: list[dict[str, Any]] = []
    task_rows: list[dict[str, Any]] = []
    with conn.cursor() as cur:
        if durable_ids:
            cur.execute(
                'SELECT id::text, state, EXTRACT(EPOCH FROM started_at)::double precision, '
                'EXTRACT(EPOCH FROM ended_at)::double precision '
                'FROM horsies.horsies_workflow_runs WHERE id = ANY(%s::uuid[])',
                (durable_ids,),
            )
            for row in cur.fetchall():
                state_code = int(row[1])
                durable_rows.append(
                    {
                        'run_uuid': str(row[0]),
                        'completed': state_code == WORKFLOW_COMPLETED_STATE,
                        'state_label': _WORKFLOW_STATE_NAMES.get(state_code, f'STATE_{state_code}'),
                        'started_at_epoch': float(row[2]) if row[2] is not None else None,
                        'ended_at_epoch': float(row[3]) if row[3] is not None else None,
                    },
                )
        if task_ids:
            cur.execute(
                'SELECT t.id::text, e.outcome, EXTRACT(EPOCH FROM t.sent_at)::double precision, '
                'EXTRACT(EPOCH FROM e.ended_at)::double precision '
                'FROM horsies.horsies_task_runs t '
                'LEFT JOIN horsies.horsies_task_run_ends e ON e.task_run_id = t.id '
                'WHERE t.id = ANY(%s::uuid[])',
                (task_ids,),
            )
            for row in cur.fetchall():
                outcome_code = int(row[1]) if row[1] is not None else None
                task_rows.append(
                    {
                        'run_uuid': str(row[0]),
                        'completed': outcome_code == TASK_COMPLETED_OUTCOME,
                        'state_label': (
                            _TASK_OUTCOME_NAMES.get(outcome_code, f'OUTCOME_{outcome_code}')
                            if outcome_code is not None
                            else 'OPEN'
                        ),
                        'started_at_epoch': float(row[2]) if row[2] is not None else None,
                        'ended_at_epoch': float(row[3]) if row[3] is not None else None,
                    },
                )

        cur.execute(
            """
            SELECT
                (SELECT COUNT(*)::bigint FROM horsies.horsies_task_run_ends
                 WHERE origin = 4 AND final_attempt > 1),
                (SELECT COUNT(*)::bigint FROM horsies.horsies_task_run_superseded_attempts sa
                 JOIN horsies.horsies_task_runs t ON t.id = sa.task_run_id
                 WHERE t.origin = 4),
                (SELECT COUNT(*)::bigint FROM horsies.horsies_task_run_ends
                 WHERE origin <> 4 AND final_attempt > 1),
                (SELECT COUNT(*)::bigint FROM horsies.horsies_task_run_superseded_attempts sa
                 JOIN horsies.horsies_task_runs t ON t.id = sa.task_run_id
                 WHERE t.origin <> 4),
                (SELECT COUNT(*)::bigint FROM horsies.horsies_attempt_drain_releases),
                (SELECT COUNT(*)::bigint FROM horsies.horsies_workflow_runs
                 WHERE state IN (3, 5, 6)),
                (SELECT COUNT(*)::bigint FROM horsies.horsies_workflow_runs
                 WHERE state IN (8, 9, 10))
            """,
        )
        facts_row = cur.fetchone()
        assert facts_row is not None
        db_facts = {
            'workflow_steps_retried': int(facts_row[0]),
            'workflow_step_superseded_attempts': int(facts_row[1]),
            'plain_tasks_retried': int(facts_row[2]),
            'plain_task_superseded_attempts': int(facts_row[3]),
            'drain_releases': int(facts_row[4]),
            'quarantined_workflows': int(facts_row[5]),
            'failed_workflows': int(facts_row[6]),
        }
    return {'durable': durable_rows, 'task': task_rows}, db_facts


async def _run_invariants(
    db_url: str,
    acked_durable: list[str],
    acked_task: list[str],
) -> tuple[bool, list[str]]:
    ensure_external_tables(db_url)
    app = build_client_app(db_url=db_url, pool_size=4)
    try:
        report = await check_all_invariants(
            app,
            db_url,
            expected_task_ids=acked_task,
            expected_workflow_ids=acked_durable,
        )
        return report.ok, list(report.violations)
    finally:
        await app.close()


def _cmd_probe_silent(args: argparse.Namespace) -> dict[str, Any]:
    outcome = probe_tcp_silent(str(args.host), int(args.port), timeout_s=float(args.timeout_s))
    match outcome:
        case SilentCutProven(elapsed_s=elapsed_s):
            return {'silent': True, 'elapsed_s': elapsed_s}
        case SilentCutBroken(cause=cause, elapsed_s=elapsed_s):
            return {'silent': False, 'cause': cause, 'elapsed_s': elapsed_s}


def _cmd_collect(args: argparse.Namespace) -> dict[str, Any]:
    out_dir = Path(args.out_dir)
    all_durable, acked_durable, all_task, acked_task = _read_submitted_uuids(out_dir / 'attempts.jsonl')

    deadline = time.monotonic() + float(args.collection_timeout_s)
    open_durable = len(all_durable)
    open_task = len(all_task)
    with psycopg.connect(args.db_url, connect_timeout=CONNECT_TIMEOUT_S, autocommit=True) as conn:
        while time.monotonic() < deadline:
            open_durable, open_task = _count_open_runs(conn, all_durable, all_task)
            if open_durable == 0 and open_task == 0:
                break
            time.sleep(DRAIN_POLL_INTERVAL_S)
        outcomes_payload, db_facts = _fetch_outcomes_and_facts(conn, all_durable, all_task)
        with conn.cursor() as cur:
            cur.execute('SELECT EXTRACT(EPOCH FROM now())::double precision')
            now_row = cur.fetchone()
            pg_clock_skew_s = round((float(now_row[0]) - time.time()), 6) if now_row and now_row[0] else 0.0

    (out_dir / 'db_outcomes.json').write_text(
        json.dumps(outcomes_payload, separators=(',', ':')) + '\n',
        encoding='utf-8',
    )

    invariants_ok = False
    invariant_violations: list[str] = []
    if not args.skip_invariants:
        invariants_ok, invariant_violations = asyncio.run(
            _run_invariants(args.db_url, acked_durable, acked_task),
        )

    _, post_timeline = fetch_node_role_and_timeline(args.db_url)
    return {
        'open_durable_at_collect': open_durable,
        'open_task_at_collect': open_task,
        'post_timeline': post_timeline,
        'pg_clock_skew_s': pg_clock_skew_s,
        'db_facts': db_facts,
        'invariants_ok': invariants_ok,
        'invariant_violations': invariant_violations,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description='In-network DB helper for failover benchmark.')
    sub = parser.add_subparsers(dest='cmd', required=True)

    p_sync = sub.add_parser('wait-sync-ready')
    p_sync.add_argument('--db-url', required=True)
    p_sync.add_argument('--standby-app', default=SYNC_STANDBY_APP_NAME)
    p_sync.add_argument('--expected-sync-names', default=REQUIRED_SYNC_STANDBY_NAMES)
    p_sync.add_argument('--timeout-s', type=float, default=90.0)

    p_workers = sub.add_parser('wait-schema-and-workers')
    p_workers.add_argument('--db-url', required=True)
    p_workers.add_argument('--min-workers', type=int, default=4)
    p_workers.add_argument('--timeout-s', type=float, default=90.0)

    p_warm = sub.add_parser('warmup')
    p_warm.add_argument('--db-url', required=True)

    p_promo = sub.add_parser('promote')
    p_promo.add_argument('--db-url', required=True)
    p_promo.add_argument('--wait-s', type=int, default=30)

    p_slot = sub.add_parser('create-slot')
    p_slot.add_argument('--db-url', required=True)
    p_slot.add_argument('--slot', required=True)

    p_rejoin = sub.add_parser('enable-sync-rejoined')
    p_rejoin.add_argument('--db-url', required=True)
    p_rejoin.add_argument('--standby-app', default='pg_primary_standby')
    p_rejoin.add_argument('--timeout-s', type=float, default=120.0)

    p_probe = sub.add_parser('probe-silent')
    p_probe.add_argument('--host', default='pg-primary')
    p_probe.add_argument('--port', type=int, default=5432)
    p_probe.add_argument('--timeout-s', type=float, default=1.5)

    p_collect = sub.add_parser('collect')
    p_collect.add_argument('--db-url', required=True)
    p_collect.add_argument('--out-dir', required=True)
    p_collect.add_argument('--collection-timeout-s', type=float, default=1800.0)
    p_collect.add_argument('--skip-invariants', action='store_true')

    args = parser.parse_args(argv)
    handlers = {
        'wait-sync-ready': _cmd_wait_sync_ready,
        'wait-schema-and-workers': _cmd_wait_schema_and_workers,
        'warmup': _cmd_warmup,
        'promote': _cmd_promote,
        'create-slot': _cmd_create_slot,
        'enable-sync-rejoined': _cmd_enable_sync_rejoined,
        'probe-silent': _cmd_probe_silent,
        'collect': _cmd_collect,
    }
    result = handlers[args.cmd](args)
    print(json.dumps(result, sort_keys=True))
    return 0


if __name__ == '__main__':
    sys.exit(main())
