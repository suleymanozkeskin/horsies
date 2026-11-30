"""Tier 1 Row L1: DB outage during task finalize (2s, 5s, 30s) — CALIBRATED.

Measures the exact finalize survival window against ``v0.8.2`` by severing the
worker's PostgreSQL link via Toxiproxy right as the task body returns:

- ``refuse`` mode (Toxiproxy ``enabled=False``): active disconnect / connection
  refusal (models Postgres crash or HA failover reject) at 2s, 5s, and 30s.
- ``blackhole`` mode (Toxiproxy ``timeout=0``): silent packet drop at 5s for
  comparison against active refusal.
"""

from __future__ import annotations

import asyncio
import time
from typing import Any

import pytest

from horsies import is_ok

from faults.tier1.app.instance import fault_l1_finalize
from faults.tier1.harness.db import wait_for_tasks_terminal
from faults.tier1.harness.report import RowRecord, Verdict
from faults.tier1.tests.conftest import FaultEnv


async def _run_outage_case(
    env: FaultEnv,
    *,
    case_id: str,
    mode: str,
    outage_s: float,
) -> dict[str, Any]:
    run_id = env.new_run_id(f'l1_{case_id}')
    await env.start_worker_ready()

    sent = await fault_l1_finalize.send_async(
        run_id=run_id,
        case_id=case_id,
        hold_timeout_s=25.0,
    )
    assert is_ok(sent), sent
    task_id = str(sent.ok_value.task_id)

    env.wait_marker(run_id, f'{case_id}_ready.json', timeout_s=30.0)
    # Start reaper directly against Postgres before injecting worker outage so
    # stale/dropped rows recover promptly if finalize gives up.
    env.start_reaper_ready()

    if mode == 'refuse':
        env.toxiproxy.set_enabled('worker-pg', False)
    elif mode == 'blackhole':
        env.toxiproxy.add_blackhole('worker-pg', prefix=f'l1_{case_id}')
    else:
        raise ValueError(mode)

    t_outage_start = time.monotonic()
    env.write_gate(run_id, f'{case_id}_go')
    env.wait_marker(run_id, f'{case_id}_returning.json', timeout_s=15.0)

    await asyncio.sleep(outage_s)

    if mode == 'refuse':
        env.toxiproxy.set_enabled('worker-pg', True)
    else:
        env.toxiproxy.clear_toxics('worker-pg')

    t_outage_end = time.monotonic()
    wait_bound_s = max(
        60.0,
        env.timing.running_stale_s + env.timing.finalizing_stale_s + 30.0,
    )
    [row] = wait_for_tasks_terminal(
        env.direct_db_url,
        [task_id],
        timeout_s=wait_bound_s,
    )
    t_terminal = time.monotonic()
    worker_state = env.docker.inspect('worker')

    return {
        'case_id': case_id,
        'mode': mode,
        'outage_s': outage_s,
        'task_id': task_id,
        'status': row.status,
        'terminalization_kind': row.terminalization_kind,
        'error_code': row.error_code,
        'attempts': len(row.attempts),
        'time_to_terminal_s': round(t_terminal - t_outage_start, 2),
        'after_restore_s': round(t_terminal - t_outage_end, 2),
        'worker_running_after': worker_state.running,
        'worker_exit_code': worker_state.exit_code,
    }


@pytest.mark.fault_row('L1')
@pytest.mark.asyncio(loop_scope='session')
async def test_l01_db_outage_at_finalize(fault_env: FaultEnv) -> None:
    started = time.monotonic()
    cases: list[dict[str, Any]] = []
    for case_id, mode, duration_s in (
        ('refuse_2s', 'refuse', 2.0),
        ('refuse_5s', 'refuse', 5.0),
        ('refuse_30s', 'refuse', 30.0),
        ('blackhole_5s', 'blackhole', 5.0),
    ):
        cases.append(
            await _run_outage_case(
                fault_env,
                case_id=case_id,
                mode=mode,
                outage_s=duration_s,
            )
        )

    expected_task_ids = [c['task_id'] for c in cases]
    refuse_results = {c['case_id']: c['status'] for c in cases if c['mode'] == 'refuse'}
    bh_5s = next(c for c in cases if c['case_id'] == 'blackhole_5s')

    all_completed = all(status == 'COMPLETED' for status in refuse_results.values())
    verdict: Verdict = 'GREEN' if all_completed else 'RED'

    summary_parts = [
        f"refuse 2s={refuse_results['refuse_2s']}",
        f"5s={refuse_results['refuse_5s']} ({next(c['error_code'] for c in cases if c['case_id']=='refuse_5s')})",
        f"30s={refuse_results['refuse_30s']} ({next(c['error_code'] for c in cases if c['case_id']=='refuse_30s')})",
        f"blackhole 5s={bh_5s['status']} (worker_exit={bh_5s['worker_exit_code']})",
    ]
    record = RowRecord(
        row='L1',
        fault='DB outage at finalize (2s, 5s, 30s active refuse + 5s blackhole)',
        invariant='Task result survives transient DB outage within liveness bound; 1 terminal history row',
        clients='Python',
        precondition='Durable finalize retry spans outage window (today fixed ~3.5s)',
        verdict=verdict,
        calibrated=True,
        summary='; '.join(summary_parts),
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        metrics={'cases': cases},
    )
    fault_env.verify_and_record(record, expected_task_ids=expected_task_ids)
