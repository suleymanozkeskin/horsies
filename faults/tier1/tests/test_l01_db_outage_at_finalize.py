"""Fault Row L1: DB outage during task finalize (2s, 5s, 30s) — CALIBRATED.

Measures the exact finalize survival window by severing both worker PostgreSQL
proxies (``worker-pg`` and ``worker-session-pg``) right as ``fault_l1_finalize``
returns (the body executes zero DB calls after signaling ``_ready.json``):

- ``refuse`` mode (Toxiproxy ``enabled=False``): active disconnect / connection
  refusal (models Postgres crash or HA failover reject) at 2s, 5s, and 30s.
- ``blackhole`` mode (Toxiproxy ``timeout=0``): silent packet drop at 5s.

Proves the outage was in effect via Toxiproxy proxy inspection immediately after
injection and via non-completion during the outage; computes verdicts across
both refuse and blackhole subcases via pure ``decide_l01_verdict``.
"""

from __future__ import annotations

import asyncio
import time
from typing import Any, Final

import pytest

from horsies import is_ok
from horsies.monitoring import TaskDetail

from faults.tier1.app import instance
from faults.tier1.app.instance import fault_l1_finalize
from faults.tier1.harness.public_api import (
    TERMINAL_TASK_STATUSES,
    read_task_detail,
    task_terminal_epoch,
    wait_task_handle_detail,
)
from faults.tier1.harness.report import RowRecord
from faults.tier1.harness.verdicts import (
    L1Observation,
    L1SubcaseObservation,
    decide_l01_verdict,
)
from faults.tier1.tests.conftest import FaultEnv

HOLD_TIMEOUT_MIN_S: Final = 45.0
HOLD_TIMEOUT_MARGIN_S: Final = 30.0
MARKER_READY_TIMEOUT_S: Final = 30.0
MARKER_RETURNING_TIMEOUT_S: Final = 15.0
OUTAGE_POLL_INTERVAL_S: Final = 0.25
TERMINAL_WAIT_MIN_S: Final = 60.0
TERMINAL_WAIT_MARGIN_S: Final = 60.0
REAPER_CYCLES_WAIT: Final = 3


def _verify_proxy_outage_active(env: FaultEnv, *, mode: str, case_id: str) -> bool:
    """Confirm via Toxiproxy API that both worker proxies reflect the injected outage."""
    worker_proxy = env.toxiproxy.get_proxy('worker-pg')
    session_proxy = env.toxiproxy.get_proxy('worker-session-pg')
    if mode == 'refuse':
        return (not bool(worker_proxy.get('enabled', True))) and (
            not bool(session_proxy.get('enabled', True))
        )
    worker_toxics = {
        str(t.get('name', ''))
        for t in worker_proxy.get('toxics', [])
        if t.get('type') == 'timeout' and t.get('attributes', {}).get('timeout') == 0
    }
    session_toxics = {
        str(t.get('name', ''))
        for t in session_proxy.get('toxics', [])
        if t.get('type') == 'timeout' and t.get('attributes', {}).get('timeout') == 0
    }
    return bool(
        any(name.startswith(f'l1_{case_id}') for name in worker_toxics)
        and any(name.startswith(f'l1_sess_{case_id}') for name in session_toxics),
    )


async def _run_outage_case(
    env: FaultEnv,
    *,
    case_id: str,
    mode: str,
    outage_s: float,
) -> tuple[dict[str, Any], L1SubcaseObservation]:
    env.clear_fault_injected()
    run_id = env.new_run_id(f'l1_{case_id}')
    await env.start_worker_ready()

    hold_timeout_s = max(
        HOLD_TIMEOUT_MIN_S,
        env.timing.worker_state_snapshot_interval_ms / 1000.0 + HOLD_TIMEOUT_MARGIN_S,
    )
    sent = await fault_l1_finalize.send_async(
        run_id=run_id,
        case_id=case_id,
        hold_timeout_s=hold_timeout_s,
    )
    assert is_ok(sent), sent
    handle = sent.ok_value
    task_id = str(handle.task_id)

    env.wait_marker(run_id, f'{case_id}_ready.json', timeout_s=MARKER_READY_TIMEOUT_S)
    await env.start_reaper_ready()

    if mode == 'refuse':
        env.toxiproxy.set_enabled('worker-pg', False)
        env.toxiproxy.set_enabled('worker-session-pg', False)
    elif mode == 'blackhole':
        env.toxiproxy.add_blackhole('worker-pg', prefix=f'l1_{case_id}')
        env.toxiproxy.add_blackhole('worker-session-pg', prefix=f'l1_sess_{case_id}')
    else:
        raise ValueError(f'Unknown outage mode {mode!r}')
    proxy_outage_proven = _verify_proxy_outage_active(env, mode=mode, case_id=case_id)
    env.mark_fault_injected(f'L1 {case_id} ({mode} {outage_s}s)')

    t_outage_start = time.monotonic()
    terminal_detail: TaskDetail | None = None
    t_terminal: float | None = None
    returning_ts_wall: float | None = None
    try:
        env.write_gate(run_id, f'{case_id}_go')
        ret_marker = env.wait_marker(
            run_id,
            f'{case_id}_returning.json',
            timeout_s=MARKER_RETURNING_TIMEOUT_S,
        )
        returning_ts_wall = float(ret_marker['ts_wall'])

        # Poll via public monitoring during the outage so time_to_terminal_s is
        # not floored by sleeping for the full outage duration.
        outage_deadline = time.monotonic() + outage_s
        while time.monotonic() < outage_deadline:
            if terminal_detail is None:
                found = await read_task_detail(instance.app, handle.task_id)
                if found is not None and found.task_row.status in TERMINAL_TASK_STATUSES:
                    terminal_detail = found
                    t_terminal = time.monotonic()
            remaining = outage_deadline - time.monotonic()
            if remaining > 0.0:
                await asyncio.sleep(min(OUTAGE_POLL_INTERVAL_S, remaining))
    finally:
        if mode == 'refuse':
            env.toxiproxy.set_enabled('worker-pg', True)
            env.toxiproxy.set_enabled('worker-session-pg', True)
        else:
            env.toxiproxy.clear_toxics('worker-pg')
            env.toxiproxy.clear_toxics('worker-session-pg')

    t_outage_end = time.monotonic()
    if terminal_detail is None:
        wait_bound_s = max(
            TERMINAL_WAIT_MIN_S,
            env.timing.running_stale_s
            + env.timing.check_interval_s * REAPER_CYCLES_WAIT
            + TERMINAL_WAIT_MARGIN_S,
        )
        _, terminal_detail = await wait_task_handle_detail(
            instance.app,
            handle,
            timeout_s=wait_bound_s,
        )
        t_terminal = time.monotonic()

    assert t_terminal is not None
    terminal_epoch = task_terminal_epoch(terminal_detail)
    db_terminal_after_returning_s = (
        round(terminal_epoch - returning_ts_wall, 2)
        if (terminal_epoch is not None and returning_ts_wall is not None)
        else None
    )
    worker_state = env.docker.inspect('worker')
    terminal_during_outage = t_terminal < t_outage_end

    metrics = {
        'case_id': case_id,
        'mode': mode,
        'outage_s': outage_s,
        'proxy_outage_proven': proxy_outage_proven,
        'task_id': task_id,
        'status': terminal_detail.task_row.status,
        'error_code': terminal_detail.task_row.error_code,
        'attempts': len(terminal_detail.attempts),
        'time_to_terminal_s': round(t_terminal - t_outage_start, 2),
        'db_terminal_after_returning_s': db_terminal_after_returning_s,
        'after_restore_s': round(t_terminal - t_outage_end, 2),
        'terminal_during_outage': terminal_during_outage,
        'worker_running_after': worker_state.running,
        'worker_exit_code': worker_state.exit_code,
    }
    obs = L1SubcaseObservation(
        case_id=case_id,
        mode=mode,
        outage_s=outage_s,
        proxy_outage_proven=proxy_outage_proven,
        terminal_during_outage=terminal_during_outage,
        status=terminal_detail.task_row.status,
        error_code=terminal_detail.task_row.error_code,
    )
    return metrics, obs


@pytest.mark.fault_row('L1')
@pytest.mark.asyncio(loop_scope='session')
async def test_l01_db_outage_at_finalize(fault_env: FaultEnv) -> None:
    started = time.monotonic()
    cases: list[dict[str, Any]] = []
    sub_obs: list[L1SubcaseObservation] = []
    for case_id, mode, duration_s in (
        ('refuse_2s', 'refuse', 2.0),
        ('refuse_5s', 'refuse', 5.0),
        ('refuse_30s', 'refuse', 30.0),
        ('blackhole_5s', 'blackhole', 5.0),
    ):
        m, o = await _run_outage_case(
            fault_env,
            case_id=case_id,
            mode=mode,
            outage_s=duration_s,
        )
        cases.append(m)
        sub_obs.append(o)

    expected_task_ids = [c['task_id'] for c in cases]
    by_id = {c['case_id']: c for c in cases}
    bh_5s = by_id['blackhole_5s']
    is_default_bounds = fault_env.timing.name == 'default-bounds'

    decision = decide_l01_verdict(
        L1Observation(
            is_default_bounds=is_default_bounds,
            fail_closed_window_s=fault_env.timing.fail_closed_window_s,
            cases=tuple(sub_obs),
        ),
    )

    confound_note = (
        ''
        if is_default_bounds
        else f' [fast fail_closed_window={fault_env.timing.fail_closed_window_s}s confounds blackhole_5s]'
    )
    summary_parts = [
        f"refuse 2s={by_id['refuse_2s']['status']} ({by_id['refuse_2s']['time_to_terminal_s']}s)",
        f"5s={by_id['refuse_5s']['status']} ({by_id['refuse_5s']['error_code']}, {by_id['refuse_5s']['time_to_terminal_s']}s)",
        f"30s={by_id['refuse_30s']['status']} ({by_id['refuse_30s']['error_code']}, {by_id['refuse_30s']['time_to_terminal_s']}s)",
        f"blackhole 5s={bh_5s['status']} (worker_alive={bh_5s['worker_running_after']}, exit={bh_5s['worker_exit_code']}, {bh_5s['time_to_terminal_s']}s){confound_note}",
    ]
    record = RowRecord(
        row='L1',
        fault='DB outage at finalize (2s, 5s, 30s active refuse + 5s blackhole)',
        invariant='Task result survives transient DB outage within liveness bound; 1 terminal history row',
        clients='Python',
        precondition='End-write retries span outage window (today fixed ~3.5s)',
        verdict=decision.verdict,
        calibrated=is_default_bounds,
        summary='; '.join(summary_parts),
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        fault_proof=decision.fault_proof,
        doc_limit_ref=decision.doc_limit_ref,
        metrics={
            'profile': fault_env.timing.name,
            'fast_fail_closed_confounded': not is_default_bounds,
            'cases': cases,
        },
    )
    await fault_env.verify_and_record(record, expected_task_ids=expected_task_ids)
