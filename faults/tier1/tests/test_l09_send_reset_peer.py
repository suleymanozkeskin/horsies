"""Fault Row L9: Network drop (``reset_peer``) on producer ``send()``.

Routes a dedicated producer ``Horsies`` instance (``pool_pre_ping=False``,
``pool_size=1, max_overflow=0``) through Toxiproxy ``producer-pg`` (:15433).
After warming up the TCP connection, injects a downstream ``reset_peer(timeout=0)``
toxic so PostgreSQL receives and commits ``horsies_enqueue_task`` before
Toxiproxy resets the reply socket.

Tests all three producer retry modes (requiring empirical proof that every case
actually committed pre-RST; otherwise records ``INCONCLUSIVE``):
- 9A: keyed send (``idempotency_key``) + ``resend_async()`` + repeat keyed send -> 1 task.
- 9B: unkeyed send + exact-id ``resend_async()`` -> 1 task.
- 9C (negative control): unkeyed send + fresh unkeyed ``send_async()`` -> 2 tasks
  (verifies why the ``idempotency_key`` / ``resend(err)`` precondition is required).
"""

from __future__ import annotations

import time
import uuid
from typing import Final
from uuid import UUID

import psycopg
import pytest

from horsies import (
    Horsies,
    Ok,
    Result,
    TaskError,
    TaskSendEnqueueFailed,
    is_err,
    is_ok,
)

from faults.tier1.app import instance
from faults.tier1.app.config import build_app_config
from faults.tier1.harness.public_api import wait_tasks_detail
from faults.tier1.harness.report import RowRecord, Verdict
from faults.tier1.tests.conftest import FaultEnv

TASK_TERMINAL_TIMEOUT_S: Final = 30.0


def _find_echo_task_ids_for_label(db_url: str, label: str) -> list[str]:
    """Find every ``fault_echo`` task_id whose live input or history result matches ``label``."""
    with psycopg.connect(db_url, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT id::text FROM horsies_tasks
                WHERE task_name = 'fault_echo' AND input LIKE %s
                UNION
                SELECT task_id::text FROM horsies_task_history
                WHERE task_name = 'fault_echo'
                  AND result_payload IS NOT NULL
                  AND convert_from(result_payload, 'UTF8') LIKE %s
                """,
                (f'%{label}%', f'%{label}%'),
            )
            return sorted(str(row[0]) for row in cur.fetchall())


@pytest.mark.fault_row('L9')
@pytest.mark.asyncio(loop_scope='session')
async def test_l09_send_reset_peer(fault_env: FaultEnv) -> None:
    started = time.monotonic()
    await fault_env.start_worker_ready()

    l9_config = build_app_config(
        db_url=fault_env.producer_proxy_db_url,
        session_db_url=fault_env.producer_proxy_db_url,
        pool_pre_ping=False,
        pool_size=1,
        max_overflow=0,
    )
    l9_app = Horsies(l9_config)

    @l9_app.task(name='fault_echo')
    def l9_echo(*, label: str) -> Result[str, TaskError]:
        return Ok(label)

    tracked_task_ids: list[str] = []

    async def _warmup(tag: str) -> None:
        fault_env.toxiproxy.clear_toxics('producer-pg')
        w = await l9_echo.send_async(label=f'l9_warmup_{tag}')
        assert is_ok(w), f'Warmup send failed: {w}'
        tid = w.ok_value.task_id
        tracked_task_ids.append(str(tid))
        await wait_tasks_detail(
            instance.app,
            [tid],
            timeout_s=TASK_TERMINAL_TIMEOUT_S,
        )

    try:
        # --- 9A: Keyed send + resend_async + repeat keyed send ---
        await _warmup('9a')
        label_9a = f'l9a_{uuid.uuid4().hex[:8]}'
        key_9a = f'idem_{uuid.uuid4().hex[:12]}'
        fault_env.mark_fault_injected('L9 downstream reset_peer on producer send()')
        fault_env.toxiproxy.add_reset_peer(
            'producer-pg',
            timeout_ms=0,
            stream='downstream',
            name='l9_rst_9a',
            toxicity=1.0,
        )
        res_9a_1 = await l9_echo.with_options(idempotency_key=key_9a).send_async(label=label_9a)
        fault_env.toxiproxy.clear_toxics('producer-pg')

        assert is_err(res_9a_1) and isinstance(res_9a_1.err_value, TaskSendEnqueueFailed), (
            f'Expected TaskSendEnqueueFailed on downstream RST (9A), got {res_9a_1!r}'
        )
        committed_before_rst_9a = (
            len(_find_echo_task_ids_for_label(fault_env.direct_db_url, label_9a)) > 0
        )

        res_9a_2 = await l9_echo.resend_async(res_9a_1.err_value)
        assert is_ok(res_9a_2), f'9A resend_async failed: {res_9a_2!r}'
        res_9a_3 = await l9_echo.with_options(idempotency_key=key_9a).send_async(label=label_9a)
        assert is_ok(res_9a_3), f'9A repeat keyed send failed: {res_9a_3!r}'
        same_id_9a = res_9a_2.ok_value.task_id == res_9a_3.ok_value.task_id

        ids_9a = _find_echo_task_ids_for_label(fault_env.direct_db_url, label_9a)
        await wait_tasks_detail(
            instance.app,
            [UUID(tid) for tid in ids_9a],
            timeout_s=TASK_TERMINAL_TIMEOUT_S,
        )
        ids_9a_after = _find_echo_task_ids_for_label(fault_env.direct_db_url, label_9a)
        tracked_task_ids.extend(ids_9a_after)
        fault_env.register_keyed_send(
            key_9a,
            [str(res_9a_2.ok_value.task_id), str(res_9a_3.ok_value.task_id), *ids_9a_after],
        )

        # --- 9B: Unkeyed send + exact-id resend_async ---
        await _warmup('9b')
        label_9b = f'l9b_{uuid.uuid4().hex[:8]}'
        fault_env.toxiproxy.add_reset_peer(
            'producer-pg',
            timeout_ms=0,
            stream='downstream',
            name='l9_rst_9b',
            toxicity=1.0,
        )
        res_9b_1 = await l9_echo.send_async(label=label_9b)
        fault_env.toxiproxy.clear_toxics('producer-pg')

        assert is_err(res_9b_1) and isinstance(res_9b_1.err_value, TaskSendEnqueueFailed), (
            f'Expected TaskSendEnqueueFailed on downstream RST (9B), got {res_9b_1!r}'
        )
        committed_before_rst_9b = (
            len(_find_echo_task_ids_for_label(fault_env.direct_db_url, label_9b)) > 0
        )

        res_9b_2 = await l9_echo.resend_async(res_9b_1.err_value)
        assert is_ok(res_9b_2), f'9B resend_async failed: {res_9b_2!r}'

        ids_9b = _find_echo_task_ids_for_label(fault_env.direct_db_url, label_9b)
        await wait_tasks_detail(
            instance.app,
            [UUID(tid) for tid in ids_9b],
            timeout_s=TASK_TERMINAL_TIMEOUT_S,
        )
        ids_9b_after = _find_echo_task_ids_for_label(fault_env.direct_db_url, label_9b)
        tracked_task_ids.extend(ids_9b_after)

        # --- 9C: Negative control — fresh unkeyed send_async after post-commit RST -> 2 tasks ---
        await _warmup('9c')
        label_9c = f'l9c_{uuid.uuid4().hex[:8]}'
        fault_env.toxiproxy.add_reset_peer(
            'producer-pg',
            timeout_ms=0,
            stream='downstream',
            name='l9_rst_9c',
            toxicity=1.0,
        )
        res_9c_1 = await l9_echo.send_async(label=label_9c)
        fault_env.toxiproxy.clear_toxics('producer-pg')

        assert is_err(res_9c_1) and isinstance(res_9c_1.err_value, TaskSendEnqueueFailed), (
            f'Expected TaskSendEnqueueFailed on downstream RST (9C), got {res_9c_1!r}'
        )
        committed_before_rst_9c = (
            len(_find_echo_task_ids_for_label(fault_env.direct_db_url, label_9c)) > 0
        )

        res_9c_2 = await l9_echo.send_async(label=label_9c)
        assert is_ok(res_9c_2), f'9C fresh unkeyed send failed: {res_9c_2!r}'

        ids_9c = _find_echo_task_ids_for_label(fault_env.direct_db_url, label_9c)
        await wait_tasks_detail(
            instance.app,
            [UUID(tid) for tid in ids_9c],
            timeout_s=TASK_TERMINAL_TIMEOUT_S,
        )
        ids_9c_after = _find_echo_task_ids_for_label(fault_env.direct_db_url, label_9c)
        tracked_task_ids.extend(ids_9c_after)

    finally:
        fault_env.toxiproxy.clear_toxics('producer-pg')
        await l9_app.get_broker().close_async()

    all_committed_before_rst = (
        committed_before_rst_9a and committed_before_rst_9b and committed_before_rst_9c
    )
    ok_9a = len(ids_9a_after) == 1 and same_id_9a
    ok_9b = len(ids_9b_after) == 1
    ok_9c_control = len(ids_9c_after) == 2

    if not all_committed_before_rst:
        verdict = Verdict.INCONCLUSIVE
    elif ok_9a and ok_9b and ok_9c_control:
        verdict = Verdict.GREEN
    else:
        verdict = Verdict.RED

    summary = (
        f'keyed+resend={len(ids_9a_after)} task (same_id={same_id_9a}, pre_rst={committed_before_rst_9a}); '
        f'unkeyed+resend={len(ids_9b_after)} task (pre_rst={committed_before_rst_9b}); '
        f'negative-control unkeyed+fresh_send={len(ids_9c_after)} tasks (pre_rst={committed_before_rst_9c})'
    )
    record = RowRecord(
        row='L9',
        fault='Downstream reset_peer on producer send() after commit',
        invariant='Keyed send and exact-id resend() produce 1 task after post-commit RST; fresh unkeyed negative control produces 2 tasks',
        clients='Python',
        precondition='Caller uses idempotency_key or resend(err) on retryable TaskSendEnqueueFailed',
        verdict=verdict,
        calibrated=False,
        summary=summary,
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        metrics={
            'all_committed_before_rst': all_committed_before_rst,
            'keyed_task_count': len(ids_9a_after),
            'keyed_same_id': same_id_9a,
            'keyed_committed_before_rst': committed_before_rst_9a,
            'unkeyed_resend_task_count': len(ids_9b_after),
            'unkeyed_resend_committed_before_rst': committed_before_rst_9b,
            'unkeyed_fresh_task_count': len(ids_9c_after),
            'unkeyed_fresh_committed_before_rst': committed_before_rst_9c,
        },
    )
    await fault_env.verify_and_record(record, expected_task_ids=sorted(set(tracked_task_ids)))
