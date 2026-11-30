"""Fault Row L9: Network drop (``reset_peer``) on producer ``send()``.

Routes a dedicated producer ``Horsies`` instance (``pool_pre_ping=False``,
``pool_size=1, max_overflow=0``) through Toxiproxy ``producer-pg`` (:15433).
Each subcase uses its own distinct task name (``fault_l9_echo_9a``,
``fault_l9_echo_9b``, ``fault_l9_echo_9c``) so all pre-RST commit proofs and
post-resend task counts come strictly from public ``TaskHandle`` IDs and public
``horsies.monitoring.list_tasks`` (zero internal SQL).

Tests all three producer retry modes (requiring empirical proof that every case
actually committed pre-RST; otherwise records ``INCONCLUSIVE``):
- 9A: keyed send (``idempotency_key``) + ``resend_async()`` + repeat keyed send -> 1 task.
- 9B: unkeyed send + exact-id ``resend_async()`` -> 1 task.
- 9C (negative control): unkeyed send + fresh unkeyed ``send_async()`` -> 2 tasks.
"""

from __future__ import annotations

import time
import uuid
from typing import Final
from uuid import UUID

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
from faults.tier1.harness.invariants import ExitExpectation
from faults.tier1.harness.public_api import list_task_ids_by_name, wait_tasks_detail
from faults.tier1.harness.report import RowRecord
from faults.tier1.harness.verdicts import L9Observation, decide_l09_verdict
from faults.tier1.tests.conftest import FaultEnv

TASK_TERMINAL_TIMEOUT_S: Final = 30.0
RESET_TOXICITY: Final = 1.0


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
    def l9_warmup_echo(*, label: str) -> Result[str, TaskError]:
        return Ok(label)

    @l9_app.task(name='fault_l9_echo_9a')
    def l9_echo_9a(*, label: str) -> Result[str, TaskError]:
        return Ok(label)

    @l9_app.task(name='fault_l9_echo_9b')
    def l9_echo_9b(*, label: str) -> Result[str, TaskError]:
        return Ok(label)

    @l9_app.task(name='fault_l9_echo_9c')
    def l9_echo_9c(*, label: str) -> Result[str, TaskError]:
        return Ok(label)

    tracked_task_ids: list[str] = []

    async def _warmup(tag: str) -> None:
        fault_env.clear_fault_injected()
        fault_env.toxiproxy.clear_toxics('producer-pg')
        w = await l9_warmup_echo.send_async(label=f'l9_warmup_{tag}')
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
        before_9a = set(await list_task_ids_by_name(instance.app, task_name='fault_l9_echo_9a'))
        fault_env.toxiproxy.add_reset_peer(
            'producer-pg',
            timeout_ms=0,
            stream='downstream',
            name='l9_rst_9a',
            toxicity=RESET_TOXICITY,
        )
        fault_env.mark_fault_injected('L9 9A downstream reset_peer on keyed send()')
        res_9a_1 = await l9_echo_9a.with_options(idempotency_key=key_9a).send_async(label=label_9a)
        fault_env.toxiproxy.clear_toxics('producer-pg')

        assert is_err(res_9a_1) and isinstance(res_9a_1.err_value, TaskSendEnqueueFailed), (
            f'Expected TaskSendEnqueueFailed on downstream RST (9A), got {res_9a_1!r}'
        )
        after_rst_9a = set(await list_task_ids_by_name(instance.app, task_name='fault_l9_echo_9a'))
        committed_before_rst_9a = len(after_rst_9a - before_9a) > 0

        res_9a_2 = await l9_echo_9a.resend_async(res_9a_1.err_value)
        assert is_ok(res_9a_2), f'9A resend_async failed: {res_9a_2!r}'
        res_9a_3 = await l9_echo_9a.with_options(idempotency_key=key_9a).send_async(label=label_9a)
        assert is_ok(res_9a_3), f'9A repeat keyed send failed: {res_9a_3!r}'
        same_id_9a = res_9a_2.ok_value.task_id == res_9a_3.ok_value.task_id

        ids_9a = await list_task_ids_by_name(instance.app, task_name='fault_l9_echo_9a')
        await wait_tasks_detail(
            instance.app,
            [UUID(tid) for tid in ids_9a],
            timeout_s=TASK_TERMINAL_TIMEOUT_S,
        )
        ids_9a_after = await list_task_ids_by_name(instance.app, task_name='fault_l9_echo_9a')
        tracked_task_ids.extend(ids_9a_after)

        async def _replay_probe_9a() -> str:
            replayed = await instance.fault_l9_echo_9a.with_options(
                idempotency_key=key_9a,
            ).send_async(label=label_9a)
            assert is_ok(replayed), f'INV-6 replay probe failed for {key_9a}: {replayed!r}'
            return str(replayed.ok_value.task_id)

        fault_env.register_keyed_send(
            key_9a,
            [str(res_9a_2.ok_value.task_id), str(res_9a_3.ok_value.task_id), *ids_9a_after],
            replay_probe=_replay_probe_9a,
        )

        # --- 9B: Unkeyed send + exact-id resend_async ---
        await _warmup('9b')
        label_9b = f'l9b_{uuid.uuid4().hex[:8]}'
        before_9b = set(await list_task_ids_by_name(instance.app, task_name='fault_l9_echo_9b'))
        fault_env.toxiproxy.add_reset_peer(
            'producer-pg',
            timeout_ms=0,
            stream='downstream',
            name='l9_rst_9b',
            toxicity=RESET_TOXICITY,
        )
        fault_env.mark_fault_injected('L9 9B downstream reset_peer on unkeyed resend()')
        res_9b_1 = await l9_echo_9b.send_async(label=label_9b)
        fault_env.toxiproxy.clear_toxics('producer-pg')

        assert is_err(res_9b_1) and isinstance(res_9b_1.err_value, TaskSendEnqueueFailed), (
            f'Expected TaskSendEnqueueFailed on downstream RST (9B), got {res_9b_1!r}'
        )
        after_rst_9b = set(await list_task_ids_by_name(instance.app, task_name='fault_l9_echo_9b'))
        committed_before_rst_9b = len(after_rst_9b - before_9b) > 0

        res_9b_2 = await l9_echo_9b.resend_async(res_9b_1.err_value)
        assert is_ok(res_9b_2), f'9B resend_async failed: {res_9b_2!r}'

        ids_9b = await list_task_ids_by_name(instance.app, task_name='fault_l9_echo_9b')
        await wait_tasks_detail(
            instance.app,
            [UUID(tid) for tid in ids_9b],
            timeout_s=TASK_TERMINAL_TIMEOUT_S,
        )
        ids_9b_after = await list_task_ids_by_name(instance.app, task_name='fault_l9_echo_9b')
        tracked_task_ids.extend(ids_9b_after)

        # --- 9C: Negative control — fresh unkeyed send_async after post-commit RST -> 2 tasks ---
        await _warmup('9c')
        label_9c = f'l9c_{uuid.uuid4().hex[:8]}'
        before_9c = set(await list_task_ids_by_name(instance.app, task_name='fault_l9_echo_9c'))
        fault_env.toxiproxy.add_reset_peer(
            'producer-pg',
            timeout_ms=0,
            stream='downstream',
            name='l9_rst_9c',
            toxicity=RESET_TOXICITY,
        )
        fault_env.mark_fault_injected('L9 9C downstream reset_peer negative control')
        res_9c_1 = await l9_echo_9c.send_async(label=label_9c)
        fault_env.toxiproxy.clear_toxics('producer-pg')

        assert is_err(res_9c_1) and isinstance(res_9c_1.err_value, TaskSendEnqueueFailed), (
            f'Expected TaskSendEnqueueFailed on downstream RST (9C), got {res_9c_1!r}'
        )
        after_rst_9c = set(await list_task_ids_by_name(instance.app, task_name='fault_l9_echo_9c'))
        committed_before_rst_9c = len(after_rst_9c - before_9c) > 0

        res_9c_2 = await l9_echo_9c.send_async(label=label_9c)
        assert is_ok(res_9c_2), f'9C fresh unkeyed send failed: {res_9c_2!r}'

        ids_9c = await list_task_ids_by_name(instance.app, task_name='fault_l9_echo_9c')
        await wait_tasks_detail(
            instance.app,
            [UUID(tid) for tid in ids_9c],
            timeout_s=TASK_TERMINAL_TIMEOUT_S,
        )
        ids_9c_after = await list_task_ids_by_name(instance.app, task_name='fault_l9_echo_9c')
        tracked_task_ids.extend(ids_9c_after)

    finally:
        fault_env.toxiproxy.clear_toxics('producer-pg')
        await l9_app.get_broker().close_async()

    decision = decide_l09_verdict(
        L9Observation(
            committed_before_rst_9a=committed_before_rst_9a,
            committed_before_rst_9b=committed_before_rst_9b,
            committed_before_rst_9c=committed_before_rst_9c,
            task_count_9a=len(ids_9a_after),
            same_id_9a=same_id_9a,
            task_count_9b=len(ids_9b_after),
            task_count_9c=len(ids_9c_after),
        ),
    )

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
        verdict=decision.verdict,
        calibrated=False,
        summary=summary,
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        fault_proof=decision.fault_proof,
        doc_limit_ref=decision.doc_limit_ref,
        metrics={
            'all_committed_before_rst': (
                committed_before_rst_9a and committed_before_rst_9b and committed_before_rst_9c
            ),
            'keyed_task_count': len(ids_9a_after),
            'keyed_same_id': same_id_9a,
            'keyed_committed_before_rst': committed_before_rst_9a,
            'unkeyed_resend_task_count': len(ids_9b_after),
            'unkeyed_resend_committed_before_rst': committed_before_rst_9b,
            'unkeyed_fresh_task_count': len(ids_9c_after),
            'unkeyed_fresh_committed_before_rst': committed_before_rst_9c,
        },
    )
    await fault_env.verify_and_record(
        record,
        expected_task_ids=sorted(set(tracked_task_ids)),
        final_exit_expectation=ExitExpectation.CLEAN_STOP,
    )
