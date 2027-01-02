"""Fault Row L9: Network drop (``reset_peer``) on producer ``send()`` / ``send_keyed()``.

Routes a dedicated producer ``AsyncPerennial`` instance (``pool_size=1``,
``give_up_after=timedelta(0)``) through an in-process PostgreSQL wire-protocol
proxy targeting ``postgres:5432`` that injects a real TCP ``RST``
(``SO_LINGER=(1, 0)``) on the downstream ``ReadyForQuery('I')`` reply right
after ``INSERT INTO perennial.perennial_task_runs`` commits (in 0.9.0, a cold send
issues read-only lookups such as ``wire_retention_period_class`` before the
write, so an untargeted Toxiproxy RST drops a read instead of the commit reply).
A case in which the proxy cut no reply has no fault, so it fails at once.

Each subcase uses its own distinct task name (``fault_l9_echo_9a``,
``fault_l9_echo_9b``, ``fault_l9_echo_9c``) so all pre-RST commit proofs and
post-repair task counts come from public run refs and ``list_task_ids_by_name``.

Tests all three producer retry modes (requiring empirical proof that every case
actually committed pre-RST; otherwise records ``INCONCLUSIVE``):
- 9A: keyed send (``Once``) + repeat keyed send + third keyed send -> 1 task.
- 9B: unkeyed send + ``app.repeat(maybe)`` -> 1 task.
- 9C (negative control): unkeyed send + fresh unkeyed ``send()`` -> 2 tasks.
"""

from __future__ import annotations

import time
import urllib.parse
import uuid
from datetime import timedelta
from typing import Final
from uuid import UUID

import pytest

import perennial

from faults.tier1.app import instance
from faults.tier1.harness.invariants import ExitExpectation
from faults.tier1.harness.public_api import (
    db_uuid_of,
    list_task_ids_by_name,
    wait_tasks_detail,
)
from faults.tier1.harness.report import RowRecord
from faults.tier1.harness.statement_reply_reset import StatementReplyResetProxy
from faults.tier1.harness.verdicts import L9Observation, decide_l09_verdict
from faults.tier1.tests.conftest import FaultEnv

TASK_TERMINAL_TIMEOUT_S: Final = 30.0
KEY_KEEP: Final = timedelta(hours=1)
_WRITE_MARKER: Final = b'INSERT INTO perennial.perennial_task_runs'


def _proxy_db_url(base_db_url: str, port: int) -> str:
    parsed = urllib.parse.urlsplit(base_db_url)
    user = parsed.username or 'perennial'
    password = parsed.password or 'perennial'
    path = parsed.path or '/perennial_faults'
    query = parsed.query
    netloc = f'{user}:{password}@127.0.0.1:{port}'
    return urllib.parse.urlunsplit(('postgresql', netloc, path, query, ''))


@pytest.mark.fault_row('L9')
@pytest.mark.asyncio(loop_scope='session')
async def test_l09_send_reset_peer(fault_env: FaultEnv) -> None:
    started = time.monotonic()
    await fault_env.start_worker_ready()

    direct_parsed = urllib.parse.urlsplit(fault_env.direct_db_url)
    proxy = StatementReplyResetProxy(
        direct_parsed.hostname or 'postgres',
        direct_parsed.port or 5432,
        markers=(_WRITE_MARKER,),
    )
    proxy.start()

    created = perennial.AsyncPerennial.create(
        instance.definitions,
        database=perennial.Database(
            url=_proxy_db_url(fault_env.producer_proxy_db_url, proxy.port),
            pool_size=1,
        ),
        give_up_after=timedelta(0),
    )
    assert isinstance(created, perennial.Ok), f'l9_app create failed: {created!r}'
    l9_app = created.value

    tracked_task_ids: list[str] = []

    def _assert_cuts(case: str, cuts: int) -> None:
        """Fails when the proxy did not cut the reply of the write of `case`: `cuts` is the count with that one."""
        assert proxy.reset_count == cuts, (
            f'{case}: the proxy cut {proxy.reset_count} replies of a write, not {cuts}. '
            f'It knows the write of a send by {_WRITE_MARKER!r}'
        )

    async def _warmup(tag: str) -> None:
        fault_env.clear_fault_injected()
        proxy.disarm()
        w = await l9_app.send(instance.fault_echo, {'label': f'l9_warmup_{tag}'})
        assert isinstance(w, perennial.Sent), f'Warmup send failed: {w!r}'
        tid = db_uuid_of(w.run)
        tracked_task_ids.append(tid)
        await wait_tasks_detail(
            instance.app,
            [UUID(tid)],
            timeout_s=TASK_TERMINAL_TIMEOUT_S,
        )

    try:
        # --- 9A: Keyed send + repeat keyed send + third keyed send ---
        await _warmup('9a')
        label_9a = f'l9a_{uuid.uuid4().hex[:8]}'
        key_9a = f'idem_{uuid.uuid4().hex[:12]}'
        once_9a = perennial.Once(key_9a, keep=KEY_KEEP)
        before_9a = set(await list_task_ids_by_name(instance.app, task_name='fault_l9_echo_9a'))
        proxy.arm()
        fault_env.mark_fault_injected('L9 9A post-commit downstream RST on send_keyed()')
        res_9a_1 = await l9_app.send_keyed(
            instance.fault_l9_echo_9a,
            {'label': label_9a},
            key=once_9a,
        )
        proxy.disarm()

        _assert_cuts('9A', 1)
        assert isinstance(res_9a_1, perennial.MaybeKeyedSent), (
            f'Expected MaybeKeyedSent on downstream RST (9A), got {res_9a_1!r}'
        )
        after_rst_9a = set(await list_task_ids_by_name(instance.app, task_name='fault_l9_echo_9a'))
        committed_before_rst_9a = len(after_rst_9a - before_9a) > 0

        res_9a_2 = await l9_app.send_keyed(
            instance.fault_l9_echo_9a,
            {'label': label_9a},
            key=once_9a,
        )
        assert isinstance(res_9a_2, (perennial.Sent, perennial.AlreadySent)), f'9A repeat keyed send failed: {res_9a_2!r}'
        res_9a_3 = await l9_app.send_keyed(
            instance.fault_l9_echo_9a,
            {'label': label_9a},
            key=once_9a,
        )
        assert isinstance(res_9a_3, perennial.AlreadySent), f'9A third keyed send failed: {res_9a_3!r}'
        id_9a_2 = db_uuid_of(res_9a_2.run)
        id_9a_3 = db_uuid_of(res_9a_3.run)
        same_id_9a = id_9a_2 == id_9a_3

        ids_9a = await list_task_ids_by_name(instance.app, task_name='fault_l9_echo_9a')
        await wait_tasks_detail(
            instance.app,
            [UUID(tid) for tid in ids_9a],
            timeout_s=TASK_TERMINAL_TIMEOUT_S,
        )
        ids_9a_after = await list_task_ids_by_name(instance.app, task_name='fault_l9_echo_9a')
        tracked_task_ids.extend(ids_9a_after)

        async def _replay_probe_9a() -> str:
            replayed = await instance.app.send_keyed(
                instance.fault_l9_echo_9a,
                {'label': label_9a},
                key=once_9a,
            )
            assert isinstance(replayed, perennial.AlreadySent), (
                f'INV-6 replay probe failed for {key_9a}: {replayed!r}'
            )
            return db_uuid_of(replayed.run)

        fault_env.register_keyed_send(
            key_9a,
            [id_9a_2, id_9a_3, *ids_9a_after],
            replay_probe=_replay_probe_9a,
        )

        # --- 9B: Unkeyed send + exact-id app.repeat(maybe) ---
        await _warmup('9b')
        label_9b = f'l9b_{uuid.uuid4().hex[:8]}'
        before_9b = set(await list_task_ids_by_name(instance.app, task_name='fault_l9_echo_9b'))
        proxy.arm()
        fault_env.mark_fault_injected('L9 9B post-commit downstream RST on unkeyed send()')
        res_9b_1 = await l9_app.send(instance.fault_l9_echo_9b, {'label': label_9b})
        proxy.disarm()

        _assert_cuts('9B', 2)
        assert isinstance(res_9b_1, perennial.MaybeSent), (
            f'Expected MaybeSent on downstream RST (9B), got {res_9b_1!r}'
        )
        after_rst_9b = set(await list_task_ids_by_name(instance.app, task_name='fault_l9_echo_9b'))
        committed_before_rst_9b = len(after_rst_9b - before_9b) > 0

        res_9b_2 = await l9_app.repeat(res_9b_1)
        assert isinstance(res_9b_2, perennial.Sent), f'9B repeat failed: {res_9b_2!r}'

        ids_9b = await list_task_ids_by_name(instance.app, task_name='fault_l9_echo_9b')
        await wait_tasks_detail(
            instance.app,
            [UUID(tid) for tid in ids_9b],
            timeout_s=TASK_TERMINAL_TIMEOUT_S,
        )
        ids_9b_after = await list_task_ids_by_name(instance.app, task_name='fault_l9_echo_9b')
        tracked_task_ids.extend(ids_9b_after)

        # --- 9C: Negative control — fresh unkeyed send after post-commit RST -> 2 tasks ---
        await _warmup('9c')
        label_9c = f'l9c_{uuid.uuid4().hex[:8]}'
        before_9c = set(await list_task_ids_by_name(instance.app, task_name='fault_l9_echo_9c'))
        proxy.arm()
        fault_env.mark_fault_injected('L9 9C post-commit downstream RST negative control')
        res_9c_1 = await l9_app.send(instance.fault_l9_echo_9c, {'label': label_9c})
        proxy.disarm()

        _assert_cuts('9C', 3)
        assert isinstance(res_9c_1, perennial.MaybeSent), (
            f'Expected MaybeSent on downstream RST (9C), got {res_9c_1!r}'
        )
        after_rst_9c = set(await list_task_ids_by_name(instance.app, task_name='fault_l9_echo_9c'))
        committed_before_rst_9c = len(after_rst_9c - before_9c) > 0

        res_9c_2 = await l9_app.send(instance.fault_l9_echo_9c, {'label': label_9c})
        assert isinstance(res_9c_2, perennial.Sent), f'9C fresh unkeyed send failed: {res_9c_2!r}'

        ids_9c = await list_task_ids_by_name(instance.app, task_name='fault_l9_echo_9c')
        await wait_tasks_detail(
            instance.app,
            [UUID(tid) for tid in ids_9c],
            timeout_s=TASK_TERMINAL_TIMEOUT_S,
        )
        ids_9c_after = await list_task_ids_by_name(instance.app, task_name='fault_l9_echo_9c')
        tracked_task_ids.extend(ids_9c_after)

    finally:
        proxy.disarm()
        await l9_app.close()
        proxy.close()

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
        f'keyed+repeat={len(ids_9a_after)} task (same_id={same_id_9a}, pre_rst={committed_before_rst_9a}); '
        f'unkeyed+repeat={len(ids_9b_after)} task (pre_rst={committed_before_rst_9b}); '
        f'negative-control unkeyed+fresh_send={len(ids_9c_after)} tasks (pre_rst={committed_before_rst_9c}); '
        f'rst_count={proxy.reset_count}'
    )
    record = RowRecord(
        row='L9',
        fault='Downstream TCP RST on producer send() / send_keyed() after commit',
        invariant='Keyed send and exact-id repeat() produce 1 task after post-commit RST; fresh unkeyed negative control produces 2 tasks',
        clients='Python',
        precondition='Caller uses Once with send_keyed() or app.repeat(maybe) on MaybeSent',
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
            'rst_count': proxy.reset_count,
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
