"""Unit tests for Tier 2 Fault Row L28 (PgBouncer transaction-mode cancel with/without peering)."""

from __future__ import annotations

import asyncio
import importlib.util
import re
import struct
import sys
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest

from faults.runner.manifest import Ok, Requirement, RunnerKind, load_manifest
from faults.runner.resolve import _extract_fault_row_markers
from faults.tier1.app.config import load_profile_timing
from faults.tier1.harness.report import Verdict
from faults.tier2.harness.pgbouncer import (
    PG_CANCEL_REQUEST_CODE,
    PG_CANCEL_REQUEST_LENGTH,
    PG_SSL_REQUEST_CODE,
    PG_SSL_REQUEST_LENGTH,
    PgBouncerAdminSnapshot,
    PgBouncerCancelRouter,
    is_postgres_cancel_request_header,
    is_postgres_ssl_request_header,
    parse_pgbouncer_config_and_peers,
)
from faults.tier2.harness.verdicts import (
    L28_CANCEL_GRACE_S,
    L28_CANCEL_REQUEST_BOUND_S,
    L28_CANCELLED_WRITE_END_S,
    L28_DEFAULT_SEND_DEADLINE_S,
    L28_FAST_SEND_DEADLINE_S,
    L28Observation,
    L28PeeredObservation,
    L28UnpeeredObservation,
    Tier2VerdictReason,
    classify_l28_send_error_message,
    decide_l28_verdict,
    derive_l28_cancel_bounds,
)

REPO_ROOT = Path(__file__).resolve().parents[3]
FAST_TIMING = load_profile_timing('fast')
DEFAULT_TIMING = load_profile_timing('default-bounds')


def _clean_l28_obs(*, profile: str = 'fast') -> L28Observation:
    timing = FAST_TIMING if profile == 'fast' else DEFAULT_TIMING
    bounds = derive_l28_cancel_bounds(timing)
    return L28Observation(
        bounds=bounds,
        peered=L28PeeredObservation(
            pgbouncer_config_verified=True,
            warmup_send_ok=True,
            lock_waiter_observed=True,
            cancel_packets_routed_to_peer2=1,
            lock_waiter_cleared_while_locked=True,
            send_returned_error=True,
            error_retryable=True,
            error_is_57014_cancelled_after_bound=True,
            elapsed_s=bounds.send_deadline_s + 0.05,
            committed_rows_for_cancelled_task=0,
            followup_send_ok=True,
            followup_task_completed_ok=True,
            query_connections_opened_delta=1,
        ),
        unpeered=L28UnpeeredObservation(
            pgbouncer_config_verified=True,
            warmup_send_ok=True,
            lock_waiter_observed=True,
            cancel_packets_routed_to_peer2=1,
            lock_waiter_persisted_after_cancel=True,
            send_returned_error=True,
            error_retryable=True,
            error_is_outcome_unknown_no_reply=True,
            elapsed_s=bounds.send_deadline_s + L28_CANCEL_GRACE_S + 0.05,
            followup_send_ok=True,
            followup_task_completed_ok=True,
            query_connections_opened_delta=1,
        ),
        worker_alive_zero_restarts=True,
        all_committed_tasks_drained=True,
        setup_failed=False,
        post_fault_error=None,
    )


def test_derive_l28_cancel_bounds_both_profiles() -> None:
    fast = derive_l28_cancel_bounds(FAST_TIMING)
    assert fast.send_deadline_s == L28_FAST_SEND_DEADLINE_S
    assert fast.cancel_request_bound_s == L28_CANCEL_REQUEST_BOUND_S
    assert fast.cancel_grace_s == L28_CANCEL_GRACE_S
    assert fast.cancelled_write_end_s == L28_CANCELLED_WRITE_END_S
    assert fast.peered_lower_s < fast.send_deadline_s < fast.peered_upper_s
    assert fast.peered_upper_s < fast.unpeered_lower_s < fast.unpeered_upper_s

    default = derive_l28_cancel_bounds(DEFAULT_TIMING)
    assert default.send_deadline_s == L28_DEFAULT_SEND_DEADLINE_S
    assert default.peered_lower_s < default.send_deadline_s < default.peered_upper_s
    assert default.peered_upper_s < default.unpeered_lower_s < default.unpeered_upper_s


def test_classify_l28_send_error_message() -> None:
    msg_57014 = (
        'statement `enqueue_task` was refused: cancelled after the bound of 2s: '
        'ERROR 57014: canceling statement due to user request'
    )
    assert classify_l28_send_error_message(msg_57014) == (True, False)

    msg_unknown = (
        'statement `enqueue_task` has an unknown outcome: no reply within the bound of 2s '
        'and the cancel grace of 5s; cancel request: sent'
    )
    assert classify_l28_send_error_message(msg_unknown) == (False, True)

    assert classify_l28_send_error_message('connection refused') == (False, False)
    assert classify_l28_send_error_message('57014 unknown outcome') == (False, False)


def test_decide_l28_verdict_green_and_setup_failed() -> None:
    for profile in ('fast', 'default-bounds'):
        res = decide_l28_verdict(_clean_l28_obs(profile=profile))
        assert res.verdict is Verdict.GREEN
        assert res.reason == Tier2VerdictReason.ALL_CHECKS_PASSED.value
        assert res.fault_proof is not None
        assert 'peered=(' in res.fault_proof and 'unpeered=(' in res.fault_proof

    # SETUP_FAILED takes precedence over INCONCLUSIVE and RED.
    broken = replace(
        _clean_l28_obs(),
        setup_failed=True,
        post_fault_error='boom',
        worker_alive_zero_restarts=False,
    )
    sf = decide_l28_verdict(broken)
    assert sf.verdict is Verdict.SETUP_FAILED
    assert sf.reason == Tier2VerdictReason.SETUP_FAILED.value
    assert sf.fault_proof is None


@pytest.mark.parametrize(
    ('case_name', 'mutator', 'expected_reason'),
    [
        (
            'post_fault_error',
            lambda o: replace(o, post_fault_error='TimeoutError: lock poll'),
            Tier2VerdictReason.POST_FAULT_HARNESS_ERROR.value,
        ),
        (
            'peered_config_unverified',
            lambda o: replace(o, peered=replace(o.peered, pgbouncer_config_verified=False)),
            Tier2VerdictReason.PGBOUNCER_CONFIG_NOT_PROVEN.value,
        ),
        (
            'unpeered_config_unverified',
            lambda o: replace(o, unpeered=replace(o.unpeered, pgbouncer_config_verified=False)),
            Tier2VerdictReason.PGBOUNCER_CONFIG_NOT_PROVEN.value,
        ),
        (
            'peered_warmup_failed',
            lambda o: replace(o, peered=replace(o.peered, warmup_send_ok=False)),
            Tier2VerdictReason.PGBOUNCER_CONFIG_NOT_PROVEN.value,
        ),
        (
            'unpeered_warmup_failed',
            lambda o: replace(o, unpeered=replace(o.unpeered, warmup_send_ok=False)),
            Tier2VerdictReason.PGBOUNCER_CONFIG_NOT_PROVEN.value,
        ),
        (
            'peered_no_lock_waiter',
            lambda o: replace(o, peered=replace(o.peered, lock_waiter_observed=False)),
            Tier2VerdictReason.LOCK_CONTENTION_NOT_PROVEN.value,
        ),
        (
            'unpeered_no_lock_waiter',
            lambda o: replace(o, unpeered=replace(o.unpeered, lock_waiter_observed=False)),
            Tier2VerdictReason.LOCK_CONTENTION_NOT_PROVEN.value,
        ),
        (
            'peered_no_cancel_to_peer2',
            lambda o: replace(o, peered=replace(o.peered, cancel_packets_routed_to_peer2=0)),
            Tier2VerdictReason.CANCEL_ROUTING_NOT_PROVEN.value,
        ),
        (
            'unpeered_no_cancel_to_peer2',
            lambda o: replace(o, unpeered=replace(o.unpeered, cancel_packets_routed_to_peer2=0)),
            Tier2VerdictReason.CANCEL_ROUTING_NOT_PROVEN.value,
        ),
        (
            'unpeered_waiter_did_not_persist',
            lambda o: replace(o, unpeered=replace(o.unpeered, lock_waiter_persisted_after_cancel=False)),
            Tier2VerdictReason.LOCK_CONTENTION_NOT_PROVEN.value,
        ),
    ],
)
def test_decide_l28_inconclusive_strictly_before_red(
    case_name: str,
    mutator: Any,
    expected_reason: str,
) -> None:
    # Pair every INCONCLUSIVE condition with a RED defect to verify INCONCLUSIVE runs first.
    base = replace(_clean_l28_obs(), worker_alive_zero_restarts=False)
    out = decide_l28_verdict(mutator(base))
    assert out.verdict is Verdict.INCONCLUSIVE, case_name
    assert out.reason == expected_reason, case_name
    assert out.fault_proof is None


@pytest.mark.parametrize(
    ('case_name', 'mutator'),
    [
        ('peered_waiter_not_cleared', lambda o: replace(o, peered=replace(o.peered, lock_waiter_cleared_while_locked=False))),
        ('peered_no_error', lambda o: replace(o, peered=replace(o.peered, send_returned_error=False))),
        ('peered_not_retryable', lambda o: replace(o, peered=replace(o.peered, error_retryable=False))),
        ('peered_not_57014', lambda o: replace(o, peered=replace(o.peered, error_is_57014_cancelled_after_bound=False))),
        ('peered_elapsed_none', lambda o: replace(o, peered=replace(o.peered, elapsed_s=None))),
        ('peered_elapsed_too_fast', lambda o: replace(o, peered=replace(o.peered, elapsed_s=0.5))),
        ('peered_elapsed_too_slow', lambda o: replace(o, peered=replace(o.peered, elapsed_s=7.0))),
        ('peered_committed_row', lambda o: replace(o, peered=replace(o.peered, committed_rows_for_cancelled_task=1))),
        ('peered_followup_send_failed', lambda o: replace(o, peered=replace(o.peered, followup_send_ok=False))),
        ('peered_followup_task_failed', lambda o: replace(o, peered=replace(o.peered, followup_task_completed_ok=False))),
        ('peered_conn_reused', lambda o: replace(o, peered=replace(o.peered, query_connections_opened_delta=0))),
        ('unpeered_no_error', lambda o: replace(o, unpeered=replace(o.unpeered, send_returned_error=False))),
        ('unpeered_not_retryable', lambda o: replace(o, unpeered=replace(o.unpeered, error_retryable=False))),
        ('unpeered_not_unknown', lambda o: replace(o, unpeered=replace(o.unpeered, error_is_outcome_unknown_no_reply=False))),
        ('unpeered_elapsed_none', lambda o: replace(o, unpeered=replace(o.unpeered, elapsed_s=None))),
        ('unpeered_elapsed_too_fast', lambda o: replace(o, unpeered=replace(o.unpeered, elapsed_s=2.1))),
        ('unpeered_elapsed_too_slow', lambda o: replace(o, unpeered=replace(o.unpeered, elapsed_s=20.0))),
        ('unpeered_conn_not_discarded', lambda o: replace(o, unpeered=replace(o.unpeered, query_connections_opened_delta=0))),
        ('unpeered_followup_send_failed', lambda o: replace(o, unpeered=replace(o.unpeered, followup_send_ok=False))),
        ('unpeered_followup_task_failed', lambda o: replace(o, unpeered=replace(o.unpeered, followup_task_completed_ok=False))),
        ('worker_restarted', lambda o: replace(o, worker_alive_zero_restarts=False)),
        ('tasks_not_drained', lambda o: replace(o, all_committed_tasks_drained=False)),
    ],
)
def test_decide_l28_red_paths(case_name: str, mutator: Any) -> None:
    out = decide_l28_verdict(mutator(_clean_l28_obs()))
    assert out.verdict is Verdict.RED, case_name
    assert out.reason == Tier2VerdictReason.PRODUCT_DEFECT.value
    assert out.fault_proof is not None and len(out.fault_proof) > 0


def test_wire_header_classifiers_and_pgbouncer_admin_parser() -> None:
    cancel_hdr = struct.pack('!II', PG_CANCEL_REQUEST_LENGTH, PG_CANCEL_REQUEST_CODE)
    ssl_hdr = struct.pack('!II', PG_SSL_REQUEST_LENGTH, PG_SSL_REQUEST_CODE)
    startup_hdr = struct.pack('!II', 48, 196_608)

    assert is_postgres_cancel_request_header(cancel_hdr) is True
    assert is_postgres_cancel_request_header(ssl_hdr) is False
    assert is_postgres_cancel_request_header(startup_hdr) is False
    assert is_postgres_cancel_request_header(b'\x00' * 7) is False

    assert is_postgres_ssl_request_header(ssl_hdr) is True
    assert is_postgres_ssl_request_header(cancel_hdr) is False
    assert is_postgres_ssl_request_header(startup_hdr) is False
    assert is_postgres_ssl_request_header(b'\x00' * 4) is False

    peered = parse_pgbouncer_config_and_peers(
        [('pool_mode', 'transaction', 'session', 'yes'), ('peer_id', '2', '0', 'no')],
        [(2, 'pgbouncer-peer-2', 6432, 0), (1, 'pgbouncer-peer-1', 6432, 0)],
    )
    assert peered == PgBouncerAdminSnapshot(pool_mode='transaction', peer_id=2, peer_ids=(1, 2))

    unpeered = parse_pgbouncer_config_and_peers(
        [('pool_mode', 'transaction', 'session', 'yes'), ('peer_id', '0', '0', 'no')],
        [],
    )
    assert unpeered == PgBouncerAdminSnapshot(pool_mode='transaction', peer_id=0, peer_ids=())


def test_pgbouncer_cancel_router_splits_startup_ssl_and_cancel_requests() -> None:
    async def _exercise() -> None:
        peer1_seen: list[bytes] = []
        peer2_seen: list[bytes] = []

        async def _peer1(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            data = await reader.read(64)
            peer1_seen.append(data)
            writer.write(b'P1:' + data[:8])
            await writer.drain()
            writer.close()
            await writer.wait_closed()

        async def _peer2(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            data = await reader.read(64)
            peer2_seen.append(data)
            writer.write(b'P2:' + data[:8])
            await writer.drain()
            writer.close()
            await writer.wait_closed()

        s1 = await asyncio.start_server(_peer1, '127.0.0.1', 0)
        s2 = await asyncio.start_server(_peer2, '127.0.0.1', 0)
        p1_port = int(s1.sockets[0].getsockname()[1])
        p2_port = int(s2.sockets[0].getsockname()[1])
        router = PgBouncerCancelRouter('127.0.0.1', p1_port, '127.0.0.1', p2_port)
        try:
            r_port = await router.start()

            # 1. Plain StartupMessage -> peer 1.
            startup = struct.pack('!II', 12, 196_608) + b'abcd'
            r, w = await asyncio.open_connection('127.0.0.1', r_port)
            w.write(startup)
            await w.drain()
            resp1 = await r.read(64)
            w.close()
            await w.wait_closed()
            assert resp1 == b'P1:' + startup[:8]

            # 2. Direct CancelRequest -> peer 2.
            cancel = struct.pack('!IIII', PG_CANCEL_REQUEST_LENGTH, PG_CANCEL_REQUEST_CODE, 42, 99)
            r, w = await asyncio.open_connection('127.0.0.1', r_port)
            w.write(cancel)
            await w.drain()
            resp2 = await r.read(64)
            w.close()
            await w.wait_closed()
            assert resp2 == b'P2:' + cancel[:8]

            # 3. SSLRequest followed by CancelRequest -> router replies 'N', then routes to peer 2.
            ssl_req = struct.pack('!II', PG_SSL_REQUEST_LENGTH, PG_SSL_REQUEST_CODE)
            r, w = await asyncio.open_connection('127.0.0.1', r_port)
            w.write(ssl_req)
            await w.drain()
            ssl_ans = await r.readexactly(1)
            assert ssl_ans == b'N'
            w.write(cancel)
            await w.drain()
            resp3 = await r.read(64)
            w.close()
            await w.wait_closed()
            assert resp3 == b'P2:' + cancel[:8]

            assert router.query_connections_opened == 1
            assert router.cancel_packets_routed_to_peer2 == 2
            assert len(peer1_seen) == 1
            assert len(peer2_seen) == 2
        finally:
            await router.stop()
            s1.close()
            s2.close()
            await s1.wait_closed()
            await s2.wait_closed()

    asyncio.run(_exercise())


def test_l28_manifest_compose_config_plan_and_readme_contracts() -> None:
    compose_text = (REPO_ROOT / 'faults' / 'tier2' / 'compose.yaml').read_text(encoding='utf-8')
    assert not re.search(r'^\s*ports\s*:', compose_text, re.MULTILINE)
    for svc in ('pgbouncer-peer-1:', 'pgbouncer-peer-2:', 'pgbouncer-nopeer-1:', 'pgbouncer-nopeer-2:'):
        assert svc in compose_text
    assert compose_text.count('docker.io/edoburu/pgbouncer:v1.24.1-p1@sha256:') == 4

    peer1_ini = (REPO_ROOT / 'faults' / 'tier2' / 'pgbouncer' / 'pgbouncer-peer-1.ini').read_text(encoding='utf-8')
    peer2_ini = (REPO_ROOT / 'faults' / 'tier2' / 'pgbouncer' / 'pgbouncer-peer-2.ini').read_text(encoding='utf-8')
    nopeer1_ini = (REPO_ROOT / 'faults' / 'tier2' / 'pgbouncer' / 'pgbouncer-nopeer-1.ini').read_text(encoding='utf-8')
    nopeer2_ini = (REPO_ROOT / 'faults' / 'tier2' / 'pgbouncer' / 'pgbouncer-nopeer-2.ini').read_text(encoding='utf-8')
    assert 'pool_mode = transaction' in peer1_ini and 'peer_id = 1' in peer1_ini and '[peers]' in peer1_ini
    assert 'pool_mode = transaction' in peer2_ini and 'peer_id = 2' in peer2_ini and '[peers]' in peer2_ini
    assert 'pool_mode = transaction' in nopeer1_ini and '[peers]' not in nopeer1_ini and 'peer_id' not in nopeer1_ini
    assert 'pool_mode = transaction' in nopeer2_ini and '[peers]' not in nopeer2_ini and 'peer_id' not in nopeer2_ini

    loaded = load_manifest(REPO_ROOT / 'faults' / 'manifest.toml')
    assert isinstance(loaded, Ok), loaded
    l28_entries = [e for e in loaded.value.entries if e.id == 'L28']
    assert len(l28_entries) == 1
    entry = l28_entries[0]
    assert entry.cell == 'pooler-support/cancel'
    assert entry.runner is RunnerKind.HARNESS_ROW
    assert entry.requires == (Requirement.DOCKER_TIER2,)

    markers = _extract_fault_row_markers(REPO_ROOT)
    assert 'L28' in markers

    script_path = REPO_ROOT / '.github' / 'scripts' / 'group_verify.py'
    if script_path.is_file():
        mod_name = '_group_verify_l28_contract'
        spec = importlib.util.spec_from_file_location(mod_name, script_path)
        assert spec is not None and spec.loader is not None
        gv_mod = importlib.util.module_from_spec(spec)
        sys.modules[mod_name] = gv_mod
        try:
            spec.loader.exec_module(gv_mod)
            planned = gv_mod.plan_fault_rows(
                REPO_ROOT,
                'L28',
                gv_mod.FaultProfileChoice.BOTH,
            )
            assert isinstance(planned, gv_mod.Ok), planned
            assert len(planned.value.entries) == 2
            for plan_entry in planned.value.entries:
                assert plan_entry.tier is gv_mod.FaultTier.TIER2
                assert plan_entry.targets == ('faults/tier2/tests/test_l28_pgbouncer_cancel.py',)
                assert plan_entry.rows == ('L28',)
        finally:
            sys.modules.pop(mod_name, None)

    readme_text = (REPO_ROOT / 'faults' / 'README.md').read_text(encoding='utf-8')
    assert 'L28' in readme_text and 'PgBouncerCancelRouter' in readme_text
