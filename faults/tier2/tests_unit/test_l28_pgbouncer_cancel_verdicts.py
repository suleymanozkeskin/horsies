"""Unit tests for Tier 2 Fault Row L28 (L28-peered and L28-unpeered PgBouncer cancel)."""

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

import perennial
from perennial import (
    CallName,
    ReplyLost,
    LostReply,
    MaybeSent,
    NotSent,
    ReasonSubject,
    RetryCondition,
    TransientCode,
    TransientError,
)

from faults.runner.manifest import Ok, Requirement, RunnerKind, load_manifest
from faults.runner.resolve import _extract_fault_row_markers
from faults.tier1.app.config import (
    CALLER_WORK_BOUND_MS,
    CANCEL_GRACE_MS,
    CANCEL_REQUEST_BOUND_MS,
    WORST_END_AFTER_DEADLINE_MS,
)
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
    L28_ACQUIRE_TIMEOUT_S,
    L28_CANCEL_GRACE_S,
    L28_CANCEL_REQUEST_BOUND_S,
    L28_CANCELLED_WRITE_END_S,
    L28PeeredObservation,
    L28ErrorKind,
    L28UnpeeredObservation,
    Tier2VerdictReason,
    classify_l28_outcome,
    decide_l28_peered_verdict,
    decide_l28_unpeered_verdict,
    derive_l28_cancel_bounds,
)
from faults.tier2.tests import test_l28_pgbouncer_cancel as l28_row

REPO_ROOT = Path(__file__).resolve().parents[3]


def _clean_peered() -> L28PeeredObservation:
    bounds = derive_l28_cancel_bounds()
    return L28PeeredObservation(
        bounds=bounds,
        setup_failed=False,
        post_fault_error=None,
        pgbouncer_config_verified=True,
        warmup_send_ok=True,
        lock_waiter_observed=True,
        blocked_read_new_connections=0,
        cancel_packets_routed_to_peer2=1,
        lock_waiter_cleared_while_locked=True,
        read_timed_out_past_safety=False,
        read_returned_error=True,
        error_retryable=True,
        read_error_kind=L28ErrorKind.SERVER_57014,
        cause_class='CoreServerError',
        cause_sqlstate='57014',
        elapsed_s=bounds.send_deadline_s + 0.05,
        blocked_send_maybe_sent=True,
        blocked_send_cancel_packets=0,
        blocked_send_elapsed_s=bounds.send_deadline_s + 0.05,
        blocked_send_waiter_persisted=True,
        blocked_send_committed_rows=1,
        followup_send_ok=True,
        followup_task_completed_ok=True,
        followup_new_connections=1,
        worker_alive_zero_restarts=True,
        all_committed_tasks_drained=True,
    )


def _clean_unpeered() -> L28UnpeeredObservation:
    bounds = derive_l28_cancel_bounds()
    return L28UnpeeredObservation(
        bounds=bounds,
        setup_failed=False,
        post_fault_error=None,
        pgbouncer_config_verified=True,
        warmup_send_ok=True,
        lock_waiter_observed=True,
        blocked_read_new_connections=0,
        cancel_packets_routed_to_peer2=1,
        lock_waiter_persisted_after_cancel=True,
        read_timed_out_past_safety=False,
        read_returned_error=True,
        error_retryable=True,
        read_error_kind=L28ErrorKind.CONNECTION_ERROR,
        cause_class='CoreConnectionError',
        cause_sqlstate=None,
        elapsed_s=bounds.send_deadline_s + L28_CANCEL_GRACE_S + 0.05,
        followup_send_ok=True,
        followup_task_completed_ok=True,
        followup_new_connections=1,
        worker_alive_zero_restarts=True,
        all_committed_tasks_drained=True,
    )


def test_derive_l28_cancel_bounds_from_pinned_core_constants() -> None:
    assert L28_CANCEL_REQUEST_BOUND_S == CANCEL_REQUEST_BOUND_MS / 1_000.0
    assert L28_CANCEL_GRACE_S == CANCEL_GRACE_MS / 1_000.0
    assert L28_CANCELLED_WRITE_END_S == WORST_END_AFTER_DEADLINE_MS / 1_000.0

    bounds = derive_l28_cancel_bounds()
    assert bounds.send_deadline_s == CALLER_WORK_BOUND_MS / 1_000.0
    # A longer wait for a connection would make the time of the send longer.
    assert L28_ACQUIRE_TIMEOUT_S < bounds.send_deadline_s
    assert bounds.peered_lower_s < bounds.send_deadline_s < bounds.peered_upper_s
    assert bounds.peered_upper_s < bounds.unpeered_lower_s < bounds.unpeered_upper_s


def test_classify_l28_outcome_uses_typed_core_causes() -> None:
    subject = ReasonSubject(call=CallName.SEND, target=None)
    c_57014 = classify_l28_outcome(
        NotSent(
            TransientError(
                code=TransientCode.DATABASE_STATEMENT_TIMED_OUT,
                subject=subject,
                detail='canceling statement due to user request',
            ),
        ),
    )
    assert c_57014.kind is L28ErrorKind.SERVER_57014
    assert c_57014.retryable is True
    assert c_57014.cause_sqlstate == '57014'

    c_other_sql = classify_l28_outcome(
        NotSent(
            TransientError(
                code=TransientCode.DATABASE_UNREACHABLE,
                subject=subject,
                detail='unreachable',
            ),
        ),
    )
    assert c_other_sql.kind is L28ErrorKind.OTHER_SERVER_ERROR
    assert c_other_sql.retryable is True

    c_conn = classify_l28_outcome(
        NotSent(
            TransientError(
                code=TransientCode.DATABASE_CONNECTION_LOST,
                subject=subject,
                detail='lost',
            ),
        ),
    )
    assert c_conn.kind is L28ErrorKind.CONNECTION_ERROR
    assert c_conn.retryable is True

    c_lost = classify_l28_outcome(
        MaybeSent(
            LostReply(
                retry=RetryCondition.ONLY_AS_REPEAT,
                why=ReplyLost(),
                subject=subject,
                detail='lost reply',
            ),
            None,  # type: ignore[arg-type]
        ),
    )
    assert c_lost.kind is L28ErrorKind.CONNECTION_ERROR
    assert c_lost.retryable is True

    c_other_send = classify_l28_outcome('not-an-outcome')
    assert c_other_send.kind is L28ErrorKind.NOT_AN_ERROR


def test_decide_l28_peered_green_and_setup_failed() -> None:
    res = decide_l28_peered_verdict(_clean_peered())
    assert res.verdict is Verdict.GREEN
    assert res.reason == Tier2VerdictReason.ALL_CHECKS_PASSED.value
    assert res.fault_proof is not None and 'sqlstate=57014' in res.fault_proof

    sf = decide_l28_peered_verdict(
        replace(_clean_peered(), setup_failed=True, post_fault_error='boom', worker_alive_zero_restarts=False),
    )
    assert sf.verdict is Verdict.SETUP_FAILED
    assert sf.reason == Tier2VerdictReason.SETUP_FAILED.value


@pytest.mark.parametrize(
    ('case_name', 'overrides', 'expected_reason'),
    [
        ('post_fault_error', {'post_fault_error': 'RuntimeError: proxy'}, Tier2VerdictReason.POST_FAULT_HARNESS_ERROR),
        ('config_unverified', {'pgbouncer_config_verified': False}, Tier2VerdictReason.PGBOUNCER_CONFIG_NOT_PROVEN),
        ('warmup_failed', {'warmup_send_ok': False}, Tier2VerdictReason.PGBOUNCER_CONFIG_NOT_PROVEN),
        ('no_lock_waiter', {'lock_waiter_observed': False}, Tier2VerdictReason.LOCK_CONTENTION_NOT_PROVEN),
        ('did_not_reuse_warm_conn', {'blocked_read_new_connections': 1}, Tier2VerdictReason.CONNECTION_REUSE_NOT_PROVEN),
        ('succeeded_while_locked', {'read_returned_error': False}, Tier2VerdictReason.LOCK_CONTENTION_NOT_PROVEN),
        ('ended_before_deadline_minus_slack', {'elapsed_s': 0.5}, Tier2VerdictReason.LOCK_CONTENTION_NOT_PROVEN),
        ('elapsed_none', {'elapsed_s': None}, Tier2VerdictReason.LOCK_CONTENTION_NOT_PROVEN),
        ('no_cancel_to_peer2', {'cancel_packets_routed_to_peer2': 0}, Tier2VerdictReason.CANCEL_ROUTING_NOT_PROVEN),
    ],
)
def test_decide_l28_peered_inconclusive_before_red(
    case_name: str,
    overrides: dict[str, Any],
    expected_reason: Tier2VerdictReason,
) -> None:
    obs = replace(_clean_peered(), blocked_send_committed_rows=0, worker_alive_zero_restarts=False, **overrides)
    out = decide_l28_peered_verdict(obs)
    assert out.verdict is Verdict.INCONCLUSIVE, case_name
    assert out.reason == expected_reason.value, case_name
    assert out.fault_proof is None


@pytest.mark.parametrize(
    ('case_name', 'overrides'),
    [
        ('read_hung_past_safety', {'read_timed_out_past_safety': True, 'read_returned_error': False, 'cancel_packets_routed_to_peer2': 0, 'elapsed_s': 24.0}),
        ('waiter_not_cleared', {'lock_waiter_cleared_while_locked': False}),
        ('not_retryable', {'error_retryable': False}),
        ('wrong_error_kind', {'read_error_kind': L28ErrorKind.CONNECTION_ERROR}),
        ('elapsed_too_slow', {'elapsed_s': 35.0}),
        ('blocked_send_not_maybe_sent', {'blocked_send_maybe_sent': False}),
        ('blocked_send_was_cancelled', {'blocked_send_cancel_packets': 1}),
        ('blocked_send_returned_late', {'blocked_send_elapsed_s': 60.0}),
        ('blocked_send_left_the_lock_queue', {'blocked_send_waiter_persisted': False}),
        ('blocked_send_not_committed', {'blocked_send_committed_rows': 0}),
        ('followup_send_failed', {'followup_send_ok': False}),
        ('followup_task_failed', {'followup_task_completed_ok': False}),
        ('connection_not_discarded', {'followup_new_connections': 0}),
        ('worker_restarted', {'worker_alive_zero_restarts': False}),
        ('tasks_not_drained', {'all_committed_tasks_drained': False}),
    ],
)
def test_decide_l28_peered_red_paths(case_name: str, overrides: dict[str, Any]) -> None:
    out = decide_l28_peered_verdict(replace(_clean_peered(), **overrides))
    assert out.verdict is Verdict.RED, case_name
    assert out.reason == Tier2VerdictReason.PRODUCT_DEFECT.value
    assert out.fault_proof is not None and len(out.fault_proof) > 0
    if case_name == 'read_hung_past_safety':
        assert 'hung=True' in out.fault_proof and 'elapsed=24.0s' in out.fault_proof


def test_decide_l28_unpeered_green_and_setup_failed() -> None:
    res = decide_l28_unpeered_verdict(_clean_unpeered())
    assert res.verdict is Verdict.GREEN
    assert res.reason == Tier2VerdictReason.ALL_CHECKS_PASSED.value
    assert res.fault_proof is not None and 'kind=connection_error' in res.fault_proof

    sf = decide_l28_unpeered_verdict(
        replace(_clean_unpeered(), setup_failed=True, post_fault_error='boom', worker_alive_zero_restarts=False),
    )
    assert sf.verdict is Verdict.SETUP_FAILED
    assert sf.reason == Tier2VerdictReason.SETUP_FAILED.value


@pytest.mark.parametrize(
    ('case_name', 'overrides', 'expected_reason'),
    [
        ('post_fault_error', {'post_fault_error': 'RuntimeError: lock'}, Tier2VerdictReason.POST_FAULT_HARNESS_ERROR),
        ('config_unverified', {'pgbouncer_config_verified': False}, Tier2VerdictReason.PGBOUNCER_CONFIG_NOT_PROVEN),
        ('warmup_failed', {'warmup_send_ok': False}, Tier2VerdictReason.PGBOUNCER_CONFIG_NOT_PROVEN),
        ('no_lock_waiter', {'lock_waiter_observed': False}, Tier2VerdictReason.LOCK_CONTENTION_NOT_PROVEN),
        ('did_not_reuse_warm_conn', {'blocked_read_new_connections': 1}, Tier2VerdictReason.CONNECTION_REUSE_NOT_PROVEN),
        ('succeeded_while_locked', {'read_returned_error': False}, Tier2VerdictReason.LOCK_CONTENTION_NOT_PROVEN),
        ('ended_before_deadline_minus_slack', {'elapsed_s': 0.5}, Tier2VerdictReason.LOCK_CONTENTION_NOT_PROVEN),
        ('elapsed_none', {'elapsed_s': None}, Tier2VerdictReason.LOCK_CONTENTION_NOT_PROVEN),
        ('no_cancel_to_peer2', {'cancel_packets_routed_to_peer2': 0}, Tier2VerdictReason.CANCEL_ROUTING_NOT_PROVEN),
        ('waiter_did_not_persist', {'lock_waiter_persisted_after_cancel': False}, Tier2VerdictReason.LOCK_CONTENTION_NOT_PROVEN),
    ],
)
def test_decide_l28_unpeered_inconclusive_before_red(
    case_name: str,
    overrides: dict[str, Any],
    expected_reason: Tier2VerdictReason,
) -> None:
    obs = replace(_clean_unpeered(), followup_new_connections=0, worker_alive_zero_restarts=False, **overrides)
    out = decide_l28_unpeered_verdict(obs)
    assert out.verdict is Verdict.INCONCLUSIVE, case_name
    assert out.reason == expected_reason.value, case_name
    assert out.fault_proof is None


@pytest.mark.parametrize(
    ('case_name', 'overrides'),
    [
        ('read_hung_past_safety', {'read_timed_out_past_safety': True, 'read_returned_error': False, 'cancel_packets_routed_to_peer2': 0, 'lock_waiter_persisted_after_cancel': False, 'elapsed_s': 24.0}),
        ('not_retryable', {'error_retryable': False}),
        ('wrong_error_kind', {'read_error_kind': L28ErrorKind.SERVER_57014}),
        ('elapsed_too_fast_in_peered_band', {'elapsed_s': 30.1}),
        ('elapsed_too_slow', {'elapsed_s': 43.0}),
        ('connection_not_discarded', {'followup_new_connections': 0}),
        ('followup_send_failed', {'followup_send_ok': False}),
        ('followup_task_failed', {'followup_task_completed_ok': False}),
        ('worker_restarted', {'worker_alive_zero_restarts': False}),
        ('tasks_not_drained', {'all_committed_tasks_drained': False}),
    ],
)
def test_decide_l28_unpeered_red_paths(case_name: str, overrides: dict[str, Any]) -> None:
    out = decide_l28_unpeered_verdict(replace(_clean_unpeered(), **overrides))
    assert out.verdict is Verdict.RED, case_name
    assert out.reason == Tier2VerdictReason.PRODUCT_DEFECT.value
    assert out.fault_proof is not None and len(out.fault_proof) > 0
    if case_name == 'read_hung_past_safety':
        assert 'hung=True' in out.fault_proof and 'elapsed=24.0s' in out.fault_proof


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
        startup = struct.pack('!II', 12, 196_608) + b'abcd'
        cancel_pkt = struct.pack('!IIII', PG_CANCEL_REQUEST_LENGTH, PG_CANCEL_REQUEST_CODE, 42, 99)
        io_timeout_s = 5.0
        reply_len = 3 + 8  # b'P1:' / b'P2:' + first 8 bytes

        async def _peer1(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            data = await asyncio.wait_for(reader.readexactly(len(startup)), timeout=io_timeout_s)
            peer1_seen.append(data)
            writer.write(b'P1:' + data[:8])
            await writer.drain()
            writer.close()
            await writer.wait_closed()

        async def _peer2(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            data = await asyncio.wait_for(
                reader.readexactly(PG_CANCEL_REQUEST_LENGTH),
                timeout=io_timeout_s,
            )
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

            r, w = await asyncio.open_connection('127.0.0.1', r_port)
            w.write(startup)
            await w.drain()
            resp1 = await asyncio.wait_for(r.readexactly(reply_len), timeout=io_timeout_s)
            w.close()
            await w.wait_closed()
            assert resp1 == b'P1:' + startup[:8]

            ssl_req = struct.pack('!II', PG_SSL_REQUEST_LENGTH, PG_SSL_REQUEST_CODE)
            r, w = await asyncio.open_connection('127.0.0.1', r_port)
            w.write(ssl_req)
            await w.drain()
            ssl_reply = await asyncio.wait_for(r.readexactly(1), timeout=io_timeout_s)
            assert ssl_reply == b'N'
            w.write(startup)
            await w.drain()
            resp2 = await asyncio.wait_for(r.readexactly(reply_len), timeout=io_timeout_s)
            w.close()
            await w.wait_closed()
            assert resp2 == b'P1:' + startup[:8]

            r, w = await asyncio.open_connection('127.0.0.1', r_port)
            w.write(cancel_pkt)
            await w.drain()
            resp3 = await asyncio.wait_for(r.readexactly(reply_len), timeout=io_timeout_s)
            w.close()
            await w.wait_closed()
            assert resp3 == b'P2:' + cancel_pkt[:8]

            assert router.query_connections_opened == 2
            assert router.cancel_packets_routed_to_peer2 == 1
            assert peer1_seen == [startup, startup]
            assert peer2_seen == [cancel_pkt]
        finally:
            await router.stop()
            s1.close()
            s2.close()
            await s1.wait_closed()
            await s2.wait_closed()

    asyncio.run(_exercise())


def test_l28_compose_manifest_plan_runner_and_readme_contracts() -> None:
    compose_text = (REPO_ROOT / 'faults' / 'tier2' / 'compose.yaml').read_text(encoding='utf-8')
    assert not re.search(r'^\s*ports\s*:', compose_text, re.MULTILINE)
    assert 'ghcr.io/suleymanozkeskin/perennial/pgbouncer:v1.24.1-p1@sha256:' in compose_text
    for svc in ('pgbouncer-peer-1', 'pgbouncer-peer-2', 'pgbouncer-nopeer-1', 'pgbouncer-nopeer-2'):
        assert f'{svc}:' in compose_text

    execute_text = (REPO_ROOT / 'faults' / 'runner' / 'execute.py').read_text(encoding='utf-8')
    assert "'config', '--services'" in execute_text

    loaded = load_manifest(REPO_ROOT / 'faults' / 'manifest.toml')
    assert isinstance(loaded, Ok), loaded
    entries = {e.id: e for e in loaded.value.entries if e.id in {'L28-peered', 'L28-unpeered'}}
    assert set(entries.keys()) == {'L28-peered', 'L28-unpeered'}
    for e in entries.values():
        assert e.cell == 'P12/cancel'
        assert e.runner is RunnerKind.HARNESS_ROW
        assert e.requires == (Requirement.DOCKER_TIER2,)

    markers = _extract_fault_row_markers(REPO_ROOT)
    assert 'L28-peered' in markers
    assert 'L28-unpeered' in markers

    script_path = REPO_ROOT / '.github' / 'scripts' / 'group_verify.py'
    assert script_path.is_file()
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
            assert set(plan_entry.rows) == {'L28-peered', 'L28-unpeered'}
            assert dict(plan_entry.row_judges) == {}
    finally:
        sys.modules.pop(mod_name, None)

    readme_text = (REPO_ROOT / 'faults' / 'README.md').read_text(encoding='utf-8')
    assert 'L28-peered' in readme_text and 'L28-unpeered' in readme_text
    assert 'SHOW CONFIG' in readme_text and 'LOCK TABLE perennial_tasks' in readme_text


def test_the_probe_of_l28_logs_in_as_the_user_list_of_the_pooler_says(monkeypatch: pytest.MonkeyPatch) -> None:
    urls: list[str] = []

    def _create(_definitions: object, *, database: perennial.Database, give_up_after: object) -> object:
        urls.append(database._url)
        return perennial.Ok(None)

    monkeypatch.setattr(l28_row.perennial.AsyncPerennial, 'create', _create)
    l28_row._build_pgbouncer_probe_app(
        router_port=6432,
        session_db_url='postgresql://unused/unused',
        pool_timeout_seconds=1,
        application_name='probe',
    )
    user_list = (REPO_ROOT / 'faults/tier2/pgbouncer/userlist.txt').read_text(encoding='utf-8')
    login = re.search(r'^"([^"]+)" "([^"]+)"$', user_list, re.MULTILINE)
    assert login is not None
    assert [url.split('@')[0] for url in urls] == [f'postgresql://{login[1]}:{login[2]}']
