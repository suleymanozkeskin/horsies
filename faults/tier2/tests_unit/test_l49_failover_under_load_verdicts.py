"""Unit tests for Tier 2 Fault Row L49 (failover under load through PgBouncer)."""

from __future__ import annotations

import asyncio
import importlib.util
import re
import struct
import sys
from dataclasses import replace
from pathlib import Path

from faults.runner.manifest import Ok, Requirement, RunnerKind, load_manifest
from faults.runner.resolve import _extract_fault_row_markers
from faults.tier1.app.config import load_profile_timing
from faults.tier1.harness.report import Verdict
from faults.tier2.harness.verdicts import (
    L49_BYTES_VARIANT_ENDS_PER_WORKER,
    L49_SEATS_PER_WORKER,
    L49_WORKER_COUNT,
    L49AboveBudgetObservation,
    L49PastSpanObservation,
    L49ShortFailoverObservation,
    L49WorkerSummary,
    Tier2VerdictReason,
    decide_l49_above_budget_verdict,
    decide_l49_past_span_verdict,
    decide_l49_short_failover_verdict,
    derive_l49_bounds,
)
from faults.tier2.harness.wire_tap import (
    FUSED_BATCH_MAX_BYTES,
    FUSED_BATCH_MAX_ROWS,
    FusedWriteEvent,
    PgWireTapServer,
    audit_fused_write_events,
    compute_ols_slope,
    parse_l49_worker_metrics,
    parse_pg_array_dim,
    parse_pgbouncer_show_pools_maxwait,
)

REPO_ROOT = Path(__file__).resolve().parents[3]
FAST_TIMING = load_profile_timing('fast')
DEFAULT_TIMING = load_profile_timing('default-bounds')


def _clean_workers(
    *,
    profile: str = 'fast',
    variant: str = 'bytes-fill',
) -> tuple[L49WorkerSummary, ...]:
    bounds = derive_l49_bounds(FAST_TIMING if profile == 'fast' else DEFAULT_TIMING)
    ends = L49_BYTES_VARIANT_ENDS_PER_WORKER if variant == 'bytes-fill' else L49_SEATS_PER_WORKER
    peak_bytes = (
        ends * bounds.bytes_variant_payload_bytes
        if variant == 'bytes-fill'
        else ends * bounds.count_variant_payload_bytes
    )
    return tuple(
        L49WorkerSummary(
            service=f'worker-l49-{i}',
            peak_held_ends=ends,
            peak_held_bytes=peak_bytes,
            final_held_ends=0,
            final_held_bytes=0,
            unheld_ends_delta=0,
            span_ended_delta=0,
            queue_full_delta=0,
            parent_rss_growth_bytes=peak_bytes + 4 * 1024 * 1024,
            child_rss_slope_bytes_per_end=64_000.0,
            stayed_running_zero_restarts=True,
            gate_closed_no_claim_verified=True,
        )
        for i in range(1, L49_WORKER_COUNT + 1)
    )


def _clean_short_obs(
    *,
    profile: str = 'fast',
    variant: str = 'bytes-fill',
) -> L49ShortFailoverObservation:
    bounds = derive_l49_bounds(FAST_TIMING if profile == 'fast' else DEFAULT_TIMING)
    ends = L49_BYTES_VARIANT_ENDS_PER_WORKER if variant == 'bytes-fill' else L49_SEATS_PER_WORKER
    total = L49_WORKER_COUNT * ends
    return L49ShortFailoverObservation(
        variant=variant,
        bounds=bounds,
        pre_sync_primary_ready=True,
        primary_killed_fenced=True,
        primary_remained_fenced=True,
        standby_promoted_new_timeline=True,
        proxies_repointed_verified=True,
        all_64_seats_occupied_pre_fault=True,
        actual_outage_s=bounds.short_outage_s + 0.1,
        wire_tap_statements_observed=16,
        wire_tap_violating_batches=0,
        wire_tap_ramp_violating_workers=(),
        pgbouncer_pool_stats_sampled=True,
        pgbouncer_peak_maxwait_s=0.12,
        workers=_clean_workers(profile=profile, variant=variant),
        expected_held_tasks=total,
        held_tasks_completed_exact_once=total,
        held_tasks_worker_recorded=total,
        held_drained_within_span=True,
        all_remaining_tasks_completed=True,
        setup_failed=False,
        post_fault_error=None,
    )


def _clean_above_obs(*, profile: str = 'fast') -> L49AboveBudgetObservation:
    bounds = derive_l49_bounds(FAST_TIMING if profile == 'fast' else DEFAULT_TIMING)
    return L49AboveBudgetObservation(
        bounds=bounds,
        pre_sync_primary_ready=True,
        primary_killed_fenced=True,
        primary_remained_fenced=True,
        standby_promoted_new_timeline=True,
        proxies_repointed_verified=True,
        all_64_seats_occupied_pre_fault=True,
        expected_oversized_tasks=L49_WORKER_COUNT,
        total_unheld_ends_delta=L49_WORKER_COUNT,
        total_queue_full_delta=0,
        oversized_span_ended_events=L49_WORKER_COUNT,
        oversized_worker_crashed_by_recovery=L49_WORKER_COUNT,
        oversized_single_attempt_count=L49_WORKER_COUNT,
        wire_tap_violating_batches=0,
        workers_all_alive_zero_restarts=True,
        workers_final_held_zero=True,
        reaper_alive_zero_restarts=True,
        setup_failed=False,
        post_fault_error=None,
    )


def _clean_past_span_obs(*, profile: str = 'fast') -> L49PastSpanObservation:
    bounds = derive_l49_bounds(FAST_TIMING if profile == 'fast' else DEFAULT_TIMING)
    total = L49_WORKER_COUNT * L49_BYTES_VARIANT_ENDS_PER_WORKER
    return L49PastSpanObservation(
        bounds=bounds,
        pre_sync_primary_ready=True,
        primary_killed_fenced=True,
        primary_remained_fenced=True,
        standby_promoted_new_timeline=True,
        proxies_repointed_verified=True,
        actual_pgbouncer_outage_s=bounds.past_span_outage_s + 0.2,
        expected_cut_tasks=total,
        peak_held_ends_total=total,
        total_span_ended_metric_delta=total,
        span_ended_events_count=total,
        recovered_worker_crashed_by_recovery=total,
        single_attempt_count=total,
        total_queue_full_delta=0,
        workers_all_alive_zero_restarts=True,
        workers_final_held_zero=True,
        reaper_alive_zero_restarts=True,
        setup_failed=False,
        post_fault_error=None,
    )


def test_derive_l49_bounds_both_profiles() -> None:
    fast = derive_l49_bounds(FAST_TIMING)
    assert fast.held_budget_bytes == 32 * 1024 * 1024
    assert fast.share_bytes == 2 * 1024 * 1024
    assert fast.bytes_variant_gate_close_ends == 8
    assert fast.held_budget_bytes - 8 * fast.bytes_variant_payload_bytes < fast.share_bytes
    assert fast.above_budget_payload_bytes == 40 * 1024 * 1024
    assert fast.parent_rss_growth_bound_bytes == (32 + 4 + 40) * 1024 * 1024
    assert fast.pgbouncer_maxwait_upper_s == 1.0
    assert fast.short_outage_s < fast.held_span_s < fast.past_span_outage_s

    default = derive_l49_bounds(DEFAULT_TIMING)
    assert default.held_budget_bytes == 256 * 1024 * 1024
    assert default.share_bytes == 16 * 1024 * 1024
    assert default.above_budget_payload_bytes == 300 * 1024 * 1024
    assert default.parent_rss_growth_bound_bytes == (256 + 4 + 40) * 1024 * 1024
    assert default.pgbouncer_maxwait_upper_s == 30.0
    assert default.short_outage_s == 80.0
    assert default.short_outage_s < default.held_span_s < default.past_span_outage_s


def test_decide_l49_short_failover_all_paths() -> None:
    for profile in ('fast', 'default-bounds'):
        for variant in ('bytes-fill', 'count-fill'):
            res = decide_l49_short_failover_verdict(_clean_short_obs(profile=profile, variant=variant))
            assert res.verdict is Verdict.GREEN and res.fault_proof

    assert decide_l49_short_failover_verdict(
        replace(_clean_short_obs(), setup_failed=True, wire_tap_violating_batches=5),
    ).verdict is Verdict.SETUP_FAILED

    # INCONCLUSIVE strictly before RED.
    for overrides, expected_reason in (
        ({'post_fault_error': 'err'}, Tier2VerdictReason.POST_FAULT_HARNESS_ERROR.value),
        ({'pre_sync_primary_ready': False}, Tier2VerdictReason.SYNC_PRECONDITION_NOT_MET.value),
        ({'all_64_seats_occupied_pre_fault': False}, Tier2VerdictReason.WORKER_LOAD_NOT_PROVEN.value),
        ({'workers': _clean_workers()[:3]}, Tier2VerdictReason.WORKER_LOAD_NOT_PROVEN.value),
        ({'primary_killed_fenced': False}, Tier2VerdictReason.PRIMARY_FENCE_BROKEN.value),
        ({'primary_remained_fenced': False}, Tier2VerdictReason.PRIMARY_FENCE_BROKEN.value),
        ({'standby_promoted_new_timeline': False}, Tier2VerdictReason.STANDBY_PROMOTION_NOT_PROVEN.value),
        ({'proxies_repointed_verified': False}, Tier2VerdictReason.PROXY_TRANSITION_NOT_PROVEN.value),
        ({'actual_outage_s': 2.0}, Tier2VerdictReason.OUTAGE_WINDOW_NOT_IN_BOUNDS.value),
        ({'actual_outage_s': 30.0}, Tier2VerdictReason.OUTAGE_WINDOW_NOT_IN_BOUNDS.value),
        ({'wire_tap_statements_observed': 0}, Tier2VerdictReason.WIRE_TAP_NOT_PROVEN.value),
        ({'pgbouncer_pool_stats_sampled': False}, Tier2VerdictReason.PGBOUNCER_POOL_STATS_NOT_PROVEN.value),
        (
            {'workers': (replace(_clean_workers()[0], child_rss_slope_bytes_per_end=None), *_clean_workers()[1:])},
            Tier2VerdictReason.RSS_SAMPLE_NOT_PROVEN.value,
        ),
    ):
        res = decide_l49_short_failover_verdict(
            replace(_clean_short_obs(), wire_tap_violating_batches=2, **overrides),
        )
        assert res.verdict is Verdict.INCONCLUSIVE, overrides
        assert res.reason == expected_reason
        assert res.fault_proof is None

    # RED paths.
    w0 = _clean_workers()[0]
    rest = _clean_workers()[1:]
    for overrides in (
        {'wire_tap_violating_batches': 1},
        {'wire_tap_ramp_violating_workers': ('worker-1',)},
        {'pgbouncer_peak_maxwait_s': 1.2},
        {'held_tasks_completed_exact_once': 31},
        {'held_tasks_worker_recorded': 31},
        {'held_drained_within_span': False},
        {'all_remaining_tasks_completed': False},
        {'workers': (replace(w0, peak_held_ends=17), *rest)},
        {'workers': (replace(w0, peak_held_ends=7), *rest)},
        {'workers': (replace(w0, peak_held_bytes=33 * 1024 * 1024), *rest)},
        {'workers': (replace(w0, final_held_ends=1), *rest)},
        {'workers': (replace(w0, queue_full_delta=1), *rest)},
        {'workers': (replace(w0, parent_rss_growth_bytes=90 * 1024 * 1024), *rest)},
        {'workers': (replace(w0, child_rss_slope_bytes_per_end=2_000_000.0), *rest)},
        {'workers': (replace(w0, gate_closed_no_claim_verified=False), *rest)},
        {'workers': (replace(w0, stayed_running_zero_restarts=False), *rest)},
    ):
        res = decide_l49_short_failover_verdict(replace(_clean_short_obs(), **overrides))
        assert res.verdict is Verdict.RED, overrides
        assert res.fault_proof


def test_decide_l49_above_budget_and_past_span_all_paths() -> None:
    for profile in ('fast', 'default-bounds'):
        assert decide_l49_above_budget_verdict(_clean_above_obs(profile=profile)).verdict is Verdict.GREEN
        assert decide_l49_past_span_verdict(_clean_past_span_obs(profile=profile)).verdict is Verdict.GREEN

    assert decide_l49_above_budget_verdict(
        replace(_clean_above_obs(), setup_failed=True, total_unheld_ends_delta=0),
    ).verdict is Verdict.SETUP_FAILED
    assert decide_l49_above_budget_verdict(
        replace(_clean_above_obs(), primary_remained_fenced=False, total_unheld_ends_delta=0),
    ).verdict is Verdict.INCONCLUSIVE
    for overrides in (
        {'total_unheld_ends_delta': 3},
        {'oversized_span_ended_events': 3},
        {'oversized_worker_crashed_by_recovery': 3},
        {'oversized_single_attempt_count': 3},
        {'total_queue_full_delta': 1},
        {'wire_tap_violating_batches': 1},
        {'workers_all_alive_zero_restarts': False},
        {'workers_final_held_zero': False},
        {'reaper_alive_zero_restarts': False},
    ):
        res = decide_l49_above_budget_verdict(replace(_clean_above_obs(), **overrides))
        assert res.verdict is Verdict.RED, overrides

    assert decide_l49_past_span_verdict(
        replace(_clean_past_span_obs(), setup_failed=True, total_span_ended_metric_delta=0),
    ).verdict is Verdict.SETUP_FAILED
    for overrides in (
        {'actual_pgbouncer_outage_s': 20.0},
        {'actual_pgbouncer_outage_s': 200.0},
        {'peak_held_ends_total': 10},
        {'standby_promoted_new_timeline': False},
    ):
        res = decide_l49_past_span_verdict(
            replace(_clean_past_span_obs(), total_span_ended_metric_delta=0, **overrides),
        )
        assert res.verdict is Verdict.INCONCLUSIVE, overrides
    for overrides in (
        {'total_span_ended_metric_delta': 31},
        {'span_ended_events_count': 31},
        {'recovered_worker_crashed_by_recovery': 31},
        {'single_attempt_count': 31},
        {'total_queue_full_delta': 1},
        {'workers_all_alive_zero_restarts': False},
        {'workers_final_held_zero': False},
        {'reaper_alive_zero_restarts': False},
    ):
        res = decide_l49_past_span_verdict(replace(_clean_past_span_obs(), **overrides))
        assert res.verdict is Verdict.RED, overrides


def test_wire_tap_audit_slope_pools_and_metrics_parsers() -> None:
    # 1. Batch caps: 64 rows <= 8 MiB ok; 1 row of 32 MiB ok; 2 rows > 8 MiB bad; 65 rows bad.
    regain = 100.0
    events = (
        FusedWriteEvent(1, 'w1', 64, 4 * 1024 * 1024, 100.5, 101.0),
        FusedWriteEvent(2, 'w1', 1, 32 * 1024 * 1024, 100.6, 101.2),  # 1-row > 8 MiB allowed
        FusedWriteEvent(3, 'w1', 4, 1_000_000, 99.5, 101.0),  # in-flight across regain -> excluded
    )
    audit = audit_fused_write_events(events, regain_mono=regain)
    assert audit.violating_batch_count == 0
    assert audit.max_ramp_concurrent_per_worker == {'w1': 2}
    assert audit.ramp_violating_workers == ()

    # 3 concurrent flushers starting inside RECONNECT_RAMP violates steady limit (2).
    bad_ramp = (
        *events,
        FusedWriteEvent(4, 'w1', 2, 100_000, 100.7, 101.1),
    )
    audit_bad_ramp = audit_fused_write_events(bad_ramp, regain_mono=regain)
    assert audit_bad_ramp.max_ramp_concurrent_per_worker['w1'] == 3
    assert audit_bad_ramp.ramp_violating_workers == ('w1',)

    bad_batch = (
        FusedWriteEvent(1, 'w1', 2, FUSED_BATCH_MAX_BYTES + 1, 100.5, 101.0),
        FusedWriteEvent(2, 'w1', FUSED_BATCH_MAX_ROWS + 1, 100_000, 100.6, 101.0),
    )
    assert audit_fused_write_events(bad_batch, regain_mono=regain).violating_batch_count == 2

    # 2. OLS slope.
    assert compute_ols_slope([0.0, 2.0, 4.0, 6.0, 8.0], [100.0, 110.0, 120.0, 130.0, 140.0]) == 5.0
    assert compute_ols_slope([1.0, 1.0], [50.0, 60.0]) is None

    # 3. SHOW POOLS maxwait parser.
    cols = ['database', 'user', 'maxwait', 'maxwait_us']
    rows = [('pgbouncer', 'pgbouncer', 0, 0), ('horsies_faults', 'horsies', 0, 250_000)]
    assert parse_pgbouncer_show_pools_maxwait(cols, rows) == 0.25

    # 4. Prometheus metrics parser.
    prom = '\n'.join(
        [
            'horsies_finalize_held_ends 8',
            'horsies_finalize_held_bytes 33521664',
            'horsies_finalize_unheld_ends_total 1',
            'horsies_finalize_span_ended_total 2',
            'horsies_finalize_queue_full_total 0',
            'horsies_worker_memory_rss_bytes{process="parent"} 90000000',
            'horsies_worker_memory_rss_bytes{process="children"} 45000000',
            'horsies_worker_seats_in_use 8',
            'horsies_worker_claim_passes_total{result="claimed"} 12',
        ],
    )
    snap = parse_l49_worker_metrics(prom)
    assert snap.held_ends == 8
    assert snap.held_bytes == 33_521_664
    assert snap.unheld_ends_total == 1
    assert snap.span_ended_total == 2
    assert snap.queue_full_total == 0
    assert snap.parent_rss_bytes == 90_000_000
    assert snap.children_rss_bytes == 45_000_000
    assert snap.seats_in_use == 8
    assert snap.claim_passes_claimed == 12

    # 5. Binary PG array dim parser.
    arr = struct.pack('!iiiii', 1, 0, 2950, 7, 1)
    assert parse_pg_array_dim(arr) == 7


def test_pg_wire_tap_server_streams_fused_bind_exact_bytes() -> None:
    async def _exercise() -> None:
        async def _fake_pg(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            # Read startup packet
            hdr = await reader.readexactly(8)
            slen = struct.unpack('!I', hdr[:4])[0]
            if slen > 8:
                await reader.readexactly(slen - 8)
            # Read Parse, Bind, Sync until EOF and emit ReadyForQuery on Sync
            try:
                while True:
                    mh = await reader.readexactly(5)
                    mtype = mh[0:1]
                    mlen = struct.unpack('!I', mh[1:5])[0]
                    if mlen > 4:
                        await reader.readexactly(mlen - 4)
                    if mtype == b'S':
                        writer.write(b'Z' + struct.pack('!I', 5) + b'I')
                        await writer.drain()
            except asyncio.IncompleteReadError:
                pass
            finally:
                writer.close()
                await writer.wait_closed()

        upstream = await asyncio.start_server(_fake_pg, '127.0.0.1', 0)
        up_port = int(upstream.sockets[0].getsockname()[1])
        tap = PgWireTapServer(
            listen_host='127.0.0.1',
            listen_port=0,
            upstream_host='127.0.0.1',
            upstream_port=up_port,
            control_host='127.0.0.1',
            control_port=0,
        )
        await tap.start()
        try:
            r, w = await asyncio.open_connection('127.0.0.1', tap.bound_listen_port)
            # StartupMessage
            startup = struct.pack('!II', 8, 196_608)
            w.write(startup)
            # Parse
            p_body = b'\x00SELECT * FROM horsies_complete_tasks_fused($1,$2,$3,$4,TRUE,$5,$6)\x00' + struct.pack('!H', 0)
            w.write(b'P' + struct.pack('!I', 4 + len(p_body)) + p_body)
            # Bind with 2 rows: $1 UuidArray(dim=2), $2 dummy, $3 TextArray(["abc", "defgh"]), $4 "worker-x"
            p0 = struct.pack('!iiiii', 1, 0, 2950, 2, 1) + (b'\x00' * 40)
            p1 = b'x' * 8
            p2 = (
                struct.pack('!iiiii', 1, 0, 25, 2, 1)
                + struct.pack('!i', 3) + b'abc'
                + struct.pack('!i', 5) + b'defgh'
            )
            p3 = b'worker-x'
            b_body = (
                b'\x00\x00'
                + struct.pack('!HH', 0, 4)
                + struct.pack('!i', len(p0)) + p0
                + struct.pack('!i', len(p1)) + p1
                + struct.pack('!i', len(p2)) + p2
                + struct.pack('!i', len(p3)) + p3
                + struct.pack('!H', 0)
            )
            w.write(b'B' + struct.pack('!I', 4 + len(b_body)) + b_body)
            # Sync
            w.write(b'S' + struct.pack('!I', 4))
            await w.drain()
            rfq = await r.readexactly(6)
            assert rfq == b'Z\x00\x00\x00\x05I'
            w.close()
            await w.wait_closed()
            await asyncio.sleep(0.05)

            assert len(tap.events) == 1
            ev = tap.events[0]
            assert ev.worker_id == 'worker-x'
            assert ev.rows == 2
            assert ev.envelope_bytes == 8
        finally:
            await tap.stop()
            upstream.close()
            await upstream.wait_closed()

    asyncio.run(_exercise())


def test_l49_compose_manifest_plan_and_readme_contracts() -> None:
    compose_text = (REPO_ROOT / 'faults' / 'tier2' / 'compose.yaml').read_text(encoding='utf-8')
    assert not re.search(r'^\s*ports\s*:', compose_text, re.MULTILINE)
    for svc in (
        'pgbouncer-l49:',
        'l49-wire-tap:',
        'worker-l49-1:',
        'worker-l49-2:',
        'worker-l49-3:',
        'worker-l49-4:',
    ):
        assert svc in compose_text
    assert 'docker.io/edoburu/pgbouncer:v1.24.1-p1@sha256:' in compose_text

    expected_ids = {
        'L49-bytes-fill',
        'L49-count-fill',
        'L49-above-budget',
        'L49-past-span',
    }
    loaded = load_manifest(REPO_ROOT / 'faults' / 'manifest.toml')
    assert isinstance(loaded, Ok), loaded
    entries = {e.id: e for e in loaded.value.entries if e.id in expected_ids}
    assert set(entries.keys()) == expected_ids
    for e in entries.values():
        assert e.cell == 'task-end-survives-outage/failover-under-load'
        assert e.runner is RunnerKind.HARNESS_ROW
        assert e.requires == (Requirement.DOCKER_TIER2,)

    markers = _extract_fault_row_markers(REPO_ROOT)
    for row_id in expected_ids:
        assert row_id in markers

    script_path = REPO_ROOT / '.github' / 'scripts' / 'group_verify.py'
    if script_path.is_file():
        mod_name = '_group_verify_l49_contract'
        spec = importlib.util.spec_from_file_location(mod_name, script_path)
        assert spec is not None and spec.loader is not None
        gv_mod = importlib.util.module_from_spec(spec)
        sys.modules[mod_name] = gv_mod
        try:
            spec.loader.exec_module(gv_mod)
            planned = gv_mod.plan_fault_rows(
                REPO_ROOT,
                'L49-bytes-fill,L49-count-fill,L49-above-budget,L49-past-span',
                gv_mod.FaultProfileChoice.BOTH,
            )
            assert isinstance(planned, gv_mod.Ok), planned
            assert len(planned.value.entries) == 2
            for plan_entry in planned.value.entries:
                assert plan_entry.tier is gv_mod.FaultTier.TIER2
                assert plan_entry.targets == ('faults/tier2/tests/test_l49_failover_under_load.py',)
                assert set(plan_entry.rows) == expected_ids
        finally:
            sys.modules.pop(mod_name, None)

    readme_text = (REPO_ROOT / 'faults' / 'README.md').read_text(encoding='utf-8')
    for row_id in expected_ids:
        assert row_id in readme_text
