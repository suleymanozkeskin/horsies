"""Unit tests for Tier 2 Fault Row L49 (failover under load through PgBouncer)."""

from __future__ import annotations

import asyncio
import configparser
import importlib.util
import re
import struct
import sys
import time
from dataclasses import replace
from pathlib import Path
from collections.abc import Callable
from typing import Any

import pytest

from faults.runner.manifest import Ok, Requirement, RunnerKind, load_manifest
from faults.runner.resolve import _extract_fault_row_markers
from faults.tier1.app import config as cfg
from faults.tier1.app.config import load_profile_timing
from faults.tier1.harness.docker_ctl import ContainerState
from faults.tier1.harness.report import Verdict
from faults.tier2.app.l49_profile import (
    L49_CHILD_POOL_CONNECTIONS,
    L49_FLUSHER_BOUND,
    L49_PARENT_POOL_CONNECTIONS,
    L49_PGBOUNCER_MAX_CLIENTS,
    L49_SEATS_PER_WORKER,
    L49_WORKER_COUNT,
)
from faults.tier2.harness.l49_observe import (
    NO_SPAN_ENDED_EVENT,
    RECORDED_BY_NOT_CAPTURED,
    HeldEndRead,
    LostHeldEnd,
    NoSpanEndedEvent,
    ParentRssRead,
    ParentRssReadFailed,
    RecordedBy,
    RecordedByNotCaptured,
    SpanEndedEvent,
    SpanEndLastSend,
    SpanEventsPoller,
    SpanEventsRead,
    SpanEventsReadFailed,
    WorkerParentPid,
    WorkerParentPidNotProven,
    WorkerSampleTracker,
    attempt_recorder,
    final_sample,
    lost_held_end_entry,
    lost_held_ends,
    parent_rss_from_gauge,
    parse_proc_status_vmrss,
    parse_span_ended_events,
    read_span_ended_events,
    worker_lifecycle,
    worker_parent_pid,
)
from faults.tier2.harness.verdicts import (
    L49_BYTES_VARIANT_ENDS_PER_WORKER,
    L49AboveBudgetObservation,
    L49Drain,
    L49FailoverFacts,
    L49FinalSample,
    L49FinalSampleMissing,
    L49OutageNotSampled,
    L49OutageSamples,
    L49OversizedEnd,
    L49PastSpanObservation,
    L49ShortFailoverObservation,
    L49Variant,
    L49WorkerEnd,
    L49WorkerObservation,
    OversizedSendProof,
    ParentRssPoint,
    ParentRssPointNotSampled,
    ParentRssSource,
    RssSlope,
    RssSlopeNotComputable,
    Tier2VerdictReason,
    WireTapSummary,
    WorkerLifecycle,
    decide_l49_above_budget_verdict,
    decide_l49_past_span_verdict,
    decide_l49_short_failover_verdict,
    derive_l49_bounds,
    l49_held_landing_s,
    l49_worker_memory_limit_bytes,
    prove_oversized_send,
)
from faults.tier2.harness.wire_tap import (
    RELAY_SHUTDOWN_TIMEOUT_S,
    TAP_STOP_TIMEOUT_S,
    BindDecoded,
    BindNotDecoded,
    BindNotDecodedCause,
    BindNotDecodedCounts,
    FusedWriteEvent,
    L49WorkerMetricsSnapshot,
    PgBouncerPoolAbsent,
    PgBouncerPoolStats,
    PgWireTapServer,
    StatementEnd,
    TapStopped,
    WireTapReadError,
    event_to_wire,
    audit_fused_batches,
    compute_ols_slope,
    count_not_decoded,
    count_sends_above,
    parse_l49_worker_metrics,
    parse_pg_array_dim,
    parse_pgbouncer_show_pools,
    parse_startup_application_name,
    parse_wire_tap_events,
)

REPO_ROOT = Path(__file__).resolve().parents[3]
ShortMutation = Callable[[L49ShortFailoverObservation], L49ShortFailoverObservation]
AboveMutation = Callable[[L49AboveBudgetObservation], L49AboveBudgetObservation]
PastMutation = Callable[[L49PastSpanObservation], L49PastSpanObservation]
CORE_SRC = REPO_ROOT / 'core' / 'src'
FAST_TIMING = load_profile_timing('fast')
DEFAULT_TIMING = load_profile_timing('default-bounds')
MIB = 1024 * 1024
L49_SERVICES = tuple(f'worker-l49-{i}' for i in range(1, L49_WORKER_COUNT + 1))


# --------------------------------------------------------------------------- #
# Pins against core/src and the row's configuration facts
# --------------------------------------------------------------------------- #


def test_finalize_and_pool_mirrors_pinned_to_core() -> None:
    batch_rs = (CORE_SRC / 'worker' / 'finalize_batch.rs').read_text(encoding='utf-8')
    assert f'pub const FUSED_BATCH_MAX_ROWS: usize = {cfg.FUSED_BATCH_MAX_ROWS};' in batch_rs
    assert (
        f'pub(crate) const FUSED_BATCH_MAX_BYTES: ByteSize = '
        f'ByteSize::from_mebibytes({cfg.FUSED_BATCH_MAX_BYTES // MIB});'
    ) in batch_rs
    # A surge flusher starts only when FUSED_BATCH_MAX_ROWS rows wait.
    assert 'self.running.surge < bounds.surge && self.queue.len() >= FUSED_BATCH_MAX_ROWS,' in batch_rs
    assert '.checked_sub(PARENT_POOL_CLAIM_CONNECTIONS)' in batch_rs
    assert 'const STEADY_FLUSHERS: usize = FINALIZE_BATCH_FLUSHERS as usize;' in batch_rs

    batch_tests_rs = (CORE_SRC / 'worker' / 'finalize_batch' / 'tests.rs').read_text(encoding='utf-8')
    assert 'async fn no_surge_flusher_starts_in_the_reconnect_ramp()' in batch_tests_rs

    flush_rs = (CORE_SRC / 'worker' / 'reconnect_flush.rs').read_text(encoding='utf-8')
    assert (
        f'pub(crate) const RECONNECT_JITTER: Duration = '
        f'Duration::from_secs({cfg.RECONNECT_JITTER_MS // 1_000});'
    ) in flush_rs
    assert 'pub(crate) const RECONNECT_RAMP: Duration = RECONNECT_JITTER;' in flush_rs

    sizing_rs = (CORE_SRC / 'core' / 'config' / 'child_sizing.rs').read_text(encoding='utf-8')
    assert f'pub const FINALIZE_BATCH_FLUSHERS: u32 = {cfg.FINALIZE_BATCH_FLUSHERS};' in sizing_rs
    assert f'pub const PARENT_POOL_CLAIM_CONNECTIONS: u32 = {cfg.PARENT_POOL_CLAIM_CONNECTIONS};' in sizing_rs
    assert (
        f'pub const SHARED_ASYNC_SEATS_PER_POOL_CONNECTION: u32 = {cfg.SHARED_ASYNC_SEATS_PER_POOL_CONNECTION};'
    ) in sizing_rs
    assert f'pub const POOL_CONNECTIONS_FLOOR: u32 = {cfg.POOL_CONNECTIONS_FLOOR};' in sizing_rs
    assert (
        f'pub const SHARED_ASYNC_POOL_CONNECTIONS_CAP: u32 = {cfg.SHARED_ASYNC_POOL_CONNECTIONS_CAP};'
    ) in sizing_rs

    pool_rs = (CORE_SRC / 'db' / 'pool.rs').read_text(encoding='utf-8')
    assert (
        f'pub const WORKER_RESERVED_CONNECTIONS: NonZeroU32 = '
        f'match NonZeroU32::new({cfg.WORKER_RESERVED_CONNECTIONS}) {{'
    ) in pool_rs
    assert 'Reserve::KeepFree(kept) => self.size.get() - kept.get(),' in pool_rs

    beats_rs = (CORE_SRC / 'worker' / 'runner_beats.rs').read_text(encoding='utf-8')
    assert (
        f'sizing: PoolSizing::new({cfg.RUNNER_HEARTBEAT_POOL_CONNECTIONS}, Reserve::NoReserve)'
    ) in beats_rs

    span_rs = (CORE_SRC / 'worker' / 'end_write_span.rs').read_text(encoding='utf-8')
    assert 'SingleSendSpan(statement_bound.min(finalizing_stale_threshold))' in span_rs


def test_l49_profile_derives_pools_flushers_and_the_pgbouncer_pool() -> None:
    assert cfg.shared_async_pool_connections(L49_SEATS_PER_WORKER) == L49_CHILD_POOL_CONNECTIONS == 2
    assert cfg.finalize_flusher_bound(L49_PARENT_POOL_CONNECTIONS) == L49_FLUSHER_BOUND == 5
    with pytest.raises(ValueError):
        cfg.finalize_flusher_bound(cfg.WORKER_RESERVED_CONNECTIONS + cfg.PARENT_POOL_CLAIM_CONNECTIONS)
    with pytest.raises(ValueError):
        cfg.shared_async_pool_connections(0)
    assert L49_PGBOUNCER_MAX_CLIENTS == 44

    # maxwait < I holds by configuration: PgBouncer has a server connection for every client.
    ini = configparser.ConfigParser()
    ini.read(REPO_ROOT / 'faults' / 'tier2' / 'pgbouncer' / 'pgbouncer-l49.ini', encoding='utf-8')
    assert ini.getint('pgbouncer', 'default_pool_size') == L49_PGBOUNCER_MAX_CLIENTS
    assert ini.getint('pgbouncer', 'reserve_pool_size') == 0
    assert ini.getint('pgbouncer', 'max_client_conn') >= L49_PGBOUNCER_MAX_CLIENTS
    assert ini.get('pgbouncer', 'pool_mode') == 'transaction'

    # RECONNECT_RAMP is not exercised: one worker queues at most its held ends plus its tasks in
    # flight (2 x seats), below the surge threshold.
    assert 2 * L49_SEATS_PER_WORKER < cfg.FUSED_BATCH_MAX_ROWS


def test_derive_l49_bounds_both_profiles() -> None:
    fast = derive_l49_bounds(FAST_TIMING)
    assert fast.held_budget_bytes == 32 * MIB
    assert fast.share_bytes == 2 * MIB
    assert fast.bytes_variant_gate_close_ends == 8
    assert fast.held_budget_bytes - 8 * fast.bytes_variant_payload_bytes < fast.share_bytes
    assert fast.above_budget_payload_bytes == 40 * MIB
    assert fast.parent_rss_growth_bound_bytes == (32 + 4 + 40) * MIB
    assert fast.parent_rss_source is ParentRssSource.WORKER_GAUGE
    assert fast.statement_bound_s == 1.0
    assert fast.single_send_end_bound_s == 11.0
    assert fast.short_outage_s == 15.0
    assert fast.short_outage_s < fast.held_span_s < fast.past_span_outage_s

    default = derive_l49_bounds(DEFAULT_TIMING)
    assert default.held_budget_bytes == 256 * MIB
    assert default.share_bytes == 16 * MIB
    assert default.above_budget_payload_bytes == 300 * MIB
    assert default.parent_rss_growth_bound_bytes == (256 + 4 + 40) * MIB
    assert default.parent_rss_source is ParentRssSource.PROC_STATUS_VMRSS
    assert default.statement_bound_s == 30.0
    assert default.single_send_end_bound_s == 40.0
    assert default.short_outage_s == 80.0
    assert default.short_outage_s < default.held_span_s < default.past_span_outage_s


def test_held_landing_keeps_the_short_outage_inside_the_span() -> None:
    assert l49_held_landing_s(outage_s=15.0, held_span_s=25.0) == 24.5
    assert l49_held_landing_s(outage_s=80.0, held_span_s=95.0) == 92.0
    # The row definition's 20 s on fast leaves no time: confirmation at 25 s, the end of the span.
    assert l49_held_landing_s(outage_s=20.0, held_span_s=25.0) > 25.0


def test_worker_memory_limit_derivation() -> None:
    fast = derive_l49_bounds(FAST_TIMING)
    default = derive_l49_bounds(DEFAULT_TIMING)
    assert l49_worker_memory_limit_bytes(
        fast,
        payload_bytes=fast.bytes_variant_payload_bytes,
        results_per_worker=8,
    ) == 512 * MIB + fast.parent_rss_growth_bound_bytes + 5 * 8 * fast.bytes_variant_payload_bytes
    assert l49_worker_memory_limit_bytes(
        default,
        payload_bytes=default.above_budget_payload_bytes,
        results_per_worker=1,
    ) == (512 + 300 + 1500) * MIB


# --------------------------------------------------------------------------- #
# L49-bytes-fill / L49-count-fill decider
# --------------------------------------------------------------------------- #


def _failover() -> L49FailoverFacts:
    return L49FailoverFacts(
        pre_sync_primary_ready=True,
        primary_killed_fenced=True,
        primary_remained_fenced=True,
        standby_promoted_new_timeline=True,
        proxies_repointed_verified=True,
    )


def _clean_tap() -> WireTapSummary:
    return WireTapSummary(statements=16, decoded_statements=16, violating_batches=0, events_dropped=0, unexpected_errors=0)


def _final(**overrides: Any) -> L49FinalSample:
    base = L49FinalSample(held_ends=0, held_bytes=0, unheld_ends_delta=0, span_ended_delta=0, queue_full_delta=0)
    return replace(base, **overrides)


def _clean_workers(*, profile: str = 'fast', variant: L49Variant = L49Variant.BYTES_FILL) -> tuple[L49WorkerObservation, ...]:
    bounds = derive_l49_bounds(FAST_TIMING if profile == 'fast' else DEFAULT_TIMING)
    match variant:
        case L49Variant.BYTES_FILL:
            ends, peak_bytes = 8, 8 * bounds.bytes_variant_payload_bytes
        case L49Variant.COUNT_FILL:
            ends, peak_bytes = 16, 16 * bounds.count_variant_payload_bytes
    return tuple(
        L49WorkerObservation(
            service=svc,
            lifecycle=WorkerLifecycle.STAYED_UP,
            outage=L49OutageSamples(
                count=40,
                peak_held_ends=ends,
                peak_held_bytes=peak_bytes,
                parent_rss_growth_bytes=peak_bytes + 4 * MIB,
                parent_rss_holding=ParentRssPoint(rss_bytes=peak_bytes + 200 * MIB, growth_bytes=peak_bytes + 3 * MIB),
                parent_rss_flush_peak=ParentRssPoint(rss_bytes=peak_bytes + 201 * MIB, growth_bytes=peak_bytes + 4 * MIB),
                child_rss_slope=RssSlope(bytes_per_end=64_000.0),
                drain=L49Drain.DRAINED_WITHIN_SPAN,
            ),
            final=_final(),
        )
        for svc in L49_SERVICES
    )


def _clean_short_obs(*, profile: str = 'fast', variant: L49Variant = L49Variant.BYTES_FILL) -> L49ShortFailoverObservation:
    bounds = derive_l49_bounds(FAST_TIMING if profile == 'fast' else DEFAULT_TIMING)
    ends = 8 if variant is L49Variant.BYTES_FILL else 16
    total = L49_WORKER_COUNT * ends
    return L49ShortFailoverObservation(
        variant=variant,
        bounds=bounds,
        failover=_failover(),
        all_64_seats_occupied_pre_fault=True,
        actual_outage_s=bounds.short_outage_s + 0.1,
        wire_tap=_clean_tap(),
        workers=_clean_workers(profile=profile, variant=variant),
        expected_held_tasks=total,
        held_tasks_completed_exact_once=total,
        held_tasks_worker_recorded=total,
        all_remaining_tasks_completed=True,
        setup_failed=False,
        post_fault_error=None,
    )


def _with_worker0(obs: L49ShortFailoverObservation, **overrides: Any) -> L49ShortFailoverObservation:
    return replace(obs, workers=(replace(obs.workers[0], **overrides), *obs.workers[1:]))


def _with_outage0(obs: L49ShortFailoverObservation, **overrides: Any) -> L49ShortFailoverObservation:
    outage = obs.workers[0].outage
    assert isinstance(outage, L49OutageSamples)
    return _with_worker0(obs, outage=replace(outage, **overrides))


def _with_every_child_rss_slope(
    obs: L49ShortFailoverObservation,
    slope: RssSlope | RssSlopeNotComputable,
) -> L49ShortFailoverObservation:
    workers: list[L49WorkerObservation] = []
    for worker in obs.workers:
        assert isinstance(worker.outage, L49OutageSamples)
        workers.append(replace(worker, outage=replace(worker.outage, child_rss_slope=slope)))
    return replace(obs, workers=tuple(workers))


def test_short_failover_green_for_both_profiles_and_variants() -> None:
    for profile in ('fast', 'default-bounds'):
        for variant in L49Variant:
            res = decide_l49_short_failover_verdict(_clean_short_obs(profile=profile, variant=variant))
            assert res.verdict is Verdict.GREEN, (profile, variant)
            assert res.reason == Tier2VerdictReason.ALL_CHECKS_PASSED.value
            assert res.fault_proof is not None
            assert res.fault_proof.endswith('failed=[]')
            assert 'remaining_completed=True' in res.fault_proof
            assert 'child_rss_slope_diagnostics=64000, ' in res.fault_proof
            assert 'span_ended=[0, 0, 0, 0], ' in res.fault_proof


def test_short_failover_proof_names_the_parent_rss_points_and_source() -> None:
    res = decide_l49_short_failover_verdict(_clean_short_obs(profile='default-bounds'))
    peak = 8 * derive_l49_bounds(DEFAULT_TIMING).bytes_variant_payload_bytes
    assert res.fault_proof is not None
    assert (
        f'(source=proc_status_vmrss,holding={peak + 3 * MIB},flush_peak={peak + 4 * MIB})'
    ) in res.fault_proof


def test_short_failover_setup_failed_wins() -> None:
    res = decide_l49_short_failover_verdict(replace(_clean_short_obs(), setup_failed=True, post_fault_error='x'))
    assert res.verdict is Verdict.SETUP_FAILED


_SHORT_FAILOVER_INCONCLUSIVE_BEFORE_RED_CASES: list[tuple[ShortMutation, Tier2VerdictReason]] = [
    (lambda o: replace(o, post_fault_error='err'), Tier2VerdictReason.POST_FAULT_HARNESS_ERROR),
    (lambda o: replace(o, failover=replace(o.failover, pre_sync_primary_ready=False)), Tier2VerdictReason.SYNC_PRECONDITION_NOT_MET),
    (lambda o: replace(o, all_64_seats_occupied_pre_fault=False), Tier2VerdictReason.WORKER_LOAD_NOT_PROVEN),
    (lambda o: replace(o, workers=o.workers[:3]), Tier2VerdictReason.WORKER_LOAD_NOT_PROVEN),
    (lambda o: replace(o, failover=replace(o.failover, primary_killed_fenced=False)), Tier2VerdictReason.PRIMARY_FENCE_BROKEN),
    (lambda o: replace(o, failover=replace(o.failover, primary_remained_fenced=False)), Tier2VerdictReason.PRIMARY_FENCE_BROKEN),
    (lambda o: replace(o, failover=replace(o.failover, standby_promoted_new_timeline=False)), Tier2VerdictReason.STANDBY_PROMOTION_NOT_PROVEN),
    (lambda o: replace(o, failover=replace(o.failover, proxies_repointed_verified=False)), Tier2VerdictReason.PROXY_TRANSITION_NOT_PROVEN),
    (lambda o: replace(o, actual_outage_s=None), Tier2VerdictReason.OUTAGE_WINDOW_NOT_IN_BOUNDS),
    (lambda o: replace(o, actual_outage_s=2.0), Tier2VerdictReason.OUTAGE_WINDOW_NOT_IN_BOUNDS),
    (lambda o: replace(o, actual_outage_s=o.bounds.held_span_s), Tier2VerdictReason.OUTAGE_WINDOW_NOT_IN_BOUNDS),
    (lambda o: _with_worker0(o, outage=L49OutageNotSampled(scrape_failures=70)), Tier2VerdictReason.WORKER_OUTAGE_SAMPLE_MISSING),
    (lambda o: _with_worker0(o, final=L49FinalSampleMissing(scrape_failures=3)), Tier2VerdictReason.WORKER_FINAL_SAMPLE_MISSING),
    (lambda o: _with_outage0(o, drain=L49Drain.NOT_SAMPLED_AT_SPAN_END), Tier2VerdictReason.WORKER_DRAIN_SAMPLE_MISSING),
    (lambda o: replace(o, wire_tap=replace(o.wire_tap, decoded_statements=0)), Tier2VerdictReason.WIRE_TAP_NOT_PROVEN),
    (lambda o: replace(o, wire_tap=replace(o.wire_tap, events_dropped=1)), Tier2VerdictReason.WIRE_TAP_NOT_PROVEN),
    (lambda o: replace(o, wire_tap=replace(o.wire_tap, unexpected_errors=1)), Tier2VerdictReason.WIRE_TAP_NOT_PROVEN),
    (lambda o: _with_outage0(o, parent_rss_holding=ParentRssPointNotSampled(read_failures=4)), Tier2VerdictReason.RSS_SAMPLE_NOT_PROVEN),
    (lambda o: _with_outage0(o, parent_rss_flush_peak=ParentRssPointNotSampled(read_failures=4)), Tier2VerdictReason.RSS_SAMPLE_NOT_PROVEN),
]


@pytest.mark.parametrize(('mutate', 'reason'), _SHORT_FAILOVER_INCONCLUSIVE_BEFORE_RED_CASES)
def test_short_failover_inconclusive_before_red(mutate: ShortMutation, reason: Tier2VerdictReason) -> None:
    # Each gate also carries a product violation: INCONCLUSIVE is checked first.
    obs = mutate(replace(_clean_short_obs(), wire_tap=replace(_clean_tap(), violating_batches=2)))
    res = decide_l49_short_failover_verdict(obs)
    assert res.verdict is Verdict.INCONCLUSIVE
    assert res.reason == reason.value
    assert res.fault_proof is None


@pytest.mark.parametrize('lifecycle', [WorkerLifecycle.OOM_KILLED, WorkerLifecycle.EXITED_OR_RESTARTED])
def test_short_failover_worker_not_up_is_red_before_sample_gaps(lifecycle: WorkerLifecycle) -> None:
    obs = _with_worker0(
        _clean_short_obs(),
        lifecycle=lifecycle,
        outage=L49OutageNotSampled(scrape_failures=9),
        final=L49FinalSampleMissing(scrape_failures=3),
    )
    res = decide_l49_short_failover_verdict(obs)
    assert res.verdict is Verdict.RED
    assert res.reason == Tier2VerdictReason.PRODUCT_DEFECT.value
    assert res.fault_proof is not None and f'worker-l49-1={lifecycle.value}' in res.fault_proof


_SHORT_FAILOVER_BYTES_FILL_RED_PATHS_CASES: list[tuple[ShortMutation, str]] = [
    (lambda o: replace(o, wire_tap=replace(o.wire_tap, violating_batches=1)), 'row:batch_caps'),
    (lambda o: replace(o, held_tasks_completed_exact_once=31), 'row:held_stored_once'),
    (lambda o: replace(o, held_tasks_worker_recorded=31), 'row:held_worker_recorded'),
    (lambda o: replace(o, all_remaining_tasks_completed=False), 'row:remaining_completed'),
    (lambda o: _with_outage0(o, peak_held_ends=17), 'worker-l49-1:held_ends_cap'),
    (lambda o: _with_outage0(o, peak_held_ends=7), 'worker-l49-1:fill'),
    (lambda o: _with_outage0(o, peak_held_bytes=33 * MIB), 'worker-l49-1:held_bytes_cap'),
    (lambda o: _with_outage0(o, peak_held_bytes=29 * MIB), 'worker-l49-1:fill'),
    (lambda o: _with_outage0(o, parent_rss_growth_bytes=90 * MIB), 'worker-l49-1:parent_rss_growth'),
    (lambda o: _with_outage0(o, drain=L49Drain.HELD_AT_SPAN_END), 'worker-l49-1:drain'),
    # An end given up at its span end also drains the held count: only this claim sees it.
    (lambda o: _with_worker0(o, final=_final(span_ended_delta=3)), 'worker-l49-1:span_ended'),
    (lambda o: _with_worker0(o, final=_final(held_ends=1)), 'worker-l49-1:final_held_ends'),
    (lambda o: _with_worker0(o, final=_final(held_bytes=1)), 'worker-l49-1:final_held_bytes'),
    (lambda o: _with_worker0(o, final=_final(queue_full_delta=1)), 'worker-l49-1:queue_full'),
]


@pytest.mark.parametrize(('mutate', 'failed_claim'), _SHORT_FAILOVER_BYTES_FILL_RED_PATHS_CASES)
def test_short_failover_bytes_fill_red_paths(mutate: ShortMutation, failed_claim: str) -> None:
    res = decide_l49_short_failover_verdict(mutate(_clean_short_obs()))
    assert res.verdict is Verdict.RED
    assert res.reason == Tier2VerdictReason.PRODUCT_DEFECT.value
    assert res.fault_proof is not None
    # The proof names the one failed claim and its worker.
    assert res.fault_proof.endswith(f'failed=[{failed_claim}]')


def test_short_failover_proof_names_every_failed_claim_with_its_worker() -> None:
    obs = _clean_short_obs(profile='default-bounds')
    third = obs.workers[2]
    assert isinstance(third.outage, L49OutageSamples)
    slow = replace(third.outage, child_rss_slope=RssSlope(bytes_per_end=34_492_872.0), drain=L49Drain.HELD_AT_SPAN_END)
    obs = replace(
        obs,
        workers=(*obs.workers[:2], replace(third, outage=slow, final=_final(span_ended_delta=2)), *obs.workers[3:]),
        all_remaining_tasks_completed=False,
    )
    res = decide_l49_short_failover_verdict(obs)
    assert res.verdict is Verdict.RED
    assert res.fault_proof is not None
    assert res.fault_proof.endswith(
        'failed=[worker-l49-3:drain, worker-l49-3:span_ended, row:remaining_completed]',
    )
    assert 'child_rss_slope_diagnostics=34492872, ' in res.fault_proof
    assert 'span_ended=[0, 0, 2, 0], ' in res.fault_proof
    assert 'remaining_completed=False' in res.fault_proof


@pytest.mark.parametrize(
    'slope',
    [RssSlope(bytes_per_end=40_082_615.0), RssSlope(bytes_per_end=-222_252.0), RssSlopeNotComputable(samples=1)],
)
def test_short_failover_child_rss_slope_is_diagnostics_only(slope: RssSlope | RssSlopeNotComputable) -> None:
    # The child reads its RSS while the result of the end is alive: the slope is printed, never judged.
    for variant in L49Variant:
        res = decide_l49_short_failover_verdict(_with_every_child_rss_slope(_clean_short_obs(variant=variant), slope))
        assert res.verdict is Verdict.GREEN, (variant, slope)
        assert res.fault_proof is not None
        printed = f'{slope.bytes_per_end:.0f}' if isinstance(slope, RssSlope) else 'not_computable'
        assert f'child_rss_slope_diagnostics={printed}, ' in res.fault_proof
        assert res.fault_proof.endswith('failed=[]')


def test_short_failover_span_ended_claim_for_both_variants() -> None:
    # The signature of a given-up end: the worker drained (held count 0) and stayed up, the counter rose.
    for variant in L49Variant:
        obs = _clean_short_obs(variant=variant)
        fourth = obs.workers[3]
        obs = replace(obs, workers=(*obs.workers[:3], replace(fourth, final=_final(span_ended_delta=1))))
        res = decide_l49_short_failover_verdict(obs)
        assert res.verdict is Verdict.RED, variant
        assert res.reason == Tier2VerdictReason.PRODUCT_DEFECT.value
        assert res.fault_proof is not None
        assert res.fault_proof.endswith('failed=[worker-l49-4:span_ended]')


def test_short_failover_count_fill_needs_sixteen_held_ends() -> None:
    obs = _with_outage0(_clean_short_obs(variant=L49Variant.COUNT_FILL), peak_held_ends=15)
    assert decide_l49_short_failover_verdict(obs).verdict is Verdict.RED


# --------------------------------------------------------------------------- #
# L49-above-budget decider
# --------------------------------------------------------------------------- #


def _oversized(**overrides: Any) -> tuple[L49OversizedEnd, ...]:
    return tuple(
        replace(
            L49OversizedEnd(
                service=svc,
                send_proof=OversizedSendProof.SPAN_ENDED_BEFORE_REPOINT,
                sends_on_wire=1,
                span_ended_event=True,
                recovered_worker_crashed=True,
                single_attempt=True,
            ),
            **(overrides if svc == L49_SERVICES[0] else {}),
        )
        for svc in L49_SERVICES
    )


def _worker_ends(**final_overrides: Any) -> tuple[L49WorkerEnd, ...]:
    return tuple(
        L49WorkerEnd(
            service=svc,
            lifecycle=WorkerLifecycle.STAYED_UP,
            final=_final(**{'unheld_ends_delta': 1, **(final_overrides if svc == L49_SERVICES[0] else {})}),
        )
        for svc in L49_SERVICES
    )


def _clean_above_obs(*, profile: str = 'fast') -> L49AboveBudgetObservation:
    return L49AboveBudgetObservation(
        bounds=derive_l49_bounds(FAST_TIMING if profile == 'fast' else DEFAULT_TIMING),
        failover=_failover(),
        all_64_seats_occupied_pre_fault=True,
        oversized_ends=_oversized(),
        workers=_worker_ends(),
        span_events_read=True,
        wire_tap=_clean_tap(),
        reaper_alive_zero_restarts=True,
        setup_failed=False,
        post_fault_error=None,
    )


def test_above_budget_green_and_setup_failed() -> None:
    for profile in ('fast', 'default-bounds'):
        res = decide_l49_above_budget_verdict(_clean_above_obs(profile=profile))
        assert res.verdict is Verdict.GREEN
        assert res.fault_proof
    proofs = _oversized(send_proof=OversizedSendProof.UNHELD_COUNTED_BEFORE_SEND_BOUND)
    assert decide_l49_above_budget_verdict(replace(_clean_above_obs(), oversized_ends=proofs)).verdict is Verdict.GREEN
    assert decide_l49_above_budget_verdict(replace(_clean_above_obs(), setup_failed=True)).verdict is Verdict.SETUP_FAILED


def test_above_budget_send_after_the_repoint_is_inconclusive_not_red() -> None:
    # An oversized end sent after the repoint succeeded: no span-ended event, COMPLETED, not recovered.
    late = _oversized(
        send_proof=OversizedSendProof.NOT_PROVEN,
        span_ended_event=False,
        recovered_worker_crashed=False,
    )
    res = decide_l49_above_budget_verdict(replace(_clean_above_obs(), oversized_ends=late))
    assert res.verdict is Verdict.INCONCLUSIVE
    assert res.reason == Tier2VerdictReason.OVERSIZED_SEND_NOT_PROVEN_IN_OUTAGE.value


_ABOVE_BUDGET_INCONCLUSIVE_PATHS_CASES: list[tuple[AboveMutation, Tier2VerdictReason]] = [
    (lambda o: replace(o, post_fault_error='err'), Tier2VerdictReason.POST_FAULT_HARNESS_ERROR),
    (lambda o: replace(o, failover=replace(o.failover, pre_sync_primary_ready=False)), Tier2VerdictReason.SYNC_PRECONDITION_NOT_MET),
    (lambda o: replace(o, all_64_seats_occupied_pre_fault=False), Tier2VerdictReason.WORKER_LOAD_NOT_PROVEN),
    (lambda o: replace(o, oversized_ends=o.oversized_ends[:3]), Tier2VerdictReason.WORKER_LOAD_NOT_PROVEN),
    (lambda o: replace(o, workers=o.workers[:3]), Tier2VerdictReason.WORKER_LOAD_NOT_PROVEN),
    (lambda o: replace(o, failover=replace(o.failover, primary_remained_fenced=False)), Tier2VerdictReason.PRIMARY_FENCE_BROKEN),
    (lambda o: replace(o, failover=replace(o.failover, standby_promoted_new_timeline=False)), Tier2VerdictReason.STANDBY_PROMOTION_NOT_PROVEN),
    (lambda o: replace(o, failover=replace(o.failover, proxies_repointed_verified=False)), Tier2VerdictReason.PROXY_TRANSITION_NOT_PROVEN),
    (lambda o: replace(o, workers=(replace(o.workers[0], final=L49FinalSampleMissing(scrape_failures=3)), *o.workers[1:])), Tier2VerdictReason.WORKER_FINAL_SAMPLE_MISSING),
    (lambda o: replace(o, span_events_read=False), Tier2VerdictReason.SPAN_EVENTS_NOT_READ),
    (lambda o: replace(o, wire_tap=replace(o.wire_tap, events_dropped=3)), Tier2VerdictReason.WIRE_TAP_NOT_PROVEN),
]


@pytest.mark.parametrize(('mutate', 'reason'), _ABOVE_BUDGET_INCONCLUSIVE_PATHS_CASES)
def test_above_budget_inconclusive_paths(mutate: AboveMutation, reason: Tier2VerdictReason) -> None:
    obs = mutate(replace(_clean_above_obs(), wire_tap=replace(_clean_tap(), violating_batches=1)))
    res = decide_l49_above_budget_verdict(obs)
    assert res.verdict is Verdict.INCONCLUSIVE
    assert res.reason == reason.value


_ABOVE_BUDGET_RED_PATHS_CASES: list[AboveMutation] = [
    lambda o: replace(o, workers=(replace(o.workers[0], lifecycle=WorkerLifecycle.OOM_KILLED, final=L49FinalSampleMissing(scrape_failures=3)), *o.workers[1:])),
    lambda o: replace(o, workers=_worker_ends(unheld_ends_delta=0)),
    lambda o: replace(o, workers=_worker_ends(queue_full_delta=1)),
    lambda o: replace(o, workers=_worker_ends(held_ends=1)),
    lambda o: replace(o, oversized_ends=_oversized(span_ended_event=False)),
    lambda o: replace(o, oversized_ends=_oversized(recovered_worker_crashed=False)),
    lambda o: replace(o, oversized_ends=_oversized(single_attempt=False)),
    lambda o: replace(o, oversized_ends=_oversized(sends_on_wire=2)),
    lambda o: replace(o, wire_tap=replace(o.wire_tap, violating_batches=1)),
    lambda o: replace(o, reaper_alive_zero_restarts=False),
]


@pytest.mark.parametrize('mutate', _ABOVE_BUDGET_RED_PATHS_CASES)
def test_above_budget_red_paths(mutate: AboveMutation) -> None:
    res = decide_l49_above_budget_verdict(mutate(_clean_above_obs()))
    assert res.verdict is Verdict.RED
    assert res.fault_proof


def test_prove_oversized_send_paths() -> None:
    bound = derive_l49_bounds(FAST_TIMING).single_send_end_bound_s
    assert prove_oversized_send(
        span_ended_before_repoint=True,
        unheld_counted_at_mono=None,
        repoint_mono=1.0,
        single_send_end_bound_s=bound,
    ) is OversizedSendProof.SPAN_ENDED_BEFORE_REPOINT
    assert prove_oversized_send(
        span_ended_before_repoint=False,
        unheld_counted_at_mono=100.0,
        repoint_mono=100.0 + bound,
        single_send_end_bound_s=bound,
    ) is OversizedSendProof.UNHELD_COUNTED_BEFORE_SEND_BOUND
    assert prove_oversized_send(
        span_ended_before_repoint=False,
        unheld_counted_at_mono=100.0,
        repoint_mono=100.0 + bound - 0.01,
        single_send_end_bound_s=bound,
    ) is OversizedSendProof.NOT_PROVEN
    assert prove_oversized_send(
        span_ended_before_repoint=False,
        unheld_counted_at_mono=None,
        repoint_mono=1_000.0,
        single_send_end_bound_s=bound,
    ) is OversizedSendProof.NOT_PROVEN


# --------------------------------------------------------------------------- #
# L49-past-span decider
# --------------------------------------------------------------------------- #


def _clean_past_span_obs(*, profile: str = 'fast') -> L49PastSpanObservation:
    bounds = derive_l49_bounds(FAST_TIMING if profile == 'fast' else DEFAULT_TIMING)
    total = L49_WORKER_COUNT * L49_BYTES_VARIANT_ENDS_PER_WORKER
    return L49PastSpanObservation(
        bounds=bounds,
        failover=_failover(),
        actual_pgbouncer_outage_s=bounds.past_span_outage_s + 0.2,
        expected_cut_tasks=total,
        peak_held_ends_total=total,
        span_ended_events_count=total,
        span_events_read=True,
        recovered_worker_crashed_by_recovery=total,
        single_attempt_count=total,
        workers=tuple(
            L49WorkerEnd(service=svc, lifecycle=WorkerLifecycle.STAYED_UP, final=_final(span_ended_delta=8))
            for svc in L49_SERVICES
        ),
        reaper_alive_zero_restarts=True,
        setup_failed=False,
        post_fault_error=None,
    )


def test_past_span_green_and_setup_failed() -> None:
    for profile in ('fast', 'default-bounds'):
        assert decide_l49_past_span_verdict(_clean_past_span_obs(profile=profile)).verdict is Verdict.GREEN
    assert decide_l49_past_span_verdict(replace(_clean_past_span_obs(), setup_failed=True)).verdict is Verdict.SETUP_FAILED


_PAST_SPAN_INCONCLUSIVE_PATHS_CASES: list[tuple[PastMutation, Tier2VerdictReason]] = [
    (lambda o: replace(o, post_fault_error='err'), Tier2VerdictReason.POST_FAULT_HARNESS_ERROR),
    (lambda o: replace(o, workers=o.workers[:3]), Tier2VerdictReason.WORKER_LOAD_NOT_PROVEN),
    (lambda o: replace(o, failover=replace(o.failover, pre_sync_primary_ready=False)), Tier2VerdictReason.SYNC_PRECONDITION_NOT_MET),
    (lambda o: replace(o, failover=replace(o.failover, primary_killed_fenced=False)), Tier2VerdictReason.PRIMARY_FENCE_BROKEN),
    (lambda o: replace(o, failover=replace(o.failover, standby_promoted_new_timeline=False)), Tier2VerdictReason.STANDBY_PROMOTION_NOT_PROVEN),
    (lambda o: replace(o, failover=replace(o.failover, proxies_repointed_verified=False)), Tier2VerdictReason.PROXY_TRANSITION_NOT_PROVEN),
    (lambda o: replace(o, actual_pgbouncer_outage_s=None), Tier2VerdictReason.OUTAGE_WINDOW_NOT_IN_BOUNDS),
    (lambda o: replace(o, actual_pgbouncer_outage_s=o.bounds.held_span_s), Tier2VerdictReason.OUTAGE_WINDOW_NOT_IN_BOUNDS),
    (lambda o: replace(o, actual_pgbouncer_outage_s=200.0), Tier2VerdictReason.OUTAGE_WINDOW_NOT_IN_BOUNDS),
    (lambda o: replace(o, peak_held_ends_total=10), Tier2VerdictReason.HELD_ENDS_NOT_PROVEN),
    (lambda o: replace(o, workers=(replace(o.workers[0], final=L49FinalSampleMissing(scrape_failures=3)), *o.workers[1:])), Tier2VerdictReason.WORKER_FINAL_SAMPLE_MISSING),
    (lambda o: replace(o, span_events_read=False), Tier2VerdictReason.SPAN_EVENTS_NOT_READ),
]


@pytest.mark.parametrize(('mutate', 'reason'), _PAST_SPAN_INCONCLUSIVE_PATHS_CASES)
def test_past_span_inconclusive_paths(mutate: PastMutation, reason: Tier2VerdictReason) -> None:
    res = decide_l49_past_span_verdict(mutate(replace(_clean_past_span_obs(), recovered_worker_crashed_by_recovery=0)))
    assert res.verdict is Verdict.INCONCLUSIVE
    assert res.reason == reason.value


_PAST_SPAN_RED_PATHS_CASES: list[PastMutation] = [
    lambda o: replace(o, workers=(replace(o.workers[0], lifecycle=WorkerLifecycle.EXITED_OR_RESTARTED), *o.workers[1:])),
    lambda o: replace(o, workers=(replace(o.workers[0], final=_final(span_ended_delta=7)), *o.workers[1:])),
    lambda o: replace(o, workers=(replace(o.workers[0], final=_final(span_ended_delta=8, held_ends=1)), *o.workers[1:])),
    lambda o: replace(o, workers=(replace(o.workers[0], final=_final(span_ended_delta=8, queue_full_delta=1)), *o.workers[1:])),
    lambda o: replace(o, span_ended_events_count=31),
    lambda o: replace(o, recovered_worker_crashed_by_recovery=31),
    lambda o: replace(o, single_attempt_count=31),
    lambda o: replace(o, reaper_alive_zero_restarts=False),
]


@pytest.mark.parametrize('mutate', _PAST_SPAN_RED_PATHS_CASES)
def test_past_span_red_paths(mutate: PastMutation) -> None:
    res = decide_l49_past_span_verdict(mutate(_clean_past_span_obs()))
    assert res.verdict is Verdict.RED
    assert res.fault_proof


# --------------------------------------------------------------------------- #
# Observation helpers
# --------------------------------------------------------------------------- #


def _span_line(task_id: str, *, last_send: str = 'ROW_UNCHANGED', host: str = 'w1') -> str:
    return f'{{"task_id": "{task_id}", "last_send": "{last_send}", "worker_host": "{host}", "attempt": 1}}'


def test_parse_span_ended_events_paths() -> None:
    ids = frozenset({'a', 'b'})
    event_a = SpanEndedEvent(task_id='a', last_send=SpanEndLastSend.ROW_UNCHANGED, worker_host='w1')
    # A task that is not tracked needs only its task id.
    full = f'{_span_line("a")}\n{{"task_id": "z"}}\n\n'
    assert parse_span_ended_events(full, ids) == SpanEventsRead(events=(event_a,), partial_tail=False)
    assert parse_span_ended_events(full, ids).task_ids == frozenset({'a'})  # type: ignore[union-attr]
    assert parse_span_ended_events('', ids) == SpanEventsRead(events=(), partial_tail=False)
    partial = f'{_span_line("a")}\n{{"task_id": "b'
    assert parse_span_ended_events(partial, ids) == SpanEventsRead(events=(event_a,), partial_tail=True)
    unknown = f'{_span_line("b", last_send="COMMIT_UNKNOWN", host="w2")}\n'
    assert parse_span_ended_events(unknown, ids) == SpanEventsRead(
        events=(SpanEndedEvent(task_id='b', last_send=SpanEndLastSend.COMMIT_UNKNOWN, worker_host='w2'),),
        partial_tail=False,
    )
    assert isinstance(parse_span_ended_events(f'{{"task_id": \n{_span_line("a")}\n', ids), SpanEventsReadFailed)
    assert isinstance(parse_span_ended_events('[1, 2]\n', ids), SpanEventsReadFailed)
    assert isinstance(parse_span_ended_events('{"task_id": 7}\n', ids), SpanEventsReadFailed)
    # A tracked task must carry a known last_send and a string worker_host.
    assert isinstance(parse_span_ended_events('{"task_id": "a"}\n', ids), SpanEventsReadFailed)
    assert isinstance(parse_span_ended_events(f'{_span_line("a", last_send="APPLIED")}\n', ids), SpanEventsReadFailed)
    no_host = '{"task_id": "a", "last_send": "ROW_UNCHANGED", "worker_host": 3}\n'
    assert isinstance(parse_span_ended_events(no_host, ids), SpanEventsReadFailed)


def test_span_events_file_reads_and_poller(tmp_path: Path) -> None:
    path = tmp_path / 'events.jsonl'
    ids = frozenset({'a'})
    event_a = SpanEndedEvent(task_id='a', last_send=SpanEndLastSend.ROW_UNCHANGED, worker_host='w1')
    assert isinstance(read_span_ended_events(path, ids), SpanEventsReadFailed)

    path.write_text(f'{_span_line("a")}\n{{"task_id": "b', encoding='utf-8')
    poller = SpanEventsPoller(path=path, task_ids=ids)
    first = poller.poll()
    assert first == SpanEventsRead(events=(event_a,), partial_tail=True)
    assert isinstance(poller.poll(), SpanEventsReadFailed)
    assert isinstance(poller.final(), SpanEventsReadFailed)

    path.write_text(f'{_span_line("a")}\n{_span_line("b")}\n', encoding='utf-8')
    complete = SpanEventsPoller(path=path, task_ids=ids)
    assert complete.poll() == SpanEventsRead(events=(event_a,), partial_tail=False)
    assert complete.final() == SpanEventsRead(events=(event_a,), partial_tail=False)
    match complete.final():
        case SpanEventsRead(task_ids=task_ids):
            assert task_ids == ids
        case SpanEventsReadFailed():
            pytest.fail('a complete file reads')


def _held_read(task_id: str, *, stored_once: bool = True, **overrides: Any) -> HeldEndRead:
    base = HeldEndRead(
        task_id=task_id,
        service='worker-l49-2',
        status='COMPLETED',
        error_code=None,
        attempts=1,
        recorded_by=RecordedBy(kind='worker'),
        stored_once=stored_once,
    )
    return replace(base, **overrides)


def test_attempt_recorder_paths() -> None:
    assert attempt_recorder('recovery') == RecordedBy(kind='recovery')
    assert attempt_recorder(None) == RecordedByNotCaptured()


def test_lost_held_ends_keep_the_ends_not_stored_once_or_given_up() -> None:
    given_up = _held_read(
        't2',
        stored_once=False,
        status='FAILED',
        error_code='WORKER_CRASHED',
        recorded_by=RecordedBy(kind='recovery'),
    )
    no_event = _held_read('t3', stored_once=False, attempts=2, recorded_by=RecordedByNotCaptured())
    # Stored once, yet given up: an end whose last send committed with a lost answer.
    stored_with_event = _held_read('t4')
    reads = [_held_read('t1'), given_up, no_event, stored_with_event]
    first = SpanEndedEvent(task_id='t2', last_send=SpanEndLastSend.ROW_UNCHANGED, worker_host='w2')
    last = replace(first, last_send=SpanEndLastSend.COMMIT_UNKNOWN)
    t4_event = SpanEndedEvent(task_id='t4', last_send=SpanEndLastSend.COMMIT_UNKNOWN, worker_host='w2')
    lost = lost_held_ends(reads, [first, t4_event, last])
    assert lost == (
        LostHeldEnd(read=given_up, span_end=last),
        LostHeldEnd(read=no_event, span_end=NoSpanEndedEvent()),
        LostHeldEnd(read=stored_with_event, span_end=t4_event),
    )
    assert lost_held_ends([_held_read('t1')], []) == ()


def test_lost_held_end_entry_names_row_recorder_and_last_send() -> None:
    given_up = _held_read(
        't2',
        stored_once=False,
        status='FAILED',
        error_code='WORKER_CRASHED',
        recorded_by=RecordedBy(kind='recovery'),
    )
    event = SpanEndedEvent(task_id='t2', last_send=SpanEndLastSend.COMMIT_UNKNOWN, worker_host='w2')
    assert lost_held_end_entry(LostHeldEnd(read=given_up, span_end=event)) == {
        'task_id': 't2',
        'service': 'worker-l49-2',
        'final_status': 'FAILED',
        'error_code': 'WORKER_CRASHED',
        'attempts': 1,
        'recorded_by': 'recovery',
        'stored_once': False,
        'last_send': 'COMMIT_UNKNOWN',
        'span_ended_event_host': 'w2',
    }
    no_event = _held_read('t3', stored_once=False, recorded_by=RecordedByNotCaptured())
    entry = lost_held_end_entry(LostHeldEnd(read=no_event, span_end=NoSpanEndedEvent()))
    assert entry['last_send'] == NO_SPAN_ENDED_EVENT
    assert entry['recorded_by'] == RECORDED_BY_NOT_CAPTURED
    assert entry['span_ended_event_host'] is None


def _state(*, running: bool, started_at: str = 't0', restart_count: int = 0) -> ContainerState:
    return ContainerState(
        container_id='c',
        name='n',
        hostname='h',
        status='running' if running else 'exited',
        running=running,
        paused=False,
        exit_code=0 if running else 137,
        pid=1,
        started_at=started_at,
        finished_at='',
        restart_count=restart_count,
    )


def test_worker_lifecycle_paths() -> None:
    start = _state(running=True)
    assert worker_lifecycle(start, _state(running=True), oom_killed=False) is WorkerLifecycle.STAYED_UP
    assert worker_lifecycle(start, _state(running=False), oom_killed=True) is WorkerLifecycle.OOM_KILLED
    assert worker_lifecycle(start, _state(running=False), oom_killed=False) is WorkerLifecycle.EXITED_OR_RESTARTED
    assert worker_lifecycle(start, _state(running=True, started_at='t1'), oom_killed=False) is (
        WorkerLifecycle.EXITED_OR_RESTARTED
    )


def _snap(*, held_ends: int, held_bytes: int, parent: int = 100, children: int = 50, unheld: int = 0) -> L49WorkerMetricsSnapshot:
    return L49WorkerMetricsSnapshot(
        held_ends=held_ends,
        held_bytes=held_bytes,
        unheld_ends_total=unheld,
        span_ended_total=0,
        queue_full_total=0,
        parent_rss_bytes=parent,
        children_rss_bytes=children,
        seats_in_use=0,
        claim_passes_claimed=0,
    )


def _gauge_tracker(base: L49WorkerMetricsSnapshot) -> WorkerSampleTracker:
    return WorkerSampleTracker(service='w', baseline=base, parent_rss_baseline_bytes=base.parent_rss_bytes)


def _outage(tracker: WorkerSampleTracker, snap: L49WorkerMetricsSnapshot | None) -> None:
    tracker.record_outage(snap, parent_rss_from_gauge(snap))


def _flush(tracker: WorkerSampleTracker, snap: L49WorkerMetricsSnapshot | None) -> None:
    tracker.record_flush(snap, parent_rss_from_gauge(snap))


def test_worker_sample_tracker_paths() -> None:
    base = _snap(held_ends=0, held_bytes=0)
    nothing = _gauge_tracker(base)
    _outage(nothing, None)
    assert nothing.outage() == L49OutageNotSampled(scrape_failures=1)

    tracker = _gauge_tracker(base)
    _outage(tracker, _snap(held_ends=2, held_bytes=20, parent=150, children=52))
    _outage(tracker, _snap(held_ends=4, held_bytes=40, parent=180, children=54))
    _flush(tracker, _snap(held_ends=1, held_bytes=10))
    outage = tracker.outage()
    assert isinstance(outage, L49OutageSamples)
    assert (outage.peak_held_ends, outage.peak_held_bytes, outage.parent_rss_growth_bytes) == (4, 40, 80)
    assert outage.drain is L49Drain.HELD_AT_SPAN_END
    _flush(tracker, None)
    assert tracker.drain() is L49Drain.NOT_SAMPLED_AT_SPAN_END
    _flush(tracker, _snap(held_ends=0, held_bytes=0))
    assert tracker.drain() is L49Drain.DRAINED_WITHIN_SPAN
    assert isinstance(tracker.child_rss_slope(), RssSlope)

    flat = _gauge_tracker(base)
    _outage(flat, _snap(held_ends=3, held_bytes=30))
    _outage(flat, _snap(held_ends=3, held_bytes=30))
    assert flat.child_rss_slope() == RssSlopeNotComputable(samples=2)

    assert final_sample(base, None, scrape_failures=3) == L49FinalSampleMissing(scrape_failures=3)
    assert final_sample(base, _snap(held_ends=0, held_bytes=0, unheld=2), scrape_failures=0) == L49FinalSample(
        held_ends=0,
        held_bytes=0,
        unheld_ends_delta=2,
        span_ended_delta=0,
        queue_full_delta=0,
    )


def test_worker_sample_tracker_parent_rss_points_come_from_their_windows() -> None:
    base = _snap(held_ends=0, held_bytes=0, parent=100)
    tracker = _gauge_tracker(base)
    # Outage window: the peak (190) is not the holding point; the last reading before the repoint is.
    _outage(tracker, _snap(held_ends=2, held_bytes=20, parent=150))
    _outage(tracker, _snap(held_ends=8, held_bytes=80, parent=190))
    _outage(tracker, _snap(held_ends=8, held_bytes=80, parent=170))
    _outage(tracker, None)
    # Flush window: its own peak, below the outage peak.
    _flush(tracker, _snap(held_ends=4, held_bytes=40, parent=185))
    _flush(tracker, _snap(held_ends=0, held_bytes=0, parent=160))
    outage = tracker.outage()
    assert isinstance(outage, L49OutageSamples)
    assert outage.parent_rss_holding == ParentRssPoint(rss_bytes=170, growth_bytes=70)
    assert outage.parent_rss_flush_peak == ParentRssPoint(rss_bytes=185, growth_bytes=85)
    assert outage.parent_rss_growth_bytes == 90
    assert (tracker.outage_parent_rss_failures, tracker.flush_parent_rss_failures) == (1, 0)


def test_worker_sample_tracker_parent_rss_reads_apart_from_the_scrapes() -> None:
    # The VmRSS source: the baseline and the readings come from /proc, not from the gauge.
    base = _snap(held_ends=0, held_bytes=0, parent=100)
    tracker = WorkerSampleTracker(service='w', baseline=base, parent_rss_baseline_bytes=1_000)
    tracker.record_outage(_snap(held_ends=8, held_bytes=80, parent=999_999), ParentRssReadFailed(cause='exec'))
    tracker.record_flush(_snap(held_ends=0, held_bytes=0, parent=999_999), ParentRssRead(rss_bytes=900))
    outage = tracker.outage()
    assert isinstance(outage, L49OutageSamples)
    assert outage.parent_rss_holding == ParentRssPointNotSampled(read_failures=1)
    assert outage.parent_rss_flush_peak == ParentRssPoint(rss_bytes=900, growth_bytes=-100)
    assert outage.parent_rss_growth_bytes == 0
    assert outage.drain is L49Drain.DRAINED_WITHIN_SPAN


def test_parse_proc_status_vmrss_paths() -> None:
    status = 'Name:\tpython\nVmPeak:\t  900000 kB\nVmRSS:\t  123456 kB\nThreads:\t40\n'
    assert parse_proc_status_vmrss(status) == ParentRssRead(rss_bytes=123_456 * 1_024)
    assert isinstance(parse_proc_status_vmrss('Name:\tkthreadd\nThreads:\t1\n'), ParentRssReadFailed)
    assert isinstance(parse_proc_status_vmrss('VmRSS:\t  12 MB\n'), ParentRssReadFailed)
    assert isinstance(parse_proc_status_vmrss('VmRSS:\t  x kB\n'), ParentRssReadFailed)
    assert isinstance(parent_rss_from_gauge(None), ParentRssReadFailed)
    assert parent_rss_from_gauge(_snap(held_ends=0, held_bytes=0, parent=77)) == ParentRssRead(rss_bytes=77)


def test_worker_parent_pid_paths() -> None:
    assert worker_parent_pid([7, 7, 7]) == WorkerParentPid(pid=7)
    assert worker_parent_pid([7, 8]) == WorkerParentPidNotProven(reported=(7, 8))
    assert worker_parent_pid([1, 1]) == WorkerParentPidNotProven(reported=(1,))
    assert worker_parent_pid([]) == WorkerParentPidNotProven(reported=())


# --------------------------------------------------------------------------- #
# Wire tap: pure parsers
# --------------------------------------------------------------------------- #


def _event(*, app: str = 'fault_l49_w1', bind: int = 100, content: Any = None, end: StatementEnd = StatementEnd.READY_FOR_QUERY) -> FusedWriteEvent:
    return FusedWriteEvent(
        conn_id=1,
        application_name=app,
        bind_body_bytes=bind,
        content=content if content is not None else BindDecoded(rows=1, envelope_bytes=10, worker_id='w'),
        end=end,
        start_mono=1.0,
        end_mono=2.0,
    )


def test_audit_fused_batches_caps() -> None:
    ok = (
        _event(content=BindDecoded(rows=cfg.FUSED_BATCH_MAX_ROWS, envelope_bytes=4 * MIB, worker_id='w')),
        _event(content=BindDecoded(rows=1, envelope_bytes=32 * MIB, worker_id='w')),
        _event(content=BindNotDecoded(cause=BindNotDecodedCause.CONNECTION_ENDED), end=StatementEnd.CONNECTION_CLOSED),
    )
    audit = audit_fused_batches(ok)
    assert (audit.total_statements, audit.decoded_statements, audit.violating_batch_count) == (3, 2, 0)
    assert audit.not_decoded == BindNotDecodedCounts(connection_ended=1, parameter_shape=0)
    assert (audit.max_rows, audit.max_single_row_bytes, audit.max_multi_row_bytes) == (64, 32 * MIB, 4 * MIB)
    bad = (
        _event(content=BindDecoded(rows=2, envelope_bytes=cfg.FUSED_BATCH_MAX_BYTES + 1, worker_id='w')),
        _event(content=BindDecoded(rows=cfg.FUSED_BATCH_MAX_ROWS + 1, envelope_bytes=100, worker_id='w')),
        _event(content=BindDecoded(rows=0, envelope_bytes=0, worker_id='w')),
    )
    assert audit_fused_batches(bad).violating_batch_count == 3


def test_audit_counts_the_statements_not_decoded_per_cause() -> None:
    events = (
        _event(),
        _event(content=BindNotDecoded(cause=BindNotDecodedCause.CONNECTION_ENDED), end=StatementEnd.CONNECTION_CLOSED),
        _event(content=BindNotDecoded(cause=BindNotDecodedCause.CONNECTION_ENDED), end=StatementEnd.CONNECTION_CLOSED),
        _event(content=BindNotDecoded(cause=BindNotDecodedCause.PARAMETER_SHAPE)),
    )
    counts = BindNotDecodedCounts(connection_ended=2, parameter_shape=1)
    assert count_not_decoded(events) == counts
    audit = audit_fused_batches(events)
    assert (audit.total_statements, audit.decoded_statements, audit.not_decoded) == (4, 1, counts)
    assert count_not_decoded(()) == BindNotDecodedCounts(connection_ended=0, parameter_shape=0)


def test_count_sends_above_counts_bind_headers_per_application() -> None:
    events = (
        _event(app='fault_l49_w1', bind=41 * MIB, content=BindNotDecoded(cause=BindNotDecodedCause.CONNECTION_ENDED)),
        _event(app='fault_l49_w1', bind=8 * MIB),
        _event(app='fault_l49_w2', bind=41 * MIB),
        _event(app='fault_l49_w2', bind=41 * MIB),
    )
    assert count_sends_above(events, bind_body_bytes_floor=32 * MIB) == {'fault_l49_w1': 1, 'fault_l49_w2': 2}


def test_wire_events_payload_round_trip_and_refusal() -> None:
    events = (
        _event(),
        _event(content=BindNotDecoded(cause=BindNotDecodedCause.PARAMETER_SHAPE), end=StatementEnd.CONNECTION_CLOSED),
    )
    payload = {
        'events': [event_to_wire(ev) for ev in events],
        'events_dropped': 0,
        'unexpected_errors': 1,
        'unexpected_error_samples': ['conn 1: struct.error: x'],
    }
    parsed = parse_wire_tap_events(payload)
    assert parsed.events == events
    assert parsed.unexpected_errors == 1
    with pytest.raises(WireTapReadError):
        parse_wire_tap_events({'events': [{'conn_id': 1}], 'events_dropped': 0})
    with pytest.raises(WireTapReadError):
        parse_wire_tap_events({**payload, 'events': [{**event_to_wire(events[0]), 'content': {'kind': 'other'}}]})


def test_show_pools_parser_paths() -> None:
    cols = ['database', 'user', 'cl_active', 'cl_waiting', 'maxwait', 'maxwait_us']
    rows = [
        ('pgbouncer', 'pgbouncer', 1, 0, 0, 0),
        ('horsies_faults', 'horsies', 3, 2, 0, 250_000),
        ('horsies_faults', 'other', 1, 1, 1, 0),
    ]
    assert parse_pgbouncer_show_pools(cols, rows) == PgBouncerPoolStats(cl_waiting=3, maxwait_s=1.0)
    assert parse_pgbouncer_show_pools(cols, rows[:1]) == PgBouncerPoolAbsent()
    with pytest.raises(ValueError):
        parse_pgbouncer_show_pools(['database', 'maxwait'], rows)


def test_metrics_array_slope_and_startup_parsers() -> None:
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
    assert (snap.held_ends, snap.held_bytes, snap.unheld_ends_total, snap.span_ended_total) == (8, 33_521_664, 1, 2)
    assert (snap.parent_rss_bytes, snap.children_rss_bytes, snap.seats_in_use, snap.claim_passes_claimed) == (
        90_000_000,
        45_000_000,
        8,
        12,
    )
    assert parse_pg_array_dim(struct.pack('!iiiii', 1, 0, 2950, 7, 1)) == 7
    assert compute_ols_slope([0.0, 2.0, 4.0, 6.0, 8.0], [100.0, 110.0, 120.0, 130.0, 140.0]) == 5.0
    assert compute_ols_slope([1.0, 1.0], [50.0, 60.0]) is None
    assert parse_startup_application_name(b'user\x00horsies\x00application_name\x00fault_l49_w3\x00\x00') == 'fault_l49_w3'
    assert parse_startup_application_name(b'user\x00horsies\x00\x00') == ''


# --------------------------------------------------------------------------- #
# Wire tap: the proxy (runs an asyncio server on 127.0.0.1)
# --------------------------------------------------------------------------- #

FUSED_PARSE_BODY = b'\x00SELECT * FROM horsies_complete_tasks_fused($1,$2,$3,$4,TRUE,$5,$6)\x00' + struct.pack('!H', 0)


def _startup(app: str) -> bytes:
    params = b'user\x00horsies\x00application_name\x00' + app.encode() + b'\x00\x00'
    return struct.pack('!II', 8 + len(params), 196_608) + params


def _fused_bind_body() -> bytes:
    p0 = struct.pack('!iiiii', 1, 0, 2950, 2, 1) + (b'\x00' * 40)
    p1 = b'x' * 8
    p2 = struct.pack('!iiiii', 1, 0, 25, 2, 1) + struct.pack('!i', 3) + b'abc' + struct.pack('!i', 5) + b'defgh'
    p3 = b'worker-x'
    return (
        b'\x00\x00'
        + struct.pack('!HH', 0, 4)
        + struct.pack('!i', len(p0)) + p0
        + struct.pack('!i', len(p1)) + p1
        + struct.pack('!i', len(p2)) + p2
        + struct.pack('!i', len(p3)) + p3
        + struct.pack('!H', 0)
    )


def _message(kind: bytes, body: bytes) -> bytes:
    return kind + struct.pack('!I', 4 + len(body)) + body


class _FakePostgres:
    """Reads the startup packet, answers each Sync with ReadyForQuery, and records its EOF."""

    def __init__(self, *, answer_syncs: bool) -> None:
        self.answer_syncs = answer_syncs
        self.saw_eof = asyncio.Event()
        self.writers: list[asyncio.StreamWriter] = []

    async def handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self.writers.append(writer)
        try:
            hdr = await reader.readexactly(8)
            slen = struct.unpack('!I', hdr[:4])[0]
            if slen > 8:
                await reader.readexactly(slen - 8)
            while True:
                mh = await reader.readexactly(5)
                mlen = struct.unpack('!I', mh[1:5])[0]
                if mlen > 4:
                    await reader.readexactly(mlen - 4)
                if mh[0:1] == b'S' and self.answer_syncs:
                    writer.write(b'Z' + struct.pack('!I', 5) + b'I')
                    await writer.drain()
        except (asyncio.IncompleteReadError, ConnectionError):
            self.saw_eof.set()
        finally:
            writer.close()


async def _tap_with(fake: _FakePostgres) -> tuple[PgWireTapServer, asyncio.Server]:
    upstream = await asyncio.start_server(fake.handle, '127.0.0.1', 0)
    tap = PgWireTapServer(
        listen_host='127.0.0.1',
        listen_port=0,
        upstream_host='127.0.0.1',
        upstream_port=int(upstream.sockets[0].getsockname()[1]),
        control_host='127.0.0.1',
        control_port=0,
    )
    await tap.start()
    return tap, upstream


async def _stop_bounded(tap: PgWireTapServer, upstream: asyncio.Server) -> None:
    started = time.monotonic()
    assert await tap.stop() == TapStopped()
    assert time.monotonic() - started < TAP_STOP_TIMEOUT_S
    upstream.close()
    await asyncio.wait_for(upstream.wait_closed(), timeout=TAP_STOP_TIMEOUT_S)


def test_pg_wire_tap_streams_fused_bind_and_closes_upstream_when_client_closes() -> None:
    async def _exercise() -> None:
        fake = _FakePostgres(answer_syncs=True)
        tap, upstream = await _tap_with(fake)
        try:
            r, w = await asyncio.open_connection('127.0.0.1', tap.bound_listen_port)
            w.write(_startup('fault_l49_w1'))
            w.write(_message(b'P', FUSED_PARSE_BODY))
            bind_body = _fused_bind_body()
            w.write(_message(b'B', bind_body))
            w.write(_message(b'S', b''))
            await w.drain()
            assert await r.readexactly(6) == b'Z\x00\x00\x00\x05I'
            w.close()
            await w.wait_closed()
            # The tap closes the upstream side when the client closes.
            await asyncio.wait_for(fake.saw_eof.wait(), timeout=RELAY_SHUTDOWN_TIMEOUT_S)

            assert len(tap.events) == 1
            ev = tap.events[0]
            assert ev.application_name == 'fault_l49_w1'
            assert ev.bind_body_bytes == len(bind_body)
            assert ev.content == BindDecoded(rows=2, envelope_bytes=8, worker_id='worker-x')
            assert ev.end is StatementEnd.READY_FOR_QUERY
        finally:
            await _stop_bounded(tap, upstream)

    asyncio.run(_exercise())


def test_pg_wire_tap_closes_client_when_upstream_closes() -> None:
    async def _exercise() -> None:
        fake = _FakePostgres(answer_syncs=False)
        tap, upstream = await _tap_with(fake)
        try:
            r, w = await asyncio.open_connection('127.0.0.1', tap.bound_listen_port)
            w.write(_startup('fault_l49_w2'))
            w.write(_message(b'P', FUSED_PARSE_BODY))
            w.write(_message(b'B', _fused_bind_body()))
            w.write(_message(b'S', b''))
            await w.drain()
            for _ in range(50):
                if fake.writers:
                    break
                await asyncio.sleep(0.01)
            await asyncio.sleep(0.05)
            fake.writers[0].close()
            # The client sees EOF once the tap reads the upstream end.
            assert await asyncio.wait_for(r.read(), timeout=RELAY_SHUTDOWN_TIMEOUT_S) == b''
            w.close()
            await w.wait_closed()
            await asyncio.sleep(0.05)
            assert len(tap.events) == 1
            assert tap.events[0].end is StatementEnd.CONNECTION_CLOSED
            assert isinstance(tap.events[0].content, BindDecoded)
        finally:
            await _stop_bounded(tap, upstream)

    asyncio.run(_exercise())


def test_pg_wire_tap_records_a_bind_cut_mid_message() -> None:
    async def _exercise() -> None:
        fake = _FakePostgres(answer_syncs=True)
        tap, upstream = await _tap_with(fake)
        try:
            _r, w = await asyncio.open_connection('127.0.0.1', tap.bound_listen_port)
            w.write(_startup('fault_l49_w3'))
            w.write(_message(b'P', FUSED_PARSE_BODY))
            declared_body = 41 * MIB
            w.write(b'B' + struct.pack('!I', 4 + declared_body) + b'\x00\x00' + struct.pack('!HH', 0, 4))
            await w.drain()
            w.close()
            await w.wait_closed()
            await asyncio.wait_for(fake.saw_eof.wait(), timeout=RELAY_SHUTDOWN_TIMEOUT_S)
            await asyncio.sleep(0.05)
            assert len(tap.events) == 1
            ev = tap.events[0]
            assert ev.application_name == 'fault_l49_w3'
            assert ev.bind_body_bytes == declared_body
            assert ev.content == BindNotDecoded(cause=BindNotDecodedCause.CONNECTION_ENDED)
            assert ev.end is StatementEnd.CONNECTION_CLOSED
            assert count_sends_above(tuple(tap.events), bind_body_bytes_floor=32 * MIB) == {'fault_l49_w3': 1}
        finally:
            await _stop_bounded(tap, upstream)

    asyncio.run(_exercise())


def test_pg_wire_tap_stop_ends_open_connections_within_its_bound() -> None:
    async def _exercise() -> None:
        fake = _FakePostgres(answer_syncs=True)
        tap, upstream = await _tap_with(fake)
        r, w = await asyncio.open_connection('127.0.0.1', tap.bound_listen_port)
        w.write(_startup('fault_l49_w4'))
        await w.drain()
        for _ in range(50):
            if fake.writers:
                break
            await asyncio.sleep(0.01)
        await _stop_bounded(tap, upstream)
        assert fake.saw_eof.is_set()
        assert await asyncio.wait_for(r.read(), timeout=RELAY_SHUTDOWN_TIMEOUT_S) == b''
        w.close()

    asyncio.run(_exercise())


# --------------------------------------------------------------------------- #
# Compose, manifest, plan and README contracts
# --------------------------------------------------------------------------- #


def test_l49_compose_manifest_plan_and_readme_contracts() -> None:
    compose_text = (REPO_ROOT / 'faults' / 'tier2' / 'compose.yaml').read_text(encoding='utf-8')
    assert not re.search(r'^\s*ports\s*:', compose_text, re.MULTILINE)
    for svc in ('pgbouncer-l49:', 'l49-wire-tap:', *(f'{s}:' for s in L49_SERVICES)):
        assert svc in compose_text
    assert 'docker.io/edoburu/pgbouncer:v1.24.1-p1@sha256:' in compose_text
    for i in range(1, L49_WORKER_COUNT + 1):
        assert f'@l49-wire-tap:16432/horsies_faults?sslmode=disable&application_name=fault_l49_w{i}\n' in compose_text

    expected_ids = {'L49-bytes-fill', 'L49-count-fill', 'L49-above-budget', 'L49-past-span'}
    loaded = load_manifest(REPO_ROOT / 'faults' / 'manifest.toml')
    assert isinstance(loaded, Ok), loaded
    entries = {e.id: e for e in loaded.value.entries if e.id in expected_ids}
    assert set(entries.keys()) == expected_ids
    for e in entries.values():
        assert e.cell == 'task-end-survives-outage/failover-under-load'
        assert e.runner is RunnerKind.HARNESS_ROW
        assert e.requires == (Requirement.DOCKER_TIER2,)
    for row_id in ('L49-bytes-fill', 'L49-count-fill'):
        assert 'RECONNECT_RAMP not exercised' in entries[row_id].note
        assert 'no claim while the gate is closed not exercised' in entries[row_id].note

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
    assert 'no_surge_flusher_starts_in_the_reconnect_ramp' in readme_text
    assert '`tier2/harness/wire_tap.py` | `fetch_pgbouncer_pool_stats`' in readme_text
