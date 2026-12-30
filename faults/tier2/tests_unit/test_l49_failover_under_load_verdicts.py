"""Unit tests for Tier 2 Fault Row L49 (failover under load through PgBouncer)."""

from __future__ import annotations

import asyncio
import configparser
import importlib.util
import io
import json
import re
import struct
import sys
import time
import tomllib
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
from faults.tier2.app.l49_parent_memory import (
    PERENNIAL_CHILD_PROCESS_ENV,
    MallInfo2,
    Mallinfo2Counter,
    Mallinfo2Unavailable,
    VmRssRead,
    VmRssReadFailed,
    load_mallinfo2,
    parse_proc_status_vmrss,
    run_parent_memory_sampler,
    sample_line,
    samples_parent_memory,
    start_line,
    stopped_line,
)
from faults.tier2.app.l49_profile import (
    L49_CHILD_POOL_CONNECTIONS,
    L49_FLUSHER_BOUND,
    L49_PARENT_MEMORY_SAMPLER_ENV,
    L49_PARENT_POOL_CONNECTIONS,
    L49_PGBOUNCER_MAX_CLIENTS,
    L49_PGBOUNCER_SERVER_CONNECT_TIMEOUT_S,
    L49_PGBOUNCER_SERVER_LOGIN_RETRY_S,
    L49_SEATS_PER_WORKER,
    L49_WORKER_COUNT,
    l49_parent_memory_log_name,
    read_core_held_end_byte_bounds,
)
from faults.tier2.app.l49_worker_instance import l49_cluster
from faults.tier2.harness.l49_observe import (
    NO_SPAN_ENDED_EVENT,
    RECORDED_BY_NOT_CAPTURED,
    release_waves_when_held,
    AttemptEndedEvent,
    AttemptEndedRead,
    AttemptEndedReadFailed,
    CutEndsAllRead,
    CutEndsNotYetRead,
    HeapInUseReadings,
    HeldEndRead,
    L49WindowMarks,
    LostHeldEnd,
    MemoryReading,
    NoSpanEndedEvent,
    ParentMemoryLog,
    ParentMemoryLogReadFailed,
    RecordedBy,
    RecordedByNotCaptured,
    SpanEndedEvent,
    SpanEndLastSend,
    SpanEventsPoller,
    SpanEventsRead,
    SpanEventsReadFailed,
    SamplerRunning,
    SamplerStopped,
    WorkerParentPid,
    WorkerParentPidNotProven,
    WorkerSampleTracker,
    attempt_recorder,
    claimed_parent_memory,
    cut_end_entries,
    cut_end_row,
    cut_ends,
    cut_ends_read_state,
    final_sample,
    lost_held_end_entry,
    lost_held_ends,
    memory_points,
    parent_memory_diag,
    parse_attempt_ended_events,
    parse_parent_memory_log,
    parse_span_ended_events,
    read_attempt_ended_events,
    read_span_ended_events,
    worker_lifecycle,
    worker_parent_pid,
)
from faults.tier2.harness import verdicts as verdicts_module
from faults.tier2.harness.verdicts import (
    L49_BYTES_VARIANT_ENDS_PER_WORKER,
    L49_ENVELOPE_HEADROOM_BYTES,
    L49_HEAP_IN_USE_FLOOR_MIN_HELD_BYTES,
    L49_HEAP_IN_USE_FLOOR_RATIO,
    L49_HEAP_IN_USE_NOISE_BYTES,
    L49_PAST_SPAN_WAVE_ONE_ENDS_PER_WORKER,
    L49_STATEMENTS_IN_FLIGHT,
    HeapInUseNotCounted,
    L49AboveBudgetObservation,
    L49Bounds,
    L49CutEnd,
    L49CutEndOutcome,
    L49CutEndPlace,
    L49CutEndRow,
    L49CutEnds,
    L49CutNotRepointed,
    L49CutWindow,
    L49Drain,
    L49FailoverFacts,
    L49FinalSample,
    L49FinalSampleMissing,
    L49OutageNotSampled,
    L49OutageSamples,
    L49OversizedEnd,
    L49PastSpanObservation,
    L49PastSpanSelfStopObservation,
    L49PastSpanWorkerStop,
    L49ShortFailoverObservation,
    L49SpanEndedEvent,
    L49SpanEventsNotRead,
    L49SpanStartsNotRead,
    L49Variant,
    L49WorkerEnd,
    L49WorkerObservation,
    OversizedSendProof,
    ParentMemoryAtPoint,
    ParentMemoryNotSampled,
    ParentMemoryPoint,
    ParentMemoryPointNotSampled,
    ParentMemoryPoints,
    ParentMemoryRole,
    ParentMemorySource,
    PostDrainBelowOneResult,
    PostDrainNotClaimed,
    RssSlope,
    RssSlopeNotComputable,
    Tier2VerdictReason,
    WireTapSummary,
    WorkerLifecycle,
    decide_l49_above_budget_verdict,
    decide_l49_past_span_self_stop_verdict,
    decide_l49_past_span_verdict,
    decide_l49_short_failover_verdict,
    derive_l49_bounds,
    derive_l49_past_span_layout,
    derive_l49_past_span_self_stop_window,
    L49_REPOINT_BOUND_S,
    l49_beat_read_bound_s,
    l49_cut_end_outcome,
    l49_cut_end_outcome_allowed,
    l49_cut_end_place,
    l49_held_landing_s,
    l49_parent_memory_bounds,
    l49_parent_memory_role,
    l49_past_span_return_allowance_s,
    l49_past_span_waves,
    l49_release_waves,
    l49_pgbouncer_ready_after_return_s,
    l49_send_span_after_ready_s,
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
from faults.tier2.tests import test_l49_failover_under_load as failover_rows

REPO_ROOT = Path(__file__).resolve().parents[3]
ShortMutation = Callable[[L49ShortFailoverObservation], L49ShortFailoverObservation]
AboveMutation = Callable[[L49AboveBudgetObservation], L49AboveBudgetObservation]
PastMutation = Callable[[L49PastSpanObservation], L49PastSpanObservation]
FAST_TIMING = load_profile_timing('fast')
DEFAULT_TIMING = load_profile_timing('default-bounds')
MIB = 1024 * 1024
L49_SERVICES = tuple(f'worker-l49-{i}' for i in range(1, L49_WORKER_COUNT + 1))


# --------------------------------------------------------------------------- #
# Pins against core/src and the row's configuration facts
# --------------------------------------------------------------------------- #


def test_finalize_and_pool_mirrors_pinned_to_core() -> None:
    batch_rs = (REPO_ROOT / 'core/worker/src/worker/finalize_batch.rs').read_text(encoding='utf-8')
    assert f'pub const END_BATCH_MAX_ROWS: usize = END_BATCH_MAXIMUM;' in batch_rs
    assert (
        f'pub const END_BATCH_MAX_BYTES: ByteSize = '
        f'ByteSize::from_mebibytes({cfg.FUSED_BATCH_MAX_BYTES // MIB});'
    ) in batch_rs
    # A surge flusher starts only when END_BATCH_MAX_ROWS rows wait.
    assert 'if state.queue.len() >= END_BATCH_MAX_ROWS' in batch_rs
    assert 'const STEADY_FLUSHERS: usize = FINALIZE_BATCH_FLUSHERS as usize;' in batch_rs

    batch_tests_rs = (REPO_ROOT / 'core/worker/src/worker/finalize_batch/tests.rs').read_text(encoding='utf-8')
    assert 'async fn a_surge_flusher_starts_only_when_a_full_batch_waits()' in batch_tests_rs

    flush_rs = (REPO_ROOT / 'core/worker/src/worker/reconnect_flush.rs').read_text(encoding='utf-8')
    assert (
        f'pub(crate) const RECONNECT_JITTER: Duration = '
        f'Duration::from_secs({cfg.RECONNECT_JITTER_MS // 1_000});'
    ) in flush_rs
    assert 'pub(crate) const RECONNECT_RAMP: Duration = RECONNECT_JITTER;' in flush_rs

    sizing_rs = (REPO_ROOT / 'core/model/src/core/config/child_sizing.rs').read_text(encoding='utf-8')
    assert f'pub const FINALIZE_BATCH_FLUSHERS: u32 = {cfg.FINALIZE_BATCH_FLUSHERS};' in sizing_rs
    assert f'pub const PARENT_POOL_CLAIM_CONNECTIONS: u32 = {cfg.PARENT_POOL_CLAIM_CONNECTIONS};' in sizing_rs
    assert (
        f'pub const SHARED_ASYNC_SEATS_PER_POOL_CONNECTION: u32 = {cfg.SHARED_ASYNC_SEATS_PER_POOL_CONNECTION};'
    ) in sizing_rs
    assert f'pub const POOL_CONNECTIONS_FLOOR: u32 = {cfg.POOL_CONNECTIONS_FLOOR};' in sizing_rs
    assert (
        f'pub const SHARED_ASYNC_POOL_CONNECTIONS_CAP: u32 = {cfg.SHARED_ASYNC_POOL_CONNECTIONS_CAP};'
    ) in sizing_rs

    pool_rs = (REPO_ROOT / 'core/db/src/db/pool.rs').read_text(encoding='utf-8')
    assert (
        f'pub const WORKER_RESERVED_CONNECTIONS: NonZeroU32 = '
        f'match NonZeroU32::new({cfg.WORKER_RESERVED_CONNECTIONS}) {{'
    ) in sizing_rs
    assert 'Reserve::KeepFree(kept) => self.size.get() - kept.get(),' in pool_rs

    beats_rs = (REPO_ROOT / 'core/worker/src/worker/runner_beats.rs').read_text(encoding='utf-8')
    assert (
        f'sizing: PoolSizing::new({cfg.RUNNER_HEARTBEAT_POOL_CONNECTIONS}, Reserve::NoReserve)'
    ) in beats_rs

    span_rs = (REPO_ROOT / 'core/durable/src/durable/inline_step.rs').read_text(encoding='utf-8')
    assert 'pub const END_RESEND_FIRST_WAIT: Duration = Duration::from_millis(500);' in span_rs
    assert 'pub const END_RESEND_LONGEST_WAIT: Duration = Duration::from_secs(5);' in span_rs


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
    assert fast.statement_bound_s == 1.0
    assert fast.single_send_end_bound_s == 11.0
    assert fast.short_outage_s == 15.0
    assert fast.short_outage_s < fast.held_span_s < fast.past_span.outage_s

    default = derive_l49_bounds(DEFAULT_TIMING)
    assert default.held_budget_bytes == 256 * MIB
    assert default.share_bytes == 16 * MIB
    assert default.above_budget_payload_bytes == 300 * MIB
    assert default.statement_bound_s == 30.0
    assert default.single_send_end_bound_s == 40.0
    assert default.short_outage_s == 80.0
    assert default.short_outage_s < default.held_span_s < default.past_span.outage_s


COUNT_RESULT_BYTES = 64 * 1024 + 4_096


def test_parent_memory_bounds_both_profiles_and_variants() -> None:
    # M + H x 256 KiB + R x 2 x S; flush: + F x 2 x max(8 MiB, S) + P x 2 x 8 MiB while S fits a batch.
    assert L49_STATEMENTS_IN_FLIGHT == cfg.FINALIZE_BATCH_FLUSHERS == 2
    assert (L49_SEATS_PER_WORKER, L49_PARENT_POOL_CONNECTIONS) == (16, 8)
    fast = derive_l49_bounds(FAST_TIMING)
    fast_bytes = l49_parent_memory_bounds(fast, L49Variant.BYTES_FILL)
    assert fast_bytes == fast.bytes_fill_parent_memory
    assert fast_bytes.source is ParentMemorySource.GLIBC_HEAP_IN_USE
    assert fast_bytes.result_bytes == 4 * MIB
    assert fast_bytes.holding_bound_bytes == (32 + 4 + 1 * 2 * 4) * MIB == 46_137_344
    assert fast_bytes.flush_bound_bytes == (44 + 2 * 2 * 8 + 8 * 2 * 8) * MIB
    assert fast_bytes.post_drain == PostDrainNotClaimed()
    fast_count = l49_parent_memory_bounds(fast, L49Variant.COUNT_FILL)
    assert fast_count.source is ParentMemorySource.GLIBC_HEAP_IN_USE
    assert fast_count.holding_bound_bytes == (32 + 4) * MIB + 2 * COUNT_RESULT_BYTES
    assert fast_count.flush_bound_bytes == fast_count.holding_bound_bytes + (2 * 2 * 8 + 8 * 2 * 8) * MIB
    assert fast_count.post_drain == PostDrainNotClaimed()

    default = derive_l49_bounds(DEFAULT_TIMING)
    default_bytes = l49_parent_memory_bounds(default, L49Variant.BYTES_FILL)
    assert default_bytes.source is ParentMemorySource.PROC_STATUS_VMRSS
    assert default_bytes.result_bytes == 32 * MIB
    assert default_bytes.holding_bound_bytes == (256 + 4 + 1 * 2 * 32) * MIB == 339_738_624
    # Each 32 MiB result goes alone in a statement whose connection leaves the pool: no pool term.
    assert default_bytes.flush_bound_bytes == (324 + 2 * 2 * 32) * MIB == 473_956_352
    assert default_bytes.post_drain == PostDrainBelowOneResult(bound_bytes=default.bytes_variant_payload_bytes)
    assert default.bytes_variant_payload_bytes == 32 * MIB - 4_096
    default_count = l49_parent_memory_bounds(default, L49Variant.COUNT_FILL)
    assert default_count.holding_bound_bytes == (256 + 4) * MIB + 2 * COUNT_RESULT_BYTES
    assert default_count.flush_bound_bytes == default_count.holding_bound_bytes + (2 * 2 * 8 + 8 * 2 * 8) * MIB
    assert default_count.post_drain == PostDrainNotClaimed()


def test_held_landing_keeps_the_short_outage_inside_the_span() -> None:
    assert l49_held_landing_s(outage_s=15.0, held_span_s=25.0) == 24.5
    assert l49_held_landing_s(outage_s=80.0, held_span_s=95.0) == 92.0
    # The row definition's 20 s on fast leaves no time: confirmation at 25 s, the end of the span.
    assert l49_held_landing_s(outage_s=20.0, held_span_s=25.0) > 25.0


def test_worker_memory_limit_derivation() -> None:
    fast = derive_l49_bounds(FAST_TIMING)
    default = derive_l49_bounds(DEFAULT_TIMING)
    # The parent term is the larger flush bound: bytes-fill on both profiles.
    assert l49_worker_memory_limit_bytes(
        fast,
        payload_bytes=fast.bytes_variant_payload_bytes,
        results_per_worker=8,
    ) == (512 + 204) * MIB + 5 * 8 * fast.bytes_variant_payload_bytes
    assert l49_worker_memory_limit_bytes(
        default,
        payload_bytes=default.above_budget_payload_bytes,
        results_per_worker=1,
    ) == (512 + 452 + 1500) * MIB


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


BASELINE_PARENT_BYTES = 200 * MIB


def _at(growth_bytes: int) -> ParentMemoryPoint:
    return ParentMemoryPoint(value_bytes=BASELINE_PARENT_BYTES + growth_bytes, growth_bytes=growth_bytes)


def _clean_points(peak_bytes: int) -> ParentMemoryPoints:
    return ParentMemoryPoints(
        baseline_bytes=BASELINE_PARENT_BYTES,
        holding=_at(peak_bytes + 3 * MIB),
        flush_peak=_at(peak_bytes + 4 * MIB),
        post_drain=_at(1 * MIB),
    )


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
                child_rss_slope=RssSlope(bytes_per_end=64_000.0),
                drain=L49Drain.DRAINED_WITHIN_SPAN,
            ),
            final=_final(),
            parent_memory=_clean_points(peak_bytes),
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


def _with_points0(obs: L49ShortFailoverObservation, **overrides: Any) -> L49ShortFailoverObservation:
    points = obs.workers[0].parent_memory
    assert isinstance(points, ParentMemoryPoints)
    return _with_worker0(obs, parent_memory=replace(points, **overrides))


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


def test_short_failover_proof_names_the_parent_memory_points_bounds_and_source() -> None:
    default = derive_l49_bounds(DEFAULT_TIMING)
    res = decide_l49_short_failover_verdict(_clean_short_obs(profile='default-bounds'))
    peak = 8 * default.bytes_variant_payload_bytes
    assert res.fault_proof is not None
    assert (
        f'parent_memory(source=proc_status_vmrss,claimed=4/4,holding={peak + 3 * MIB}/339738624,'
        f'flush_peak={peak + 4 * MIB}/473956352,post_drain={MIB}<{default.bytes_variant_payload_bytes}), '
    ) in res.fault_proof

    res = decide_l49_short_failover_verdict(_clean_short_obs(profile='fast'))
    peak = 8 * derive_l49_bounds(FAST_TIMING).bytes_variant_payload_bytes
    assert res.fault_proof is not None
    assert (
        f'parent_memory(source=glibc_heap_in_use,claimed=4/4,holding={peak + 3 * MIB}/46137344,'
        f'flush_peak={peak + 4 * MIB}/{204 * MIB},post_drain={MIB}(not_claimed)), '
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
    (lambda o: _with_points0(o, holding=_at(46_137_344 + 1)), 'worker-l49-1:holding_memory'),
    (lambda o: _with_points0(o, flush_peak=_at(204 * MIB + 1)), 'worker-l49-1:flush_memory'),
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


_PARENT_MEMORY_INCONCLUSIVE_CASES: list[tuple[str, ShortMutation, Tier2VerdictReason, str]] = [
    (
        'fast',
        lambda o: _with_worker0(o, parent_memory=ParentMemoryNotSampled(cause='no sampler start of pid 7')),
        Tier2VerdictReason.PARENT_MEMORY_SAMPLE_NOT_PROVEN,
        'worker-l49-1: no sampler start of pid 7',
    ),
    (
        'default-bounds',
        lambda o: _with_worker0(o, parent_memory=ParentMemoryNotSampled(cause='log missing')),
        Tier2VerdictReason.PARENT_MEMORY_SAMPLE_NOT_PROVEN,
        'worker-l49-1: log missing',
    ),
    (
        'fast',
        lambda o: _with_worker0(o, parent_memory=HeapInUseNotCounted(cause='AttributeError: mallinfo2')),
        Tier2VerdictReason.HEAP_IN_USE_NOT_PROVEN,
        'worker-l49-1: no mallinfo2: AttributeError: mallinfo2',
    ),
    (
        'fast',
        lambda o: _with_points0(o, holding=ParentMemoryPointNotSampled()),
        Tier2VerdictReason.PARENT_MEMORY_SAMPLE_NOT_PROVEN,
        "worker-l49-1: no glibc_heap_in_use reading at ['holding']",
    ),
    (
        'default-bounds',
        lambda o: _with_points0(o, flush_peak=ParentMemoryPointNotSampled()),
        Tier2VerdictReason.PARENT_MEMORY_SAMPLE_NOT_PROVEN,
        "worker-l49-1: no proc_status_vmrss reading at ['flush_peak']",
    ),
    (
        'default-bounds',
        lambda o: _with_points0(o, post_drain=ParentMemoryPointNotSampled()),
        Tier2VerdictReason.PARENT_MEMORY_SAMPLE_NOT_PROVEN,
        "worker-l49-1: no proc_status_vmrss reading at ['post_drain']",
    ),
]


@pytest.mark.parametrize(('profile', 'mutate', 'reason', 'proof'), _PARENT_MEMORY_INCONCLUSIVE_CASES)
def test_short_failover_parent_memory_gaps_are_inconclusive_before_red(
    profile: str,
    mutate: ShortMutation,
    reason: Tier2VerdictReason,
    proof: str,
) -> None:
    # The gate also carries a product violation: INCONCLUSIVE is checked first.
    obs = mutate(replace(_clean_short_obs(profile=profile), wire_tap=replace(_clean_tap(), violating_batches=2)))
    res = decide_l49_short_failover_verdict(obs)
    assert res.verdict is Verdict.INCONCLUSIVE
    assert res.reason == reason.value
    assert res.fault_proof == proof


def _with_second_worker(obs: L49ShortFailoverObservation, *, holding: ParentMemoryAtPoint) -> L49ShortFailoverObservation:
    second = obs.workers[1]
    points = second.parent_memory
    assert isinstance(points, ParentMemoryPoints)
    changed = replace(second, parent_memory=replace(points, holding=holding))
    return replace(obs, workers=(obs.workers[0], changed, *obs.workers[2:]))


def _with_second_peak_held_bytes(obs: L49ShortFailoverObservation, peak_held_bytes: int) -> L49ShortFailoverObservation:
    second = obs.workers[1]
    outage = second.outage
    assert isinstance(outage, L49OutageSamples)
    changed = replace(second, outage=replace(outage, peak_held_bytes=peak_held_bytes))
    return replace(obs, workers=(obs.workers[0], changed, *obs.workers[2:]))


def test_short_failover_fast_heap_in_use_floor() -> None:
    obs = _clean_short_obs(variant=L49Variant.BYTES_FILL)
    outage = obs.workers[1].outage
    assert isinstance(outage, L49OutageSamples)
    floor = L49_HEAP_IN_USE_FLOOR_RATIO * outage.peak_held_bytes
    below = int(floor) - 1 if floor == int(floor) else int(floor)
    res = decide_l49_short_failover_verdict(_with_second_worker(obs, holding=_at(int(floor) + 1)))
    assert res.verdict is Verdict.GREEN
    res = decide_l49_short_failover_verdict(
        replace(_with_second_worker(obs, holding=_at(below)), held_tasks_completed_exact_once=0),
    )
    assert res.verdict is Verdict.INCONCLUSIVE
    assert res.reason == Tier2VerdictReason.HEAP_IN_USE_NOT_PROVEN.value
    assert res.fault_proof is not None
    assert res.fault_proof.startswith(f'worker-l49-2: glibc bytes in use grew {below} B when holding, below 0.9 x ')


def test_heap_in_use_floor_minimum_derivation() -> None:
    # The largest growth beyond the held bytes, over 28 worker samples, and the floor margin 1 - 0.9.
    assert L49_HEAP_IN_USE_NOISE_BYTES == 180_280
    assert L49_HEAP_IN_USE_FLOOR_MIN_HELD_BYTES == 1_802_800
    assert (1 - L49_HEAP_IN_USE_FLOOR_RATIO) * L49_HEAP_IN_USE_FLOOR_MIN_HELD_BYTES >= L49_HEAP_IN_USE_NOISE_BYTES - 1e-6
    fast = derive_l49_bounds(FAST_TIMING)
    # A fast bytes-fill worker at fill holds 8 results: far above the minimum.
    assert 8 * fast.bytes_variant_payload_bytes >= L49_HEAP_IN_USE_FLOOR_MIN_HELD_BYTES
    # A count-fill worker holds at most 16 results of 64 KiB with their envelopes (1,049,296 B measured).
    count_fill_most = L49_SEATS_PER_WORKER * (fast.count_variant_payload_bytes + L49_ENVELOPE_HEADROOM_BYTES)
    assert count_fill_most < L49_HEAP_IN_USE_FLOOR_MIN_HELD_BYTES


def test_parent_memory_role_by_source_and_peak_held_bytes() -> None:
    minimum = L49_HEAP_IN_USE_FLOOR_MIN_HELD_BYTES
    heap = ParentMemorySource.GLIBC_HEAP_IN_USE
    vmrss = ParentMemorySource.PROC_STATUS_VMRSS
    assert l49_parent_memory_role(heap, minimum) is ParentMemoryRole.CLAIMED
    assert l49_parent_memory_role(heap, minimum - 1) is ParentMemoryRole.DIAGNOSTICS_BELOW_FLOOR_MINIMUM
    assert l49_parent_memory_role(heap, 0) is ParentMemoryRole.DIAGNOSTICS_BELOW_FLOOR_MINIMUM
    assert l49_parent_memory_role(vmrss, 0) is ParentMemoryRole.CLAIMED
    assert l49_parent_memory_role(vmrss, minimum - 1) is ParentMemoryRole.CLAIMED


def test_fast_count_fill_makes_no_memory_claim() -> None:
    # Held bytes below the minimum: the floor and the memory claims do not apply; both series are diagnostics.
    obs = _clean_short_obs(variant=L49Variant.COUNT_FILL)
    outage = obs.workers[1].outage
    assert isinstance(outage, L49OutageSamples)
    under_floor = int(L49_HEAP_IN_USE_FLOOR_RATIO * outage.peak_held_bytes) - 1
    for mutated in (
        _with_second_worker(obs, holding=_at(under_floor)),
        _with_second_worker(obs, holding=_at(-500_000)),
        _with_second_worker(obs, holding=_at(46_137_344 + 1)),
        _with_second_worker(obs, holding=ParentMemoryPointNotSampled()),
        _with_worker0(obs, parent_memory=HeapInUseNotCounted(cause='AttributeError: mallinfo2')),
        _with_worker0(obs, parent_memory=ParentMemoryNotSampled(cause='log missing')),
    ):
        res = decide_l49_short_failover_verdict(mutated)
        assert res.verdict is Verdict.GREEN
        assert res.fault_proof is not None
        assert 'parent_memory(source=glibc_heap_in_use,claimed=0/4,' in res.fault_proof
        assert res.fault_proof.endswith('failed=[]')


def test_fast_floor_applies_from_the_minimum_held_bytes() -> None:
    # One worker at the minimum is claimed (floored); one byte below it is diagnostics.
    obs = _with_second_worker(_clean_short_obs(variant=L49Variant.COUNT_FILL), holding=_at(0))
    minimum = L49_HEAP_IN_USE_FLOOR_MIN_HELD_BYTES
    res = decide_l49_short_failover_verdict(_with_second_peak_held_bytes(obs, minimum))
    assert res.verdict is Verdict.INCONCLUSIVE
    assert res.reason == Tier2VerdictReason.HEAP_IN_USE_NOT_PROVEN.value
    res = decide_l49_short_failover_verdict(_with_second_peak_held_bytes(obs, minimum - 1))
    assert res.verdict is Verdict.GREEN
    assert res.fault_proof is not None and 'claimed=0/4,' in res.fault_proof
    # The claimed worker carries the memory claims: its holding growth above the bound fails it.
    holding_bound = l49_parent_memory_bounds(obs.bounds, L49Variant.COUNT_FILL).holding_bound_bytes
    over_bound = _with_second_worker(_with_second_peak_held_bytes(obs, minimum), holding=_at(holding_bound + 1))
    res = decide_l49_short_failover_verdict(over_bound)
    assert res.verdict is Verdict.RED
    assert res.fault_proof is not None and 'claimed=1/4,' in res.fault_proof
    assert res.fault_proof.endswith('failed=[worker-l49-2:holding_memory]')


def test_short_failover_default_bounds_vmrss_has_no_floor() -> None:
    # VmRSS keeps what the allocator keeps: a growth below the held bytes proves nothing either way.
    obs = _with_points0(_clean_short_obs(profile='default-bounds'), holding=_at(0))
    assert decide_l49_short_failover_verdict(obs).verdict is Verdict.GREEN


def test_heap_in_use_not_proven_is_a_failing_inconclusive_for_the_group_judge() -> None:
    # No L49 entry declares fast_inconclusive_reasons: the judge fails any INCONCLUSIVE of the row.
    manifest = tomllib.loads((REPO_ROOT / 'faults' / 'manifest.toml').read_text(encoding='utf-8'))
    entries = [e for e in manifest['entry'] if str(e['id']).startswith('L49-')]
    assert len(entries) == 4
    for entry in entries:
        assert 'fast_inconclusive_reasons' not in entry, entry['id']


_SHORT_FAILOVER_DEFAULT_BYTES_FILL_MEMORY_CASES: list[tuple[ShortMutation, str]] = [
    (lambda o: _with_points0(o, holding=_at(339_738_624 + 1)), 'failed=[worker-l49-1:holding_memory]'),
    (lambda o: _with_points0(o, holding=_at(339_738_624)), 'failed=[]'),
    (lambda o: _with_points0(o, flush_peak=_at(473_956_352 + 1)), 'failed=[worker-l49-1:flush_memory]'),
    (lambda o: _with_points0(o, flush_peak=_at(473_956_352)), 'failed=[]'),
    # The post-drain claim is strict: one result payload left resident fails it.
    (lambda o: _with_points0(o, post_drain=_at(32 * MIB - 4_096)), 'failed=[worker-l49-1:post_drain_memory]'),
    (lambda o: _with_points0(o, post_drain=_at(32 * MIB - 4_096 - 1)), 'failed=[]'),
]


@pytest.mark.parametrize(('mutate', 'failed'), _SHORT_FAILOVER_DEFAULT_BYTES_FILL_MEMORY_CASES)
def test_short_failover_default_bytes_fill_memory_claims(mutate: ShortMutation, failed: str) -> None:
    res = decide_l49_short_failover_verdict(mutate(_clean_short_obs(profile='default-bounds')))
    assert res.verdict is (Verdict.GREEN if failed == 'failed=[]' else Verdict.RED)
    assert res.fault_proof is not None and res.fault_proof.endswith(failed)


def test_short_failover_fast_memory_claims_at_their_bounds() -> None:
    obs = _clean_short_obs()
    at_bounds = _with_points0(obs, holding=_at(46_137_344), flush_peak=_at(204 * MIB))
    assert decide_l49_short_failover_verdict(at_bounds).verdict is Verdict.GREEN
    # Results of 4 MiB stay in the pooled connections' buffers: no post-drain claim on fast.
    for variant in L49Variant:
        for post_drain in (_at(500 * MIB), ParentMemoryPointNotSampled()):
            res = decide_l49_short_failover_verdict(_with_points0(_clean_short_obs(variant=variant), post_drain=post_drain))
            assert res.verdict is Verdict.GREEN, (variant, post_drain)


def test_short_failover_count_fill_has_no_post_drain_claim_on_default_bounds() -> None:
    obs = _with_points0(_clean_short_obs(profile='default-bounds', variant=L49Variant.COUNT_FILL), post_drain=_at(500 * MIB))
    res = decide_l49_short_failover_verdict(obs)
    assert res.verdict is Verdict.GREEN
    assert res.fault_proof is not None and 'post_drain=524288000(not_claimed)), ' in res.fault_proof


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

CUT_START_WALL = 1_000.0
REPOINT_DURATION_S = 0.2
ENDS_PER_WORKER = L49_BYTES_VARIANT_ENDS_PER_WORKER


def _past_bounds(profile: str) -> L49Bounds:
    return derive_l49_bounds(FAST_TIMING if profile == 'fast' else DEFAULT_TIMING)


def _window_with_outage(outage_s: float) -> L49CutWindow:
    return L49CutWindow(
        cut_start_wall=CUT_START_WALL,
        repoint_start_wall=CUT_START_WALL + outage_s - REPOINT_DURATION_S,
        repoint_end_wall=CUT_START_WALL + outage_s,
    )


def _window(bounds: L49Bounds) -> L49CutWindow:
    return _window_with_outage(bounds.past_span.outage_s + REPOINT_DURATION_S)


def _end(
    index: int,
    bounds: L49Bounds,
    *,
    span_end_wall: float,
    event: L49SpanEndedEvent = L49SpanEndedEvent.ROW_UNCHANGED,
    row: L49CutEndRow = L49CutEndRow.RECOVERED_WORKER_CRASHED,
) -> L49CutEnd:
    return L49CutEnd(
        task_id=f'task-{index:02d}',
        service=L49_SERVICES[index // ENDS_PER_WORKER],
        span_start_wall=span_end_wall - bounds.held_span_s,
        span_event=event,
        row=row,
    )


def _in_cut(index: int, bounds: L49Bounds) -> L49CutEnd:
    return _end(index, bounds, span_end_wall=_window(bounds).repoint_start_wall - 1.0)


def _at_return(index: int, bounds: L49Bounds, *, stored: bool) -> L49CutEnd:
    span_end_wall = _window(bounds).repoint_end_wall + 4.2
    if stored:
        return _end(
            index,
            bounds,
            span_end_wall=span_end_wall,
            event=L49SpanEndedEvent.NOT_EMITTED,
            row=L49CutEndRow.STORED_ONCE_BY_WORKER,
        )
    return _end(index, bounds, span_end_wall=span_end_wall)


def _open_after_return(index: int, bounds: L49Bounds) -> L49CutEnd:
    return _end(
        index,
        bounds,
        span_end_wall=_window(bounds).repoint_end_wall + bounds.past_span.return_allowance_s + 1.0,
        event=L49SpanEndedEvent.NOT_EMITTED,
        row=L49CutEndRow.STORED_ONCE_BY_WORKER,
    )


def _with_ends(obs: L49PastSpanObservation, ends: list[L49CutEnd]) -> L49PastSpanObservation:
    """The observation with these cut ends; each worker's span_ended counter counts its ends with a span-ended event."""
    workers = tuple(
        replace(
            worker,
            final=_final(
                span_ended_delta=sum(
                    1 for e in ends if e.service == worker.service and e.span_event is not L49SpanEndedEvent.NOT_EMITTED
                ),
            ),
        )
        for worker in obs.workers
    )
    return replace(obs, cut_ends=L49CutEnds(ends=tuple(ends)), workers=workers)


def _clean_past_span_obs(*, profile: str = 'fast') -> L49PastSpanObservation:
    """The two-wave layout: per worker, 4 spans ended in the cut and given up, 4 open after the return and stored."""
    bounds = _past_bounds(profile)
    total = L49_WORKER_COUNT * ENDS_PER_WORKER
    obs = L49PastSpanObservation(
        bounds=bounds,
        failover=_failover(),
        cut=_window(bounds),
        expected_cut_tasks=total,
        peak_held_ends_total=total,
        cut_ends=L49CutEnds(ends=()),
        workers=tuple(L49WorkerEnd(service=svc, lifecycle=WorkerLifecycle.STAYED_UP, final=_final()) for svc in L49_SERVICES),
        reaper_alive_zero_restarts=True,
        setup_failed=False,
        post_fault_error=None,
    )
    ends = [
        _in_cut(i, bounds) if i % ENDS_PER_WORKER < L49_PAST_SPAN_WAVE_ONE_ENDS_PER_WORKER else _open_after_return(i, bounds)
        for i in range(total)
    ]
    return _with_ends(obs, ends)


def _band_layout(profile: str) -> L49PastSpanObservation:
    """16 spans ended in the cut and given up; 12 end just after the return: 6 given up, 6 stored; 4
    open after the return and stored."""
    obs = _clean_past_span_obs(profile=profile)
    bounds = obs.bounds
    ends = [
        *(_in_cut(i, bounds) for i in range(16)),
        *(_at_return(i, bounds, stored=i % 2 == 0) for i in range(16, 28)),
        *(_open_after_return(i, bounds) for i in range(28, 32)),
    ]
    return _with_ends(obs, ends)


def _set_end(obs: L49PastSpanObservation, index: int, end: L49CutEnd) -> L49PastSpanObservation:
    assert isinstance(obs.cut_ends, L49CutEnds)
    ends = list(obs.cut_ends.ends)
    ends[index] = end
    return _with_ends(obs, ends)


def test_past_span_return_allowance_derivation() -> None:
    # PgBouncer ready: max(server_connect_timeout 3, server_login_retry 1) + the longest wait 5 + one
    # login 3. Then the span left for one send with the full I: min(I + 5, 2 x I).
    assert l49_pgbouncer_ready_after_return_s() == 3 + 5 + 3
    assert l49_send_span_after_ready_s(1.0) == 2.0
    assert l49_send_span_after_ready_s(30.0) == 35.0
    assert l49_past_span_return_allowance_s(1.0) == 13.0
    assert derive_l49_bounds(FAST_TIMING).past_span.return_allowance_s == 13.0
    assert derive_l49_bounds(DEFAULT_TIMING).past_span.return_allowance_s == 46.0
    assert cfg.END_SEND_LONGEST_WAIT_MS == 5_000
    assert cfg.END_SEND_FIRST_WAIT_MS == 500


def test_past_span_layout_derivation_both_profiles() -> None:
    fast = derive_l49_past_span_layout(FAST_TIMING)
    # The beat read bound: fail_closed_window 25 - I 1 - min(5, I) 1 - server_connect_timeout 3.
    # The read budget: (20 read by - A 13 - D 1) / 2.
    assert (FAST_TIMING.fail_closed_window_s, FAST_TIMING.runner_heartbeat_s, FAST_TIMING.held_span_s) == (25.0, 1.0, 25.0)
    assert l49_beat_read_bound_s(FAST_TIMING) == 20.0
    assert fast.beat_read_bound_s == 20.0
    assert fast.wave_two_read_by_s == 20.0
    assert fast.read_budget_s == 3.0
    assert fast.wave_two_release_s == 17.0
    assert fast.outage_s == 28.0
    assert fast.session_restore_s == 6.0

    default = derive_l49_past_span_layout(DEFAULT_TIMING)
    # fail_closed_window 150 - I 30 - min(5, I) 5 - C 3; the held span 95 binds the wave-two reads.
    assert (DEFAULT_TIMING.fail_closed_window_s, DEFAULT_TIMING.runner_heartbeat_s, DEFAULT_TIMING.held_span_s) == (
        150.0,
        30.0,
        95.0,
    )
    assert default.beat_read_bound_s == 112.0
    assert default.wave_two_read_by_s == 95.0
    assert default.read_budget_s == 24.0
    assert default.wave_two_release_s == 71.0
    assert default.outage_s == 119.0
    assert default.session_restore_s == 20.0


def test_past_span_layout_places_each_wave() -> None:
    # A wave-one end read at the end of the read budget ends in the cut; a wave-two end read at its
    # release is open after the return; wave two is read by the beat bound
    # and by the held span, so every cut end is held at one time.
    for profile in ('fast', 'default-bounds'):
        bounds = _past_bounds(profile)
        layout = bounds.past_span
        window = _window(bounds)
        assert window.repoint_start_wall == CUT_START_WALL + layout.outage_s
        assert layout.outage_s == bounds.held_span_s + layout.read_budget_s
        assert layout.wave_two_release_s == layout.read_budget_s + layout.return_allowance_s + L49_REPOINT_BOUND_S
        wave_one_read = CUT_START_WALL + layout.read_budget_s - 0.001
        wave_one = _end(0, bounds, span_end_wall=wave_one_read + bounds.held_span_s)
        assert l49_cut_end_place(wave_one, window, bounds) is L49CutEndPlace.ENDED_IN_CUT, profile
        wave_two_read = CUT_START_WALL + layout.wave_two_release_s + 0.001
        wave_two = _end(4, bounds, span_end_wall=wave_two_read + bounds.held_span_s)
        assert l49_cut_end_place(wave_two, window, bounds) is L49CutEndPlace.OPEN_AFTER_RETURN, profile
        assert layout.wave_two_release_s + layout.read_budget_s == layout.wave_two_read_by_s
        assert layout.wave_two_read_by_s <= min(layout.beat_read_bound_s, bounds.held_span_s)
        assert layout.session_restore_s < layout.wave_two_release_s


def test_past_span_beat_bound_subtracts_the_pgbouncer_connect_timeout() -> None:
    # A beat pass that started before the last task finished can still write; with no server that
    # write waits server_connect_timeout.
    for timing in (FAST_TIMING, DEFAULT_TIMING):
        without_connect = (
            timing.fail_closed_window_s
            - timing.runner_heartbeat_s
            - min(cfg.BEAT_RETRY_MAX_DELAY_MS / 1_000.0, timing.runner_heartbeat_s)
        )
        assert l49_beat_read_bound_s(timing) == without_connect - L49_PGBOUNCER_SERVER_CONNECT_TIMEOUT_S


def test_past_span_repoint_bound_places_wave_two_after_any_bounded_repoint() -> None:
    # The repoint starts at the outage and returns at most D later; a wave-two end read at its
    # release (no read delay) must still end at least A after the return.
    for profile in ('fast', 'default-bounds'):
        bounds = _past_bounds(profile)
        layout = bounds.past_span
        for repoint_s in (0.0, L49_REPOINT_BOUND_S):
            start = CUT_START_WALL + layout.outage_s
            window = L49CutWindow(cut_start_wall=CUT_START_WALL, repoint_start_wall=start, repoint_end_wall=start + repoint_s)
            assert window.repoint_within_bound
            at_release = CUT_START_WALL + layout.wave_two_release_s + bounds.held_span_s
            place = l49_cut_end_place(_end(4, bounds, span_end_wall=at_release), window, bounds)
            assert place is L49CutEndPlace.OPEN_AFTER_RETURN, (profile, repoint_s)


def test_past_span_repoint_over_the_bound_is_flagged() -> None:
    start = CUT_START_WALL + 30.0
    at_bound = L49CutWindow(cut_start_wall=CUT_START_WALL, repoint_start_wall=start, repoint_end_wall=start + L49_REPOINT_BOUND_S)
    over = L49CutWindow(cut_start_wall=CUT_START_WALL, repoint_start_wall=start, repoint_end_wall=start + L49_REPOINT_BOUND_S + 0.01)
    assert at_bound.repoint_within_bound
    assert not over.repoint_within_bound


def test_past_span_layout_rejects_infeasible_constants(monkeypatch: pytest.MonkeyPatch) -> None:
    with pytest.raises(ValueError, match='shorter than END_SEND_FIRST_WAIT'):
        derive_l49_past_span_layout(replace(FAST_TIMING, runner_heartbeat_interval_ms=400))
    # fail_closed_window 15: the beat read bound 13 equals A.
    with pytest.raises(ValueError, match='leaves no read budget'):
        derive_l49_past_span_layout(replace(FAST_TIMING, running_stale_threshold_ms=30_000))
    monkeypatch.setattr(verdicts_module, 'L49_SESSION_RESTORE_FAST_S', 18.0)
    with pytest.raises(ValueError, match='is not before the wave-two release'):
        derive_l49_past_span_layout(FAST_TIMING)


def test_past_span_waves_split_each_worker_in_half() -> None:
    assert L49_PAST_SPAN_WAVE_ONE_ENDS_PER_WORKER == 4
    assert l49_past_span_waves(list(range(8))) == ((0, 1, 2, 3), (4, 5, 6, 7))


def test_past_span_beat_and_send_wait_mirrors_pinned_to_core() -> None:
    beats_rs = (REPO_ROOT / 'core/worker/src/worker/runner_beats.rs').read_text(encoding='utf-8')
    assert (
        f'const BEAT_RETRY_MAX_DELAY: Duration = Duration::from_secs({cfg.BEAT_RETRY_MAX_DELAY_MS // 1_000});'
    ) in beats_rs
    assert 'let max_delay = BEAT_RETRY_MAX_DELAY.min(beat_interval.max(Duration::from_millis(1)));' in beats_rs
    span_rs = (REPO_ROOT / 'core/durable/src/durable/inline_step.rs').read_text(encoding='utf-8')
    assert (
        f'pub const END_RESEND_FIRST_WAIT: Duration = Duration::from_millis({cfg.END_SEND_FIRST_WAIT_MS});'
    ) in span_rs
    assert (
        f'pub const END_RESEND_LONGEST_WAIT: Duration = Duration::from_secs({cfg.END_SEND_LONGEST_WAIT_MS // 1_000});'
    ) in span_rs
    assert cfg.END_SEND_LONGEST_WAIT_MS == cfg.LIVENESS_PROBE_INTERVAL_MS


def test_pgbouncer_login_mirrors_match_the_l49_config() -> None:
    parser = configparser.ConfigParser()
    parser.read(REPO_ROOT / 'faults' / 'tier2' / 'pgbouncer' / 'pgbouncer-l49.ini', encoding='utf-8')
    assert parser.getint('pgbouncer', 'server_connect_timeout') == L49_PGBOUNCER_SERVER_CONNECT_TIMEOUT_S
    assert parser.getint('pgbouncer', 'server_login_retry') == L49_PGBOUNCER_SERVER_LOGIN_RETRY_S


def test_cut_end_place_boundaries() -> None:
    for profile in ('fast', 'default-bounds'):
        bounds = _past_bounds(profile)
        window = _window(bounds)
        landing = window.repoint_end_wall + bounds.past_span.return_allowance_s
        cases = [
            (window.repoint_start_wall, L49CutEndPlace.ENDED_IN_CUT),
            (window.repoint_start_wall + 0.001, L49CutEndPlace.ENDS_AT_RETURN),
            (window.repoint_end_wall, L49CutEndPlace.ENDS_AT_RETURN),
            (landing - 0.001, L49CutEndPlace.ENDS_AT_RETURN),
            (landing, L49CutEndPlace.OPEN_AFTER_RETURN),
        ]
        for span_end_wall, place in cases:
            assert l49_cut_end_place(_end(0, bounds, span_end_wall=span_end_wall), window, bounds) is place, (
                profile,
                span_end_wall,
            )


_CUT_END_OUTCOME_CASES: list[tuple[L49SpanEndedEvent, L49CutEndRow, L49CutEndOutcome]] = [
    (L49SpanEndedEvent.NOT_EMITTED, L49CutEndRow.STORED_ONCE_BY_WORKER, L49CutEndOutcome.STORED_ONCE),
    (L49SpanEndedEvent.NOT_EMITTED, L49CutEndRow.RECOVERED_WORKER_CRASHED, L49CutEndOutcome.NEITHER),
    (L49SpanEndedEvent.NOT_EMITTED, L49CutEndRow.OTHER, L49CutEndOutcome.NEITHER),
    (L49SpanEndedEvent.ROW_UNCHANGED, L49CutEndRow.STORED_ONCE_BY_WORKER, L49CutEndOutcome.NEITHER),
    (L49SpanEndedEvent.ROW_UNCHANGED, L49CutEndRow.RECOVERED_WORKER_CRASHED, L49CutEndOutcome.GIVEN_UP_AND_RECOVERED),
    (L49SpanEndedEvent.ROW_UNCHANGED, L49CutEndRow.OTHER, L49CutEndOutcome.NEITHER),
    (L49SpanEndedEvent.COMMIT_UNKNOWN, L49CutEndRow.STORED_ONCE_BY_WORKER, L49CutEndOutcome.GIVEN_UP_COMMIT_LANDED),
    (L49SpanEndedEvent.COMMIT_UNKNOWN, L49CutEndRow.RECOVERED_WORKER_CRASHED, L49CutEndOutcome.GIVEN_UP_AND_RECOVERED),
    (L49SpanEndedEvent.COMMIT_UNKNOWN, L49CutEndRow.OTHER, L49CutEndOutcome.NEITHER),
]


@pytest.mark.parametrize(('event', 'row', 'outcome'), _CUT_END_OUTCOME_CASES)
def test_cut_end_outcome(event: L49SpanEndedEvent, row: L49CutEndRow, outcome: L49CutEndOutcome) -> None:
    end = _end(0, _past_bounds('fast'), span_end_wall=0.0, event=event, row=row)
    assert l49_cut_end_outcome(end) is outcome


def test_cut_end_outcome_allowed_per_place() -> None:
    allowed = {
        L49CutEndPlace.ENDED_IN_CUT: {L49CutEndOutcome.GIVEN_UP_AND_RECOVERED},
        L49CutEndPlace.ENDS_AT_RETURN: {
            L49CutEndOutcome.GIVEN_UP_AND_RECOVERED,
            L49CutEndOutcome.STORED_ONCE,
            L49CutEndOutcome.GIVEN_UP_COMMIT_LANDED,
        },
        L49CutEndPlace.OPEN_AFTER_RETURN: {L49CutEndOutcome.STORED_ONCE},
    }
    for place in L49CutEndPlace:
        for outcome in L49CutEndOutcome:
            assert l49_cut_end_outcome_allowed(place, outcome) is (outcome in allowed[place]), (place, outcome)


def test_past_span_green_and_setup_failed() -> None:
    for profile in ('fast', 'default-bounds'):
        res = decide_l49_past_span_verdict(_clean_past_span_obs(profile=profile))
        assert res.verdict is Verdict.GREEN, profile
        assert res.fault_proof is not None
        assert (
            'ended_in_cut=16(given_up_and_recovered=16), ends_at_return=0(), open_after_return=16(stored_once=16)'
        ) in res.fault_proof
        assert res.fault_proof.endswith('failed=[]')
    assert decide_l49_past_span_verdict(replace(_clean_past_span_obs(), setup_failed=True)).verdict is Verdict.SETUP_FAILED


def test_past_span_judges_each_end_by_its_own_span() -> None:
    # 16 spans ended in the cut; 12 end 4.2 s after the return: given up or stored, both hold.
    for profile in ('fast', 'default-bounds'):
        res = decide_l49_past_span_verdict(_band_layout(profile))
        assert res.verdict is Verdict.GREEN, profile
        assert res.fault_proof is not None
        assert (
            'ended_in_cut=16(given_up_and_recovered=16), '
            'ends_at_return=12(given_up_and_recovered=6,stored_once=6), open_after_return=4(stored_once=4)'
        ) in res.fault_proof


def test_past_span_end_open_after_the_return_is_stored_once() -> None:
    obs = _clean_past_span_obs(profile='default-bounds')
    res = decide_l49_past_span_verdict(obs)
    assert res.verdict is Verdict.GREEN
    assert res.fault_proof is not None and 'open_after_return=16(stored_once=16)' in res.fault_proof
    open_end = _open_after_return(31, obs.bounds)
    given_up = _set_end(
        obs,
        31,
        replace(open_end, span_event=L49SpanEndedEvent.ROW_UNCHANGED, row=L49CutEndRow.RECOVERED_WORKER_CRASHED),
    )
    res = decide_l49_past_span_verdict(given_up)
    assert res.verdict is Verdict.RED
    assert res.fault_proof is not None
    assert res.fault_proof.endswith('failed=[task-31:worker-l49-4:open_after_return:given_up_and_recovered]')


def _wave_two_in_band(obs: L49PastSpanObservation) -> L49PastSpanObservation:
    """Every wave-two end of the two-wave layout ends just before the return allowance and is given up."""
    bounds = obs.bounds
    landing = _window(bounds).repoint_end_wall + bounds.past_span.return_allowance_s
    ends = [
        _in_cut(i, bounds) if i % ENDS_PER_WORKER < L49_PAST_SPAN_WAVE_ONE_ENDS_PER_WORKER else _end(i, bounds, span_end_wall=landing - 0.001)
        for i in range(L49_WORKER_COUNT * ENDS_PER_WORKER)
    ]
    return _with_ends(obs, ends)


def test_past_span_no_span_open_after_the_return_is_inconclusive() -> None:
    for profile in ('fast', 'default-bounds'):
        obs = _wave_two_in_band(_clean_past_span_obs(profile=profile))
        res = decide_l49_past_span_verdict(obs)
        assert res.verdict is Verdict.INCONCLUSIVE, profile
        assert res.reason == Tier2VerdictReason.NO_SPAN_OPEN_AFTER_RETURN.value
        assert res.fault_proof is not None
        assert 'ends_at_return=16(given_up_and_recovered=16), open_after_return=0()' in res.fault_proof
        # One wave-two span that ends exactly at the return plus the allowance is open after the return.
        landing = _window(obs.bounds).repoint_end_wall + obs.bounds.past_span.return_allowance_s
        assert isinstance(obs.cut_ends, L49CutEnds)
        at_landing = replace(
            obs.cut_ends.ends[31],
            span_start_wall=landing - obs.bounds.held_span_s,
            span_event=L49SpanEndedEvent.NOT_EMITTED,
            row=L49CutEndRow.STORED_ONCE_BY_WORKER,
        )
        assert l49_cut_end_place(at_landing, _window(obs.bounds), obs.bounds) is L49CutEndPlace.OPEN_AFTER_RETURN
        res = decide_l49_past_span_verdict(_set_end(obs, 31, at_landing))
        assert res.verdict is Verdict.GREEN, profile
        assert res.fault_proof is not None and 'open_after_return=1(stored_once=1)' in res.fault_proof


def test_past_span_commit_landed_after_the_give_up_holds_only_at_the_return() -> None:
    obs = _band_layout('default-bounds')
    landed = replace(
        _at_return(21, obs.bounds, stored=True),
        span_event=L49SpanEndedEvent.COMMIT_UNKNOWN,
    )
    res = decide_l49_past_span_verdict(_set_end(obs, 21, landed))
    assert res.verdict is Verdict.GREEN
    assert res.fault_proof is not None and 'given_up_commit_landed=1' in res.fault_proof
    in_cut = replace(landed, span_start_wall=_in_cut(21, obs.bounds).span_start_wall)
    res = decide_l49_past_span_verdict(_set_end(obs, 21, in_cut))
    assert res.verdict is Verdict.RED
    assert res.fault_proof is not None
    assert res.fault_proof.endswith('failed=[task-21:worker-l49-3:ended_in_cut:given_up_commit_landed]')


def _set_final(obs: L49PastSpanObservation, index: int, **overrides: Any) -> L49PastSpanObservation:
    worker = obs.workers[index]
    final = worker.final
    assert isinstance(final, L49FinalSample)
    changed = replace(worker, final=replace(final, **overrides))
    return replace(obs, workers=(*obs.workers[:index], changed, *obs.workers[index + 1 :]))


_PAST_SPAN_RED_PATHS_CASES: list[tuple[PastMutation, str]] = [
    (
        lambda o: _set_end(o, 0, replace(_in_cut(0, o.bounds), span_event=L49SpanEndedEvent.NOT_EMITTED, row=L49CutEndRow.STORED_ONCE_BY_WORKER)),
        'task-00:worker-l49-1:ended_in_cut:stored_once',
    ),
    (
        lambda o: _set_end(o, 9, replace(_in_cut(9, o.bounds), row=L49CutEndRow.OTHER)),
        'task-09:worker-l49-2:ended_in_cut:neither',
    ),
    (
        lambda o: _set_end(o, 24, replace(_at_return(24, o.bounds, stored=True), row=L49CutEndRow.OTHER)),
        'task-24:worker-l49-4:ends_at_return:neither',
    ),
    (
        lambda o: _set_end(o, 25, replace(_at_return(25, o.bounds, stored=False), row=L49CutEndRow.STORED_ONCE_BY_WORKER)),
        'task-25:worker-l49-4:ends_at_return:neither',
    ),
    (lambda o: _set_final(o, 0, span_ended_delta=7), 'worker-l49-1:span_ended_metric'),
    (lambda o: _set_final(o, 3, span_ended_delta=5), 'worker-l49-4:span_ended_metric'),
    (lambda o: _set_final(o, 0, held_ends=1), 'worker-l49-1:final_held_ends'),
    (lambda o: _set_final(o, 1, held_bytes=1), 'worker-l49-2:final_held_bytes'),
    (lambda o: _set_final(o, 2, queue_full_delta=1), 'worker-l49-3:queue_full'),
    (lambda o: replace(o, reaper_alive_zero_restarts=False), 'row:reaper_alive'),
]


@pytest.mark.parametrize(('mutate', 'failed'), _PAST_SPAN_RED_PATHS_CASES)
def test_past_span_red_paths(mutate: PastMutation, failed: str) -> None:
    res = decide_l49_past_span_verdict(mutate(_band_layout('default-bounds')))
    assert res.verdict is Verdict.RED
    assert res.reason == Tier2VerdictReason.PRODUCT_DEFECT.value
    assert res.fault_proof is not None
    assert res.fault_proof.endswith(f'failed=[{failed}]')


def test_past_span_worker_not_up_is_red() -> None:
    obs = _clean_past_span_obs()
    obs = replace(obs, workers=(replace(obs.workers[0], lifecycle=WorkerLifecycle.EXITED_OR_RESTARTED), *obs.workers[1:]))
    res = decide_l49_past_span_verdict(obs)
    assert res.verdict is Verdict.RED
    assert res.fault_proof is not None and res.fault_proof.startswith("workers not up: ['worker-l49-1=exited_or_restarted']")


_PAST_SPAN_INCONCLUSIVE_PATHS_CASES: list[tuple[PastMutation, Tier2VerdictReason]] = [
    (lambda o: replace(o, post_fault_error='err'), Tier2VerdictReason.POST_FAULT_HARNESS_ERROR),
    (lambda o: replace(o, workers=o.workers[:3]), Tier2VerdictReason.WORKER_LOAD_NOT_PROVEN),
    (lambda o: replace(o, failover=replace(o.failover, pre_sync_primary_ready=False)), Tier2VerdictReason.SYNC_PRECONDITION_NOT_MET),
    (lambda o: replace(o, failover=replace(o.failover, primary_killed_fenced=False)), Tier2VerdictReason.PRIMARY_FENCE_BROKEN),
    (lambda o: replace(o, failover=replace(o.failover, standby_promoted_new_timeline=False)), Tier2VerdictReason.STANDBY_PROMOTION_NOT_PROVEN),
    (lambda o: replace(o, failover=replace(o.failover, proxies_repointed_verified=False)), Tier2VerdictReason.PROXY_TRANSITION_NOT_PROVEN),
    (lambda o: replace(o, cut=L49CutNotRepointed()), Tier2VerdictReason.OUTAGE_WINDOW_NOT_IN_BOUNDS),
    (lambda o: replace(o, cut=_window_with_outage(o.bounds.held_span_s)), Tier2VerdictReason.OUTAGE_WINDOW_NOT_IN_BOUNDS),
    (lambda o: replace(o, cut=_window_with_outage(200.0)), Tier2VerdictReason.OUTAGE_WINDOW_NOT_IN_BOUNDS),
    (lambda o: replace(o, peak_held_ends_total=10), Tier2VerdictReason.HELD_ENDS_NOT_PROVEN),
    (lambda o: replace(o, workers=(replace(o.workers[0], final=L49FinalSampleMissing(scrape_failures=3)), *o.workers[1:])), Tier2VerdictReason.WORKER_FINAL_SAMPLE_MISSING),
    (lambda o: replace(o, cut_ends=L49SpanEventsNotRead(cause='x')), Tier2VerdictReason.SPAN_EVENTS_NOT_READ),
    (lambda o: replace(o, cut_ends=L49SpanStartsNotRead(cause='x')), Tier2VerdictReason.SPAN_STARTS_NOT_READ),
    # No span in the cut and none open after the return: the cut gate comes first.
    (
        lambda o: _with_ends(o, [_at_return(i, o.bounds, stored=False) for i in range(32)]),
        Tier2VerdictReason.NO_SPAN_ENDED_IN_CUT,
    ),
    (
        lambda o: _with_ends(o, [_in_cut(i, o.bounds) for i in range(32)]),
        Tier2VerdictReason.NO_SPAN_OPEN_AFTER_RETURN,
    ),
]


@pytest.mark.parametrize(('mutate', 'reason'), _PAST_SPAN_INCONCLUSIVE_PATHS_CASES)
def test_past_span_inconclusive_paths(mutate: PastMutation, reason: Tier2VerdictReason) -> None:
    # Each gate also carries a product violation: INCONCLUSIVE is checked first.
    res = decide_l49_past_span_verdict(mutate(replace(_clean_past_span_obs(), reaper_alive_zero_restarts=False)))
    assert res.verdict is Verdict.INCONCLUSIVE
    assert res.reason == reason.value


def test_past_span_read_failures_carry_their_cause() -> None:
    obs = _clean_past_span_obs()
    res = decide_l49_past_span_verdict(replace(obs, cut_ends=L49SpanStartsNotRead(cause='no AttemptEnded event of 1 cut ends')))
    assert res.fault_proof == 'no AttemptEnded event of 1 cut ends'
    res = decide_l49_past_span_verdict(replace(obs, cut_ends=L49SpanEventsNotRead(cause='partial last line')))
    assert res.fault_proof == 'partial last line'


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
        error_code='ATTEMPT_LOST_WITH_WORKER',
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
        error_code='ATTEMPT_LOST_WITH_WORKER',
        recorded_by=RecordedBy(kind='recovery'),
    )
    event = SpanEndedEvent(task_id='t2', last_send=SpanEndLastSend.COMMIT_UNKNOWN, worker_host='w2')
    assert lost_held_end_entry(LostHeldEnd(read=given_up, span_end=event)) == {
        'task_id': 't2',
        'service': 'worker-l49-2',
        'final_status': 'FAILED',
        'error_code': 'ATTEMPT_LOST_WITH_WORKER',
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


def _ended_line(task_id: str, at_wall: Any = 1_000.5) -> str:
    return json.dumps({'task_id': task_id, 'attempt': 1, 'at_wall': at_wall, 'worker_host': 'w1'})


def test_parse_attempt_ended_events_paths() -> None:
    ids = frozenset({'a', 'b'})
    full = f'{_ended_line("a")}\n{{"task_id": "z"}}\n\n{_ended_line("b", 7)}\n'
    assert parse_attempt_ended_events(full, ids) == AttemptEndedRead(
        events=(AttemptEndedEvent(task_id='a', at_wall=1_000.5), AttemptEndedEvent(task_id='b', at_wall=7.0)),
        partial_tail=False,
    )
    assert parse_attempt_ended_events('', ids) == AttemptEndedRead(events=(), partial_tail=False)
    partial = f'{_ended_line("a")}\n{{"task_id": "b'
    assert parse_attempt_ended_events(partial, ids) == AttemptEndedRead(
        events=(AttemptEndedEvent(task_id='a', at_wall=1_000.5),),
        partial_tail=True,
    )
    for bad in (
        '{"task_id": \n',
        '[1, 2]\n',
        '{"task_id": 7}\n',
        '{"task_id": "a"}\n',
        f'{_ended_line("a", "1000.5")}\n',
        f'{_ended_line("a", True)}\n',
    ):
        assert isinstance(parse_attempt_ended_events(bad, ids), AttemptEndedReadFailed), bad


def test_attempt_ended_file_read(tmp_path: Path) -> None:
    path = tmp_path / 'ended.jsonl'
    ids = frozenset({'a'})
    assert isinstance(read_attempt_ended_events(path, ids), AttemptEndedReadFailed)
    path.write_text(f'{_ended_line("a")}\n', encoding='utf-8')
    assert read_attempt_ended_events(path, ids) == AttemptEndedRead(
        events=(AttemptEndedEvent(task_id='a', at_wall=1_000.5),),
        partial_tail=False,
    )


def test_cut_ends_read_state_names_the_ends_not_read() -> None:
    read = AttemptEndedRead(
        events=(AttemptEndedEvent(task_id='c', at_wall=2.0), AttemptEndedEvent(task_id='a', at_wall=1.0)),
        partial_tail=True,
    )
    assert cut_ends_read_state(read, ('a', 'c')) == CutEndsAllRead()
    assert cut_ends_read_state(read, ('d', 'a', 'b', 'c')) == CutEndsNotYetRead(task_ids=('d', 'b'))
    assert cut_ends_read_state(AttemptEndedRead(events=(), partial_tail=False), ('a',)) == CutEndsNotYetRead(
        task_ids=('a',),
    )


def _recovered_read(task_id: str, **overrides: Any) -> HeldEndRead:
    base = _held_read(
        task_id,
        stored_once=False,
        status='FAILED',
        error_code='ATTEMPT_LOST_WITH_WORKER',
        recorded_by=RecordedBy(kind='recovery'),
    )
    return replace(base, **overrides)


@pytest.mark.parametrize(
    ('read', 'row'),
    [
        (_held_read('t'), L49CutEndRow.STORED_ONCE_BY_WORKER),
        (_held_read('t', recorded_by=RecordedBy(kind='recovery')), L49CutEndRow.OTHER),
        (_held_read('t', stored_once=False), L49CutEndRow.OTHER),
        (_recovered_read('t'), L49CutEndRow.RECOVERED_WORKER_CRASHED),
        (_recovered_read('t', attempts=2), L49CutEndRow.OTHER),
        (_recovered_read('t', error_code='WORKER_RESOLUTION_ERROR'), L49CutEndRow.OTHER),
        (_recovered_read('t', status='PENDING'), L49CutEndRow.OTHER),
        (_recovered_read('t', recorded_by=RecordedBy(kind='worker')), L49CutEndRow.OTHER),
        (_held_read('t', recorded_by=RecordedByNotCaptured()), L49CutEndRow.OTHER),
    ],
)
def test_cut_end_row(read: HeldEndRead, row: L49CutEndRow) -> None:
    assert cut_end_row(read) is row


def _span_events_of(*events: SpanEndedEvent) -> SpanEventsRead:
    return SpanEventsRead(events=events, partial_tail=False)


def test_cut_ends_join_the_reads_with_their_events() -> None:
    reads = [_held_read('t1'), _recovered_read('t2')]
    first = SpanEndedEvent(task_id='t2', last_send=SpanEndLastSend.ROW_UNCHANGED, worker_host='w2')
    last = replace(first, last_send=SpanEndLastSend.COMMIT_UNKNOWN)
    ended = AttemptEndedRead(
        events=(
            AttemptEndedEvent(task_id='t2', at_wall=30.0),
            AttemptEndedEvent(task_id='t1', at_wall=12.0),
            # A later attempt of t2 ends after its first: the span start is the earliest.
            AttemptEndedEvent(task_id='t2', at_wall=20.0),
        ),
        partial_tail=False,
    )
    assert cut_ends(reads, _span_events_of(first, last), ended) == L49CutEnds(
        ends=(
            L49CutEnd(
                task_id='t1',
                service='worker-l49-2',
                span_start_wall=12.0,
                span_event=L49SpanEndedEvent.NOT_EMITTED,
                row=L49CutEndRow.STORED_ONCE_BY_WORKER,
            ),
            L49CutEnd(
                task_id='t2',
                service='worker-l49-2',
                span_start_wall=20.0,
                span_event=L49SpanEndedEvent.COMMIT_UNKNOWN,
                row=L49CutEndRow.RECOVERED_WORKER_CRASHED,
            ),
        ),
    )


def test_cut_ends_read_failures_are_never_a_guess() -> None:
    reads = [_held_read('t1'), _held_read('t2')]
    both = AttemptEndedRead(
        events=(AttemptEndedEvent(task_id='t1', at_wall=1.0), AttemptEndedEvent(task_id='t2', at_wall=2.0)),
        partial_tail=False,
    )
    assert cut_ends(reads, SpanEventsReadFailed(cause='gone'), both) == L49SpanEventsNotRead(cause='gone')
    partial_events = SpanEventsRead(events=(), partial_tail=True)
    assert isinstance(cut_ends(reads, partial_events, both), L49SpanEventsNotRead)
    no_events = _span_events_of()
    assert cut_ends(reads, no_events, AttemptEndedReadFailed(cause='gone')) == L49SpanStartsNotRead(cause='gone')
    assert isinstance(cut_ends(reads, no_events, replace(both, partial_tail=True)), L49SpanStartsNotRead)
    only_t1 = AttemptEndedRead(events=both.events[:1], partial_tail=False)
    assert cut_ends(reads, no_events, only_t1) == L49SpanStartsNotRead(
        cause="no AttemptEnded event of 1 cut ends: ['t2']",
    )


def test_cut_end_entries_name_place_outcome_and_row() -> None:
    bounds = derive_l49_bounds(FAST_TIMING)
    window = L49CutWindow(cut_start_wall=1_000.0, repoint_start_wall=1_032.0, repoint_end_wall=1_032.2)
    reads = [_recovered_read('t1')]
    end = L49CutEnd(
        task_id='t1',
        service='worker-l49-2',
        span_start_wall=1_003.0,
        span_event=L49SpanEndedEvent.ROW_UNCHANGED,
        row=L49CutEndRow.RECOVERED_WORKER_CRASHED,
    )
    assert cut_end_entries([end], reads, window, bounds) == [
        {
            'task_id': 't1',
            'service': 'worker-l49-2',
            'span_start_wall': 1_003.0,
            'span_end_wall': 1_028.0,
            'place': 'ended_in_cut',
            'span_event': 'row_unchanged',
            'row': 'recovered_worker_crashed',
            'outcome': 'given_up_and_recovered',
            'final_status': 'FAILED',
            'error_code': 'ATTEMPT_LOST_WITH_WORKER',
            'attempts': 1,
            'recorded_by': 'recovery',
        },
    ]
    with pytest.raises(AssertionError):
        cut_end_entries([end], [_held_read('t9')], window, bounds)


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


def test_worker_sample_tracker_paths() -> None:
    base = _snap(held_ends=0, held_bytes=0)
    nothing = WorkerSampleTracker(service='w', baseline=base)
    nothing.record_outage(None)
    assert nothing.outage() == L49OutageNotSampled(scrape_failures=1)

    tracker = WorkerSampleTracker(service='w', baseline=base)
    tracker.record_outage(_snap(held_ends=2, held_bytes=20, parent=150, children=52))
    tracker.record_outage(_snap(held_ends=4, held_bytes=40, parent=180, children=54))
    tracker.record_flush(_snap(held_ends=1, held_bytes=10))
    outage = tracker.outage()
    assert isinstance(outage, L49OutageSamples)
    assert (outage.peak_held_ends, outage.peak_held_bytes) == (4, 40)
    assert outage.drain is L49Drain.HELD_AT_SPAN_END
    tracker.record_flush(None)
    assert tracker.drain() is L49Drain.NOT_SAMPLED_AT_SPAN_END
    tracker.record_flush(_snap(held_ends=0, held_bytes=0))
    assert tracker.drain() is L49Drain.DRAINED_WITHIN_SPAN
    assert isinstance(tracker.child_rss_slope(), RssSlope)

    flat = WorkerSampleTracker(service='w', baseline=base)
    flat.record_outage(_snap(held_ends=3, held_bytes=30))
    flat.record_outage(_snap(held_ends=3, held_bytes=30))
    assert flat.child_rss_slope() == RssSlopeNotComputable(samples=2)

    assert final_sample(base, None, scrape_failures=3) == L49FinalSampleMissing(scrape_failures=3)
    assert final_sample(base, _snap(held_ends=0, held_bytes=0, unheld=2), scrape_failures=0) == L49FinalSample(
        held_ends=0,
        held_bytes=0,
        unheld_ends_delta=2,
        span_ended_delta=0,
        queue_full_delta=0,
    )


# --------------------------------------------------------------------------- #
# Parent memory: the sampler of the worker parent and its log
# --------------------------------------------------------------------------- #


def test_parse_proc_status_vmrss_paths() -> None:
    status = 'Name:\tpython\nVmPeak:\t  900000 kB\nVmRSS:\t  123456 kB\nThreads:\t40\n'
    assert parse_proc_status_vmrss(status) == VmRssRead(rss_bytes=123_456 * 1_024)
    assert isinstance(parse_proc_status_vmrss('Name:\tkthreadd\nThreads:\t1\n'), VmRssReadFailed)
    assert isinstance(parse_proc_status_vmrss('VmRSS:\t  12 MB\n'), VmRssReadFailed)
    assert isinstance(parse_proc_status_vmrss('VmRSS:\t  x kB\n'), VmRssReadFailed)


def test_samples_parent_memory_only_in_the_worker_parent() -> None:
    assert samples_parent_memory({L49_PARENT_MEMORY_SAMPLER_ENV: '1'}) is True
    # A Perennial child (task, handler or preload) inherits the variable and marks itself first.
    assert samples_parent_memory({L49_PARENT_MEMORY_SAMPLER_ENV: '1', PERENNIAL_CHILD_PROCESS_ENV: '1'}) is False
    # The harness, the producer and the other services do not set the variable.
    assert samples_parent_memory({}) is False
    assert samples_parent_memory({L49_PARENT_MEMORY_SAMPLER_ENV: '0'}) is False


def test_l49_worker_services_start_the_sampler() -> None:
    compose_text = (REPO_ROOT / 'faults' / 'tier2' / 'compose.yaml').read_text(encoding='utf-8')
    # The workers of the three rows that measure the parent memory, and the one worker of the above-budget row.
    assert compose_text.count(f'{L49_PARENT_MEMORY_SAMPLER_ENV}: "1"') == L49_WORKER_COUNT + 1
    assert l49_parent_memory_log_name('abc123') == 'l49_parent_memory_abc123.jsonl'


def _fake_mallinfo2(uordblks: int, hblkhd: int) -> Callable[[], MallInfo2]:
    def call() -> MallInfo2:
        info = MallInfo2()
        info.uordblks = uordblks
        info.hblkhd = hblkhd
        info.arena = 999_999
        return info

    return call


def test_mallinfo2_counter_sums_the_blocks_in_use() -> None:
    counter = Mallinfo2Counter(function=_fake_mallinfo2(uordblks=1_000, hblkhd=4_000))
    assert counter.heap_in_use_bytes() == 5_000
    # On the platform of this run: glibc has mallinfo2; another C library has none.
    match load_mallinfo2():
        case Mallinfo2Counter() as loaded:
            assert loaded.heap_in_use_bytes() > 0
        case Mallinfo2Unavailable(cause=cause):
            assert cause


def test_sampler_line_builders() -> None:
    counter = Mallinfo2Counter(function=_fake_mallinfo2(uordblks=10, hblkhd=20))
    missing = Mallinfo2Unavailable(cause='AttributeError: mallinfo2')
    assert start_line(pid=7, ts_wall=1.5, counter=counter) == {
        'kind': 'start', 'pid': 7, 'ts_wall': 1.5, 'heap_counter': 'mallinfo2',
    }
    assert start_line(pid=7, ts_wall=1.5, counter=missing) == {
        'kind': 'start', 'pid': 7, 'ts_wall': 1.5, 'heap_counter': 'unavailable', 'cause': 'AttributeError: mallinfo2',
    }
    assert sample_line(pid=7, ts_wall=2.0, vmrss_bytes=4_096, counter=counter) == {
        'kind': 'sample', 'pid': 7, 'ts_wall': 2.0, 'vmrss_bytes': 4_096, 'heap_in_use_bytes': 30,
    }
    assert sample_line(pid=7, ts_wall=2.0, vmrss_bytes=4_096, counter=missing) == {
        'kind': 'sample', 'pid': 7, 'ts_wall': 2.0, 'vmrss_bytes': 4_096,
    }
    assert stopped_line(pid=7, ts_wall=3.0, cause='x') == {'kind': 'stopped', 'pid': 7, 'ts_wall': 3.0, 'cause': 'x'}


def _run_sampler(counter: Mallinfo2Counter | Mallinfo2Unavailable, sample_limit: int) -> list[dict[str, Any]]:
    log = io.StringIO()
    run_parent_memory_sampler(log, counter=counter, interval_s=0.0, sample_limit=sample_limit)
    return [json.loads(line) for line in log.getvalue().splitlines()]


@pytest.mark.skipif(not Path('/proc/self/status').is_file(), reason='the sampler reads /proc/self/status (Linux)')
def test_run_parent_memory_sampler_writes_a_bounded_log_the_parser_reads() -> None:
    counter = Mallinfo2Counter(function=_fake_mallinfo2(uordblks=10, hblkhd=20))
    lines = _run_sampler(counter, sample_limit=3)
    assert [line['kind'] for line in lines] == ['start', 'sample', 'sample', 'sample', 'stopped']
    assert lines[-1]['cause'] == 'sample limit 3 reached'
    assert all(line['heap_in_use_bytes'] == 30 and line['vmrss_bytes'] > 0 for line in lines[1:4])
    text = ''.join(json.dumps(line) + '\n' for line in lines)
    log = parse_parent_memory_log(text, pid=lines[0]['pid'], since_wall=0.0)
    assert isinstance(log, ParentMemoryLog)
    assert isinstance(log.heap_in_use, HeapInUseReadings)
    assert [r.value_bytes for r in log.heap_in_use.readings] == [30, 30, 30]
    assert len(log.vmrss) == 3
    assert log.sampler == SamplerStopped(cause='sample limit 3 reached')

    unavailable = _run_sampler(Mallinfo2Unavailable(cause='no symbol'), sample_limit=1)
    assert 'heap_in_use_bytes' not in unavailable[1]
    log = parse_parent_memory_log(
        ''.join(json.dumps(line) + '\n' for line in unavailable), pid=unavailable[0]['pid'], since_wall=0.0,
    )
    assert isinstance(log, ParentMemoryLog)
    assert log.heap_in_use == HeapInUseNotCounted(cause='no symbol')


def _line(**fields: Any) -> str:
    return json.dumps(fields) + '\n'


def _log_text(*, pid: int = 7) -> str:
    return (
        _line(kind='start', pid=99, ts_wall=0.5, heap_counter='mallinfo2')
        + _line(kind='sample', pid=99, ts_wall=0.6, vmrss_bytes=1, heap_in_use_bytes=1)
        + _line(kind='start', pid=pid, ts_wall=1.0, heap_counter='mallinfo2')
        + _line(kind='sample', pid=pid, ts_wall=1.1, vmrss_bytes=1_000, heap_in_use_bytes=100)
        + _line(kind='sample', pid=pid, ts_wall=2.1, vmrss_bytes=1_500, heap_in_use_bytes=600)
        + _line(kind='sample', pid=pid, ts_wall=2.9, vmrss_bytes=1_400, heap_in_use_bytes=500)
        + _line(kind='sample', pid=pid, ts_wall=3.1, vmrss_bytes=1_900, heap_in_use_bytes=450)
        + _line(kind='sample', pid=pid, ts_wall=3.5, vmrss_bytes=1_700, heap_in_use_bytes=700)
        + _line(kind='sample', pid=pid, ts_wall=4.5, vmrss_bytes=1_600, heap_in_use_bytes=200)
        + _line(kind='sample', pid=pid, ts_wall=5.2, vmrss_bytes=1_100, heap_in_use_bytes=120)
        + _line(kind='sample', pid=pid, ts_wall=5.3, vmrss_bytes=9_999, heap_in_use_bytes=9_999)
        + '{"kind": "sample", "pid": 7, "ts_w'
    )


MARKS = L49WindowMarks(baseline_wall=1.5, repoint_wall=3.0, flush_end_wall=4.0, post_drain_wall=5.0)


def test_parse_parent_memory_log_keeps_the_worker_parent_since_the_mark() -> None:
    log = parse_parent_memory_log(_log_text(), pid=7, since_wall=0.9)
    assert isinstance(log, ParentMemoryLog)
    assert log.pid == 7
    # The other PID (an earlier process) and the unfinished last line are not read.
    assert [r.value_bytes for r in log.vmrss] == [1_000, 1_500, 1_400, 1_900, 1_700, 1_600, 1_100, 9_999]
    assert isinstance(log.heap_in_use, HeapInUseReadings)
    assert log.heap_in_use.readings[0] == MemoryReading(ts_wall=1.1, value_bytes=100)
    assert log.sampler == SamplerRunning()


_BAD_LOGS: list[tuple[str, str]] = [
    ('', 'no sampler start of pid 7'),
    ('not json\n', 'line 1: not JSON'),
    ('[1]\n', 'line 1: not an object'),
    (_line(kind='start', pid='7', ts_wall=1.0), 'line 1: no string kind'),
    (_line(kind='sample', pid=7, ts_wall=1.0, vmrss_bytes=1), 'line 1: a sample line before the start line'),
    (_line(kind='start', pid=7, ts_wall=1.0), 'line 1: start line without a heap_counter'),
    (
        _line(kind='start', pid=7, ts_wall=1.0, heap_counter='mallinfo2') + _line(kind='start', pid=7, ts_wall=1.1, heap_counter='mallinfo2'),
        'line 2: a second sampler start of pid 7',
    ),
    (
        _line(kind='start', pid=7, ts_wall=1.0, heap_counter='mallinfo2') + _line(kind='sample', pid=7, ts_wall=1.1, vmrss_bytes=1),
        'line 2: sample without integer vmrss_bytes and heap_in_use_bytes',
    ),
    (
        _line(kind='start', pid=7, ts_wall=1.0, heap_counter='unavailable', cause='x')
        + _line(kind='sample', pid=7, ts_wall=1.1, vmrss_bytes=1, heap_in_use_bytes=1),
        'line 2: sample without integer vmrss_bytes, or with heap bytes',
    ),
    (
        _line(kind='start', pid=7, ts_wall=1.0, heap_counter='mallinfo2') + _line(kind='other', pid=7, ts_wall=1.1),
        "line 2: unknown kind 'other'",
    ),
]


@pytest.mark.parametrize(('text', 'cause'), _BAD_LOGS)
def test_parse_parent_memory_log_rejects_other_shapes(text: str, cause: str) -> None:
    log = parse_parent_memory_log(text, pid=7, since_wall=0.0)
    assert isinstance(log, ParentMemoryLogReadFailed)
    assert log.cause.startswith(cause), log.cause


def test_memory_points_cut_the_readings_at_the_marks() -> None:
    log = parse_parent_memory_log(_log_text(), pid=7, since_wall=0.9)
    assert isinstance(log, ParentMemoryLog)
    # Baseline 1_000 (1.1); holding: the last reading before the repoint (2.9), not the peak (2.1);
    # flush peak: the largest in [3.0, 4.0]; post drain: the first reading at or after 5.0.
    assert memory_points(log.vmrss, MARKS) == ParentMemoryPoints(
        baseline_bytes=1_000,
        holding=ParentMemoryPoint(value_bytes=1_400, growth_bytes=400),
        flush_peak=ParentMemoryPoint(value_bytes=1_900, growth_bytes=900),
        post_drain=ParentMemoryPoint(value_bytes=1_100, growth_bytes=100),
    )
    assert memory_points(log.vmrss, replace(MARKS, baseline_wall=1.0)) == ParentMemoryNotSampled(
        cause='no reading of the worker parent before the baseline mark',
    )
    gaps = memory_points(log.vmrss[:1], MARKS)
    assert gaps == ParentMemoryPoints(
        baseline_bytes=1_000,
        holding=ParentMemoryPointNotSampled(),
        flush_peak=ParentMemoryPointNotSampled(),
        post_drain=ParentMemoryPointNotSampled(),
    )


def test_claimed_parent_memory_reads_the_source_of_the_profile() -> None:
    log = parse_parent_memory_log(_log_text(), pid=7, since_wall=0.9)
    vmrss = claimed_parent_memory(log, ParentMemorySource.PROC_STATUS_VMRSS, MARKS)
    heap = claimed_parent_memory(log, ParentMemorySource.GLIBC_HEAP_IN_USE, MARKS)
    assert isinstance(vmrss, ParentMemoryPoints) and vmrss.baseline_bytes == 1_000
    assert heap == ParentMemoryPoints(
        baseline_bytes=100,
        holding=ParentMemoryPoint(value_bytes=500, growth_bytes=400),
        flush_peak=ParentMemoryPoint(value_bytes=700, growth_bytes=600),
        post_drain=ParentMemoryPoint(value_bytes=120, growth_bytes=20),
    )
    failed = ParentMemoryLogReadFailed(cause='missing')
    assert claimed_parent_memory(failed, ParentMemorySource.PROC_STATUS_VMRSS, MARKS) == ParentMemoryNotSampled(cause='missing')
    unavailable = parse_parent_memory_log(
        _line(kind='start', pid=7, ts_wall=1.0, heap_counter='unavailable', cause='no symbol')
        + _line(kind='sample', pid=7, ts_wall=1.1, vmrss_bytes=10),
        pid=7,
        since_wall=0.0,
    )
    assert claimed_parent_memory(unavailable, ParentMemorySource.GLIBC_HEAP_IN_USE, MARKS) == HeapInUseNotCounted(
        cause='no symbol',
    )
    assert isinstance(claimed_parent_memory(unavailable, ParentMemorySource.PROC_STATUS_VMRSS, MARKS), ParentMemoryPoints)


def test_parent_memory_diag_names_both_series() -> None:
    log = parse_parent_memory_log(_log_text(), pid=7, since_wall=0.9)
    diag = parent_memory_diag(log, MARKS)
    assert diag == {
        'read': 'ok',
        'pid': 7,
        'samples': 8,
        'sampler': 'running',
        'vmrss': {'baseline_bytes': 1_000, 'holding_growth': 400, 'flush_peak_growth': 900, 'post_drain_growth': 100},
        'glibc_heap_in_use': {
            'baseline_bytes': 100, 'holding_growth': 400, 'flush_peak_growth': 600, 'post_drain_growth': 20,
        },
    }
    assert parent_memory_diag(ParentMemoryLogReadFailed(cause='x'), MARKS) == {'read': 'failed', 'cause': 'x'}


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
        ('perennial_faults', 'perennial', 3, 2, 0, 250_000),
        ('perennial_faults', 'other', 1, 1, 1, 0),
    ]
    assert parse_pgbouncer_show_pools(cols, rows) == PgBouncerPoolStats(cl_waiting=3, maxwait_s=1.0)
    assert parse_pgbouncer_show_pools(cols, rows[:1]) == PgBouncerPoolAbsent()
    with pytest.raises(ValueError):
        parse_pgbouncer_show_pools(['database', 'maxwait'], rows)


def test_metrics_array_slope_and_startup_parsers() -> None:
    prom = '\n'.join(
        [
            'perennial_end_path_held_ends 8',
            'perennial_end_path_held_bytes 33521664',
            'perennial_end_path_held_ends_refused_total 1',
            'perennial_end_path_span_ended_total 2',
            'perennial_end_path_retries_total{cause="queue_full"} 0',
            'perennial_worker_memory_rss_bytes{process="parent"} 90000000',
            'perennial_worker_memory_rss_bytes{process="children"} 45000000',
            'perennial_worker_seats_in_use 8',
            'perennial_worker_claim_passes_total{result="claimed"} 12',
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
    assert parse_startup_application_name(b'user\x00perennial\x00application_name\x00fault_l49_w3\x00\x00') == 'fault_l49_w3'
    assert parse_startup_application_name(b'user\x00perennial\x00\x00') == ''


# --------------------------------------------------------------------------- #
# Wire tap: the proxy (runs an asyncio server on 127.0.0.1)
# --------------------------------------------------------------------------- #

FUSED_PARSE_BODY = (
    b'\x00SELECT * FROM perennial_end_task_run_batch('
    b'$1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20'
    b')\x00' + struct.pack('!H', 0)
)


def _startup(app: str) -> bytes:
    params = b'user\x00perennial\x00application_name\x00' + app.encode() + b'\x00\x00'
    return struct.pack('!II', 8 + len(params), 196_608) + params


def _fused_bind_body() -> bytes:
    p0 = struct.pack('!iiiii', 1, 0, 2950, 2, 1) + (b'\x00' * 40)
    p4 = struct.pack('!iiiii', 1, 0, 23, 1, 1) + struct.pack('!ii', 4, 7)
    p12 = struct.pack('!iiiii', 1, 0, 25, 2, 1) + struct.pack('!i', 3) + b'abc' + struct.pack('!i', 5) + b'defgh'
    params: list[bytes | None] = [None] * 20
    params[0] = p0
    params[4] = p4
    params[12] = p12
    encoded_params = b''.join(
        struct.pack('!i', -1) if p is None else struct.pack('!i', len(p)) + p
        for p in params
    )
    return (
        b'\x00\x00'
        + struct.pack('!HH', 0, len(params))
        + encoded_params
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
            assert ev.content == BindDecoded(rows=2, envelope_bytes=8, worker_id='7')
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
    assert 'ghcr.io/suleymanozkeskin/perennial/pgbouncer:v1.24.1-p1@sha256:' in compose_text
    for i in range(1, L49_WORKER_COUNT + 1):
        assert f'@l49-wire-tap:16432/perennial_faults?sslmode=disable&application_name=fault_l49_w{i}\n' in compose_text

    expected_ids = {'L49-bytes-fill', 'L49-count-fill', 'L49-above-budget', 'L49-past-span'}
    loaded = load_manifest(REPO_ROOT / 'faults' / 'manifest.toml')
    assert isinstance(loaded, Ok), loaded
    entries = {e.id: e for e in loaded.value.entries if e.id in expected_ids}
    assert set(entries.keys()) == expected_ids
    for e in entries.values():
        assert e.cell in ('L4/failover-under-load', 'L5/failover-under-load')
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
                # Every INCONCLUSIVE of the row fails the job on both profiles.
                for row_id in expected_ids:
                    judge = plan_entry.row_judges.get(row_id, gv_mod.UNDECLARED_ROW_JUDGE)
                    assert isinstance(judge.provable_on, gv_mod.AnyProfile), row_id
        finally:
            sys.modules.pop(mod_name, None)

    readme_text = (REPO_ROOT / 'faults' / 'README.md').read_text(encoding='utf-8')
    for row_id in expected_ids:
        assert row_id in readme_text
    assert 'no_surge_flusher_starts_in_the_reconnect_ramp' in readme_text
    assert '`tier2/harness/wire_tap.py` | `fetch_pgbouncer_pool_stats`' in readme_text


def test_past_span_self_stop_window_and_verdict_both_profiles() -> None:
    fast = derive_l49_past_span_self_stop_window(FAST_TIMING)
    assert fast.self_stop_after_s == FAST_TIMING.self_stop_after_s
    assert fast.exit_lower_bound_s == 23.0
    assert fast.exit_upper_bound_s == 27.75
    assert fast.outage_margin_s == 3.75
    assert fast.outage_s == 28.75

    default = derive_l49_past_span_self_stop_window(DEFAULT_TIMING)
    assert default.self_stop_after_s == DEFAULT_TIMING.self_stop_after_s
    assert default.exit_lower_bound_s == 119.0
    assert default.exit_upper_bound_s == 152.75
    assert default.outage_margin_s == 32.75
    assert default.outage_s == 182.75

    clean = L49PastSpanSelfStopObservation(
        window=fast,
        failover=L49FailoverFacts(
            pre_sync_primary_ready=True,
            primary_killed_fenced=True,
            primary_remained_fenced=True,
            standby_promoted_new_timeline=True,
            proxies_repointed_verified=True,
        ),
        actual_outage_s=fast.outage_s,
        expected_cut_tasks=32,
        peak_held_ends_total=32,
        worker_stops=tuple(
            L49PastSpanWorkerStop(service=svc, exit_code=5, time_to_exit_s=25.0)
            for svc in L49_SERVICES
        ),
        ack_during_outage_count=0,
        dead_workers_count=4,
        recovered_count=32,
        single_attempt_count=32,
        recovery_recorded_count=32,
        reaper_alive_zero_restarts=True,
        setup_failed=False,
        post_fault_error=None,
    )
    ok = decide_l49_past_span_self_stop_verdict(clean)
    assert ok.verdict is Verdict.GREEN
    assert ok.reason == Tier2VerdictReason.ALL_CHECKS_PASSED.value

    assert decide_l49_past_span_self_stop_verdict(replace(clean, setup_failed=True)).verdict is Verdict.SETUP_FAILED
    assert decide_l49_past_span_self_stop_verdict(replace(clean, post_fault_error='boom')).verdict is Verdict.INCONCLUSIVE
    assert decide_l49_past_span_self_stop_verdict(replace(clean, actual_outage_s=fast.self_stop_after_s)).verdict is Verdict.INCONCLUSIVE
    assert decide_l49_past_span_self_stop_verdict(replace(clean, ack_during_outage_count=1)).verdict is Verdict.RED
    assert decide_l49_past_span_self_stop_verdict(replace(clean, dead_workers_count=3)).verdict is Verdict.RED
    assert decide_l49_past_span_self_stop_verdict(replace(clean, recovered_count=31)).verdict is Verdict.RED
    assert decide_l49_past_span_self_stop_verdict(
        replace(
            clean,
            worker_stops=(
                L49PastSpanWorkerStop(service=L49_SERVICES[0], exit_code=0, time_to_exit_s=25.0),
                *clean.worker_stops[1:],
            ),
        ),
    ).verdict is Verdict.RED
    assert decide_l49_past_span_self_stop_verdict(
        replace(
            clean,
            worker_stops=(
                L49PastSpanWorkerStop(service=L49_SERVICES[0], exit_code=5, time_to_exit_s=28.0),
                *clean.worker_stops[1:],
            ),
        ),
    ).verdict is Verdict.RED


def _held_nothing_snapshot() -> L49WorkerMetricsSnapshot:
    return parse_l49_worker_metrics('')


def test_the_first_scrape_waits_for_the_endpoint_of_a_started_worker(monkeypatch: pytest.MonkeyPatch) -> None:
    answers = iter([
        failover_rows._ScrapeFailed(cause='ConnectionRefusedError: refused'),
        failover_rows._ScrapeFailed(cause='TimeoutError: timed out'),
        _held_nothing_snapshot(),
    ])
    monkeypatch.setattr(failover_rows, '_read_worker_metrics', lambda _svc: next(answers))
    monkeypatch.setattr(failover_rows, 'SAMPLE_POLL_S', 0.0)

    assert asyncio.run(failover_rows._baseline_metrics('worker-l49-2')) == _held_nothing_snapshot()


def test_a_worker_that_answers_no_scrape_is_a_failed_setup_with_its_cause(monkeypatch: pytest.MonkeyPatch) -> None:
    refused = failover_rows._ScrapeFailed(cause='ConnectionRefusedError: refused')
    monkeypatch.setattr(failover_rows, '_read_worker_metrics', lambda _svc: refused)
    monkeypatch.setattr(failover_rows, 'WORKER_READY_TIMEOUT_S', 0.0)

    with pytest.raises(failover_rows._PreFaultSetupError, match='worker-l49-2 gave no /metrics answer .*ConnectionRefusedError: refused'):
        asyncio.run(failover_rows._baseline_metrics('worker-l49-2'))


@pytest.mark.parametrize('profile', ['fast', 'default-bounds'])
def test_every_l49_payload_is_below_the_registered_value_limit(profile: str) -> None:
    bounds = derive_l49_bounds(load_profile_timing(profile))
    core_bounds = read_core_held_end_byte_bounds()
    limit = l49_cluster()._stored_value_limit_bytes
    assert limit == core_bounds.stored_value_maximum
    for payload_bytes in (
        bounds.bytes_variant_payload_bytes,
        bounds.count_variant_payload_bytes,
        core_bounds.per_end_payload_bytes,
    ):
        assert payload_bytes + core_bounds.stored_value_wrapper_margin <= limit


def test_every_l49_worker_can_read_the_core_bounds() -> None:
    """The app of each L49 worker reads its value limit from the sources of the core."""
    compose = (REPO_ROOT / 'faults/tier2/compose.yaml').read_text(encoding='utf-8')
    services = dict(re.findall(r'(?ms)^  (worker-l49-[a-z0-9-]+):\n(.*?)(?=^  [a-z]|^[a-z]|\Z)', compose))
    assert len(services) == L49_WORKER_COUNT + 1
    assert [name for name, text in services.items() if '../../core:/workspace/core:ro' not in text] == []


def _release(variant: L49Variant, ends: int, *, held_after_samples: int, wait_s: float) -> tuple[list[str], int]:
    """Release ``ends`` of two workers that hold an end some samples after its release. Returns the gates in release
    order, and the most ends of one worker that were released and not held."""
    workers = ('w1', 'w2')
    released: list[str] = []
    held: dict[str, int] = dict.fromkeys(workers, 0)
    samples = 0
    most_open = 0

    def open_ends(worker: str) -> int:
        return sum(gate.startswith(worker) for gate in released) - held[worker]

    def release(gate_name: str) -> None:
        nonlocal most_open, samples
        released.append(gate_name)
        samples = 0
        most_open = max(most_open, *(open_ends(worker) for worker in workers))

    async def sample() -> dict[str, int]:
        nonlocal samples
        samples += 1
        if samples > held_after_samples:
            for worker in workers:
                held[worker] += open_ends(worker)
        return dict(held)

    asyncio.run(
        release_waves_when_held(
            {worker: l49_release_waves(variant, [f'{worker}_{idx}' for idx in range(ends)]) for worker in workers},
            release=release,
            sample_held_ends=sample,
            until_mono=time.monotonic() + wait_s,
            poll_s=0.0,
        ),
    )
    return released, most_open


def test_bytes_fill_releases_one_large_end_of_a_worker_at_a_time() -> None:
    released, most_open = _release(L49Variant.BYTES_FILL, 8, held_after_samples=2, wait_s=30.0)
    assert most_open == 1
    assert sorted(released) == sorted(f'{worker}_{idx}' for worker in ('w1', 'w2') for idx in range(8))


def test_count_fill_releases_every_end_in_waves_of_four() -> None:
    released, most_open = _release(L49Variant.COUNT_FILL, 16, held_after_samples=2, wait_s=30.0)
    assert most_open == 4
    assert len(set(released)) == 32


def test_ends_that_are_never_held_are_all_released_when_the_time_is_over() -> None:
    released, _ = _release(L49Variant.BYTES_FILL, 8, held_after_samples=1_000_000_000, wait_s=0.05)
    assert len(set(released)) == 16


def test_past_span_releases_its_large_ends_through_the_waves_of_bytes_fill() -> None:
    row = (REPO_ROOT / 'faults/tier2/tests/test_l49_failover_under_load.py').read_text(encoding='utf-8')
    past_span = row[row.index("@pytest.mark.fault_row('L49-past-span')"):]
    assert past_span.count('release_waves_when_held(') == 1
    assert past_span.count('l49_release_waves(\n                        L49Variant.BYTES_FILL') == 1
    assert past_span.count('str(bounds.bytes_variant_payload_bytes)') == 1, 'no large end is released outside the waves'
