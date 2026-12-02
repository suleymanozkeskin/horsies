"""Pure verdict decision functions and bound derivations for Tier 2 rows (L24, L25, L28, L49)."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from enum import Enum
from typing import Final

from faults.tier1.app.config import (
    CANCEL_GRACE_MS,
    CANCEL_REQUEST_BOUND_MS,
    FUSED_BATCH_MAX_BYTES,
    LIVENESS_LOCK_LOST_EXIT_CODE,
    LIVENESS_PROBE_INTERVAL_MS,
    LIVENESS_WATCH_INTERVAL_MS,
    RECONNECT_JITTER_MS,
    WORST_END_AFTER_DEADLINE_MS,
    ProfileTiming,
)
from faults.tier1.harness.docker_ctl import ContainerState
from faults.tier1.harness.report import Verdict
from faults.tier1.harness.verdicts import RecoveryEvidenceKind
from faults.tier2.app.l49_profile import L49_FLUSHER_BOUND, L49_SEATS_PER_WORKER, L49_WORKER_COUNT

# Named margins for L24 outage derivation from profile O (regain_overhead_s), T (outage_tolerance_s),
# and reaper check_interval_s.
L24_OVERHEAD_MARGIN_S: Final = 5.0
L24_TOLERANCE_MARGIN_S: Final = 7.0
L24_FAST_TOLERANCE_MARGIN_S: Final = 2.0
L24_FAST_MIN_OUTAGE_S: Final = 4.0
L24_OUTAGE_LOWER_SLACK_S: Final = 0.25
L24_REAPER_PROBE_MARGIN_S: Final = 2.0
# PG16 flushes per-backend pg_stat_user_functions counters after IDLE_STATS_UPDATE_TIMEOUT (10 s).
L24_STATS_FLUSH_ALLOWANCE_S: Final = 10.5
# Allowance for standby promotion + reaper reconnect before its unheld-owner probe window begins.
L24_REAPER_CONNECT_ALLOWANCE_S: Final = 5.0

# Named margins for L25 exit bounds and outage derivation from RB, probe interval, and watch interval.
L25_LIVENESS_PROBE_INTERVAL_S: Final = LIVENESS_PROBE_INTERVAL_MS / 1_000.0
L25_LIVENESS_WATCH_INTERVAL_S: Final = LIVENESS_WATCH_INTERVAL_MS / 1_000.0
L25_EARLY_EXIT_MARGIN_S: Final = 1.0
L25_EXIT_POLL_LAG_BOUND_S: Final = 1.0
L25_EXIT_UPPER_MARGIN_S: Final = 1.5
L25_OUTAGE_PAST_UPPER_BOUND_MARGIN_S: Final = 7.25
L25_EXIT_WAIT_EXTRA_S: Final = 15.0
# Same PostgreSQL server clock compares microsecond timestamptz values formatted via RFC3339/float;
# 1 ms accounts only for float/ISO8601 rounding, not clock skew.
L25_CLOCK_ROUNDING_EPSILON_S: Final = 0.001

# Synchronous vs asynchronous replication latency toxic D on pg-repl.
# Derived per profile strictly below the worker's end-write statement deadline
# (runner_heartbeat_interval_ms) so L24-no-loss / L25-no-loss complete all 4 commit kinds cleanly
# without tripping WorkDeadline cancel during SyncRepWaitForLSN, while staying well above async
# burst latency (< 0.25 s) so the paired async control loses 4/4 commits cleanly.
SYNC_REPL_LATENCY_CAP_MS: Final = 2_500
SYNC_REPL_DEADLINE_MARGIN_MS: Final = 350
SYNC_REPL_LATENCY_MIN_MS: Final = 400
SYNC_MIN_ACK_WAIT_RATIO: Final = 0.8
ASYNC_MAX_ACK_WAIT_RATIO: Final = 0.48

# Default-bounds reference constants retained for direct unit tests and documentation.
SYNC_REPL_LATENCY_MS: Final = SYNC_REPL_LATENCY_CAP_MS
SYNC_REPL_LATENCY_S: Final = SYNC_REPL_LATENCY_MS / 1_000.0
SYNC_ACK_WAIT_TOLERANCE_S: Final = round(SYNC_REPL_LATENCY_S * (1.0 - SYNC_MIN_ACK_WAIT_RATIO), 3)
SYNC_MIN_ACK_WAIT_S: Final = round(SYNC_REPL_LATENCY_S * SYNC_MIN_ACK_WAIT_RATIO, 3)
ASYNC_MAX_ACK_WAIT_S: Final = round(SYNC_REPL_LATENCY_S * ASYNC_MAX_ACK_WAIT_RATIO, 3)

# Named offsets for L24-deadline-below-rtt (D strictly above the profile's end-write deadline):
# +2500 ms keeps D > end_write_deadline on every profile while staying below fast claim_lease (4 s);
# observing for end_write_deadline + 1.1 s allows WorkDeadline cancel + 0.5 s replay backoff +
# replay execution while still leaving > 1.3 s headroom to SIGKILL primary before WAL arrives.
DEADLINE_BELOW_RTT_EXTRA_MS: Final = 2_500
DEADLINE_BELOW_RTT_OBSERVE_EXTRA_S: Final = 1.1


class Tier2VerdictReason(str, Enum):
    """Closed reason vocabulary for Tier 2 failover row verdicts."""

    SETUP_FAILED = 'setup_failed'
    POST_FAULT_HARNESS_ERROR = 'post_fault_harness_error'
    SYNC_PRECONDITION_NOT_MET = 'sync_precondition_not_met'
    PRE_LIVENESS_NOT_HELD = 'pre_liveness_not_held'
    PRE_WORKLOAD_NOT_READY = 'pre_workload_not_ready'
    SYNC_BURST_NOT_PROVEN = 'sync_burst_not_proven'
    ASYNC_CONTROL_NOT_PROVEN = 'async_control_not_proven'
    PRIMARY_FENCE_BROKEN = 'primary_fence_broken'
    STANDBY_PROMOTION_NOT_PROVEN = 'standby_promotion_not_proven'
    PROXY_TRANSITION_NOT_PROVEN = 'proxy_transition_not_proven'
    HELD_ENDS_NOT_PROVEN = 'held_ends_not_proven'
    OUTAGE_WINDOW_NOT_IN_BOUNDS = 'outage_window_not_in_bounds'
    REAPER_UNHELD_PROBE_NOT_PROVEN = 'reaper_unheld_probe_not_proven'
    EXIT_OR_TERMINAL_CLOCK_NOT_PROVEN = 'exit_or_terminal_clock_not_proven'
    PROFILE_CANNOT_SEPARATE_TOLERANCE_FROM_OVERHEAD = 'profile_cannot_separate_tolerance_from_overhead'
    PGBOUNCER_CONFIG_NOT_PROVEN = 'pgbouncer_config_not_proven'
    LOCK_CONTENTION_NOT_PROVEN = 'lock_contention_not_proven'
    CANCEL_ROUTING_NOT_PROVEN = 'cancel_routing_not_proven'
    CONNECTION_REUSE_NOT_PROVEN = 'connection_reuse_not_proven'
    WIRE_TAP_NOT_PROVEN = 'wire_tap_not_proven'
    WORKER_LOAD_NOT_PROVEN = 'worker_load_not_proven'
    RSS_SAMPLE_NOT_PROVEN = 'rss_sample_not_proven'
    WORKER_OUTAGE_SAMPLE_MISSING = 'worker_outage_sample_missing'
    WORKER_FINAL_SAMPLE_MISSING = 'worker_final_sample_missing'
    WORKER_DRAIN_SAMPLE_MISSING = 'worker_drain_sample_missing'
    SPAN_EVENTS_NOT_READ = 'span_events_not_read'
    OVERSIZED_SEND_NOT_PROVEN_IN_OUTAGE = 'oversized_send_not_proven_in_outage'
    PRODUCT_DEFECT = 'product_defect'
    ALL_CHECKS_PASSED = 'all_checks_passed'


class L25TerminalOrder(str, Enum):
    """Order of a recovered task's terminal timestamp relative to worker exit 79 on PostgreSQL's clock."""

    BEFORE_EXIT = 'before_exit'
    AMBIGUOUS_EXIT_SLICE = 'ambiguous_exit_slice'
    AFTER_EXIT = 'after_exit'


@dataclass(frozen=True, slots=True)
class Tier2VerdictDecision:
    """Closed verdict result carrying an explicit reason and optional fault proof."""

    verdict: Verdict
    reason: str
    fault_proof: str | None = None
    doc_limit_ref: str | None = None


@dataclass(frozen=True, slots=True)
class SyncReplLatencyBounds:
    """Profile-derived ``pg-repl`` latency toxic D kept strictly below the profile's end-write deadline."""

    end_write_deadline_ms: int
    repl_latency_ms: int
    repl_latency_s: float
    min_sync_ack_wait_s: float
    max_async_ack_wait_s: float


@dataclass(frozen=True, slots=True)
class L24DeadlineBelowRttBounds:
    """Profile-derived ``pg-repl`` latency D strictly above the profile's end-write deadline."""

    end_write_deadline_ms: int
    end_write_deadline_s: float
    repl_latency_ms: int
    repl_latency_s: float
    observe_after_syncrep_s: float


def derive_sync_repl_latency_bounds(timing: ProfileTiming) -> SyncReplLatencyBounds:
    """Derive ``pg-repl`` latency D strictly below ``timing.runner_heartbeat_interval_ms``. Pure."""
    end_write_deadline_ms = timing.runner_heartbeat_interval_ms
    raw_ms = min(SYNC_REPL_LATENCY_CAP_MS, end_write_deadline_ms - SYNC_REPL_DEADLINE_MARGIN_MS)
    if raw_ms < SYNC_REPL_LATENCY_MIN_MS:
        raise ValueError(
            f'Profile {timing.name!r} end_write_deadline_ms={end_write_deadline_ms} leaves '
            f'repl_latency_ms={raw_ms} < SYNC_REPL_LATENCY_MIN_MS={SYNC_REPL_LATENCY_MIN_MS}',
        )
    repl_latency_s = raw_ms / 1_000.0
    return SyncReplLatencyBounds(
        end_write_deadline_ms=end_write_deadline_ms,
        repl_latency_ms=raw_ms,
        repl_latency_s=repl_latency_s,
        min_sync_ack_wait_s=round(repl_latency_s * SYNC_MIN_ACK_WAIT_RATIO, 3),
        max_async_ack_wait_s=round(repl_latency_s * ASYNC_MAX_ACK_WAIT_RATIO, 3),
    )


def derive_l24_deadline_below_rtt_bounds(timing: ProfileTiming) -> L24DeadlineBelowRttBounds:
    """Derive ``L24-deadline-below-rtt`` latency D > end-write deadline and pre-kill observe window. Pure."""
    end_write_deadline_ms = timing.runner_heartbeat_interval_ms
    end_write_deadline_s = end_write_deadline_ms / 1_000.0
    repl_latency_ms = end_write_deadline_ms + DEADLINE_BELOW_RTT_EXTRA_MS
    repl_latency_s = repl_latency_ms / 1_000.0
    observe_after_syncrep_s = round(end_write_deadline_s + DEADLINE_BELOW_RTT_OBSERVE_EXTRA_S, 3)
    if observe_after_syncrep_s >= repl_latency_s:
        raise ValueError(
            f'observe_after_syncrep_s={observe_after_syncrep_s} must stay strictly below '
            f'repl_latency_s={repl_latency_s}',
        )
    return L24DeadlineBelowRttBounds(
        end_write_deadline_ms=end_write_deadline_ms,
        end_write_deadline_s=end_write_deadline_s,
        repl_latency_ms=repl_latency_ms,
        repl_latency_s=repl_latency_s,
        observe_after_syncrep_s=observe_after_syncrep_s,
    )


@dataclass(frozen=True, slots=True)
class L24OutageWindow:
    """Profile-derived outage bounds for L24 short synchronous failover."""

    regain_overhead_s: float
    outage_tolerance_s: float
    regain_bound_s: float
    tolerance_separable: bool
    nominal_outage_s: float
    outage_lower_bound_s: float
    outage_upper_bound_s: float
    reaper_min_probe_window_s: float


@dataclass(frozen=True, slots=True)
class L25OutageWindow:
    """Profile-derived exit and outage bounds for L25 long synchronous failover."""

    regain_bound_s: float
    owner_gone_span_s: float
    exit_lower_bound_s: float
    exit_upper_bound_s: float
    nominal_outage_s: float
    exit_wait_cutoff_s: float


@dataclass(frozen=True, slots=True)
class L25OwnerGoneBoundsCheck:
    """Pure classification of L25 ``OWNER_GONE`` timing against promotion, exit, and span bounds."""

    lock_free_after_promotion: bool
    eligible_after_exit: bool
    terminal_after_lock_free_span: bool
    terminal_after_promotion_span: bool


def derive_l24_outage_window(timing: ProfileTiming) -> L24OutageWindow:
    """Derive L24 outage targets and bounds strictly from profile O, T, RB, and check_interval. Pure."""
    overhead_s = timing.regain_overhead_s
    tolerance_s = timing.outage_tolerance_s
    regain_bound_s = timing.liveness_regain_bound_s
    separable = tolerance_s > overhead_s + 2.0 * L24_OVERHEAD_MARGIN_S
    reaper_min_probe_s = timing.check_interval_s + L24_REAPER_PROBE_MARGIN_S

    if separable:
        min_for_overhead = overhead_s + L24_OVERHEAD_MARGIN_S
        target_cap = tolerance_s - L24_TOLERANCE_MARGIN_S
        # Hold worker cut past O + margin and promotion/reconnect + check_interval + stats flush, while staying < T.
        desired = max(
            min_for_overhead,
            reaper_min_probe_s + L24_STATS_FLUSH_ALLOWANCE_S + L24_REAPER_CONNECT_ALLOWANCE_S,
        )
        nominal_outage_s = round(min(target_cap, max(min_for_overhead, desired)), 2)
        lower_bound_s = round(min_for_overhead, 2)
    else:
        nominal_outage_s = round(
            max(L24_FAST_MIN_OUTAGE_S, tolerance_s - L24_FAST_TOLERANCE_MARGIN_S),
            2,
        )
        lower_bound_s = round(max(0.0, nominal_outage_s - L24_OUTAGE_LOWER_SLACK_S), 2)

    return L24OutageWindow(
        regain_overhead_s=overhead_s,
        outage_tolerance_s=tolerance_s,
        regain_bound_s=regain_bound_s,
        tolerance_separable=separable,
        nominal_outage_s=nominal_outage_s,
        outage_lower_bound_s=lower_bound_s,
        outage_upper_bound_s=tolerance_s,
        reaper_min_probe_window_s=round(reaper_min_probe_s, 2),
    )


def derive_l25_outage_window(timing: ProfileTiming) -> L25OutageWindow:
    """Derive L25 exit bounds and worker partition duration strictly from profile RB. Pure."""
    regain_bound_s = timing.liveness_regain_bound_s
    owner_gone_span_s = timing.owner_gone_span_s
    exit_lower_bound_s = round(
        max(0.0, regain_bound_s - L25_LIVENESS_PROBE_INTERVAL_S - L25_EARLY_EXIT_MARGIN_S),
        2,
    )
    exit_upper_bound_s = round(
        regain_bound_s
        + L25_LIVENESS_WATCH_INTERVAL_S
        + L25_EXIT_POLL_LAG_BOUND_S
        + L25_EXIT_UPPER_MARGIN_S,
        2,
    )
    nominal_outage_s = round(exit_upper_bound_s + L25_OUTAGE_PAST_UPPER_BOUND_MARGIN_S, 2)
    exit_wait_cutoff_s = round(max(nominal_outage_s, exit_upper_bound_s + L25_EXIT_WAIT_EXTRA_S), 2)
    return L25OutageWindow(
        regain_bound_s=regain_bound_s,
        owner_gone_span_s=owner_gone_span_s,
        exit_lower_bound_s=exit_lower_bound_s,
        exit_upper_bound_s=exit_upper_bound_s,
        nominal_outage_s=nominal_outage_s,
        exit_wait_cutoff_s=exit_wait_cutoff_s,
    )


def is_primary_fence_intact(
    at_kill: ContainerState | None,
    at_end: ContainerState | None,
) -> bool:
    """Return True iff ``pg-primary`` stayed stopped with identical start/finish stamps (no restart-and-die). Pure."""
    if at_kill is None or at_end is None:
        return False
    if at_kill.running or at_end.running:
        return False
    if not at_kill.finished_at or not at_end.finished_at:
        return False
    return (
        at_kill.started_at == at_end.started_at
        and at_kill.finished_at == at_end.finished_at
    )


def is_task_completed_before_restore(
    term_epoch: float,
    pg_pre_restore_epoch: float,
) -> bool:
    """Return True iff ``term_epoch`` precedes ``pg_pre_restore_epoch`` on the promoted standby clock. Pure."""
    return term_epoch < pg_pre_restore_epoch


def classify_l25_terminal_order(
    term_epoch: float,
    *,
    pg_last_alive_epoch: float | None,
    pg_worker_exit_epoch: float,
) -> L25TerminalOrder:
    """Classify a recovered task's terminal DB timestamp against ``pg_last_alive_epoch`` and ``pg_worker_exit_epoch``. Pure."""
    if pg_last_alive_epoch is not None and term_epoch <= pg_last_alive_epoch:
        return L25TerminalOrder.BEFORE_EXIT
    if term_epoch > pg_worker_exit_epoch:
        return L25TerminalOrder.AFTER_EXIT
    return L25TerminalOrder.AMBIGUOUS_EXIT_SLICE


def evaluate_l25_owner_gone_bounds(
    *,
    lock_free_epoch: float,
    term_epoch: float,
    pg_promoted_epoch: float,
    pg_worker_exit_epoch: float,
    owner_gone_span_s: float,
    clock_epsilon_s: float = L25_CLOCK_ROUNDING_EPSILON_S,
) -> L25OwnerGoneBoundsCheck:
    """Evaluate L25 ``OWNER_GONE`` timing against promotion anchor, worker exit, and span on PG's single clock. Pure."""
    eligible_epoch = lock_free_epoch + owner_gone_span_s
    return L25OwnerGoneBoundsCheck(
        lock_free_after_promotion=lock_free_epoch >= (pg_promoted_epoch - clock_epsilon_s),
        eligible_after_exit=eligible_epoch > pg_worker_exit_epoch,
        terminal_after_lock_free_span=term_epoch >= (eligible_epoch - clock_epsilon_s),
        terminal_after_promotion_span=term_epoch >= (pg_promoted_epoch + owner_gone_span_s - clock_epsilon_s),
    )


@dataclass(frozen=True, slots=True)
class SyncCommitBurstObservation:
    """Observables for the latency-D synchronous commit proofs right before fenced ``SIGKILL``."""

    repl_latency_toxic_ms: int
    repl_latency_toxic_verified: bool
    min_sync_ack_wait_s: float
    plain_send_ack_wait_s: float | None
    keyed_send_ack_wait_s: float | None
    task_end_ack_wait_s: float | None
    wf_advance_ack_wait_s: float | None
    plain_send_before_kill_s: float | None
    keyed_send_before_kill_s: float | None
    task_end_before_kill_s: float | None
    wf_advance_before_kill_s: float | None
    pre_kill_sync_ready: bool
    pre_kill_standby_flushed_to_primary: bool
    pre_kill_flush_lsn: str | None
    pre_kill_primary_flush_lsn: str | None
    plain_send_survived: bool
    keyed_send_survived: bool
    task_end_survived: bool
    wf_advance_survived: bool
    all_sync_kills_fenced_and_promoted: bool = True


@dataclass(frozen=True, slots=True)
class AsyncControlObservation:
    """Observables for the paired async control (``synchronous_standby_names=''``, same latency toxic D)."""

    control_executed: bool
    control_error: str | None
    async_primary_verified: bool
    repl_latency_toxic_verified: bool
    max_async_ack_wait_s: float
    plain_send_ack_wait_s: float | None
    keyed_send_ack_wait_s: float | None
    task_end_ack_wait_s: float | None
    wf_advance_ack_wait_s: float | None
    all_commits_within_d_of_kill: bool
    primary_killed_fenced: bool
    standby_promoted_new_timeline: bool
    lost_plain_send: bool
    lost_keyed_send: bool
    lost_task_end: bool
    lost_wf_advance: bool


def _is_sync_burst_proven(burst: SyncCommitBurstObservation) -> bool:
    """Return True iff every claimed commit kind waited >= min_sync_ack_wait_s and was killed strictly inside [0, D).

    Every kind (plain_send, keyed_send, task_end, wf_advance) must independently satisfy:
    - ``pg-repl`` latency toxic ``D`` active and verified,
    - synchronous primary ready and standby flushed before its fenced ``SIGKILL``,
    - every per-kind kill fenced ``pg-primary`` and promoted ``pg-standby`` to a new timeline,
    - commit ack wait ``>= min_sync_ack_wait_s``,
    - ``0.0 <= before_kill_s < D`` (so an async standby with latency ``D`` loses that commit).
    Pure.
    """
    if not burst.repl_latency_toxic_verified or burst.repl_latency_toxic_ms <= 0:
        return False
    if not burst.pre_kill_sync_ready or not burst.pre_kill_standby_flushed_to_primary:
        return False
    if not burst.all_sync_kills_fenced_and_promoted:
        return False
    d_s = burst.repl_latency_toxic_ms / 1_000.0
    ack_waits = (
        burst.plain_send_ack_wait_s,
        burst.keyed_send_ack_wait_s,
        burst.task_end_ack_wait_s,
        burst.wf_advance_ack_wait_s,
    )
    if any(w is None or w < burst.min_sync_ack_wait_s for w in ack_waits):
        return False
    before_kills = (
        burst.plain_send_before_kill_s,
        burst.keyed_send_before_kill_s,
        burst.task_end_before_kill_s,
        burst.wf_advance_before_kill_s,
    )
    return all(b is not None and 0.0 <= b < d_s for b in before_kills)


def _is_async_control_proven(ctrl: AsyncControlObservation) -> bool:
    """Return True iff the async control acknowledged fast (< max_async_ack_wait_s) and lost all 4 commits. Pure."""
    if not ctrl.control_executed or ctrl.control_error is not None:
        return False
    if not ctrl.async_primary_verified or not ctrl.repl_latency_toxic_verified:
        return False
    if not ctrl.all_commits_within_d_of_kill:
        return False
    if not ctrl.primary_killed_fenced or not ctrl.standby_promoted_new_timeline:
        return False
    ack_waits = (
        ctrl.plain_send_ack_wait_s,
        ctrl.keyed_send_ack_wait_s,
        ctrl.task_end_ack_wait_s,
        ctrl.wf_advance_ack_wait_s,
    )
    if any(w is None or w < 0.0 or w >= ctrl.max_async_ack_wait_s for w in ack_waits):
        return False
    return (
        ctrl.lost_plain_send
        and ctrl.lost_keyed_send
        and ctrl.lost_task_end
        and ctrl.lost_wf_advance
    )


def _format_sync_burst_proof(
    burst: SyncCommitBurstObservation,
    ctrl: AsyncControlObservation,
) -> str:
    """Format concise sync-vs-async proof fragment for ``fault_proof``. Pure."""
    return (
        f'repl_D={burst.repl_latency_toxic_ms}ms,'
        f'sync_waits=({burst.plain_send_ack_wait_s},{burst.keyed_send_ack_wait_s},'
        f'{burst.task_end_ack_wait_s},{burst.wf_advance_ack_wait_s})s,'
        f'sync_before_kill=({burst.plain_send_before_kill_s},{burst.keyed_send_before_kill_s},'
        f'{burst.task_end_before_kill_s},{burst.wf_advance_before_kill_s})s,'
        f'pre_kill_standby_lsn={burst.pre_kill_flush_lsn},primary_lsn={burst.pre_kill_primary_flush_lsn},'
        f'async_ctrl_lost=4/4(waits={ctrl.plain_send_ack_wait_s},{ctrl.keyed_send_ack_wait_s},'
        f'{ctrl.task_end_ack_wait_s},{ctrl.wf_advance_ack_wait_s}s)'
    )


@dataclass(frozen=True, slots=True)
class L24Observation:
    """Observables for Fault Row L24 (short synchronous failover: no-loss, regain, owner-gone)."""

    expected_held_tasks: int
    regain_overhead_s: float
    outage_tolerance_s: float
    outage_lower_bound_s: float
    outage_upper_bound_s: float
    regain_bound_s: float
    tolerance_separable: bool
    actual_outage_s: float | None

    # Pre-failover synchronous replication and liveness preconditions
    pre_sync_primary_ready: bool
    pre_primary_timeline: int
    pre_standby_in_recovery: bool
    pre_worker_lock_held: bool
    pre_reaper_lock_held: bool
    pre_worker_generation: int | None
    pre_reaper_generation: int | None

    # Pre-failover committed workload preconditions
    pre_completed_task_ok: bool
    pre_keyed_send_ok: bool
    pre_completed_workflow_ok: bool
    held_tasks_started_before_fault: bool
    inflight_wf_step_a_started_before_fault: bool

    # Latency-D synchronous commit burst + paired async control
    sync_burst: SyncCommitBurstObservation
    async_control: AsyncControlObservation

    # Failover trigger observables
    primary_killed_fenced: bool
    primary_remained_fenced: bool
    standby_promoted: bool
    post_standby_in_recovery: bool
    post_standby_timeline: int
    proxies_disabled_during_outage: bool
    reaper_proxies_repointed_verified: bool
    worker_proxies_repointed_verified: bool
    metrics_scraped_during_outage: bool
    held_ends_observed_during_outage: int
    expected_total_held_ends_during_outage: int

    # Reaper unheld-owner read proof while worker is still disconnected
    reaper_min_probe_window_s: float
    reaper_probe_window_s: float | None
    reaper_unheld_owners_track_enabled: bool
    reaper_unheld_owners_baseline_zero: bool
    reaper_unheld_owners_baseline_clients_zero: bool
    reaper_unheld_owners_calls_delta: int
    reaper_unheld_owners_stats_error: str | None

    # Post-failover liveness regain and worker/reaper survival
    worker_stayed_running: bool
    worker_restart_count: int
    reaper_stayed_running: bool
    reaper_restart_count: int
    worker_regained_new_generation: bool
    reaper_regained_new_generation: bool
    post_worker_generation: int | None
    post_reaper_generation: int | None
    liveness_regain_elapsed_s: float | None

    # Post-failover zero-loss and single-commit outcomes
    pre_completed_task_preserved: bool
    pre_keyed_send_preserved: bool
    pre_completed_workflow_preserved: bool
    held_tasks_completed_count: int
    held_tasks_exact_result_count: int
    held_tasks_single_attempt_count: int
    held_tasks_worker_recorded_count: int
    held_tasks_owner_gone_count: int
    held_tasks_completed_before_restore_count: int
    terminal_epochs_proven: bool

    # In-flight diamond workflow phase-2 advancement across failover
    inflight_wf_completed: bool
    inflight_wf_expected_nodes: int
    inflight_wf_completed_nodes: int
    inflight_wf_duplicate_node_runs: int
    inflight_wf_join_output_exact: bool

    # Post-failover fresh healthcheck
    followup_healthcheck_ok: bool

    setup_failed: bool
    post_fault_error: str | None


def _l24_shared_failover_gate(obs: L24Observation) -> Tier2VerdictDecision | None:
    """Shared SETUP_FAILED and INCONCLUSIVE failover-trigger gates for all three L24 cells. Pure."""
    if obs.setup_failed:
        return Tier2VerdictDecision(Verdict.SETUP_FAILED, Tier2VerdictReason.SETUP_FAILED.value)
    if obs.post_fault_error is not None:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.POST_FAULT_HARNESS_ERROR.value,
        )
    if not obs.pre_sync_primary_ready or obs.pre_primary_timeline < 1 or not obs.pre_standby_in_recovery:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.SYNC_PRECONDITION_NOT_MET.value,
        )
    if (
        not obs.pre_worker_lock_held
        or not obs.pre_reaper_lock_held
        or obs.pre_worker_generation is None
        or obs.pre_reaper_generation is None
    ):
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.PRE_LIVENESS_NOT_HELD.value,
        )
    if (
        not obs.pre_completed_task_ok
        or not obs.pre_keyed_send_ok
        or not obs.pre_completed_workflow_ok
        or not obs.held_tasks_started_before_fault
        or not obs.inflight_wf_step_a_started_before_fault
    ):
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.PRE_WORKLOAD_NOT_READY.value,
        )
    if not obs.primary_killed_fenced or not obs.primary_remained_fenced:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.PRIMARY_FENCE_BROKEN.value,
        )
    if (
        not obs.standby_promoted
        or obs.post_standby_in_recovery
        or obs.post_standby_timeline <= obs.pre_primary_timeline
    ):
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.STANDBY_PROMOTION_NOT_PROVEN.value,
        )
    if (
        not obs.proxies_disabled_during_outage
        or not obs.reaper_proxies_repointed_verified
        or not obs.worker_proxies_repointed_verified
    ):
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.PROXY_TRANSITION_NOT_PROVEN.value,
        )
    return None


def decide_l24_no_loss_verdict(obs: L24Observation) -> Tier2VerdictDecision:
    """Decide ``L24-no-loss`` (``sync-replication-no-loss/short-failover``). Pure."""
    gate = _l24_shared_failover_gate(obs)
    if gate is not None:
        return gate
    if not _is_sync_burst_proven(obs.sync_burst):
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.SYNC_BURST_NOT_PROVEN.value,
        )
    if not _is_async_control_proven(obs.async_control):
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.ASYNC_CONTROL_NOT_PROVEN.value,
        )
    if (
        not obs.metrics_scraped_during_outage
        or obs.held_ends_observed_during_outage < obs.expected_total_held_ends_during_outage
    ):
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.HELD_ENDS_NOT_PROVEN.value,
        )
    if (
        obs.actual_outage_s is None
        or obs.actual_outage_s < obs.outage_lower_bound_s
        or obs.actual_outage_s >= obs.outage_upper_bound_s
    ):
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.OUTAGE_WINDOW_NOT_IN_BOUNDS.value,
        )
    if not obs.terminal_epochs_proven:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.EXIT_OR_TERMINAL_CLOCK_NOT_PROVEN.value,
        )

    proof = (
        f'primary_fenced=True, timeline={obs.pre_primary_timeline}->{obs.post_standby_timeline}, '
        f'outage={obs.actual_outage_s:.2f}s<T({obs.outage_tolerance_s:g}s), '
        f'held_ends={obs.held_ends_observed_during_outage}/{obs.expected_total_held_ends_during_outage}, '
        f'{_format_sync_burst_proof(obs.sync_burst, obs.async_control)}'
    )

    burst_survived = (
        obs.sync_burst.plain_send_survived
        and obs.sync_burst.keyed_send_survived
        and obs.sync_burst.task_end_survived
        and obs.sync_burst.wf_advance_survived
    )
    pre_preserved = (
        obs.pre_completed_task_preserved
        and obs.pre_keyed_send_preserved
        and obs.pre_completed_workflow_preserved
    )
    held_ok = (
        obs.held_tasks_completed_count == obs.expected_held_tasks
        and obs.held_tasks_exact_result_count == obs.expected_held_tasks
        and obs.held_tasks_single_attempt_count == obs.expected_held_tasks
        and obs.held_tasks_worker_recorded_count == obs.expected_held_tasks
        and obs.held_tasks_completed_before_restore_count == 0
    )
    wf_ok = (
        obs.inflight_wf_completed
        and obs.inflight_wf_completed_nodes == obs.inflight_wf_expected_nodes
        and obs.inflight_wf_duplicate_node_runs == 0
        and obs.inflight_wf_join_output_exact
    )
    workers_alive = (
        obs.worker_stayed_running
        and obs.worker_restart_count == 0
        and obs.reaper_stayed_running
        and obs.reaper_restart_count == 0
    )
    if burst_survived and pre_preserved and held_ok and wf_ok and workers_alive:
        return Tier2VerdictDecision(
            Verdict.GREEN,
            Tier2VerdictReason.ALL_CHECKS_PASSED.value,
            fault_proof=proof,
        )
    return Tier2VerdictDecision(
        Verdict.RED,
        Tier2VerdictReason.PRODUCT_DEFECT.value,
        fault_proof=proof,
    )


def decide_l24_regain_verdict(obs: L24Observation) -> Tier2VerdictDecision:
    """Decide ``L24-regain`` (``liveness-after-failover/regain``). Pure."""
    gate = _l24_shared_failover_gate(obs)
    if gate is not None:
        return gate
    if (
        obs.actual_outage_s is None
        or obs.actual_outage_s < obs.outage_lower_bound_s
        or obs.actual_outage_s >= obs.outage_upper_bound_s
    ):
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.OUTAGE_WINDOW_NOT_IN_BOUNDS.value,
        )
    if obs.tolerance_separable and obs.actual_outage_s <= obs.regain_overhead_s + L24_OVERHEAD_MARGIN_S:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.OUTAGE_WINDOW_NOT_IN_BOUNDS.value,
        )

    proof = (
        f'primary_fenced=True, timeline={obs.pre_primary_timeline}->{obs.post_standby_timeline}, '
        f'outage={obs.actual_outage_s:.2f}s(O={obs.regain_overhead_s:g}s,T={obs.outage_tolerance_s:g}s), '
        f'worker_gen={obs.pre_worker_generation}->{obs.post_worker_generation}, '
        f'reaper_gen={obs.pre_reaper_generation}->{obs.post_reaper_generation}, '
        f'regain={obs.liveness_regain_elapsed_s}s<=RB({obs.regain_bound_s:g}s)'
    )

    product_ok = (
        obs.worker_stayed_running
        and obs.worker_restart_count == 0
        and obs.reaper_stayed_running
        and obs.reaper_restart_count == 0
        and obs.worker_regained_new_generation
        and obs.reaper_regained_new_generation
        and obs.liveness_regain_elapsed_s is not None
        and obs.liveness_regain_elapsed_s <= obs.regain_bound_s
        and obs.followup_healthcheck_ok
    )
    if not product_ok:
        return Tier2VerdictDecision(
            Verdict.RED,
            Tier2VerdictReason.PRODUCT_DEFECT.value,
            fault_proof=proof,
        )
    if not obs.tolerance_separable:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.PROFILE_CANNOT_SEPARATE_TOLERANCE_FROM_OVERHEAD.value,
        )
    return Tier2VerdictDecision(
        Verdict.GREEN,
        Tier2VerdictReason.ALL_CHECKS_PASSED.value,
        fault_proof=proof,
    )


def decide_l24_owner_gone_verdict(obs: L24Observation) -> Tier2VerdictDecision:
    """Decide ``L24-owner-gone`` (``owner-gone-rule/failover``). Pure."""
    gate = _l24_shared_failover_gate(obs)
    if gate is not None:
        return gate
    if (
        obs.actual_outage_s is None
        or obs.actual_outage_s < obs.outage_lower_bound_s
        or obs.actual_outage_s >= obs.outage_upper_bound_s
    ):
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.OUTAGE_WINDOW_NOT_IN_BOUNDS.value,
        )
    if obs.tolerance_separable and obs.actual_outage_s <= obs.regain_overhead_s + L24_OVERHEAD_MARGIN_S:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.OUTAGE_WINDOW_NOT_IN_BOUNDS.value,
        )
    if (
        obs.reaper_unheld_owners_stats_error is not None
        or not obs.reaper_unheld_owners_track_enabled
        or not obs.reaper_unheld_owners_baseline_zero
        or not obs.reaper_unheld_owners_baseline_clients_zero
    ):
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.REAPER_UNHELD_PROBE_NOT_PROVEN.value,
        )
    if obs.tolerance_separable and (
        obs.reaper_probe_window_s is None
        or obs.reaper_probe_window_s < obs.reaper_min_probe_window_s
        or obs.reaper_unheld_owners_calls_delta < 1
    ):
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.REAPER_UNHELD_PROBE_NOT_PROVEN.value,
        )

    proof = (
        f'primary_fenced=True, timeline={obs.pre_primary_timeline}->{obs.post_standby_timeline}, '
        f'outage={obs.actual_outage_s:.2f}s(O={obs.regain_overhead_s:g}s,T={obs.outage_tolerance_s:g}s), '
        f'reaper_probe_window={obs.reaper_probe_window_s}s, '
        f'unheld_owners_calls_delta={obs.reaper_unheld_owners_calls_delta}, '
        f'worker_gen={obs.pre_worker_generation}->{obs.post_worker_generation}, '
        f'reaper_gen={obs.pre_reaper_generation}->{obs.post_reaper_generation}'
    )

    product_ok = (
        obs.worker_stayed_running
        and obs.worker_restart_count == 0
        and obs.reaper_stayed_running
        and obs.reaper_restart_count == 0
        and obs.worker_regained_new_generation
        and obs.reaper_regained_new_generation
        and obs.liveness_regain_elapsed_s is not None
        and obs.liveness_regain_elapsed_s <= obs.regain_bound_s
        and obs.held_tasks_owner_gone_count == 0
        and obs.held_tasks_completed_count == obs.expected_held_tasks
        and obs.held_tasks_single_attempt_count == obs.expected_held_tasks
        and obs.held_tasks_worker_recorded_count == obs.expected_held_tasks
    )
    if not product_ok:
        return Tier2VerdictDecision(
            Verdict.RED,
            Tier2VerdictReason.PRODUCT_DEFECT.value,
            fault_proof=proof,
        )
    if not obs.tolerance_separable:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.PROFILE_CANNOT_SEPARATE_TOLERANCE_FROM_OVERHEAD.value,
        )
    return Tier2VerdictDecision(
        Verdict.GREEN,
        Tier2VerdictReason.ALL_CHECKS_PASSED.value,
        fault_proof=proof,
    )


@dataclass(frozen=True, slots=True)
class L25Observation:
    """Observables for Fault Row L25 (long synchronous failover past regain bound: no-loss, past-bound)."""

    expected_held_tasks: int
    regain_bound_s: float
    owner_gone_span_s: float
    exit_lower_bound_s: float
    exit_upper_bound_s: float
    actual_worker_outage_s: float | None

    # Pre-failover synchronous replication and liveness preconditions
    pre_sync_primary_ready: bool
    pre_primary_timeline: int
    pre_standby_in_recovery: bool
    pre_worker_lock_held: bool
    pre_reaper_lock_held: bool
    pre_worker_generation: int | None
    pre_reaper_generation: int | None

    # Pre-failover committed transactions + held-end setup
    pre_completed_task_ok: bool
    pre_keyed_send_ok: bool
    pre_completed_workflow_ok: bool
    held_tasks_started_before_fault: bool
    returning_markers_match_sent: bool

    # Latency-D synchronous commit burst + paired async control
    sync_burst: SyncCommitBurstObservation
    async_control: AsyncControlObservation

    # Failover trigger + held-ends-only proof
    primary_killed_fenced: bool
    primary_remained_fenced: bool
    standby_promoted: bool
    post_standby_in_recovery: bool
    post_standby_timeline: int
    pg_promoted_epoch: float | None
    worker_proxies_disabled_during_outage: bool
    reaper_proxies_repointed_verified: bool
    worker_proxies_repointed_verified: bool
    reaper_repointed_and_regained_lock: bool
    post_reaper_generation: int | None
    metrics_scraped_before_exit: bool
    held_ends_before_exit: int
    ended_bodies_count_before_exit: int
    live_tasks_at_fault: int

    # Worker exit 79 timing
    worker_exited_during_fault: bool
    worker_exit_code: int | None
    worker_restart_count: int
    time_to_worker_exit_s: float | None
    pg_worker_exit_epoch: float | None

    # Peer OWNER_GONE recovery ordering & evidence (independent pg_promoted_epoch anchor)
    peer_recovered_while_worker_alive: bool
    recovered_before_exit_count: int
    recovered_in_ambiguous_exit_slice_count: int
    recovered_after_exit_count: int
    terminal_epochs_proven: bool
    never_recovered_count: int
    recovered_count: int
    worker_crashed_count: int
    single_attempt_tasks_count: int
    recovery_recorded_tasks_count: int
    owner_gone_evidence_count: int
    owner_gone_lock_free_epochs_parsed_count: int
    owner_gone_lock_free_after_promotion_count: int
    owner_gone_not_eligible_before_exit_count: int
    owner_gone_terminal_after_span_count: int
    owner_gone_terminal_after_promotion_span_count: int
    beat_age_evidence_count: int
    evidence_kinds: tuple[RecoveryEvidenceKind, ...]

    # Post-failover zero-loss of pre-failover commits + reaper health
    pre_completed_task_preserved: bool
    pre_keyed_send_preserved: bool
    pre_completed_workflow_preserved: bool
    reaper_running_after: bool
    reaper_restart_count: int

    setup_failed: bool
    post_fault_error: str | None


def _l25_shared_failover_gate(obs: L25Observation) -> Tier2VerdictDecision | None:
    """Shared SETUP_FAILED and INCONCLUSIVE failover-trigger gates for both L25 cells. Pure."""
    if obs.setup_failed:
        return Tier2VerdictDecision(Verdict.SETUP_FAILED, Tier2VerdictReason.SETUP_FAILED.value)
    if obs.post_fault_error is not None:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.POST_FAULT_HARNESS_ERROR.value,
        )
    if not obs.pre_sync_primary_ready or obs.pre_primary_timeline < 1 or not obs.pre_standby_in_recovery:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.SYNC_PRECONDITION_NOT_MET.value,
        )
    if (
        not obs.pre_worker_lock_held
        or not obs.pre_reaper_lock_held
        or obs.pre_worker_generation is None
        or obs.pre_reaper_generation is None
    ):
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.PRE_LIVENESS_NOT_HELD.value,
        )
    if (
        not obs.pre_completed_task_ok
        or not obs.pre_keyed_send_ok
        or not obs.pre_completed_workflow_ok
        or not obs.held_tasks_started_before_fault
        or not obs.returning_markers_match_sent
    ):
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.PRE_WORKLOAD_NOT_READY.value,
        )
    if not obs.primary_killed_fenced or not obs.primary_remained_fenced:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.PRIMARY_FENCE_BROKEN.value,
        )
    if (
        not obs.standby_promoted
        or obs.post_standby_in_recovery
        or obs.post_standby_timeline <= obs.pre_primary_timeline
        or obs.pg_promoted_epoch is None
    ):
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.STANDBY_PROMOTION_NOT_PROVEN.value,
        )
    if (
        not obs.worker_proxies_disabled_during_outage
        or not obs.reaper_proxies_repointed_verified
        or not obs.worker_proxies_repointed_verified
        or not obs.reaper_repointed_and_regained_lock
    ):
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.PROXY_TRANSITION_NOT_PROVEN.value,
        )
    return None


def decide_l25_no_loss_verdict(obs: L25Observation) -> Tier2VerdictDecision:
    """Decide ``L25-no-loss`` (``sync-replication-no-loss/long-failover``). Pure."""
    gate = _l25_shared_failover_gate(obs)
    if gate is not None:
        return gate
    if not _is_sync_burst_proven(obs.sync_burst):
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.SYNC_BURST_NOT_PROVEN.value,
        )
    if not _is_async_control_proven(obs.async_control):
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.ASYNC_CONTROL_NOT_PROVEN.value,
        )
    if (
        obs.actual_worker_outage_s is None
        or obs.actual_worker_outage_s < obs.exit_upper_bound_s
    ):
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.OUTAGE_WINDOW_NOT_IN_BOUNDS.value,
        )

    proof = (
        f'primary_fenced=True, timeline={obs.pre_primary_timeline}->{obs.post_standby_timeline}, '
        f'outage={obs.actual_worker_outage_s:.2f}s>=exit_upper({obs.exit_upper_bound_s:g}s), '
        f'{_format_sync_burst_proof(obs.sync_burst, obs.async_control)}'
    )

    burst_survived = (
        obs.sync_burst.plain_send_survived
        and obs.sync_burst.keyed_send_survived
        and obs.sync_burst.task_end_survived
        and obs.sync_burst.wf_advance_survived
    )
    pre_preserved = (
        obs.pre_completed_task_preserved
        and obs.pre_keyed_send_preserved
        and obs.pre_completed_workflow_preserved
    )
    held_accounted = (
        obs.never_recovered_count == 0
        and obs.recovered_count == obs.expected_held_tasks
        and obs.single_attempt_tasks_count == obs.expected_held_tasks
    )
    if burst_survived and pre_preserved and held_accounted:
        return Tier2VerdictDecision(
            Verdict.GREEN,
            Tier2VerdictReason.ALL_CHECKS_PASSED.value,
            fault_proof=proof,
        )
    return Tier2VerdictDecision(
        Verdict.RED,
        Tier2VerdictReason.PRODUCT_DEFECT.value,
        fault_proof=proof,
    )


def decide_l25_past_bound_verdict(obs: L25Observation) -> Tier2VerdictDecision:
    """Decide ``L25-past-bound`` (``liveness-after-failover/past-bound``). Pure."""
    gate = _l25_shared_failover_gate(obs)
    if gate is not None:
        return gate
    if (
        obs.actual_worker_outage_s is None
        or obs.actual_worker_outage_s < obs.exit_upper_bound_s
    ):
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.OUTAGE_WINDOW_NOT_IN_BOUNDS.value,
        )
    if (
        not obs.metrics_scraped_before_exit
        or obs.held_ends_before_exit != obs.expected_held_tasks
        or obs.ended_bodies_count_before_exit != obs.expected_held_tasks
        or obs.live_tasks_at_fault != obs.expected_held_tasks
    ):
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.HELD_ENDS_NOT_PROVEN.value,
        )
    if obs.worker_exited_during_fault and (
        obs.time_to_worker_exit_s is None or obs.pg_worker_exit_epoch is None
    ):
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.EXIT_OR_TERMINAL_CLOCK_NOT_PROVEN.value,
        )
    if not obs.terminal_epochs_proven or obs.recovered_in_ambiguous_exit_slice_count > 0:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.EXIT_OR_TERMINAL_CLOCK_NOT_PROVEN.value,
        )
    if (
        obs.owner_gone_evidence_count == obs.expected_held_tasks
        and obs.owner_gone_lock_free_epochs_parsed_count < obs.expected_held_tasks
    ):
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.EXIT_OR_TERMINAL_CLOCK_NOT_PROVEN.value,
        )

    proof = (
        f'primary_fenced=True, timeline={obs.pre_primary_timeline}->{obs.post_standby_timeline}, '
        f'outage={obs.actual_worker_outage_s:.2f}s>=exit_upper({obs.exit_upper_bound_s:g}s), '
        f'held_only={obs.held_ends_before_exit}/{obs.live_tasks_at_fault}, '
        f'exit={obs.worker_exit_code}@{obs.time_to_worker_exit_s}s, '
        f'reaper_gen={obs.pre_reaper_generation}->{obs.post_reaper_generation}'
    )

    exit_ok = (
        obs.worker_exited_during_fault
        and obs.worker_exit_code == LIVENESS_LOCK_LOST_EXIT_CODE
        and obs.worker_restart_count == 0
        and obs.time_to_worker_exit_s is not None
        and obs.exit_lower_bound_s <= obs.time_to_worker_exit_s <= obs.exit_upper_bound_s
    )
    reaper_ok = obs.reaper_running_after and obs.reaper_restart_count == 0
    recovery_ok = (
        not obs.peer_recovered_while_worker_alive
        and obs.recovered_before_exit_count == 0
        and obs.never_recovered_count == 0
        and obs.recovered_count == obs.expected_held_tasks
        and obs.worker_crashed_count == obs.expected_held_tasks
        and obs.single_attempt_tasks_count == obs.expected_held_tasks
        and obs.recovery_recorded_tasks_count == obs.expected_held_tasks
        and obs.beat_age_evidence_count == 0
        and obs.owner_gone_evidence_count == obs.expected_held_tasks
        and obs.owner_gone_lock_free_after_promotion_count == obs.expected_held_tasks
        and obs.owner_gone_not_eligible_before_exit_count == obs.expected_held_tasks
        and obs.owner_gone_terminal_after_span_count == obs.expected_held_tasks
        and obs.owner_gone_terminal_after_promotion_span_count == obs.expected_held_tasks
        and obs.recovered_after_exit_count == obs.expected_held_tasks
    )
    if exit_ok and reaper_ok and recovery_ok:
        return Tier2VerdictDecision(
            Verdict.GREEN,
            Tier2VerdictReason.ALL_CHECKS_PASSED.value,
            fault_proof=proof,
        )
    return Tier2VerdictDecision(
        Verdict.RED,
        Tier2VerdictReason.PRODUCT_DEFECT.value,
        fault_proof=proof,
    )


# --------------------------------------------------------------------------- #
# L24-deadline-below-rtt: sync replication RTT D > end-write deadline
# --------------------------------------------------------------------------- #


@dataclass(frozen=True, slots=True)
class L24DeadlineBelowRttObservation:
    """Observed public state of ``L24-deadline-below-rtt`` (D > profile end-write deadline).

    Pins the synchronous-replication durability rule when ``complete_plain_successes`` hits its
    end-write ``WorkDeadline`` during ``SyncRepWaitForLSN`` and replays: the worker must never emit
    ``AttemptRecordCompleted`` before the standby has the end; the end stays held and completes
    once after standby promotion.
    """

    setup_failed: bool
    post_fault_error: str | None
    pre_sync_primary_ready: bool
    end_write_deadline_ms: int
    repl_latency_ms: int
    repl_latency_toxic_verified: bool
    syncrep_wait_observed: bool
    elapsed_syncrep_to_kill_s: float | None
    metrics_scraped_pre_kill: bool
    finalize_retries_delta: int
    held_ends_pre_kill: int
    ack_before_kill: bool
    primary_killed_fenced: bool
    primary_remained_fenced: bool
    standby_promoted_new_timeline: bool
    pre_primary_timeline: int
    post_standby_timeline: int
    pre_repoint_completed: bool
    proxy_repoint_verified: bool
    worker_alive_zero_restarts: bool
    final_completed: bool
    final_result_exact: bool
    final_attempt_count: int
    final_recorded_by_recovery: bool
    ack_after_promotion: bool


def decide_l24_deadline_below_rtt_verdict(
    obs: L24DeadlineBelowRttObservation,
) -> Tier2VerdictDecision:
    """Decide ``L24-deadline-below-rtt`` verdict (D above end-write deadline). Pure.

    RED if an acknowledged task end (``AttemptRecordCompleted`` emitted before primary ``SIGKILL``)
    is missing on the promoted standby, or if an unacknowledged end fails to stay held and complete
    once after standby promotion. GREEN iff the fault held (``D > end_write_deadline``, ``SyncRep``
    wait observed, primary fenced, standby promoted), the end was never acknowledged-and-lost,
    at least one deadline-triggered finalize retry occurred while keeping the end held, and the
    task completed once with the exact result after promotion.
    """
    if obs.setup_failed:
        return Tier2VerdictDecision(Verdict.SETUP_FAILED, Tier2VerdictReason.SETUP_FAILED.value)
    if not obs.pre_sync_primary_ready:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.SYNC_PRECONDITION_NOT_MET.value,
        )
    if not obs.repl_latency_toxic_verified or obs.repl_latency_ms <= obs.end_write_deadline_ms:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.SYNC_BURST_NOT_PROVEN.value,
        )
    if not obs.syncrep_wait_observed:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.SYNC_BURST_NOT_PROVEN.value,
        )
    if not obs.primary_killed_fenced or not obs.primary_remained_fenced:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.PRIMARY_FENCE_BROKEN.value,
        )
    if not obs.standby_promoted_new_timeline:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.STANDBY_PROMOTION_NOT_PROVEN.value,
        )
    if obs.post_fault_error is not None:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.POST_FAULT_HARNESS_ERROR.value,
        )

    repl_latency_s = obs.repl_latency_ms / 1_000.0
    proof = (
        f'primary_fenced=True, timeline={obs.pre_primary_timeline}->{obs.post_standby_timeline}, '
        f'deadline={obs.end_write_deadline_ms}ms<repl_D={obs.repl_latency_ms}ms, '
        f'syncrep_to_kill={obs.elapsed_syncrep_to_kill_s}s, '
        f'retries_delta={obs.finalize_retries_delta}, held_pre_kill={obs.held_ends_pre_kill}, '
        f'ack_before_kill={obs.ack_before_kill}, pre_repoint_completed={obs.pre_repoint_completed}, '
        f'final_completed={obs.final_completed}(att={obs.final_attempt_count},'
        f'exact={obs.final_result_exact},recovery={obs.final_recorded_by_recovery}), '
        f'worker_alive={obs.worker_alive_zero_restarts}, ack_after_prom={obs.ack_after_promotion}'
    )

    # Primary durability invariant: an acknowledged task end must NEVER be missing on the promoted
    # synchronous standby (catches ReplicationWaitCancelled -> read-only AlreadyApplied replay even
    # when the buggy worker drops held_ends to 0 on early acknowledgement).
    if obs.ack_before_kill and not obs.pre_repoint_completed:
        return Tier2VerdictDecision(
            Verdict.RED,
            Tier2VerdictReason.PRODUCT_DEFECT.value,
            fault_proof=proof,
        )
    # If the end already reached the standby before primary SIGKILL, the primary was not killed
    # before WAL arrival, so the un-replicated deadline-cancel survival claim was not exercised.
    if obs.pre_repoint_completed:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.SYNC_BURST_NOT_PROVEN.value,
        )

    if (
        obs.elapsed_syncrep_to_kill_s is None
        or not (0.0 < obs.elapsed_syncrep_to_kill_s < repl_latency_s)
    ):
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.SYNC_BURST_NOT_PROVEN.value,
        )
    if not obs.metrics_scraped_pre_kill or obs.finalize_retries_delta < 1:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.SYNC_BURST_NOT_PROVEN.value,
        )
    if not obs.proxy_repoint_verified:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.PROXY_TRANSITION_NOT_PROVEN.value,
        )

    post_ok = (
        obs.held_ends_pre_kill >= 1
        and obs.worker_alive_zero_restarts
        and obs.final_completed
        and obs.final_result_exact
        and obs.final_attempt_count == 1
        and not obs.final_recorded_by_recovery
        and obs.ack_after_promotion
    )
    if post_ok:
        return Tier2VerdictDecision(
            Verdict.GREEN,
            Tier2VerdictReason.ALL_CHECKS_PASSED.value,
            fault_proof=proof,
        )
    return Tier2VerdictDecision(
        Verdict.RED,
        Tier2VerdictReason.PRODUCT_DEFECT.value,
        fault_proof=proof,
    )


# --------------------------------------------------------------------------- #
# L28: statement cancel through PgBouncer transaction mode (with & without peering)
# --------------------------------------------------------------------------- #

# Core cancel bounds imported from faults/tier1/app/config.py (pinned against core/src).
L28_CANCEL_REQUEST_BOUND_S: Final = CANCEL_REQUEST_BOUND_MS / 1_000.0
L28_CANCEL_GRACE_S: Final = CANCEL_GRACE_MS / 1_000.0
L28_CANCELLED_WRITE_END_S: Final = WORST_END_AFTER_DEADLINE_MS / 1_000.0
# Producer send deadline P (pool_timeout_seconds) per profile.
L28_FAST_SEND_DEADLINE_S: Final = 2
L28_DEFAULT_SEND_DEADLINE_S: Final = 5
# Named timing margins around P and P + CANCEL_GRACE / P + WORST_END_AFTER_DEADLINE.
L28_TIMING_LOWER_SLACK_S: Final = 0.25
L28_PEERED_UPPER_MARGIN_S: Final = 1.0
L28_UNPEERED_UPPER_SLACK_S: Final = 2.0
L28_PG_QUERY_CANCELED_SQLSTATE: Final = '57014'


class L28SendErrorKind(str, Enum):
    """Typed public classification of a blocked send outcome (no English text parsing)."""

    SERVER_57014 = 'server_57014'
    CONNECTION_ERROR = 'connection_error'
    OTHER_SERVER_ERROR = 'other_server_error'
    OTHER_ENQUEUE_ERROR = 'other_enqueue_error'
    OTHER_SEND_ERROR = 'other_send_error'
    NOT_AN_ERROR = 'not_an_error'


@dataclass(frozen=True, slots=True)
class L28SendErrorClassification:
    """Closed classification of ``TaskSendEnqueueFailed.cause`` via public core error types."""

    kind: L28SendErrorKind
    retryable: bool
    cause_class: str | None = None
    cause_sqlstate: str | None = None


def classify_l28_send_error(
    *,
    is_enqueue_failed: bool,
    retryable: bool,
    cause: object,
) -> L28SendErrorClassification:
    """Classify a ``TaskSendError`` using public ``CoreServerError`` / ``CoreConnectionError`` types. Pure.

    Separates ``CancelledAfterBound`` (``CoreServerError`` with ``sqlstate == '57014'``) from
    ``NoReplyWithinBound`` / ``OutcomeUnknown`` (``CoreConnectionError``) without parsing
    English error text.
    """
    from horsies import CoreConnectionError, CoreServerError

    if not is_enqueue_failed:
        return L28SendErrorClassification(
            kind=L28SendErrorKind.OTHER_SEND_ERROR,
            retryable=False,
            cause_class=type(cause).__name__ if cause is not None else None,
        )
    cause_cls = type(cause).__name__
    if isinstance(cause, CoreServerError):
        sqlstate = str(cause.sqlstate)
        kind = (
            L28SendErrorKind.SERVER_57014
            if sqlstate == L28_PG_QUERY_CANCELED_SQLSTATE
            else L28SendErrorKind.OTHER_SERVER_ERROR
        )
        return L28SendErrorClassification(
            kind=kind,
            retryable=retryable,
            cause_class=cause_cls,
            cause_sqlstate=sqlstate,
        )
    if isinstance(cause, CoreConnectionError):
        return L28SendErrorClassification(
            kind=L28SendErrorKind.CONNECTION_ERROR,
            retryable=retryable,
            cause_class=cause_cls,
        )
    return L28SendErrorClassification(
        kind=L28SendErrorKind.OTHER_ENQUEUE_ERROR,
        retryable=retryable,
        cause_class=cause_cls,
    )


@dataclass(frozen=True, slots=True)
class L28CancelBounds:
    """Profile-derived timing bounds for L28 peered (57014) vs unpeered (OutcomeUnknown) cancel."""

    send_deadline_s: int
    cancel_request_bound_s: float
    cancel_grace_s: float
    cancelled_write_end_s: float
    peered_lower_s: float
    peered_upper_s: float
    unpeered_lower_s: float
    unpeered_upper_s: float


def derive_l28_cancel_bounds(timing: ProfileTiming) -> L28CancelBounds:
    """Derive L28 peered and unpeered statement-cancel timing bounds strictly from named constants. Pure."""
    send_deadline_s = (
        L28_FAST_SEND_DEADLINE_S if timing.name == 'fast' else L28_DEFAULT_SEND_DEADLINE_S
    )
    peered_lower_s = round(max(0.0, send_deadline_s - L28_TIMING_LOWER_SLACK_S), 3)
    peered_upper_s = round(send_deadline_s + L28_CANCEL_GRACE_S - L28_PEERED_UPPER_MARGIN_S, 3)
    unpeered_lower_s = round(send_deadline_s + L28_CANCEL_GRACE_S - L28_TIMING_LOWER_SLACK_S, 3)
    unpeered_upper_s = round(
        send_deadline_s + L28_CANCELLED_WRITE_END_S + L28_UNPEERED_UPPER_SLACK_S,
        3,
    )
    if not (peered_lower_s < peered_upper_s < unpeered_lower_s < unpeered_upper_s):
        raise ValueError(
            f'L28 peered [{peered_lower_s}, {peered_upper_s}] and unpeered '
            f'[{unpeered_lower_s}, {unpeered_upper_s}] bounds must stay disjoint',
        )
    return L28CancelBounds(
        send_deadline_s=send_deadline_s,
        cancel_request_bound_s=L28_CANCEL_REQUEST_BOUND_S,
        cancel_grace_s=L28_CANCEL_GRACE_S,
        cancelled_write_end_s=L28_CANCELLED_WRITE_END_S,
        peered_lower_s=peered_lower_s,
        peered_upper_s=peered_upper_s,
        unpeered_lower_s=unpeered_lower_s,
        unpeered_upper_s=unpeered_upper_s,
    )


@dataclass(frozen=True, slots=True)
class L28PeeredObservation:
    """Observed public state for ``L28-peered`` (``pooler-support/cancel`` with PgBouncer peering)."""

    bounds: L28CancelBounds
    setup_failed: bool
    post_fault_error: str | None
    pgbouncer_config_verified: bool
    warmup_send_ok: bool
    lock_waiter_observed: bool
    blocked_send_new_connections: int
    cancel_packets_routed_to_peer2: int
    lock_waiter_cleared_while_locked: bool
    send_timed_out_past_safety: bool
    send_returned_error: bool
    error_retryable: bool
    send_error_kind: L28SendErrorKind
    cause_class: str | None
    cause_sqlstate: str | None
    elapsed_s: float | None
    committed_rows_for_cancelled_task: int
    followup_send_ok: bool
    followup_task_completed_ok: bool
    followup_new_connections: int
    worker_alive_zero_restarts: bool
    all_committed_tasks_drained: bool


@dataclass(frozen=True, slots=True)
class L28UnpeeredObservation:
    """Observed public state for ``L28-unpeered`` (``pooler-support/cancel`` without PgBouncer peering)."""

    bounds: L28CancelBounds
    setup_failed: bool
    post_fault_error: str | None
    pgbouncer_config_verified: bool
    warmup_send_ok: bool
    lock_waiter_observed: bool
    blocked_send_new_connections: int
    cancel_packets_routed_to_peer2: int
    lock_waiter_persisted_after_cancel: bool
    send_timed_out_past_safety: bool
    send_returned_error: bool
    error_retryable: bool
    send_error_kind: L28SendErrorKind
    cause_class: str | None
    cause_sqlstate: str | None
    elapsed_s: float | None
    followup_send_ok: bool
    followup_task_completed_ok: bool
    followup_new_connections: int
    worker_alive_zero_restarts: bool
    all_committed_tasks_drained: bool


def decide_l28_peered_verdict(obs: L28PeeredObservation) -> Tier2VerdictDecision:
    """Decide ``L28-peered`` verdict (cross-peer PgBouncer cancel -> 57014, 0 rows, discard). Pure.

    SETUP_FAILED and INCONCLUSIVE gates precede RED. A send that hangs past the safety bound
    goes directly to RED with its elapsed time as proof.
    """
    if obs.setup_failed:
        return Tier2VerdictDecision(Verdict.SETUP_FAILED, Tier2VerdictReason.SETUP_FAILED.value)
    if obs.post_fault_error is not None:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.POST_FAULT_HARNESS_ERROR.value,
        )
    if not obs.pgbouncer_config_verified or not obs.warmup_send_ok:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.PGBOUNCER_CONFIG_NOT_PROVEN.value,
        )
    if not obs.lock_waiter_observed:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.LOCK_CONTENTION_NOT_PROVEN.value,
        )
    if obs.blocked_send_new_connections != 0:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.CONNECTION_REUSE_NOT_PROVEN.value,
        )
    if not obs.send_timed_out_past_safety:
        if not obs.send_returned_error:
            return Tier2VerdictDecision(
                Verdict.INCONCLUSIVE,
                Tier2VerdictReason.LOCK_CONTENTION_NOT_PROVEN.value,
            )
        if obs.elapsed_s is None or obs.elapsed_s < obs.bounds.peered_lower_s:
            return Tier2VerdictDecision(
                Verdict.INCONCLUSIVE,
                Tier2VerdictReason.LOCK_CONTENTION_NOT_PROVEN.value,
            )
        if obs.cancel_packets_routed_to_peer2 < 1:
            return Tier2VerdictDecision(
                Verdict.INCONCLUSIVE,
                Tier2VerdictReason.CANCEL_ROUTING_NOT_PROVEN.value,
            )

    proof = (
        f'P={obs.bounds.send_deadline_s}s, peered=('
        f'reused_warm_conn={obs.blocked_send_new_connections == 0},'
        f'cancel_peer2={obs.cancel_packets_routed_to_peer2},'
        f'cleared_locked={obs.lock_waiter_cleared_while_locked},'
        f'hung={obs.send_timed_out_past_safety},elapsed={obs.elapsed_s}s,'
        f'kind={obs.send_error_kind.value},cause={obs.cause_class},sqlstate={obs.cause_sqlstate},'
        f'retryable={obs.error_retryable},committed={obs.committed_rows_for_cancelled_task},'
        f'followup_ok={obs.followup_send_ok},followup_done={obs.followup_task_completed_ok},'
        f'followup_new_conns={obs.followup_new_connections},'
        f'worker_alive={obs.worker_alive_zero_restarts},drained={obs.all_committed_tasks_drained})'
    )

    peered_ok = (
        not obs.send_timed_out_past_safety
        and obs.cancel_packets_routed_to_peer2 >= 1
        and obs.lock_waiter_cleared_while_locked
        and obs.send_returned_error
        and obs.error_retryable
        and obs.send_error_kind is L28SendErrorKind.SERVER_57014
        and obs.elapsed_s is not None
        and obs.bounds.peered_lower_s <= obs.elapsed_s <= obs.bounds.peered_upper_s
        and obs.committed_rows_for_cancelled_task == 0
        and obs.followup_send_ok
        and obs.followup_task_completed_ok
        and obs.followup_new_connections >= 1
        and obs.worker_alive_zero_restarts
        and obs.all_committed_tasks_drained
    )
    if peered_ok:
        return Tier2VerdictDecision(
            Verdict.GREEN,
            Tier2VerdictReason.ALL_CHECKS_PASSED.value,
            fault_proof=proof,
        )
    return Tier2VerdictDecision(
        Verdict.RED,
        Tier2VerdictReason.PRODUCT_DEFECT.value,
        fault_proof=proof,
    )


def decide_l28_unpeered_verdict(obs: L28UnpeeredObservation) -> Tier2VerdictDecision:
    """Decide ``L28-unpeered`` verdict (unpeered PgBouncer cancel drop -> OutcomeUnknown, discard). Pure.

    SETUP_FAILED and INCONCLUSIVE gates precede RED. A send that hangs past the safety bound
    goes directly to RED with its elapsed time as proof.
    """
    if obs.setup_failed:
        return Tier2VerdictDecision(Verdict.SETUP_FAILED, Tier2VerdictReason.SETUP_FAILED.value)
    if obs.post_fault_error is not None:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.POST_FAULT_HARNESS_ERROR.value,
        )
    if not obs.pgbouncer_config_verified or not obs.warmup_send_ok:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.PGBOUNCER_CONFIG_NOT_PROVEN.value,
        )
    if not obs.lock_waiter_observed:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.LOCK_CONTENTION_NOT_PROVEN.value,
        )
    if obs.blocked_send_new_connections != 0:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.CONNECTION_REUSE_NOT_PROVEN.value,
        )
    if not obs.send_timed_out_past_safety:
        if not obs.send_returned_error:
            return Tier2VerdictDecision(
                Verdict.INCONCLUSIVE,
                Tier2VerdictReason.LOCK_CONTENTION_NOT_PROVEN.value,
            )
        if obs.elapsed_s is None or obs.elapsed_s < obs.bounds.peered_lower_s:
            return Tier2VerdictDecision(
                Verdict.INCONCLUSIVE,
                Tier2VerdictReason.LOCK_CONTENTION_NOT_PROVEN.value,
            )
        if obs.cancel_packets_routed_to_peer2 < 1:
            return Tier2VerdictDecision(
                Verdict.INCONCLUSIVE,
                Tier2VerdictReason.CANCEL_ROUTING_NOT_PROVEN.value,
            )
        if not obs.lock_waiter_persisted_after_cancel:
            return Tier2VerdictDecision(
                Verdict.INCONCLUSIVE,
                Tier2VerdictReason.LOCK_CONTENTION_NOT_PROVEN.value,
            )

    proof = (
        f'P={obs.bounds.send_deadline_s}s, unpeered=('
        f'reused_warm_conn={obs.blocked_send_new_connections == 0},'
        f'cancel_peer2={obs.cancel_packets_routed_to_peer2},'
        f'persisted_locked={obs.lock_waiter_persisted_after_cancel},'
        f'hung={obs.send_timed_out_past_safety},elapsed={obs.elapsed_s}s,'
        f'kind={obs.send_error_kind.value},cause={obs.cause_class},sqlstate={obs.cause_sqlstate},'
        f'retryable={obs.error_retryable},followup_ok={obs.followup_send_ok},'
        f'followup_done={obs.followup_task_completed_ok},'
        f'followup_new_conns={obs.followup_new_connections},'
        f'worker_alive={obs.worker_alive_zero_restarts},drained={obs.all_committed_tasks_drained})'
    )

    unpeered_ok = (
        not obs.send_timed_out_past_safety
        and obs.cancel_packets_routed_to_peer2 >= 1
        and obs.lock_waiter_persisted_after_cancel
        and obs.send_returned_error
        and obs.error_retryable
        and obs.send_error_kind is L28SendErrorKind.CONNECTION_ERROR
        and obs.elapsed_s is not None
        and obs.bounds.unpeered_lower_s <= obs.elapsed_s <= obs.bounds.unpeered_upper_s
        and obs.followup_new_connections >= 1
        and obs.followup_send_ok
        and obs.followup_task_completed_ok
        and obs.worker_alive_zero_restarts
        and obs.all_committed_tasks_drained
    )
    if unpeered_ok:
        return Tier2VerdictDecision(
            Verdict.GREEN,
            Tier2VerdictReason.ALL_CHECKS_PASSED.value,
            fault_proof=proof,
        )
    return Tier2VerdictDecision(
        Verdict.RED,
        Tier2VerdictReason.PRODUCT_DEFECT.value,
        fault_proof=proof,
    )


# --------------------------------------------------------------------------- #
# L49: failover under load through PgBouncer (4 workers x 16 busy seats)
# --------------------------------------------------------------------------- #

# Declared by the row definition: the overhead of one held end.
L49_PER_END_OVERHEAD_BYTES: Final = 256 * 1024
L49_BYTES_VARIANT_ENDS_PER_WORKER: Final = 8
# Leaves 8 x (M/8 - 4 KiB) <= M with the free budget below one share.
L49_ENVELOPE_HEADROOM_BYTES: Final = 4_096
L49_COUNT_VARIANT_PAYLOAD_BYTES: Final = 64 * 1024
L49_ABOVE_BUDGET_FAST_BYTES: Final = 40 * 1024 * 1024
L49_ABOVE_BUDGET_DEFAULT_BYTES: Final = 300 * 1024 * 1024
# The short outage: the last held end's first send after the repoint (one liveness probe interval
# for the lock confirmation, then the reconnect jitter min(J, left / 2)) plus
# L49_HELD_LANDING_MARGIN_S must stay inside the held span. fast: 15 + 5 + min(5, 2.5) + 2 = 24.5
# <= 25; default-bounds: 80 + 5 + min(5, 5) + 2 = 92 <= 95. A fast outage of 20 s leaves no time.
L49_FAST_SHORT_OUTAGE_S: Final = 15.0
L49_DEFAULT_SHORT_OUTAGE_S: Final = 80.0
L49_HELD_LANDING_MARGIN_S: Final = 2.0
L49_PAST_SPAN_EXTRA_S: Final = 7.0
L49_PAST_SPAN_UPPER_SLACK_S: Final = 25.0
L49_SESSION_RESTORE_FAST_S: Final = 6.0
L49_SESSION_RESTORE_DEFAULT_S: Final = 20.0
L49_OUTAGE_LOWER_SLACK_S: Final = 0.5
# Memory limit of one worker container: an allowance for the idle parent and child, the declared
# parent growth bound, and L49_RESULT_COPIES copies of each result the child builds at once (the
# result value, its encoded envelope, the frame, the parent's envelope, the statement parameter).
L49_WORKER_BASELINE_MEMORY_BYTES: Final = 512 * 1024 * 1024
L49_RESULT_COPIES: Final = 5


class L49Variant(str, Enum):
    """The two short-outage variants of L49."""

    BYTES_FILL = 'bytes-fill'
    COUNT_FILL = 'count-fill'


class ParentRssSource(str, Enum):
    """Where the row reads the RSS of a worker's parent process.

    The worker's parent gauge changes once per snapshot interval, and in the outage its write waits
    up to one runner heartbeat interval: at most once per 2 s on fast, once per 60 s on
    default-bounds. On default-bounds the row reads ``VmRSS`` of ``/proc/<pid>/status`` instead.
    """

    WORKER_GAUGE = 'worker_gauge'
    PROC_STATUS_VMRSS = 'proc_status_vmrss'


@dataclass(frozen=True, slots=True)
class L49Bounds:
    """Profile-derived budgets, payloads, RSS bounds, send bounds and outage windows for L49."""

    held_budget_bytes: int
    share_bytes: int
    seats_per_worker: int
    flusher_bound: int
    bytes_variant_payload_bytes: int
    bytes_variant_gate_close_ends: int
    count_variant_payload_bytes: int
    above_budget_payload_bytes: int
    parent_rss_growth_bound_bytes: int
    parent_rss_source: ParentRssSource
    statement_bound_s: float
    single_send_end_bound_s: float
    held_span_s: float
    short_outage_s: float
    past_span_outage_s: float
    past_span_session_restore_s: float


def l49_held_landing_s(*, outage_s: float, held_span_s: float) -> float:
    """Latest first send after the repoint of a held end read at the outage start, plus the margin. Pure.

    One liveness probe interval until the lock confirmation, then the reconnect jitter
    ``min(J, left / 2)`` with ``left`` the span left at the confirmation.
    """
    confirmed_s = outage_s + LIVENESS_PROBE_INTERVAL_MS / 1_000.0
    jitter_s = min(RECONNECT_JITTER_MS / 1_000.0, max(0.0, held_span_s - confirmed_s) / 2.0)
    return confirmed_s + jitter_s + L49_HELD_LANDING_MARGIN_S


def derive_l49_bounds(timing: ProfileTiming) -> L49Bounds:
    """Derive the L49 payload sizes, RSS caps, send bounds and outage windows from profile constants. Pure.

    Raises ``ValueError`` when the named constants cannot hold the row's preconditions: a
    programmer defect of this module, not a verdict.
    """
    budget_bytes = timing.held_results_budget_mib * 1024 * 1024
    share_bytes = budget_bytes // L49_SEATS_PER_WORKER
    bytes_payload = (budget_bytes // L49_BYTES_VARIANT_ENDS_PER_WORKER) - L49_ENVELOPE_HEADROOM_BYTES
    # 8 ends fit inside M and close the claim gate (M - 8 * payload < share).
    free_after_8 = budget_bytes - (L49_BYTES_VARIANT_ENDS_PER_WORKER * bytes_payload)
    if free_after_8 < 0 or free_after_8 >= share_bytes:
        raise ValueError(
            f'L49 bytes payload={bytes_payload} leaves free_after_8={free_after_8} not in [0, {share_bytes})',
        )
    above_payload = L49_ABOVE_BUDGET_FAST_BYTES if timing.name == 'fast' else L49_ABOVE_BUDGET_DEFAULT_BYTES
    if above_payload <= budget_bytes:
        raise ValueError(f'L49 above_payload={above_payload} must exceed budget_bytes={budget_bytes}')
    parent_rss_bound = (
        budget_bytes
        + L49_SEATS_PER_WORKER * L49_PER_END_OVERHEAD_BYTES
        + L49_FLUSHER_BOUND * FUSED_BATCH_MAX_BYTES
    )
    held_span_s = timing.held_span_s
    short_outage_s = L49_FAST_SHORT_OUTAGE_S if timing.name == 'fast' else L49_DEFAULT_SHORT_OUTAGE_S
    landing_s = l49_held_landing_s(outage_s=short_outage_s, held_span_s=held_span_s)
    if landing_s > held_span_s:
        raise ValueError(
            f'short_outage_s={short_outage_s} lands held ends at {landing_s}s, past held_span_s={held_span_s}',
        )
    statement_bound_s = timing.runner_heartbeat_s
    single_send_span_s = min(statement_bound_s, timing.finalizing_stale_s)
    return L49Bounds(
        held_budget_bytes=budget_bytes,
        share_bytes=share_bytes,
        seats_per_worker=L49_SEATS_PER_WORKER,
        flusher_bound=L49_FLUSHER_BOUND,
        bytes_variant_payload_bytes=bytes_payload,
        bytes_variant_gate_close_ends=L49_BYTES_VARIANT_ENDS_PER_WORKER,
        count_variant_payload_bytes=L49_COUNT_VARIANT_PAYLOAD_BYTES,
        above_budget_payload_bytes=above_payload,
        parent_rss_growth_bound_bytes=parent_rss_bound,
        parent_rss_source=(
            ParentRssSource.WORKER_GAUGE if timing.name == 'fast' else ParentRssSource.PROC_STATUS_VMRSS
        ),
        statement_bound_s=statement_bound_s,
        single_send_end_bound_s=single_send_span_s + WORST_END_AFTER_DEADLINE_MS / 1_000.0,
        held_span_s=held_span_s,
        short_outage_s=short_outage_s,
        past_span_outage_s=round(held_span_s + L49_PAST_SPAN_EXTRA_S, 2),
        past_span_session_restore_s=(
            L49_SESSION_RESTORE_FAST_S if timing.name == 'fast' else L49_SESSION_RESTORE_DEFAULT_S
        ),
    )


def l49_worker_memory_limit_bytes(bounds: L49Bounds, *, payload_bytes: int, results_per_worker: int) -> int:
    """Memory limit of one L49 worker container for a variant whose child builds the given results. Pure."""
    return (
        L49_WORKER_BASELINE_MEMORY_BYTES
        + bounds.parent_rss_growth_bound_bytes
        + L49_RESULT_COPIES * payload_bytes * results_per_worker
    )


class WorkerLifecycle(str, Enum):
    """What one worker container did during a sub-case, from ``docker inspect``."""

    STAYED_UP = 'stayed_up'
    OOM_KILLED = 'oom_killed'
    EXITED_OR_RESTARTED = 'exited_or_restarted'


@dataclass(frozen=True, slots=True)
class RssSlope:
    """Least-squares slope of child RSS over the held count, in bytes per held end.

    Diagnostics only, never a verdict input. The child reads its RSS when it builds the frame of
    an end, while that result is still alive, and the gauge keeps the last reading until the next
    result frame: the slope cannot show what the child keeps after the hand-off. The Python client
    suite proves that a shared async child keeps no copy of a written result.
    """

    bytes_per_end: float


@dataclass(frozen=True, slots=True)
class RssSlopeNotComputable:
    """Fewer than two samples, or every sample at one held count."""

    samples: int


ChildRssSlope = RssSlope | RssSlopeNotComputable


@dataclass(frozen=True, slots=True)
class ParentRssPoint:
    """The parent RSS at one named point of a sub-case and its growth over the baseline (negative below it)."""

    rss_bytes: int
    growth_bytes: int


@dataclass(frozen=True, slots=True)
class ParentRssPointNotSampled:
    """No parent RSS reading succeeded in the window of the point."""

    read_failures: int


ParentRssAtPoint = ParentRssPoint | ParentRssPointNotSampled


class L49Drain(str, Enum):
    """Whether one worker's held count was seen at 0 after the repoint, within the span."""

    DRAINED_WITHIN_SPAN = 'drained_within_span'
    HELD_AT_SPAN_END = 'held_at_span_end'
    NOT_SAMPLED_AT_SPAN_END = 'not_sampled_at_span_end'


@dataclass(frozen=True, slots=True)
class L49OutageSamples:
    """The successful scrapes of one worker from the fault start to the end of the flush window.

    ``parent_rss_growth_bytes`` is the peak of every parent RSS reading over the baseline (0 when
    no reading is above it). ``parent_rss_holding`` is the last reading before the repoint, with
    every held end held; ``parent_rss_flush_peak`` is the peak reading from the repoint to the end
    of the flush window. ``child_rss_slope`` is diagnostics (``RssSlope``).
    """

    count: int
    peak_held_ends: int
    peak_held_bytes: int
    parent_rss_growth_bytes: int
    parent_rss_holding: ParentRssAtPoint
    parent_rss_flush_peak: ParentRssAtPoint
    child_rss_slope: ChildRssSlope
    drain: L49Drain


@dataclass(frozen=True, slots=True)
class L49OutageNotSampled:
    """No scrape of the worker succeeded in the outage."""

    scrape_failures: int


@dataclass(frozen=True, slots=True)
class L49FinalSample:
    """The last scrape of one worker after the sub-case, as deltas from its baseline."""

    held_ends: int
    held_bytes: int
    unheld_ends_delta: int
    span_ended_delta: int
    queue_full_delta: int


@dataclass(frozen=True, slots=True)
class L49FinalSampleMissing:
    """The final scrape of the worker failed."""

    scrape_failures: int


@dataclass(frozen=True, slots=True)
class L49WorkerObservation:
    """One worker of a short-outage variant."""

    service: str
    lifecycle: WorkerLifecycle
    outage: L49OutageSamples | L49OutageNotSampled
    final: L49FinalSample | L49FinalSampleMissing


@dataclass(frozen=True, slots=True)
class L49WorkerEnd:
    """One worker of the above-budget or past-span sub-case: its lifecycle and final scrape."""

    service: str
    lifecycle: WorkerLifecycle
    final: L49FinalSample | L49FinalSampleMissing


@dataclass(frozen=True, slots=True)
class WireTapSummary:
    """What the wire tap saw in one sub-case."""

    statements: int
    decoded_statements: int
    violating_batches: int
    events_dropped: int
    unexpected_errors: int


def _wire_tap_complete(tap: WireTapSummary) -> bool:
    return tap.events_dropped == 0 and tap.unexpected_errors == 0


def _inconclusive(reason: Tier2VerdictReason) -> Tier2VerdictDecision:
    return Tier2VerdictDecision(Verdict.INCONCLUSIVE, reason.value)


def _workers_not_up(services_and_lifecycles: Sequence[tuple[str, WorkerLifecycle]]) -> list[str]:
    return [
        f'{service}={lifecycle.value}'
        for service, lifecycle in services_and_lifecycles
        if lifecycle is not WorkerLifecycle.STAYED_UP
    ]


def _any_final_missing(finals: Sequence[L49FinalSample | L49FinalSampleMissing]) -> bool:
    return any(isinstance(final, L49FinalSampleMissing) for final in finals)


@dataclass(frozen=True, slots=True)
class L49FailoverFacts:
    """The failover facts every L49 sub-case proves before it judges the product."""

    pre_sync_primary_ready: bool
    primary_killed_fenced: bool
    primary_remained_fenced: bool
    standby_promoted_new_timeline: bool
    proxies_repointed_verified: bool


def _failover_gate(facts: L49FailoverFacts) -> Tier2VerdictDecision | None:
    """INCONCLUSIVE when the failover did not hold as planned; ``None`` when it held. Pure."""
    if not facts.pre_sync_primary_ready:
        return _inconclusive(Tier2VerdictReason.SYNC_PRECONDITION_NOT_MET)
    if not facts.primary_killed_fenced or not facts.primary_remained_fenced:
        return _inconclusive(Tier2VerdictReason.PRIMARY_FENCE_BROKEN)
    if not facts.standby_promoted_new_timeline:
        return _inconclusive(Tier2VerdictReason.STANDBY_PROMOTION_NOT_PROVEN)
    if not facts.proxies_repointed_verified:
        return _inconclusive(Tier2VerdictReason.PROXY_TRANSITION_NOT_PROVEN)
    return None


@dataclass(frozen=True, slots=True)
class L49ShortFailoverObservation:
    """Observables for ``L49-bytes-fill`` (variant a) and ``L49-count-fill`` (variant b)."""

    variant: L49Variant
    bounds: L49Bounds
    failover: L49FailoverFacts
    all_64_seats_occupied_pre_fault: bool
    actual_outage_s: float | None
    wire_tap: WireTapSummary
    workers: tuple[L49WorkerObservation, ...]
    expected_held_tasks: int
    held_tasks_completed_exact_once: int
    held_tasks_worker_recorded: int
    all_remaining_tasks_completed: bool
    setup_failed: bool
    post_fault_error: str | None


def _short_evidence_gate(obs: L49ShortFailoverObservation) -> Tier2VerdictDecision | None:
    """INCONCLUSIVE when a scrape, the wire tap or the parent RSS points cannot carry the claims. Pure."""
    if any(isinstance(w.outage, L49OutageNotSampled) for w in obs.workers):
        return _inconclusive(Tier2VerdictReason.WORKER_OUTAGE_SAMPLE_MISSING)
    if _any_final_missing([w.final for w in obs.workers]):
        return _inconclusive(Tier2VerdictReason.WORKER_FINAL_SAMPLE_MISSING)
    if any(
        isinstance(w.outage, L49OutageSamples) and w.outage.drain is L49Drain.NOT_SAMPLED_AT_SPAN_END
        for w in obs.workers
    ):
        return _inconclusive(Tier2VerdictReason.WORKER_DRAIN_SAMPLE_MISSING)
    if obs.wire_tap.decoded_statements < 1 or not _wire_tap_complete(obs.wire_tap):
        return _inconclusive(Tier2VerdictReason.WIRE_TAP_NOT_PROVEN)
    if any(
        isinstance(w.outage, L49OutageSamples)
        and (
            isinstance(w.outage.parent_rss_holding, ParentRssPointNotSampled)
            or isinstance(w.outage.parent_rss_flush_peak, ParentRssPointNotSampled)
        )
        for w in obs.workers
    ):
        return _inconclusive(Tier2VerdictReason.RSS_SAMPLE_NOT_PROVEN)
    return None


class L49WorkerClaim(str, Enum):
    """One per-worker claim of a short-outage variant; the proof names each failed one with its worker."""

    FILL = 'fill'
    HELD_ENDS_CAP = 'held_ends_cap'
    HELD_BYTES_CAP = 'held_bytes_cap'
    PARENT_RSS_GROWTH = 'parent_rss_growth'
    DRAIN = 'drain'
    SPAN_ENDED = 'span_ended'
    FINAL_HELD_ENDS = 'final_held_ends'
    FINAL_HELD_BYTES = 'final_held_bytes'
    QUEUE_FULL = 'queue_full'


class L49RowClaim(str, Enum):
    """One claim of a short-outage variant over all workers; the proof names each failed one."""

    BATCH_CAPS = 'batch_caps'
    HELD_STORED_ONCE = 'held_stored_once'
    HELD_WORKER_RECORDED = 'held_worker_recorded'
    REMAINING_COMPLETED = 'remaining_completed'


@dataclass(frozen=True, slots=True)
class L49WorkerClaimFailed:
    """One per-worker claim that one worker did not meet."""

    service: str
    claim: L49WorkerClaim


@dataclass(frozen=True, slots=True)
class L49RowClaimFailed:
    """One claim over all workers that the sub-case did not meet."""

    claim: L49RowClaim


L49FailedClaim = L49WorkerClaimFailed | L49RowClaimFailed


def _failed_claim_label(failed: L49FailedClaim) -> str:
    match failed:
        case L49WorkerClaimFailed(service=service, claim=claim):
            return f'{service}:{claim.value}'
        case L49RowClaimFailed(claim=claim):
            return f'row:{claim.value}'


def _short_worker_failed_claims(
    obs: L49ShortFailoverObservation,
    worker: L49WorkerObservation,
) -> list[L49WorkerClaimFailed]:
    """The per-worker claims of the variant that one sampled worker did not meet, in claim order. Pure."""
    outage = worker.outage
    final = worker.final
    assert isinstance(outage, L49OutageSamples), f'{worker.service}: the evidence gate passed an outage gap'
    assert isinstance(final, L49FinalSample), f'{worker.service}: the evidence gate passed a final gap'
    match obs.variant:
        case L49Variant.BYTES_FILL:
            # The gate closes at 8 held ends: the free budget falls below one share.
            fill_ok = (
                outage.peak_held_ends >= obs.bounds.bytes_variant_gate_close_ends
                and obs.bounds.held_budget_bytes - outage.peak_held_bytes < obs.bounds.share_bytes
            )
        case L49Variant.COUNT_FILL:
            fill_ok = outage.peak_held_ends >= obs.bounds.seats_per_worker
    checks = (
        (L49WorkerClaim.FILL, fill_ok),
        (L49WorkerClaim.HELD_ENDS_CAP, outage.peak_held_ends <= obs.bounds.seats_per_worker),
        (L49WorkerClaim.HELD_BYTES_CAP, outage.peak_held_bytes <= obs.bounds.held_budget_bytes),
        (
            L49WorkerClaim.PARENT_RSS_GROWTH,
            outage.parent_rss_growth_bytes <= obs.bounds.parent_rss_growth_bound_bytes,
        ),
        (L49WorkerClaim.DRAIN, outage.drain is L49Drain.DRAINED_WITHIN_SPAN),
        # The outage is shorter than the span: no end may be given up at its span end. A given-up
        # end also lowers the held count to 0, so the drain claim alone does not see it.
        (L49WorkerClaim.SPAN_ENDED, final.span_ended_delta == 0),
        (L49WorkerClaim.FINAL_HELD_ENDS, final.held_ends == 0),
        (L49WorkerClaim.FINAL_HELD_BYTES, final.held_bytes == 0),
        (L49WorkerClaim.QUEUE_FULL, final.queue_full_delta == 0),
    )
    return [L49WorkerClaimFailed(service=worker.service, claim=claim) for claim, holds in checks if not holds]


def _short_row_failed_claims(obs: L49ShortFailoverObservation) -> list[L49RowClaimFailed]:
    """The claims over all workers that the sub-case did not meet, in claim order. Pure."""
    checks = (
        (L49RowClaim.BATCH_CAPS, obs.wire_tap.violating_batches == 0),
        (L49RowClaim.HELD_STORED_ONCE, obs.held_tasks_completed_exact_once == obs.expected_held_tasks),
        (L49RowClaim.HELD_WORKER_RECORDED, obs.held_tasks_worker_recorded == obs.expected_held_tasks),
        (L49RowClaim.REMAINING_COMPLETED, obs.all_remaining_tasks_completed),
    )
    return [L49RowClaimFailed(claim=claim) for claim, holds in checks if not holds]


def _short_failed_claims(obs: L49ShortFailoverObservation) -> tuple[L49FailedClaim, ...]:
    """Every failed claim of a sub-case whose evidence gates passed: per worker in worker order, then the row's. Pure."""
    per_worker = [failed for w in obs.workers for failed in _short_worker_failed_claims(obs, w)]
    return (*per_worker, *_short_row_failed_claims(obs))


def _max_parent_rss_point_growth(points: Sequence[ParentRssAtPoint]) -> str:
    growths = [point.growth_bytes for point in points if isinstance(point, ParentRssPoint)]
    return str(max(growths)) if growths else 'not_sampled'


def _max_child_rss_slope(slopes: Sequence[ChildRssSlope]) -> str:
    values = [slope.bytes_per_end for slope in slopes if isinstance(slope, RssSlope)]
    return f'{max(values):.0f}' if values else 'not_computable'


def _short_proof(obs: L49ShortFailoverObservation) -> str:
    sampled = [w.outage for w in obs.workers if isinstance(w.outage, L49OutageSamples)]
    return (
        f'variant={obs.variant.value}, outage={obs.actual_outage_s}s<span({obs.bounds.held_span_s:g}s), '
        f'workers={len(obs.workers)}x{obs.bounds.seats_per_worker}, '
        f'peak_held={max((s.peak_held_ends for s in sampled), default=0)}, '
        f'peak_bytes={max((s.peak_held_bytes for s in sampled), default=0)}/{obs.bounds.held_budget_bytes}, '
        f'parent_rss_growth={max((s.parent_rss_growth_bytes for s in sampled), default=0)}'
        f'/{obs.bounds.parent_rss_growth_bound_bytes}'
        f'(source={obs.bounds.parent_rss_source.value},'
        f'holding={_max_parent_rss_point_growth([s.parent_rss_holding for s in sampled])},'
        f'flush_peak={_max_parent_rss_point_growth([s.parent_rss_flush_peak for s in sampled])}), '
        f'child_rss_slope_diagnostics={_max_child_rss_slope([s.child_rss_slope for s in sampled])}, '
        f'drains={[s.drain.value for s in sampled]}, '
        f'span_ended={[w.final.span_ended_delta for w in obs.workers if isinstance(w.final, L49FinalSample)]}, '
        f'wire_stmts={obs.wire_tap.statements}(decoded={obs.wire_tap.decoded_statements},'
        f'bad_batches={obs.wire_tap.violating_batches}), '
        f'held_ok={obs.held_tasks_completed_exact_once}/{obs.expected_held_tasks}, '
        f'worker_recorded={obs.held_tasks_worker_recorded}/{obs.expected_held_tasks}, '
        f'remaining_completed={obs.all_remaining_tasks_completed}'
    )


def decide_l49_short_failover_verdict(obs: L49ShortFailoverObservation) -> Tier2VerdictDecision:
    """Decide ``L49-bytes-fill`` or ``L49-count-fill``. Pure.

    Order: setup, harness error, the failover facts, the outage window (INCONCLUSIVE); a worker
    that did not stay up (RED, proven from ``docker inspect``); scrape, wire-tap and RSS gaps
    (INCONCLUSIVE); then the claims.
    """
    if obs.setup_failed:
        return Tier2VerdictDecision(Verdict.SETUP_FAILED, Tier2VerdictReason.SETUP_FAILED.value)
    if obs.post_fault_error is not None:
        return _inconclusive(Tier2VerdictReason.POST_FAULT_HARNESS_ERROR)
    if not obs.failover.pre_sync_primary_ready:
        return _inconclusive(Tier2VerdictReason.SYNC_PRECONDITION_NOT_MET)
    if not obs.all_64_seats_occupied_pre_fault or len(obs.workers) != L49_WORKER_COUNT:
        return _inconclusive(Tier2VerdictReason.WORKER_LOAD_NOT_PROVEN)
    failover_gate = _failover_gate(obs.failover)
    if failover_gate is not None:
        return failover_gate
    if (
        obs.actual_outage_s is None
        or obs.actual_outage_s < obs.bounds.short_outage_s - L49_OUTAGE_LOWER_SLACK_S
        or obs.actual_outage_s >= obs.bounds.held_span_s
    ):
        return _inconclusive(Tier2VerdictReason.OUTAGE_WINDOW_NOT_IN_BOUNDS)
    not_up = _workers_not_up([(w.service, w.lifecycle) for w in obs.workers])
    if not_up:
        return Tier2VerdictDecision(
            Verdict.RED,
            Tier2VerdictReason.PRODUCT_DEFECT.value,
            fault_proof=f'workers not up: {not_up}; {_short_proof(obs)}',
        )
    evidence_gate = _short_evidence_gate(obs)
    if evidence_gate is not None:
        return evidence_gate

    failed = _short_failed_claims(obs)
    proof = f'{_short_proof(obs)}, failed=[{", ".join(_failed_claim_label(f) for f in failed)}]'
    if not failed:
        return Tier2VerdictDecision(Verdict.GREEN, Tier2VerdictReason.ALL_CHECKS_PASSED.value, fault_proof=proof)
    return Tier2VerdictDecision(Verdict.RED, Tier2VerdictReason.PRODUCT_DEFECT.value, fault_proof=proof)


class OversizedSendProof(str, Enum):
    """How the row proves that one oversized end's single send ended inside the outage."""

    SPAN_ENDED_BEFORE_REPOINT = 'span_ended_before_repoint'
    UNHELD_COUNTED_BEFORE_SEND_BOUND = 'unheld_counted_before_send_bound'
    NOT_PROVEN = 'not_proven'


def prove_oversized_send(
    *,
    span_ended_before_repoint: bool,
    unheld_counted_at_mono: float | None,
    repoint_mono: float,
    single_send_end_bound_s: float,
) -> OversizedSendProof:
    """Classify the proof that one oversized end's send ended (failed) before the repoint. Pure.

    ``unheld_counted_at_mono`` is when a scrape that returned saw the worker's
    ``horsies_finalize_unheld_ends_total`` above its baseline (``None``: never seen before the
    repoint). The end was read before that scrape returned, and its one send ends within
    ``min(I, F) + E`` of the read; so a repoint at least that long after the scrape comes after
    the send ended, inside the outage.
    """
    if span_ended_before_repoint:
        return OversizedSendProof.SPAN_ENDED_BEFORE_REPOINT
    if unheld_counted_at_mono is not None and repoint_mono - unheld_counted_at_mono >= single_send_end_bound_s:
        return OversizedSendProof.UNHELD_COUNTED_BEFORE_SEND_BOUND
    return OversizedSendProof.NOT_PROVEN


@dataclass(frozen=True, slots=True)
class L49OversizedEnd:
    """One oversized end (one per worker) of ``L49-above-budget``."""

    service: str
    send_proof: OversizedSendProof
    sends_on_wire: int
    span_ended_event: bool
    recovered_worker_crashed: bool
    single_attempt: bool


@dataclass(frozen=True, slots=True)
class L49AboveBudgetObservation:
    """Observables for ``L49-above-budget`` (variant c: payload > M, single send, EndWriteSpanEnded)."""

    bounds: L49Bounds
    failover: L49FailoverFacts
    all_64_seats_occupied_pre_fault: bool
    oversized_ends: tuple[L49OversizedEnd, ...]
    workers: tuple[L49WorkerEnd, ...]
    span_events_read: bool
    wire_tap: WireTapSummary
    reaper_alive_zero_restarts: bool
    setup_failed: bool
    post_fault_error: str | None


def decide_l49_above_budget_verdict(obs: L49AboveBudgetObservation) -> Tier2VerdictDecision:
    """Decide ``L49-above-budget``. Pure.

    INCONCLUSIVE when any oversized end's single send is not proven to have ended inside the
    outage: an end sent after the repoint is outside the fault and may succeed.
    """
    if obs.setup_failed:
        return Tier2VerdictDecision(Verdict.SETUP_FAILED, Tier2VerdictReason.SETUP_FAILED.value)
    if obs.post_fault_error is not None:
        return _inconclusive(Tier2VerdictReason.POST_FAULT_HARNESS_ERROR)
    if not obs.failover.pre_sync_primary_ready:
        return _inconclusive(Tier2VerdictReason.SYNC_PRECONDITION_NOT_MET)
    if (
        not obs.all_64_seats_occupied_pre_fault
        or len(obs.oversized_ends) != L49_WORKER_COUNT
        or len(obs.workers) != L49_WORKER_COUNT
    ):
        return _inconclusive(Tier2VerdictReason.WORKER_LOAD_NOT_PROVEN)
    failover_gate = _failover_gate(obs.failover)
    if failover_gate is not None:
        return failover_gate
    if any(end.send_proof is OversizedSendProof.NOT_PROVEN for end in obs.oversized_ends):
        return _inconclusive(Tier2VerdictReason.OVERSIZED_SEND_NOT_PROVEN_IN_OUTAGE)

    finals = [w.final for w in obs.workers]
    sampled = [f for f in finals if isinstance(f, L49FinalSample)]
    proof = (
        f'payload={obs.bounds.above_budget_payload_bytes}>M({obs.bounds.held_budget_bytes}), '
        f'send_proofs={[e.send_proof.value for e in obs.oversized_ends]}, '
        f'unheld_delta={sum(f.unheld_ends_delta for f in sampled)}/{len(obs.oversized_ends)}, '
        f'sends_on_wire={[e.sends_on_wire for e in obs.oversized_ends]}, '
        f'span_ended_events={sum(1 for e in obs.oversized_ends if e.span_ended_event)}, '
        f'recovered_crashed={sum(1 for e in obs.oversized_ends if e.recovered_worker_crashed)}, '
        f'queue_full={sum(f.queue_full_delta for f in sampled)}, bad_batches={obs.wire_tap.violating_batches}'
    )
    not_up = _workers_not_up([(w.service, w.lifecycle) for w in obs.workers])
    if not_up:
        return Tier2VerdictDecision(
            Verdict.RED,
            Tier2VerdictReason.PRODUCT_DEFECT.value,
            fault_proof=f'workers not up: {not_up}; {proof}',
        )
    if _any_final_missing(finals):
        return _inconclusive(Tier2VerdictReason.WORKER_FINAL_SAMPLE_MISSING)
    if not obs.span_events_read:
        return _inconclusive(Tier2VerdictReason.SPAN_EVENTS_NOT_READ)
    if not _wire_tap_complete(obs.wire_tap):
        return _inconclusive(Tier2VerdictReason.WIRE_TAP_NOT_PROVEN)

    product_ok = (
        sum(f.unheld_ends_delta for f in sampled) == len(obs.oversized_ends)
        and all(
            e.span_ended_event and e.recovered_worker_crashed and e.single_attempt and e.sends_on_wire <= 1
            for e in obs.oversized_ends
        )
        and all(f.queue_full_delta == 0 and f.held_ends == 0 and f.held_bytes == 0 for f in sampled)
        and obs.wire_tap.violating_batches == 0
        and obs.reaper_alive_zero_restarts
    )
    if product_ok:
        return Tier2VerdictDecision(Verdict.GREEN, Tier2VerdictReason.ALL_CHECKS_PASSED.value, fault_proof=proof)
    return Tier2VerdictDecision(Verdict.RED, Tier2VerdictReason.PRODUCT_DEFECT.value, fault_proof=proof)


@dataclass(frozen=True, slots=True)
class L49PastSpanObservation:
    """Observables for ``L49-past-span``: a span cut of the main pool with the liveness lock held."""

    bounds: L49Bounds
    failover: L49FailoverFacts
    actual_pgbouncer_outage_s: float | None
    expected_cut_tasks: int
    peak_held_ends_total: int
    span_ended_events_count: int
    span_events_read: bool
    recovered_worker_crashed_by_recovery: int
    single_attempt_count: int
    workers: tuple[L49WorkerEnd, ...]
    reaper_alive_zero_restarts: bool
    setup_failed: bool
    post_fault_error: str | None


def decide_l49_past_span_verdict(obs: L49PastSpanObservation) -> Tier2VerdictDecision:
    """Decide ``L49-past-span``. Pure."""
    if obs.setup_failed:
        return Tier2VerdictDecision(Verdict.SETUP_FAILED, Tier2VerdictReason.SETUP_FAILED.value)
    if obs.post_fault_error is not None:
        return _inconclusive(Tier2VerdictReason.POST_FAULT_HARNESS_ERROR)
    if len(obs.workers) != L49_WORKER_COUNT:
        return _inconclusive(Tier2VerdictReason.WORKER_LOAD_NOT_PROVEN)
    failover_gate = _failover_gate(obs.failover)
    if failover_gate is not None:
        return failover_gate
    if (
        obs.actual_pgbouncer_outage_s is None
        or obs.actual_pgbouncer_outage_s <= obs.bounds.held_span_s
        or obs.actual_pgbouncer_outage_s > obs.bounds.past_span_outage_s + L49_PAST_SPAN_UPPER_SLACK_S
    ):
        return _inconclusive(Tier2VerdictReason.OUTAGE_WINDOW_NOT_IN_BOUNDS)
    if obs.peak_held_ends_total < obs.expected_cut_tasks:
        return _inconclusive(Tier2VerdictReason.HELD_ENDS_NOT_PROVEN)

    finals = [w.final for w in obs.workers]
    sampled = [f for f in finals if isinstance(f, L49FinalSample)]
    proof = (
        f'pgb_outage={obs.actual_pgbouncer_outage_s:.2f}s>span({obs.bounds.held_span_s:g}s), '
        f'peak_held={obs.peak_held_ends_total}/{obs.expected_cut_tasks}, '
        f'span_ended_metric={sum(f.span_ended_delta for f in sampled)}, '
        f'span_ended_events={obs.span_ended_events_count}, '
        f'recovered_crashed={obs.recovered_worker_crashed_by_recovery}/{obs.expected_cut_tasks}, '
        f'queue_full={sum(f.queue_full_delta for f in sampled)}'
    )
    not_up = _workers_not_up([(w.service, w.lifecycle) for w in obs.workers])
    if not_up:
        return Tier2VerdictDecision(
            Verdict.RED,
            Tier2VerdictReason.PRODUCT_DEFECT.value,
            fault_proof=f'workers not up: {not_up}; {proof}',
        )
    if _any_final_missing(finals):
        return _inconclusive(Tier2VerdictReason.WORKER_FINAL_SAMPLE_MISSING)
    if not obs.span_events_read:
        return _inconclusive(Tier2VerdictReason.SPAN_EVENTS_NOT_READ)

    product_ok = (
        sum(f.span_ended_delta for f in sampled) == obs.expected_cut_tasks
        and obs.span_ended_events_count == obs.expected_cut_tasks
        and obs.recovered_worker_crashed_by_recovery == obs.expected_cut_tasks
        and obs.single_attempt_count == obs.expected_cut_tasks
        and all(f.queue_full_delta == 0 and f.held_ends == 0 and f.held_bytes == 0 for f in sampled)
        and obs.reaper_alive_zero_restarts
    )
    if product_ok:
        return Tier2VerdictDecision(Verdict.GREEN, Tier2VerdictReason.ALL_CHECKS_PASSED.value, fault_proof=proof)
    return Tier2VerdictDecision(Verdict.RED, Tier2VerdictReason.PRODUCT_DEFECT.value, fault_proof=proof)
