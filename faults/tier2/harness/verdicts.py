"""Pure verdict decision functions and bound derivations for Tier 2 rows (L24, L25, L49)."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Final

from faults.tier1.app.config import (
    LIVENESS_LOCK_LOST_EXIT_CODE,
    LIVENESS_PROBE_INTERVAL_MS,
    LIVENESS_WATCH_INTERVAL_MS,
    ProfileTiming,
)
from faults.tier1.harness.docker_ctl import ContainerState
from faults.tier1.harness.report import Verdict
from faults.tier1.harness.verdicts import RecoveryEvidenceKind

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
    WIRE_TAP_NOT_PROVEN = 'wire_tap_not_proven'
    PGBOUNCER_POOL_STATS_NOT_PROVEN = 'pgbouncer_pool_stats_not_proven'
    WORKER_LOAD_NOT_PROVEN = 'worker_load_not_proven'
    RSS_SAMPLE_NOT_PROVEN = 'rss_sample_not_proven'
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
# L49: failover under load through PgBouncer (4 workers x 16 busy seats)
# --------------------------------------------------------------------------- #

L49_WORKER_COUNT: Final = 4
L49_SEATS_PER_WORKER: Final = 16
L49_PARENT_POOL_SIZE: Final = 8
L49_FLUSHER_BOUND: Final = L49_PARENT_POOL_SIZE - 1 - 2  # pool - claim(1) - reserve(2) = 5
L49_STEADY_FLUSHERS: Final = 2
L49_RECONNECT_RAMP_S: Final = 5.0
L49_FUSED_BATCH_MAX_ROWS: Final = 64
L49_FUSED_BATCH_MAX_BYTES: Final = 8 * 1024 * 1024  # 8 MiB
L49_PER_END_OVERHEAD_BYTES: Final = 256 * 1024  # 256 KiB declared overhead per end
L49_CHILD_RSS_SLOPE_BOUND_BYTES: Final = 1 * 1024 * 1024  # 1 MiB declared max slope per held end
L49_BYTES_VARIANT_ENDS_PER_WORKER: Final = 8
L49_ENVELOPE_HEADROOM_BYTES: Final = 4_096  # leaves 8 x (M/8 - 4 KiB) <= M with free < share
L49_COUNT_VARIANT_PAYLOAD_BYTES: Final = 64 * 1024  # 64 KiB
L49_ABOVE_BUDGET_FAST_BYTES: Final = 40 * 1024 * 1024  # 40 MiB (> 32 MiB M)
L49_ABOVE_BUDGET_DEFAULT_BYTES: Final = 300 * 1024 * 1024  # 300 MiB (> 256 MiB M)
L49_FAST_SHORT_OUTAGE_S: Final = 15.0  # < RB (25s) - probe_interval (5s) - 5s headroom across 4 workers
L49_DEFAULT_SHORT_OUTAGE_S: Final = 80.0  # < RB (95s) - probe_interval (5s) - 10s headroom
L49_PAST_SPAN_EXTRA_S: Final = 7.0
L49_PAST_SPAN_UPPER_SLACK_S: Final = 25.0
L49_SESSION_RESTORE_FAST_S: Final = 6.0
L49_SESSION_RESTORE_DEFAULT_S: Final = 20.0
L49_OUTAGE_LOWER_SLACK_S: Final = 0.5


@dataclass(frozen=True, slots=True)
class L49Bounds:
    """Profile-derived budgets, payloads, RSS bounds, and outage windows for L49."""

    held_budget_bytes: int
    share_bytes: int
    seats_per_worker: int
    flusher_bound: int
    bytes_variant_payload_bytes: int
    bytes_variant_gate_close_ends: int
    count_variant_payload_bytes: int
    above_budget_payload_bytes: int
    parent_rss_growth_bound_bytes: int
    child_rss_slope_bound_bytes: int
    pgbouncer_maxwait_upper_s: float
    held_span_s: float
    short_outage_s: float
    past_span_outage_s: float
    past_span_session_restore_s: float


def derive_l49_bounds(timing: ProfileTiming) -> L49Bounds:
    """Derive all L49 payload sizes, RSS caps, and outage windows strictly from profile constants. Pure."""
    budget_bytes = timing.held_results_budget_mib * 1024 * 1024
    share_bytes = budget_bytes // L49_SEATS_PER_WORKER
    bytes_payload = (budget_bytes // L49_BYTES_VARIANT_ENDS_PER_WORKER) - L49_ENVELOPE_HEADROOM_BYTES
    # Check 8 ends fit inside M and close the claim gate (M - 8 * payload < share).
    free_after_8 = budget_bytes - (L49_BYTES_VARIANT_ENDS_PER_WORKER * bytes_payload)
    if free_after_8 < 0 or free_after_8 >= share_bytes:
        raise ValueError(
            f'L49 bytes payload={bytes_payload} leaves free_after_8={free_after_8} not in [0, {share_bytes})',
        )
    above_payload = (
        L49_ABOVE_BUDGET_FAST_BYTES if timing.name == 'fast' else L49_ABOVE_BUDGET_DEFAULT_BYTES
    )
    if above_payload <= budget_bytes:
        raise ValueError(
            f'L49 above_payload={above_payload} must exceed budget_bytes={budget_bytes}',
        )
    parent_rss_bound = (
        budget_bytes
        + L49_SEATS_PER_WORKER * L49_PER_END_OVERHEAD_BYTES
        + L49_FLUSHER_BOUND * L49_FUSED_BATCH_MAX_BYTES
    )
    held_span_s = timing.held_span_s
    short_outage_s = L49_FAST_SHORT_OUTAGE_S if timing.name == 'fast' else L49_DEFAULT_SHORT_OUTAGE_S
    if short_outage_s >= held_span_s:
        raise ValueError(f'short_outage_s={short_outage_s} must stay below held_span_s={held_span_s}')
    past_span_outage_s = round(held_span_s + L49_PAST_SPAN_EXTRA_S, 2)
    session_restore_s = (
        L49_SESSION_RESTORE_FAST_S if timing.name == 'fast' else L49_SESSION_RESTORE_DEFAULT_S
    )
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
        child_rss_slope_bound_bytes=L49_CHILD_RSS_SLOPE_BOUND_BYTES,
        pgbouncer_maxwait_upper_s=timing.runner_heartbeat_s,
        held_span_s=held_span_s,
        short_outage_s=short_outage_s,
        past_span_outage_s=past_span_outage_s,
        past_span_session_restore_s=session_restore_s,
    )


@dataclass(frozen=True, slots=True)
class L49WorkerSummary:
    """Per-worker public observables collected across one L49 variant."""

    service: str
    peak_held_ends: int
    peak_held_bytes: int
    final_held_ends: int
    final_held_bytes: int
    unheld_ends_delta: int
    span_ended_delta: int
    queue_full_delta: int
    parent_rss_growth_bytes: int
    child_rss_slope_bytes_per_end: float | None
    stayed_running_zero_restarts: bool
    gate_closed_no_claim_verified: bool = True


@dataclass(frozen=True, slots=True)
class L49ShortFailoverObservation:
    """Observables for ``L49-bytes-fill`` (variant a) and ``L49-count-fill`` (variant b)."""

    variant: str  # 'bytes-fill' or 'count-fill'
    bounds: L49Bounds
    pre_sync_primary_ready: bool
    primary_killed_fenced: bool
    primary_remained_fenced: bool
    standby_promoted_new_timeline: bool
    proxies_repointed_verified: bool
    all_64_seats_occupied_pre_fault: bool
    actual_outage_s: float | None

    # Wire-tap & PgBouncer SHOW POOLS observations
    wire_tap_statements_observed: int
    wire_tap_violating_batches: int
    wire_tap_ramp_violating_workers: tuple[str, ...]
    pgbouncer_pool_stats_sampled: bool
    pgbouncer_peak_maxwait_s: float | None

    # Per-worker observations (4 workers)
    workers: tuple[L49WorkerSummary, ...]

    # Result durability & flush timing
    expected_held_tasks: int
    held_tasks_completed_exact_once: int
    held_tasks_worker_recorded: int
    held_drained_within_span: bool
    all_remaining_tasks_completed: bool

    setup_failed: bool
    post_fault_error: str | None


def decide_l49_short_failover_verdict(obs: L49ShortFailoverObservation) -> Tier2VerdictDecision:
    """Decide ``L49-bytes-fill`` or ``L49-count-fill`` verdict. Pure."""
    if obs.setup_failed:
        return Tier2VerdictDecision(Verdict.SETUP_FAILED, Tier2VerdictReason.SETUP_FAILED.value)
    if obs.post_fault_error is not None:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.POST_FAULT_HARNESS_ERROR.value,
        )
    if not obs.pre_sync_primary_ready:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.SYNC_PRECONDITION_NOT_MET.value,
        )
    if not obs.all_64_seats_occupied_pre_fault or len(obs.workers) != L49_WORKER_COUNT:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.WORKER_LOAD_NOT_PROVEN.value,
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
    if not obs.proxies_repointed_verified:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.PROXY_TRANSITION_NOT_PROVEN.value,
        )
    if (
        obs.actual_outage_s is None
        or obs.actual_outage_s < obs.bounds.short_outage_s - L49_OUTAGE_LOWER_SLACK_S
        or obs.actual_outage_s >= obs.bounds.held_span_s
    ):
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.OUTAGE_WINDOW_NOT_IN_BOUNDS.value,
        )
    if obs.wire_tap_statements_observed < 1:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.WIRE_TAP_NOT_PROVEN.value,
        )
    if not obs.pgbouncer_pool_stats_sampled or obs.pgbouncer_peak_maxwait_s is None:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.PGBOUNCER_POOL_STATS_NOT_PROVEN.value,
        )
    if any(w.child_rss_slope_bytes_per_end is None for w in obs.workers):
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.RSS_SAMPLE_NOT_PROVEN.value,
        )

    max_peak_ends = max(w.peak_held_ends for w in obs.workers)
    max_peak_bytes = max(w.peak_held_bytes for w in obs.workers)
    max_parent_rss = max(w.parent_rss_growth_bytes for w in obs.workers)
    proof = (
        f'variant={obs.variant}, outage={obs.actual_outage_s:.2f}s<span({obs.bounds.held_span_s:g}s), '
        f'workers=4x16, peak_held={max_peak_ends}, peak_bytes={max_peak_bytes}/{obs.bounds.held_budget_bytes}, '
        f'parent_rss_growth={max_parent_rss}/{obs.bounds.parent_rss_growth_bound_bytes}, '
        f'wire_stmts={obs.wire_tap_statements_observed}(bad_batches={obs.wire_tap_violating_batches},'
        f'ramp_bad={len(obs.wire_tap_ramp_violating_workers)}), '
        f'pgb_maxwait={obs.pgbouncer_peak_maxwait_s}s<{obs.bounds.pgbouncer_maxwait_upper_s:g}s, '
        f'held_ok={obs.held_tasks_completed_exact_once}/{obs.expected_held_tasks}'
    )

    workers_ok = True
    for w in obs.workers:
        expected_peak_ends = (
            obs.bounds.bytes_variant_gate_close_ends
            if obs.variant == 'bytes-fill'
            else obs.bounds.seats_per_worker
        )
        slope_ok = (
            w.child_rss_slope_bytes_per_end is not None
            and w.child_rss_slope_bytes_per_end <= obs.bounds.child_rss_slope_bound_bytes
        )
        gate_ok = w.gate_closed_no_claim_verified if obs.variant == 'bytes-fill' else True
        if not (
            w.stayed_running_zero_restarts
            and 1 <= w.peak_held_ends <= obs.bounds.seats_per_worker
            and w.peak_held_ends >= expected_peak_ends
            and w.peak_held_bytes <= obs.bounds.held_budget_bytes
            and w.final_held_ends == 0
            and w.final_held_bytes == 0
            and w.queue_full_delta == 0
            and w.parent_rss_growth_bytes <= obs.bounds.parent_rss_growth_bound_bytes
            and slope_ok
            and gate_ok
        ):
            workers_ok = False
            break

    wire_and_pool_ok = (
        obs.wire_tap_violating_batches == 0
        and len(obs.wire_tap_ramp_violating_workers) == 0
        and obs.pgbouncer_peak_maxwait_s < obs.bounds.pgbouncer_maxwait_upper_s
    )
    durability_ok = (
        obs.held_tasks_completed_exact_once == obs.expected_held_tasks
        and obs.held_tasks_worker_recorded == obs.expected_held_tasks
        and obs.held_drained_within_span
        and obs.all_remaining_tasks_completed
    )

    if workers_ok and wire_and_pool_ok and durability_ok:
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


@dataclass(frozen=True, slots=True)
class L49AboveBudgetObservation:
    """Observables for ``L49-above-budget`` (variant c: payload > M, single send, EndWriteSpanEnded)."""

    bounds: L49Bounds
    pre_sync_primary_ready: bool
    primary_killed_fenced: bool
    primary_remained_fenced: bool
    standby_promoted_new_timeline: bool
    proxies_repointed_verified: bool
    all_64_seats_occupied_pre_fault: bool
    expected_oversized_tasks: int
    total_unheld_ends_delta: int
    total_queue_full_delta: int
    oversized_span_ended_events: int
    oversized_worker_crashed_by_recovery: int
    oversized_single_attempt_count: int
    wire_tap_violating_batches: int
    workers_all_alive_zero_restarts: bool
    workers_final_held_zero: bool
    reaper_alive_zero_restarts: bool
    setup_failed: bool
    post_fault_error: str | None


def decide_l49_above_budget_verdict(obs: L49AboveBudgetObservation) -> Tier2VerdictDecision:
    """Decide ``L49-above-budget`` verdict. Pure."""
    if obs.setup_failed:
        return Tier2VerdictDecision(Verdict.SETUP_FAILED, Tier2VerdictReason.SETUP_FAILED.value)
    if obs.post_fault_error is not None:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.POST_FAULT_HARNESS_ERROR.value,
        )
    if not obs.pre_sync_primary_ready:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.SYNC_PRECONDITION_NOT_MET.value,
        )
    if not obs.all_64_seats_occupied_pre_fault or obs.expected_oversized_tasks < 1:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.WORKER_LOAD_NOT_PROVEN.value,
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
    if not obs.proxies_repointed_verified:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.PROXY_TRANSITION_NOT_PROVEN.value,
        )

    proof = (
        f'payload={obs.bounds.above_budget_payload_bytes}>M({obs.bounds.held_budget_bytes}), '
        f'unheld_delta={obs.total_unheld_ends_delta}/{obs.expected_oversized_tasks}, '
        f'span_ended_events={obs.oversized_span_ended_events}, '
        f'recovered_crashed={obs.oversized_worker_crashed_by_recovery}/{obs.expected_oversized_tasks}, '
        f'queue_full={obs.total_queue_full_delta}, bad_batches={obs.wire_tap_violating_batches}'
    )

    product_ok = (
        obs.total_unheld_ends_delta == obs.expected_oversized_tasks
        and obs.oversized_span_ended_events == obs.expected_oversized_tasks
        and obs.oversized_worker_crashed_by_recovery == obs.expected_oversized_tasks
        and obs.oversized_single_attempt_count == obs.expected_oversized_tasks
        and obs.total_queue_full_delta == 0
        and obs.wire_tap_violating_batches == 0
        and obs.workers_all_alive_zero_restarts
        and obs.workers_final_held_zero
        and obs.reaper_alive_zero_restarts
    )
    if product_ok:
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


@dataclass(frozen=True, slots=True)
class L49PastSpanObservation:
    """Observables for ``L49-past-span`` (repeat of variant a with PgBouncer cut longer than span)."""

    bounds: L49Bounds
    pre_sync_primary_ready: bool
    primary_killed_fenced: bool
    primary_remained_fenced: bool
    standby_promoted_new_timeline: bool
    proxies_repointed_verified: bool
    actual_pgbouncer_outage_s: float | None
    expected_cut_tasks: int
    peak_held_ends_total: int
    total_span_ended_metric_delta: int
    span_ended_events_count: int
    recovered_worker_crashed_by_recovery: int
    single_attempt_count: int
    total_queue_full_delta: int
    workers_all_alive_zero_restarts: bool
    workers_final_held_zero: bool
    reaper_alive_zero_restarts: bool
    setup_failed: bool
    post_fault_error: str | None


def decide_l49_past_span_verdict(obs: L49PastSpanObservation) -> Tier2VerdictDecision:
    """Decide ``L49-past-span`` verdict. Pure."""
    if obs.setup_failed:
        return Tier2VerdictDecision(Verdict.SETUP_FAILED, Tier2VerdictReason.SETUP_FAILED.value)
    if obs.post_fault_error is not None:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.POST_FAULT_HARNESS_ERROR.value,
        )
    if not obs.pre_sync_primary_ready:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.SYNC_PRECONDITION_NOT_MET.value,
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
    if not obs.proxies_repointed_verified:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.PROXY_TRANSITION_NOT_PROVEN.value,
        )
    if (
        obs.actual_pgbouncer_outage_s is None
        or obs.actual_pgbouncer_outage_s <= obs.bounds.held_span_s
        or obs.actual_pgbouncer_outage_s > obs.bounds.past_span_outage_s + L49_PAST_SPAN_UPPER_SLACK_S
    ):
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.OUTAGE_WINDOW_NOT_IN_BOUNDS.value,
        )
    if obs.peak_held_ends_total < obs.expected_cut_tasks:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.HELD_ENDS_NOT_PROVEN.value,
        )

    proof = (
        f'pgb_outage={obs.actual_pgbouncer_outage_s:.2f}s>span({obs.bounds.held_span_s:g}s), '
        f'peak_held={obs.peak_held_ends_total}/{obs.expected_cut_tasks}, '
        f'span_ended_metric={obs.total_span_ended_metric_delta}, '
        f'span_ended_events={obs.span_ended_events_count}, '
        f'recovered_crashed={obs.recovered_worker_crashed_by_recovery}/{obs.expected_cut_tasks}, '
        f'queue_full={obs.total_queue_full_delta}'
    )

    product_ok = (
        obs.total_span_ended_metric_delta == obs.expected_cut_tasks
        and obs.span_ended_events_count == obs.expected_cut_tasks
        and obs.recovered_worker_crashed_by_recovery == obs.expected_cut_tasks
        and obs.single_attempt_count == obs.expected_cut_tasks
        and obs.total_queue_full_delta == 0
        and obs.workers_all_alive_zero_restarts
        and obs.workers_final_held_zero
        and obs.reaper_alive_zero_restarts
    )
    if product_ok:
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
