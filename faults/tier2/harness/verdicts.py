"""Pure verdict decision functions and bound derivations for Tier 2 failover rows (L24, L25, L26)."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from enum import Enum
from typing import Final, assert_never

from faults.tier1.app.config import (
    CANCEL_GRACE_MS,
    FINALIZING_MARKER_BOUND_MS,
    FINALIZING_MARKER_END_MS,
    LIVENESS_LOCK_LOST_EXIT_CODE,
    LIVENESS_PROBE_INTERVAL_MS,
    LIVENESS_WATCH_INTERVAL_MS,
    WORST_END_AFTER_DEADLINE_MS,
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

# Named product & harness bounds for L26 (frozen old primary via docker pause, TCP kept alive).
# All product constants are derived from faults.tier1.app.config (pinned against core/src).
L26_CANCEL_GRACE_S: Final = CANCEL_GRACE_MS / 1_000.0
L26_CANCELLED_WRITE_END_S: Final = WORST_END_AFTER_DEADLINE_MS / 1_000.0
L26_FINALIZING_MARKER_BOUND_S: Final = FINALIZING_MARKER_BOUND_MS / 1_000.0
L26_FINALIZING_MARKER_END_S: Final = FINALIZING_MARKER_END_MS / 1_000.0
L26_PROBE_TIMEOUT_MIN_S: Final = 1
L26_PROBE_TIMEOUT_CAP_S: Final = 5
L26_STMT_LOWER_SLACK_S: Final = 0.25
L26_STMT_UPPER_SLACK_S: Final = 2.0
# Margin below P + CANCEL_GRACE separating a discarded connection (reconnect times out near P)
# from a kept dead connection (statement hits P + cancel + CANCEL_GRACE >= P + 5 s).
L26_DISCARD_PROBE_GRACE_MARGIN_S: Final = 1.5
# Time from the end of the finalizing marker to the parent's read of the end (the read reserves
# the end in the held ends), plus the gate poll and the returning-marker file write before the
# marker: in-process steps; 2 s absorbs CPU contention on a 2-vCPU host.
L26_HELD_END_REPORT_SLACK_S: Final = 2.0
L26_HELD_TASK_COUNT: Final = 2
L26_WF_NODE_COUNT: Final = 2
L26_TOTAL_HELD_ENDS: Final = L26_HELD_TASK_COUNT + 1  # 2 held tasks + 1 workflow step_b end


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
    FROZEN_SOCKET_NOT_PROVEN = 'frozen_socket_not_proven'
    FROZEN_SOCKET_PROBE_SUCCEEDED = 'frozen_socket_probe_succeeded'
    PROFILE_CANNOT_SEPARATE_TOLERANCE_FROM_OVERHEAD = 'profile_cannot_separate_tolerance_from_overhead'
    PROFILE_CANNOT_PROVE_HELD_ENDS_BELOW_TOLERANCE = 'profile_cannot_prove_held_ends_below_tolerance'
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
# L26: frozen old primary (docker pause, TCP alive) during failover
# --------------------------------------------------------------------------- #


class L26FrozenStmtOutcomeKind(str, Enum):
    """Typed core outcome classification for an L26 frozen-primary probe send error."""

    REFUSED_AFTER_CANCEL = 'refused_after_cancel'
    OUTCOME_UNKNOWN = 'outcome_unknown'
    OTHER_SERVER_ERROR = 'other_server_error'
    OTHER_ENQUEUE_ERROR = 'other_enqueue_error'
    OTHER_SEND_ERROR = 'other_send_error'


@dataclass(frozen=True, slots=True)
class L26SendErrorClassification:
    """Closed typed classification of an L26 send error cause."""

    kind: L26FrozenStmtOutcomeKind
    retryable: bool
    cause_class: str
    cause_sqlstate: str | None = None


def classify_l26_send_error(
    *,
    is_enqueue_failed: bool,
    retryable: bool,
    cause: object,
) -> L26SendErrorClassification:
    """Classify an L26 probe send error using typed ``horsies`` core causes. Pure.

    Separates refusal after cancel (``CoreServerError`` with SQLSTATE ``57014``) from
    ``OutcomeUnknown`` / no-reply / connect timeout (``CoreConnectionError``) without
    reading error text or falling back to ``getattr``.
    """
    from horsies import CoreConnectionError, CoreServerError

    cause_class = type(cause).__name__
    if not is_enqueue_failed:
        return L26SendErrorClassification(
            kind=L26FrozenStmtOutcomeKind.OTHER_SEND_ERROR,
            retryable=False,
            cause_class=cause_class,
        )
    if isinstance(cause, CoreServerError):
        sqlstate = str(cause.sqlstate)
        kind = (
            L26FrozenStmtOutcomeKind.REFUSED_AFTER_CANCEL
            if sqlstate == '57014'
            else L26FrozenStmtOutcomeKind.OTHER_SERVER_ERROR
        )
        return L26SendErrorClassification(
            kind=kind,
            retryable=retryable,
            cause_class=cause_class,
            cause_sqlstate=sqlstate,
        )
    if isinstance(cause, CoreConnectionError):
        return L26SendErrorClassification(
            kind=L26FrozenStmtOutcomeKind.OUTCOME_UNKNOWN,
            retryable=retryable,
            cause_class=cause_class,
        )
    return L26SendErrorClassification(
        kind=L26FrozenStmtOutcomeKind.OTHER_ENQUEUE_ERROR,
        retryable=retryable,
        cause_class=cause_class,
    )


@dataclass(frozen=True, slots=True)
class L26FrozenPrimaryBounds:
    """Profile-derived bounds for L26 (frozen old primary with live TCP sockets)."""

    probe_pool_timeout_s: int
    stmt_min_elapsed_s: float
    stmt_max_elapsed_s: float
    discard_probe_min_elapsed_s: float
    discard_probe_max_elapsed_s: float
    target_worker_outage_s: float
    outage_lower_bound_s: float
    outage_upper_bound_s: float
    regain_bound_s: float
    finalizing_marker_bound_s: float
    finalizing_marker_end_s: float
    held_ends_due_after_gates_s: float
    held_ends_sample_before_s: float
    held_ends_reachable_below_tolerance: bool


def derive_l26_frozen_primary_bounds(timing: ProfileTiming) -> L26FrozenPrimaryBounds:
    """Derive L26 statement-termination, discard-separation, and outage bounds. Pure.

    ``probe_pool_timeout_s`` (``P``) follows ``timing.runner_heartbeat_interval_ms // 1000``
    clamped to ``[L26_PROBE_TIMEOUT_MIN_S, L26_PROBE_TIMEOUT_CAP_S]`` (1 s on ``fast``,
    5 s on ``default-bounds``): tracking ``I`` keeps the probe deadline aligned with the
    profile's statement-deadline scale while capping at 5 s so both sequential frozen-primary
    probes (deadline + ``E``, then pre-repoint discard check near ``P``) finish comfortably
    inside the failover window.

    Held-end sample window, measured from the pause on the runner's monotonic clock:
    - ``held_ends_due_after_gates_s`` = ``FINALIZING_MARKER_END`` (20 s: the longest finalizing
      marker written through the core, ``FINALIZING_MARKER_BOUND`` plus the cancel request and
      its grace, ``core/src/broker/child_writes.rs``) + ``L26_HELD_END_REPORT_SLACK_S``. A
      ``SHARED_ASYNC`` body released by its gate writes the marker on the frozen primary; the
      seat stops waiting for it at ``FINALIZING_MARKER_TIMEOUT_S`` (10 s, within the core
      bound), the run reports its end, and the parent's read of the end reserves it in the
      held ends. The gauge
      ``horsies_finalize_held_ends`` is set in the same critical section as the reservation and
      ``/metrics`` renders the registry at each scrape, so a scrape that starts at or after
      ``gates_written + held_ends_due_after_gates_s`` reads every held end.
    - ``held_ends_sample_before_s`` = ``target_worker_outage_s``: the worker and reaper proxies
      move to the promoted standby at this time, after which the ends may be stored.

    On ``fast``, the repoint (6 s) comes before the due time (22 s), so held ends cannot be
    read during the pause within ``T`` (``held_ends_reachable_below_tolerance=False``). On
    ``default-bounds``, due (22 s) < repoint (47.5 s) < ``T`` (60 s).
    """
    probe_pool_timeout_s = min(
        L26_PROBE_TIMEOUT_CAP_S,
        max(L26_PROBE_TIMEOUT_MIN_S, timing.runner_heartbeat_interval_ms // 1_000),
    )
    stmt_min_elapsed_s = round(probe_pool_timeout_s - L26_STMT_LOWER_SLACK_S, 3)
    stmt_max_elapsed_s = round(
        probe_pool_timeout_s + L26_CANCELLED_WRITE_END_S + L26_STMT_UPPER_SLACK_S,
        3,
    )
    discard_probe_min_elapsed_s = stmt_min_elapsed_s
    discard_probe_max_elapsed_s = round(
        probe_pool_timeout_s + L26_CANCEL_GRACE_S - L26_DISCARD_PROBE_GRACE_MARGIN_S,
        3,
    )
    outage = derive_l24_outage_window(timing)
    held_ends_due_after_gates_s = round(
        L26_FINALIZING_MARKER_END_S + L26_HELD_END_REPORT_SLACK_S,
        3,
    )
    held_ends_sample_before_s = outage.nominal_outage_s
    # A separable outage window keeps nominal_outage_s below T (derive_l24_outage_window).
    held_ends_reachable = (
        outage.tolerance_separable
        and held_ends_due_after_gates_s < held_ends_sample_before_s
    )
    return L26FrozenPrimaryBounds(
        probe_pool_timeout_s=probe_pool_timeout_s,
        stmt_min_elapsed_s=stmt_min_elapsed_s,
        stmt_max_elapsed_s=stmt_max_elapsed_s,
        discard_probe_min_elapsed_s=discard_probe_min_elapsed_s,
        discard_probe_max_elapsed_s=discard_probe_max_elapsed_s,
        target_worker_outage_s=outage.nominal_outage_s,
        outage_lower_bound_s=outage.outage_lower_bound_s,
        outage_upper_bound_s=outage.outage_upper_bound_s,
        regain_bound_s=outage.regain_bound_s,
        finalizing_marker_bound_s=L26_FINALIZING_MARKER_BOUND_S,
        finalizing_marker_end_s=L26_FINALIZING_MARKER_END_S,
        held_ends_due_after_gates_s=held_ends_due_after_gates_s,
        held_ends_sample_before_s=held_ends_sample_before_s,
        held_ends_reachable_below_tolerance=held_ends_reachable,
    )


def derive_l26_held_ends_due_s(
    bounds: L26FrozenPrimaryBounds,
    *,
    gates_written_s: float,
) -> float:
    """Seconds after the pause from which every held end reads held, for a run whose gates were
    written ``gates_written_s`` after the pause (``held_ends_due_after_gates_s`` later). Pure."""
    return round(gates_written_s + bounds.held_ends_due_after_gates_s, 3)


@dataclass(frozen=True, slots=True)
class L26HeldEndsSample:
    """One read of ``horsies_finalize_held_ends`` on the ``worker`` and on the ``reaper``
    container, started ``started_s`` after the pause (runner monotonic clock).

    Both containers run ``horsies worker`` on the row's queue, so either may claim a held run
    and hold its end. A sample holds both reads; a failed read of either is no sample.
    """

    started_s: float
    worker_held_ends: int
    reaper_held_ends: int

    @property
    def total(self) -> int:
        """The held ends of both containers."""
        return self.worker_held_ends + self.reaper_held_ends


@dataclass(frozen=True, slots=True)
class L26HeldEndsGatesNotWritten:
    """The run ended before the gates of the held runs were written: no end was due."""


@dataclass(frozen=True, slots=True)
class L26HeldEndsNotSampledAfterDue:
    """No sample started between the due time and the repoint of the worker and reaper proxies."""

    due_s: float
    samples_before_due: int
    failed_scrapes: int


@dataclass(frozen=True, slots=True)
class L26HeldEndsBelowExpected:
    """The first sample after the due time that read fewer held ends than expected."""

    sample: L26HeldEndsSample
    expected: int
    due_s: float


@dataclass(frozen=True, slots=True)
class L26HeldEndsHeldThroughPause:
    """Every sample from the due time to the repoint read at least the expected held ends."""

    first: L26HeldEndsSample
    last: L26HeldEndsSample
    samples_after_due: int
    least_total: int
    due_s: float


L26HeldEndsDuringPause = (
    L26HeldEndsGatesNotWritten
    | L26HeldEndsNotSampledAfterDue
    | L26HeldEndsBelowExpected
    | L26HeldEndsHeldThroughPause
)


def summarize_l26_held_ends_during_pause(
    samples: Sequence[L26HeldEndsSample],
    *,
    failed_scrapes: int,
    due_s: float,
    expected: int,
) -> L26HeldEndsDuringPause:
    """Fold the samples of the pause into one held-ends outcome. Pure.

    ``samples`` are in time order, all taken before the repoint of the worker and reaper proxies.
    Only samples that started at or after ``due_s`` count: before it, an end may still be in its
    finalizing marker. Returns ``L26HeldEndsBelowExpected`` for the first counted sample below
    ``expected``, ``L26HeldEndsNotSampledAfterDue`` when no sample counts, else
    ``L26HeldEndsHeldThroughPause``.
    """
    after_due = tuple(sample for sample in samples if sample.started_s >= due_s)
    if not after_due:
        return L26HeldEndsNotSampledAfterDue(
            due_s=due_s,
            samples_before_due=len(samples),
            failed_scrapes=failed_scrapes,
        )
    for sample in after_due:
        if sample.total < expected:
            return L26HeldEndsBelowExpected(sample=sample, expected=expected, due_s=due_s)
    return L26HeldEndsHeldThroughPause(
        first=after_due[0],
        last=after_due[-1],
        samples_after_due=len(after_due),
        least_total=min(sample.total for sample in after_due),
        due_s=due_s,
    )


def _describe_l26_held_end_sample(sample: L26HeldEndsSample) -> str:
    return (
        f'{sample.total}(worker={sample.worker_held_ends},reaper={sample.reaper_held_ends})'
        f'@{sample.started_s:g}s'
    )


def describe_l26_held_ends_during_pause(evidence: L26HeldEndsDuringPause) -> str:
    """One-line proof text of a held-ends outcome. Pure."""
    match evidence:
        case L26HeldEndsGatesNotWritten():
            return 'gates_not_written'
        case L26HeldEndsNotSampledAfterDue():
            return (
                f'not_sampled_after_due(due={evidence.due_s:g}s,'
                f'before_due={evidence.samples_before_due},failed={evidence.failed_scrapes})'
            )
        case L26HeldEndsBelowExpected():
            return (
                f'below_expected({_describe_l26_held_end_sample(evidence.sample)}'
                f'<{evidence.expected},due={evidence.due_s:g}s)'
            )
        case L26HeldEndsHeldThroughPause():
            return (
                f'held_through_pause(first={_describe_l26_held_end_sample(evidence.first)},'
                f'last={_describe_l26_held_end_sample(evidence.last)},'
                f'samples={evidence.samples_after_due},least={evidence.least_total},'
                f'due={evidence.due_s:g}s)'
            )
        case _ as unreachable:
            assert_never(unreachable)


def _l26_held_ends_proven(evidence: L26HeldEndsDuringPause) -> bool:
    match evidence:
        case L26HeldEndsHeldThroughPause():
            return True
        case L26HeldEndsBelowExpected():
            return False
        case L26HeldEndsNotSampledAfterDue():
            return False
        case L26HeldEndsGatesNotWritten():
            return False
        case _ as unreachable:
            assert_never(unreachable)


@dataclass(frozen=True, slots=True)
class L26FrozenPrimaryObservation:
    """Observed public state of ``L26`` (``sync-replication-no-loss/frozen-old-primary``)."""

    setup_failed: bool
    post_fault_error: str | None
    pre_sync_primary_ready: bool
    pre_standby_flushed_to_primary: bool
    pre_worker_lock_held: bool
    pre_reaper_lock_held: bool
    pre_worker_generation: int | None
    pre_reaper_generation: int | None
    pre_completed_task_ok: bool
    pre_keyed_send_ok: bool
    pre_completed_workflow_ok: bool
    held_tasks_started_before_fault: bool
    inflight_wf_started_before_fault: bool
    primary_paused_proven: bool
    primary_remained_paused: bool
    standby_promoted_new_timeline: bool
    pre_primary_timeline: int
    post_standby_timeline: int
    proxies_repointed_verified: bool
    held_ends_during_pause: L26HeldEndsDuringPause
    held_ends_reachable_below_tolerance: bool
    actual_worker_outage_s: float | None
    target_worker_outage_s: float
    outage_lower_bound_s: float
    outage_upper_bound_s: float
    regain_bound_s: float
    stmt_min_elapsed_s: float
    stmt_max_elapsed_s: float
    frozen_stmt_elapsed_s: float | None
    frozen_stmt_timed_out: bool
    frozen_stmt_succeeded: bool
    frozen_stmt_failed_retryable: bool
    frozen_stmt_outcome_kind: L26FrozenStmtOutcomeKind | None
    frozen_stmt_cause_class: str | None
    discard_probe_min_elapsed_s: float
    discard_probe_max_elapsed_s: float
    discard_probe_elapsed_s: float | None
    discard_probe_timed_out: bool
    discard_probe_succeeded: bool
    discard_probe_failed_retryable: bool
    discard_probe_outcome_kind: L26FrozenStmtOutcomeKind | None
    discard_probe_cause_class: str | None
    post_repoint_same_handle_send_ok: bool
    post_repoint_task_completed: bool
    post_repoint_task_exact: bool
    pre_completed_task_preserved: bool
    pre_keyed_send_preserved: bool
    pre_completed_workflow_preserved: bool
    expected_held_tasks: int
    held_tasks_completed_count: int
    held_tasks_exact_result_count: int
    held_tasks_single_attempt_count: int
    held_tasks_worker_recorded_count: int
    inflight_wf_completed: bool
    inflight_wf_completed_nodes: int
    inflight_wf_duplicate_node_runs: int
    inflight_wf_output_exact: bool
    worker_stayed_running: bool
    worker_restart_count: int
    reaper_stayed_running: bool
    reaper_restart_count: int
    post_worker_lock_held: bool
    post_reaper_lock_held: bool
    post_worker_generation: int | None
    post_reaper_generation: int | None
    liveness_regain_elapsed_s: float | None


def decide_l26_frozen_primary_verdict(obs: L26FrozenPrimaryObservation) -> Tier2VerdictDecision:
    """Decide ``L26`` verdict (``docker pause`` old primary with live TCP -> promote standby). Pure.

    INCONCLUSIVE precedes RED for every harness/fault-injection precondition, including:
    - either frozen-primary probe succeeding while ``producer-pg`` points at the paused primary
      (``FROZEN_SOCKET_PROBE_SUCCEEDED``);
    - either frozen-primary probe returning earlier than ``P - 0.25 s`` without hanging
      (``FROZEN_SOCKET_NOT_PROVEN``);
    - worker outage outside ``[outage_lower_bound_s, T)`` (``OUTAGE_WINDOW_NOT_IN_BOUNDS``);
    - on a profile that can read held ends in the pause, no ``L26HeldEndsHeldThroughPause``
      (worker + reaper held ends below the expected count, or no sample, between the due time
      and the repoint) (``HELD_ENDS_NOT_PROVEN``).

    RED if Probe 1 hung past the safety timeout or outlived ``P + E + 2 s`` or returned a
    non-retryable/unrecognized error, if Probe 2 (sent before repoint on the same handle with
    ``pool_pre_ping=False``) hung or exceeded ``P + CANCEL_GRACE - 1.5 s`` (proving the dead
    connection was kept instead of discarded), if the same handle failed to reach the promoted
    standby after repoint, if any pre-failover or held commit was lost, or if worker/reaper
    failed to regain within ``RB`` with zero restarts.

    When all product checks pass on ``fast`` (``held_ends_reachable_below_tolerance=False``),
    returns ``INCONCLUSIVE`` with ``PROFILE_CANNOT_PROVE_HELD_ENDS_BELOW_TOLERANCE`` (while
    still returning ``RED`` for any product defect observed on ``fast``).
    """
    if obs.setup_failed:
        return Tier2VerdictDecision(Verdict.SETUP_FAILED, Tier2VerdictReason.SETUP_FAILED.value)
    if obs.post_fault_error is not None:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.POST_FAULT_HARNESS_ERROR.value,
        )
    if not obs.pre_sync_primary_ready or not obs.pre_standby_flushed_to_primary:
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
        or not obs.inflight_wf_started_before_fault
    ):
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.PRE_WORKLOAD_NOT_READY.value,
        )
    if not obs.primary_paused_proven or not obs.primary_remained_paused:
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
    if obs.held_ends_reachable_below_tolerance and not _l26_held_ends_proven(
        obs.held_ends_during_pause,
    ):
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.HELD_ENDS_NOT_PROVEN.value,
        )
    if (
        obs.actual_worker_outage_s is None
        or obs.actual_worker_outage_s < obs.outage_lower_bound_s
        or obs.actual_worker_outage_s >= obs.outage_upper_bound_s
    ):
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.OUTAGE_WINDOW_NOT_IN_BOUNDS.value,
        )
    if obs.frozen_stmt_succeeded or obs.discard_probe_succeeded:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.FROZEN_SOCKET_PROBE_SUCCEEDED.value,
        )
    # If Probe 1 returned before stmt_min_elapsed_s without hanging, TCP did not stay open/frozen.
    if not obs.frozen_stmt_timed_out and (
        obs.frozen_stmt_elapsed_s is None
        or obs.frozen_stmt_elapsed_s < obs.stmt_min_elapsed_s
    ):
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.FROZEN_SOCKET_NOT_PROVEN.value,
        )
    # If Probe 1 completed without hanging and Probe 2 returned before discard_probe_min_elapsed_s
    # without hanging, TCP did not stay frozen during the pre-repoint discard probe.
    if (
        not obs.frozen_stmt_timed_out
        and not obs.discard_probe_timed_out
        and (
            obs.discard_probe_elapsed_s is None
            or obs.discard_probe_elapsed_s < obs.discard_probe_min_elapsed_s
        )
    ):
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.FROZEN_SOCKET_NOT_PROVEN.value,
        )

    probe1_kind = (
        obs.frozen_stmt_outcome_kind.value
        if obs.frozen_stmt_outcome_kind is not None
        else 'none'
    )
    probe2_kind = (
        obs.discard_probe_outcome_kind.value
        if obs.discard_probe_outcome_kind is not None
        else 'none'
    )
    proof = (
        f'primary_paused=True, timeline={obs.pre_primary_timeline}->{obs.post_standby_timeline}, '
        f'worker_outage={obs.actual_worker_outage_s:.2f}s(<T={obs.outage_upper_bound_s:g}s), '
        f'frozen_stmt={obs.frozen_stmt_elapsed_s}s(bound=[{obs.stmt_min_elapsed_s:g},'
        f'{obs.stmt_max_elapsed_s:g}]s,timed_out={obs.frozen_stmt_timed_out},'
        f'outcome={probe1_kind},cause={obs.frozen_stmt_cause_class},'
        f'retryable={obs.frozen_stmt_failed_retryable}), '
        f'discard_probe={obs.discard_probe_elapsed_s}s(bound=[{obs.discard_probe_min_elapsed_s:g},'
        f'{obs.discard_probe_max_elapsed_s:g}]s,timed_out={obs.discard_probe_timed_out},'
        f'outcome={probe2_kind},cause={obs.discard_probe_cause_class},'
        f'retryable={obs.discard_probe_failed_retryable}), '
        f'same_handle_new_primary=(send={obs.post_repoint_same_handle_send_ok},'
        f'done={obs.post_repoint_task_completed},exact={obs.post_repoint_task_exact}), '
        f'held={obs.held_tasks_completed_count}/{obs.expected_held_tasks}, '
        f'held_ends_in_pause={describe_l26_held_ends_during_pause(obs.held_ends_during_pause)}, '
        f'wf={obs.inflight_wf_completed}({obs.inflight_wf_completed_nodes}/{L26_WF_NODE_COUNT},'
        f'dup={obs.inflight_wf_duplicate_node_runs}), '
        f'worker_gen={obs.pre_worker_generation}->{obs.post_worker_generation}, '
        f'reaper_gen={obs.pre_reaper_generation}->{obs.post_reaper_generation}'
    )

    valid_outcomes = (
        L26FrozenStmtOutcomeKind.REFUSED_AFTER_CANCEL,
        L26FrozenStmtOutcomeKind.OUTCOME_UNKNOWN,
    )
    frozen_stmt_ok = (
        not obs.frozen_stmt_timed_out
        and not obs.frozen_stmt_succeeded
        and obs.frozen_stmt_failed_retryable
        and obs.frozen_stmt_outcome_kind in valid_outcomes
        and obs.frozen_stmt_elapsed_s is not None
        and obs.stmt_min_elapsed_s <= obs.frozen_stmt_elapsed_s <= obs.stmt_max_elapsed_s
    )
    discard_probe_ok = (
        not obs.discard_probe_timed_out
        and not obs.discard_probe_succeeded
        and obs.discard_probe_failed_retryable
        and obs.discard_probe_outcome_kind in valid_outcomes
        and obs.discard_probe_elapsed_s is not None
        and obs.discard_probe_min_elapsed_s <= obs.discard_probe_elapsed_s <= obs.discard_probe_max_elapsed_s
    )
    new_primary_ok = (
        obs.post_repoint_same_handle_send_ok
        and obs.post_repoint_task_completed
        and obs.post_repoint_task_exact
    )
    durable_ok = (
        obs.pre_completed_task_preserved
        and obs.pre_keyed_send_preserved
        and obs.pre_completed_workflow_preserved
        and obs.held_tasks_completed_count == obs.expected_held_tasks
        and obs.held_tasks_exact_result_count == obs.expected_held_tasks
        and obs.held_tasks_single_attempt_count == obs.expected_held_tasks
        and obs.held_tasks_worker_recorded_count == obs.expected_held_tasks
        and obs.inflight_wf_completed
        and obs.inflight_wf_completed_nodes == L26_WF_NODE_COUNT
        and obs.inflight_wf_duplicate_node_runs == 0
        and obs.inflight_wf_output_exact
    )
    liveness_ok = (
        obs.worker_stayed_running
        and obs.worker_restart_count == 0
        and obs.reaper_stayed_running
        and obs.reaper_restart_count == 0
        and obs.post_worker_lock_held
        and obs.post_reaper_lock_held
        and obs.post_worker_generation is not None
        and obs.post_worker_generation > obs.pre_worker_generation
        and obs.post_reaper_generation is not None
        and obs.post_reaper_generation > obs.pre_reaper_generation
        and obs.liveness_regain_elapsed_s is not None
        and obs.liveness_regain_elapsed_s <= obs.regain_bound_s
    )
    if not (frozen_stmt_ok and discard_probe_ok and new_primary_ok and durable_ok and liveness_ok):
        return Tier2VerdictDecision(
            Verdict.RED,
            Tier2VerdictReason.PRODUCT_DEFECT.value,
            fault_proof=proof,
        )
    if not obs.held_ends_reachable_below_tolerance:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.PROFILE_CANNOT_PROVE_HELD_ENDS_BELOW_TOLERANCE.value,
        )
    return Tier2VerdictDecision(
        Verdict.GREEN,
        Tier2VerdictReason.ALL_CHECKS_PASSED.value,
        fault_proof=proof,
    )
