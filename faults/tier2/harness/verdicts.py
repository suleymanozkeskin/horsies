"""Pure verdict decision functions and bound derivations for Tier 2 rows (L19, L24, L25, L26, L27, L28, L49)."""

from __future__ import annotations

import math
from collections.abc import Sequence
from dataclasses import dataclass
from enum import Enum
from fractions import Fraction
from typing import Final, assert_never

from faults.tier1.app.config import (
    BEAT_RETRY_MAX_DELAY_MS,
    CALLER_WORK_BOUND_MS,
    CANCEL_GRACE_MS,
    CANCEL_REQUEST_BOUND_MS,
    END_SEND_FIRST_WAIT_MS,
    END_SEND_LONGEST_WAIT_MS,
    FINALIZE_BATCH_FLUSHERS,
    FINALIZING_MARKER_BOUND_MS,
    FINALIZING_MARKER_END_MS,
    FINALIZING_MARKER_END_S,
    FUSED_BATCH_MAX_BYTES,
    FUSED_BATCH_MAX_ROWS,
    LIVENESS_LOCK_LOST_EXIT_CODE,
    LIVENESS_PROBE_INTERVAL_MS,
    LIVENESS_WATCH_INTERVAL_MS,
    RECONNECT_JITTER_MS,
    WORKER_ISOLATED_COUNT,
    WORST_END_AFTER_DEADLINE_MS,
    ProfileTiming,
    end_send_wait_s,
)
from faults.tier1.harness.docker_ctl import ContainerState
from faults.tier1.harness.public_api import TERMINAL_TASK_STATUSES
from faults.tier1.harness.report import Verdict
from faults.tier1.harness.verdicts import RecoveryEvidenceKind
from faults.tier2.app.l49_profile import (
    L49_FLUSHER_BOUND,
    L49_PARENT_POOL_CONNECTIONS,
    L49_PGBOUNCER_SERVER_CONNECT_TIMEOUT_S,
    L49_PGBOUNCER_SERVER_LOGIN_RETRY_S,
    L49_SEATS_PER_WORKER,
    L49_SHARED_CHILDREN_PER_WORKER,
    L49_WORKER_COUNT,
)
from faults.tier2.harness.faketime import L19_SCHEDULE_INTERVAL_S
from faults.tier2.harness.held_ends import (
    HeldEndsDuringOutage,
    HeldEndsSample,
    describe_held_end_sample,
    describe_held_ends_during_outage,
    held_ends_proven,
)

# Named margins for L24 outage derivation from profile O (regain_overhead_s), T (outage_tolerance_s),
# and reaper check_interval_s.
L24_OVERHEAD_MARGIN_S: Final = 5.0
L24_TOLERANCE_MARGIN_S: Final = 7.0
L24_FAST_TOLERANCE_MARGIN_S: Final = 2.0
L24_FAST_MIN_OUTAGE_S: Final = 4.0
L24_OUTAGE_LOWER_SLACK_S: Final = 0.25
L24_REAPER_PROBE_MARGIN_S: Final = 2.0
# The reaper looks for gone owners several times a second, so the looks are counted: two of them bound an interval in which
# it saw the unheld owner and did not judge it.
L24_REAPER_PROBES_MINIMUM: Final = 2
# PostgreSQL flushes per-backend pg_stat_user_functions counters after IDLE_STATS_UPDATE_TIMEOUT (10 s).
L24_STATS_FLUSH_ALLOWANCE_S: Final = 10.5
# Allowance for standby promotion + reaper reconnect before its unheld-owner probe window begins.
L24_REAPER_CONNECT_ALLOWANCE_S: Final = 5.0

# Harness slack for the start of the recovering worker and a slow runner host.
LOST_ATTEMPT_END_EXTRA_S: Final = 45.0
# Named margins for L25 exit bounds and outage derivation from 0.9.0 self_stop_after,
# beat_interval, and watch interval.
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

# Named harness parameters and margins for L27 (standby stopped at commit -> ReplicationWaitCancelled).
# Core constants (end_send_wait_s, END_SEND_LONGEST_WAIT_MS, WORST_END_AFTER_DEADLINE_MS,
# FINALIZING_MARKER_END_S, held_span_s, fail_closed_window_s, liveness_regain_bound_s) are imported
# from faults/tier1/app/config.py where they are pinned against core/src.
L27_END_TASK_COUNT: Final = 2
L27_PRODUCER_SEND_COUNT: Final = 3
L27_PRODUCER_POOL_TIMEOUT_S: Final = 1
# The bound of the reply to one statement of a caller. The pool timeout bounds only the wait for a
# connection.
L27_PRODUCER_STATEMENT_BOUND_S: Final = CALLER_WORK_BOUND_MS / 1_000.0
L27_PROBE_ENQUEUE_DELAY_S: Final = 3_600
L27_WAITER_POLL_S: Final = 0.05
L27_WAITER_CHECKOUT_ALLOWANCE_S: Final = 0.35
L27_TASK_END_OBSERVE_SLACK_S: Final = 4.0
L27_FAILOVER_OBSERVE_SLACK_S: Final = 1.0
L27_STANDBY_RESTART_ALLOWANCE_S: Final = 10.0
L27_SYNCREP_WAIT_MARGIN_S: Final = 15.0
L27_STANDBY_RETURN_SETTLE_S: Final = 15.0
L27_EVENT_DELIVERY_MARGIN_S: Final = 10.0
L27_STUCK_WAITER_EXTENSION_MARGIN_S: Final = 0.5
L27_FAILOVER_KILL_RESERVE_S: Final = 5.0

# Named product & harness bounds for L26 (frozen old primary via docker pause, TCP kept alive).
# All product constants are derived from faults.tier1.app.config (pinned against core/src).
L26_CANCEL_GRACE_S: Final = CANCEL_GRACE_MS / 1_000.0
L26_CANCELLED_WRITE_END_S: Final = WORST_END_AFTER_DEADLINE_MS / 1_000.0
L26_FINALIZING_MARKER_BOUND_S: Final = FINALIZING_MARKER_BOUND_MS / 1_000.0
L26_FINALIZING_MARKER_END_S: Final = FINALIZING_MARKER_END_MS / 1_000.0
L26_PROBE_STATEMENT_BOUND_S: Final = CALLER_WORK_BOUND_MS / 1_000.0
L26_PROBE_TIMEOUT_MIN_S: Final = 1
L26_PROBE_TIMEOUT_CAP_S: Final = 5
L26_STMT_LOWER_SLACK_S: Final = 0.25
L26_STMT_UPPER_SLACK_S: Final = 2.0
# Margin below P + CANCEL_GRACE separating a discarded connection (reconnect times out near P)
# from a kept dead connection (statement hits P + cancel + CANCEL_GRACE >= P + 5 s).
L26_SECOND_SEND_GRACE_MARGIN_S: Final = 1.5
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
    STANDBY_LOSS_NOT_PROVEN = 'standby_loss_not_proven'
    STANDBY_RETURN_NOT_PROVEN = 'standby_return_not_proven'
    PRIMARY_LOCAL_COMMIT_NOT_PROVEN = 'primary_local_commit_not_proven'
    PROXY_TRANSITION_NOT_PROVEN = 'proxy_transition_not_proven'
    HELD_ENDS_NOT_PROVEN = 'held_ends_not_proven'
    WAITER_SAMPLE_NOT_PROVEN = 'waiter_sample_not_proven'
    EVENT_FILE_READ_FAILED = 'event_file_read_failed'
    POST_FAULT_METRICS_NOT_PROVEN = 'post_fault_metrics_not_proven'
    OUTAGE_WINDOW_NOT_IN_BOUNDS = 'outage_window_not_in_bounds'
    REAPER_UNHELD_PROBE_NOT_PROVEN = 'reaper_unheld_probe_not_proven'
    EXIT_OR_TERMINAL_CLOCK_NOT_PROVEN = 'exit_or_terminal_clock_not_proven'
    FROZEN_SOCKET_NOT_PROVEN = 'frozen_socket_not_proven'
    FROZEN_SOCKET_PROBE_SUCCEEDED = 'frozen_socket_probe_succeeded'
    PROFILE_CANNOT_SEPARATE_TOLERANCE_FROM_OVERHEAD = 'profile_cannot_separate_tolerance_from_overhead'
    PGBOUNCER_CONFIG_NOT_PROVEN = 'pgbouncer_config_not_proven'
    LOCK_CONTENTION_NOT_PROVEN = 'lock_contention_not_proven'
    CANCEL_ROUTING_NOT_PROVEN = 'cancel_routing_not_proven'
    CONNECTION_REUSE_NOT_PROVEN = 'connection_reuse_not_proven'
    CLOCK_JUMP_NOT_PROVEN = 'clock_jump_not_proven'
    METRICS_SCRAPE_FAILED = 'metrics_scrape_failed'
    SCHEDULE_PRECONDITION_NOT_MET = 'schedule_precondition_not_met'
    SCHEDULE_DRAIN_TIMED_OUT = 'schedule_drain_timed_out'
    PROFILE_CANNOT_PROVE_HELD_ENDS_BELOW_TOLERANCE = 'profile_cannot_prove_held_ends_below_tolerance'
    WIRE_TAP_NOT_PROVEN = 'wire_tap_not_proven'
    WORKER_LOAD_NOT_PROVEN = 'worker_load_not_proven'
    PARENT_MEMORY_SAMPLE_NOT_PROVEN = 'parent_memory_sample_not_proven'
    HEAP_IN_USE_NOT_PROVEN = 'heap_in_use_not_proven'
    WORKER_OUTAGE_SAMPLE_MISSING = 'worker_outage_sample_missing'
    WORKER_FINAL_SAMPLE_MISSING = 'worker_final_sample_missing'
    WORKER_DRAIN_SAMPLE_MISSING = 'worker_drain_sample_missing'
    SPAN_EVENTS_NOT_READ = 'span_events_not_read'
    SPAN_STARTS_NOT_READ = 'span_starts_not_read'
    NO_SPAN_ENDED_IN_CUT = 'no_span_ended_in_cut'
    NO_SPAN_OPEN_AFTER_RETURN = 'no_span_open_after_return'
    NO_WINDOW_BETWEEN_HELD_SPAN_AND_SELF_STOP_AFTER = 'no_window_between_held_span_and_self_stop_after'
    OVERSIZED_SEND_NOT_PROVEN_IN_OUTAGE = 'oversized_send_not_proven_in_outage'
    PRODUCT_DEFECT = 'product_defect'
    ALL_CHECKS_PASSED = 'all_checks_passed'


class L25TerminalOrder(str, Enum):
    """Order of a recovered task's terminal timestamp relative to the self-stop of the worker on PostgreSQL's clock."""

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
    """Derive L25 exit bounds and worker partition duration from 0.9.0 recovery settings. Pure.

    In 0.9.0 the worker self-stops with exit code 5 at ``self_stop_after`` after its last
    landed beat (up to one ``beat_interval`` before the partition start), and the peer reaper
    declares it dead via ``OwnerDeathTracker`` after ``death_span``
    (``self_stop_after + beat_interval + child_kill_wait + liveness_margin``).
    """
    self_stop_after_s = timing.self_stop_after_s
    owner_gone_span_s = timing.death_span_s
    exit_lower_bound_s = round(
        max(0.0, self_stop_after_s - timing.runner_heartbeat_s - L25_EARLY_EXIT_MARGIN_S),
        2,
    )
    exit_upper_bound_s = round(
        self_stop_after_s
        + L25_LIVENESS_WATCH_INTERVAL_S
        + L25_EXIT_POLL_LAG_BOUND_S
        + L25_EXIT_UPPER_MARGIN_S,
        2,
    )
    nominal_outage_s = round(exit_upper_bound_s + L25_OUTAGE_PAST_UPPER_BOUND_MARGIN_S, 2)
    exit_wait_cutoff_s = round(max(nominal_outage_s, exit_upper_bound_s + L25_EXIT_WAIT_EXTRA_S), 2)
    return L25OutageWindow(
        regain_bound_s=self_stop_after_s,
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
    held_ends_during_outage: HeldEndsDuringOutage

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
    """Decide ``L24-no-loss`` (``P13/short-failover``). Pure."""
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
    if not held_ends_proven(obs.held_ends_during_outage):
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
        f'held_ends={describe_held_ends_during_outage(obs.held_ends_during_outage)}, '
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
    """Decide ``L24-regain`` (``L4/regain``). Pure."""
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
    """Decide ``L24-owner-gone`` (``L1/failover``). Pure."""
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
        or obs.reaper_unheld_owners_calls_delta < L24_REAPER_PROBES_MINIMUM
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

    # Worker self-stop timing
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
    """Decide ``L25-no-loss`` (``P13/long-failover``). Pure."""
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
    """Decide ``L25-past-bound`` (``L5/past-bound``). Pure."""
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
# L27: synchronous standby stopped at commit (ReplicationWaitCancelled)
# --------------------------------------------------------------------------- #


@dataclass(frozen=True, slots=True)
class L27StandbyLostBounds:
    """Profile-derived observation, waiter-timing, and recovery bounds for L27."""

    end_write_deadline_ms: int
    end_write_deadline_s: float
    worst_end_after_deadline_s: float
    end_send_longest_wait_s: float
    held_span_s: float
    fail_closed_window_s: float
    liveness_regain_bound_s: float
    max_child_unbeat_span_s: float
    waiter_poll_s: float
    waiter_deadline_lower_tolerance_s: float
    end_waiter_min_s: float
    end_waiter_max_s: float
    producer_deadline_s: float
    producer_waiter_min_s: float
    producer_waiter_max_s: float
    min_span_headroom_s: float
    task_end_observe_s: float
    failover_end_observe_s: float
    syncrep_wait_timeout_s: float
    primary_local_commit_poll_timeout_s: float
    terminal_wait_s: float
    ack_poll_timeout_s: float
    held_zero_wait_timeout_s: float
    stuck_waiter_extension_cap_s: float


def derive_l27_standby_lost_bounds(timing: ProfileTiming) -> L27StandbyLostBounds:
    """Derive L27 standby-down, waiter-timing, and post-recovery bounds from ``ProfileTiming``. Pure."""
    end_write_deadline_ms = timing.runner_heartbeat_interval_ms
    end_write_deadline_s = timing.runner_heartbeat_s
    worst_end_after_deadline_s = WORST_END_AFTER_DEADLINE_MS / 1_000.0
    end_send_longest_wait_s = END_SEND_LONGEST_WAIT_MS / 1_000.0
    held_span_s = timing.held_span_s
    fail_closed_window_s = timing.fail_closed_window_s
    liveness_regain_bound_s = timing.liveness_regain_bound_s
    # Last successful runner beat may precede standby stop by up to one heartbeat interval I.
    max_child_unbeat_span_s = round(fail_closed_window_s - end_write_deadline_s, 3)

    waiter_poll_s = L27_WAITER_POLL_S
    waiter_deadline_lower_tolerance_s = round(
        L27_WAITER_POLL_S + L27_WAITER_CHECKOUT_ALLOWANCE_S,
        3,
    )
    end_waiter_min_s = round(end_write_deadline_s - waiter_deadline_lower_tolerance_s, 3)
    end_waiter_max_s = round(end_write_deadline_s + worst_end_after_deadline_s, 3)
    producer_deadline_s = L27_PRODUCER_STATEMENT_BOUND_S
    producer_waiter_min_s = round(producer_deadline_s - waiter_deadline_lower_tolerance_s, 3)
    producer_waiter_max_s = round(producer_deadline_s + worst_end_after_deadline_s, 3)
    if end_waiter_min_s <= 0.0:
        raise ValueError(
            f'Profile {timing.name!r} end_waiter_min_s={end_waiter_min_s}s must be > 0',
        )
    if producer_waiter_min_s <= 0.0:
        raise ValueError(
            f'Profile {timing.name!r} producer_waiter_min_s={producer_waiter_min_s}s must be > 0',
        )

    # Two full end-write deadline cancellations + first/second retry waits + slack cover both the
    # initial commit and at least one replay commit while leaving headroom for pg-standby restart.
    first_wait_s = end_send_wait_s(1)
    second_wait_s = end_send_wait_s(2)
    task_end_observe_s = round(
        2.0 * end_write_deadline_s
        + first_wait_s
        + second_wait_s
        + L27_TASK_END_OBSERVE_SLACK_S,
        3,
    )
    failover_end_observe_s = round(
        end_write_deadline_s + first_wait_s + L27_FAILOVER_OBSERVE_SLACK_S,
        3,
    )
    min_span_headroom_s = round(end_send_longest_wait_s + L27_STANDBY_RESTART_ALLOWANCE_S, 3)
    max_safe_observe_s = round(held_span_s - min_span_headroom_s, 3)
    if task_end_observe_s > max_safe_observe_s:
        raise ValueError(
            f'Profile {timing.name!r} task_end_observe_s={task_end_observe_s}s exceeds '
            f'held_span_s - min_span_headroom_s = {max_safe_observe_s}s',
        )
    if failover_end_observe_s > max_safe_observe_s:
        raise ValueError(
            f'Profile {timing.name!r} failover_end_observe_s={failover_end_observe_s}s exceeds '
            f'held_span_s - min_span_headroom_s = {max_safe_observe_s}s',
        )
    if max_child_unbeat_span_s <= 0.0:
        raise ValueError(
            f'Profile {timing.name!r} max_child_unbeat_span_s={max_child_unbeat_span_s}s must be > 0',
        )

    syncrep_wait_timeout_s = round(FINALIZING_MARKER_END_S + L27_SYNCREP_WAIT_MARGIN_S, 3)
    primary_local_commit_poll_timeout_s = round(
        end_write_deadline_s + worst_end_after_deadline_s + first_wait_s,
        3,
    )
    terminal_wait_s = round(
        end_write_deadline_s
        + worst_end_after_deadline_s
        + end_send_longest_wait_s
        + L27_STANDBY_RETURN_SETTLE_S,
        3,
    )
    ack_poll_timeout_s = round(end_send_longest_wait_s + L27_EVENT_DELIVERY_MARGIN_S, 3)
    held_zero_wait_timeout_s = round(end_send_longest_wait_s + L27_EVENT_DELIVERY_MARGIN_S, 3)
    stuck_waiter_extension_cap_s = round(
        min(
            end_waiter_max_s + L27_STUCK_WAITER_EXTENSION_MARGIN_S,
            held_span_s - L27_FAILOVER_KILL_RESERVE_S,
        ),
        3,
    )

    return L27StandbyLostBounds(
        end_write_deadline_ms=end_write_deadline_ms,
        end_write_deadline_s=end_write_deadline_s,
        worst_end_after_deadline_s=worst_end_after_deadline_s,
        end_send_longest_wait_s=end_send_longest_wait_s,
        held_span_s=held_span_s,
        fail_closed_window_s=fail_closed_window_s,
        liveness_regain_bound_s=liveness_regain_bound_s,
        max_child_unbeat_span_s=max_child_unbeat_span_s,
        waiter_poll_s=waiter_poll_s,
        waiter_deadline_lower_tolerance_s=waiter_deadline_lower_tolerance_s,
        end_waiter_min_s=end_waiter_min_s,
        end_waiter_max_s=end_waiter_max_s,
        producer_deadline_s=producer_deadline_s,
        producer_waiter_min_s=producer_waiter_min_s,
        producer_waiter_max_s=producer_waiter_max_s,
        min_span_headroom_s=min_span_headroom_s,
        task_end_observe_s=task_end_observe_s,
        failover_end_observe_s=failover_end_observe_s,
        syncrep_wait_timeout_s=syncrep_wait_timeout_s,
        primary_local_commit_poll_timeout_s=primary_local_commit_poll_timeout_s,
        terminal_wait_s=terminal_wait_s,
        ack_poll_timeout_s=ack_poll_timeout_s,
        held_zero_wait_timeout_s=held_zero_wait_timeout_s,
        stuck_waiter_extension_cap_s=stuck_waiter_extension_cap_s,
    )


@dataclass(frozen=True, slots=True)
class L27TaskEndObservation:
    """Observed public state of ``L27-task-end`` (``L4/standby-lost``)."""

    setup_failed: bool
    post_fault_error: str | None
    pre_sync_primary_ready: bool
    expected_tasks: int
    end_write_deadline_ms: int
    standby_stopped_proven: bool
    syncrep_wait_observed: bool
    standby_absent_during_observe: bool
    waiter_sample_count: int
    waiter_sample_failed: bool
    cancelled_waiters_count: int
    bounded_cancelled_waiters_count: int
    waiters_ended_too_early_count: int
    waiters_exceeded_deadline_plus_e_count: int
    cancel_to_reply_samples_s: tuple[float, ...]
    primary_locally_committed_count: int
    end_window_metrics_scraped: bool
    finalize_retries_delta: int
    held_ends_while_stopped: int
    span_ended_delta: int
    event_read_failed_while_stopped: bool
    ack_while_standby_stopped: int
    standby_returned_sync: bool
    child_unbeat_span_s: float | None
    max_child_unbeat_span_s: float
    held_outage_span_s: float | None
    held_span_s: float
    worker_alive_zero_restarts: bool
    terminal_wait_timed_out_count: int
    final_task_statuses: tuple[str, ...]
    final_completed_count: int
    final_exact_result_count: int
    final_single_attempt_count: int
    final_worker_recorded_count: int
    event_read_failed_after_return: bool
    ack_after_return_count: int
    post_return_metrics_scraped: bool
    held_ends_after_return: int | None


def decide_l27_task_end_verdict(obs: L27TaskEndObservation) -> Tier2VerdictDecision:
    """Decide ``L27-task-end`` verdict (standby stopped during ISOLATED end writes, then returns). Pure.

    INCONCLUSIVE precedes RED whenever fault preconditions, server waiter samples, event reads,
    end-of-window / post-return scrapes, or fault-size bounds did not hold. RED if a commit that
    waits for the standby ended while the standby was absent, none still waited after
    ``deadline + E``, an end was visible on the primary, per-task replay did not occur
    (``retries_delta < 2 * expected_tasks``), any end was acknowledged while standby was absent,
    or any task failed to store once with exact result after standby returned.
    """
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
    if not obs.standby_stopped_proven or not obs.standby_absent_during_observe:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.STANDBY_LOSS_NOT_PROVEN.value,
        )
    if obs.waiter_sample_count == 0 or obs.waiter_sample_failed:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.WAITER_SAMPLE_NOT_PROVEN.value,
        )
    if not obs.syncrep_wait_observed:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.SYNC_BURST_NOT_PROVEN.value,
        )
    if obs.event_read_failed_while_stopped or obs.event_read_failed_after_return:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.EVENT_FILE_READ_FAILED.value,
        )
    if not obs.end_window_metrics_scraped:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.HELD_ENDS_NOT_PROVEN.value,
        )
    if not obs.standby_returned_sync:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.STANDBY_RETURN_NOT_PROVEN.value,
        )
    if not obs.post_return_metrics_scraped or obs.held_ends_after_return is None:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.POST_FAULT_METRICS_NOT_PROVEN.value,
        )
    if (
        obs.child_unbeat_span_s is None
        or obs.child_unbeat_span_s < 0.0
        or obs.child_unbeat_span_s >= obs.max_child_unbeat_span_s
        or obs.held_outage_span_s is None
        or obs.held_outage_span_s <= 0.0
        or obs.held_outage_span_s >= obs.held_span_s
    ):
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.OUTAGE_WINDOW_NOT_IN_BOUNDS.value,
        )

    required_retries = 2 * obs.expected_tasks
    proof = (
        f'standby_stopped=True, syncrep_wait=True, '
        f'waiters(samples={obs.waiter_sample_count},cancelled={obs.cancelled_waiters_count},'
        f'bounded={obs.bounded_cancelled_waiters_count},early={obs.waiters_ended_too_early_count},'
        f'over_deadline_plus_e={obs.waiters_exceeded_deadline_plus_e_count},'
        f'c2r_s={list(obs.cancel_to_reply_samples_s)}), '
        f'primary_local_commits={obs.primary_locally_committed_count}/{obs.expected_tasks}, '
        f'deadline={obs.end_write_deadline_ms}ms, retries_delta={obs.finalize_retries_delta} '
        f'(min={required_retries}), held_while_stopped={obs.held_ends_while_stopped}, '
        f'ack_while_stopped={obs.ack_while_standby_stopped}, '
        f'spans(child_unbeat={obs.child_unbeat_span_s}s<{obs.max_child_unbeat_span_s}s,'
        f'held_outage={obs.held_outage_span_s}s<{obs.held_span_s}s), '
        f'standby_returned=True, timed_out={obs.terminal_wait_timed_out_count}'
        f'(statuses={list(obs.final_task_statuses)}), '
        f'completed={obs.final_completed_count}/{obs.expected_tasks}, '
        f'ack_after_return={obs.ack_after_return_count}/{obs.expected_tasks}, '
        f'held_after={obs.held_ends_after_return}, worker_alive={obs.worker_alive_zero_restarts}'
    )

    product_ok = (
        obs.cancelled_waiters_count == 0
        and obs.waiters_exceeded_deadline_plus_e_count >= 1
        and obs.primary_locally_committed_count == 0
        and obs.finalize_retries_delta >= required_retries
        and obs.ack_while_standby_stopped == 0
        and obs.held_ends_while_stopped >= obs.expected_tasks
        and obs.span_ended_delta == 0
        and obs.worker_alive_zero_restarts
        and obs.terminal_wait_timed_out_count == 0
        and obs.final_completed_count == obs.expected_tasks
        and obs.final_exact_result_count == obs.expected_tasks
        and obs.final_single_attempt_count == obs.expected_tasks
        and obs.final_worker_recorded_count == obs.expected_tasks
        and obs.ack_after_return_count == obs.expected_tasks
        and obs.held_ends_after_return == 0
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
class L27StandbyLostObservation:
    """Observed public state of ``L27-standby-lost`` (``P13/standby-lost``)."""

    setup_failed: bool
    post_fault_error: str | None
    pre_sync_primary_ready: bool
    expected_producer_sends: int
    end_write_deadline_ms: int
    standby_stopped_proven: bool
    standby_absent_during_observe: bool
    syncrep_wait_observed: bool
    end_waiter_sample_count: int
    end_waiter_sample_failed: bool
    end_cancelled_waiters_count: int
    end_bounded_cancelled_waiters_count: int
    end_waiters_ended_too_early_count: int
    end_waiters_exceeded_deadline_plus_e_count: int
    end_cancel_to_reply_samples_s: tuple[float, ...]
    producer_waiter_sample_count: int
    producer_waiter_sample_failed: bool
    producer_waiters_seen_count: int
    producer_cancelled_waiters_count: int
    producer_bounded_cancelled_waiters_count: int
    producer_waiters_ended_too_early_count: int
    producer_waiters_exceeded_deadline_plus_e_count: int
    producer_cancel_to_reply_samples_s: tuple[float, ...]
    producer_sends_attempted: int
    producer_sends_succeeded: int
    producer_sends_retryable_errors: int
    producer_sends_non_retryable_errors: int
    producer_sends_other_errors: int
    producer_error_causes: tuple[str, ...]
    producer_primary_committed_count: int
    end_primary_committed_locally: bool
    end_window_metrics_scraped: bool
    finalize_retries_delta: int
    held_ends_pre_kill: int
    span_ended_delta: int
    event_read_failed_pre_kill: bool
    end_ack_before_kill: bool
    primary_killed_fenced: bool
    primary_remained_fenced: bool
    standby_promoted_new_timeline: bool
    pre_primary_timeline: int
    post_standby_timeline: int
    standby_had_unacked_send_count: int
    pre_repoint_end_completed: bool
    proxy_repoint_verified: bool
    child_unbeat_span_s: float | None
    max_child_unbeat_span_s: float
    proxy_outage_s: float | None
    liveness_regain_bound_s: float
    end_held_total_s: float | None
    held_span_s: float
    worker_alive_zero_restarts: bool
    terminal_wait_timed_out: bool
    final_task_status: str
    final_completed: bool
    final_result_exact: bool
    final_attempt_count: int
    final_recorded_by_recovery: bool
    event_read_failed_after_promotion: bool
    end_ack_after_promotion: bool
    post_promotion_metrics_scraped: bool
    held_ends_after_promotion: int | None


def lost_attempt_end_wait_s(timing: ProfileTiming) -> float:
    """How long a row waits until recovery ends the running attempts of a dead worker, in seconds. Pure.

    The end is due ``lost_attempt_end_span_s`` after the last beat of the worker, and recovery looks once in each
    check interval.
    """
    return timing.lost_attempt_end_span_s + timing.check_interval_s + LOST_ATTEMPT_END_EXTRA_S


def l27_run_needs_recovery(obs: L27StandbyLostObservation) -> bool:
    """Whether the staged run is still open on the promoted standby and its worker is gone. Pure.

    A worker stops itself when no beat commits for ``self_stop_after``. The row has no other worker, so only a reaper can
    then end the run.
    """
    return (
        obs.standby_promoted_new_timeline
        and not obs.worker_alive_zero_restarts
        and obs.final_task_status not in TERMINAL_TASK_STATUSES
    )


def decide_l27_standby_lost_verdict(obs: L27StandbyLostObservation) -> Tier2VerdictDecision:
    """Decide ``L27-standby-lost`` verdict (standby stopped -> no commit acknowledged -> primary SIGKILL -> standby promoted). Pure.

    INCONCLUSIVE precedes RED for every operational failure, missing sample, fault precondition,
    and fault-size bound. RED if an acknowledged write is missing on the promoted standby, any
    write returns success without the standby, a commit that waits for the standby ends before the
    primary is killed, an unacknowledged write is visible on the primary, or the held end fails to
    store once on timeline 2.
    """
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
    if not obs.standby_stopped_proven or not obs.standby_absent_during_observe:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.STANDBY_LOSS_NOT_PROVEN.value,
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
    if obs.event_read_failed_pre_kill or obs.event_read_failed_after_promotion:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.EVENT_FILE_READ_FAILED.value,
        )

    proof = (
        f'standby_stopped=True, primary_fenced=True, '
        f'timeline={obs.pre_primary_timeline}->{obs.post_standby_timeline}, '
        f'producer_sends(local={obs.producer_primary_committed_count}/{obs.expected_producer_sends},'
        f'ok={obs.producer_sends_succeeded},retryable={obs.producer_sends_retryable_errors},'
        f'non_retryable={obs.producer_sends_non_retryable_errors},other={obs.producer_sends_other_errors},'
        f'causes={list(obs.producer_error_causes)},'
        f'waiters_bounded={obs.producer_bounded_cancelled_waiters_count}/{obs.producer_cancelled_waiters_count},'
        f'waiters_over={obs.producer_waiters_exceeded_deadline_plus_e_count},'
        f'c2r_s={list(obs.producer_cancel_to_reply_samples_s)},'
        f'on_standby={obs.standby_had_unacked_send_count}), '
        f'end(syncrep={obs.syncrep_wait_observed},local={obs.end_primary_committed_locally},'
        f'waiters_bounded={obs.end_bounded_cancelled_waiters_count}/{obs.end_cancelled_waiters_count},'
        f'waiters_over={obs.end_waiters_exceeded_deadline_plus_e_count},'
        f'c2r_s={list(obs.end_cancel_to_reply_samples_s)},'
        f'retries={obs.finalize_retries_delta},held={obs.held_ends_pre_kill},'
        f'ack_pre={obs.end_ack_before_kill},pre_repoint={obs.pre_repoint_end_completed},'
        f'timed_out={obs.terminal_wait_timed_out}(status={obs.final_task_status}),'
        f'final={obs.final_completed},att={obs.final_attempt_count},'
        f'exact={obs.final_result_exact},ack_post={obs.end_ack_after_promotion},'
        f'held_post={obs.held_ends_after_promotion}), '
        f'spans(child_unbeat={obs.child_unbeat_span_s}s<{obs.max_child_unbeat_span_s}s,'
        f'proxy_outage={obs.proxy_outage_s}s<{obs.liveness_regain_bound_s}s,'
        f'end_held={obs.end_held_total_s}s<{obs.held_span_s}s), '
        f'worker_alive={obs.worker_alive_zero_restarts}'
    )

    # Primary durability invariant: any acknowledged write missing on promoted standby is RED.
    if (obs.end_ack_before_kill and not obs.pre_repoint_end_completed) or (
        obs.producer_sends_succeeded > 0
        and obs.standby_had_unacked_send_count < obs.producer_sends_succeeded
    ):
        return Tier2VerdictDecision(
            Verdict.RED,
            Tier2VerdictReason.PRODUCT_DEFECT.value,
            fault_proof=proof,
        )

    # Fault proof: primary-only unacknowledged commits must not have reached the stopped standby.
    if obs.pre_repoint_end_completed or obs.standby_had_unacked_send_count > 0:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.SYNC_BURST_NOT_PROVEN.value,
        )
    if (
        obs.end_waiter_sample_count == 0
        or obs.end_waiter_sample_failed
        or obs.producer_waiter_sample_count == 0
        or obs.producer_waiter_sample_failed
    ):
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.WAITER_SAMPLE_NOT_PROVEN.value,
        )
    if (
        obs.producer_sends_attempted < obs.expected_producer_sends
        or obs.producer_waiters_seen_count < obs.expected_producer_sends
        or not obs.syncrep_wait_observed
    ):
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.PRIMARY_LOCAL_COMMIT_NOT_PROVEN.value,
        )
    if not obs.end_window_metrics_scraped:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.HELD_ENDS_NOT_PROVEN.value,
        )
    if not obs.proxy_repoint_verified:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.PROXY_TRANSITION_NOT_PROVEN.value,
        )
    if not obs.post_promotion_metrics_scraped or obs.held_ends_after_promotion is None:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.POST_FAULT_METRICS_NOT_PROVEN.value,
        )
    if (
        obs.child_unbeat_span_s is None
        or obs.child_unbeat_span_s < 0.0
        or obs.child_unbeat_span_s >= obs.max_child_unbeat_span_s
        or obs.proxy_outage_s is None
        or obs.proxy_outage_s <= 0.0
        or obs.proxy_outage_s >= obs.liveness_regain_bound_s
        or obs.end_held_total_s is None
        or obs.end_held_total_s <= 0.0
        or obs.end_held_total_s >= obs.held_span_s
    ):
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.OUTAGE_WINDOW_NOT_IN_BOUNDS.value,
        )

    product_ok = (
        obs.producer_sends_succeeded == 0
        and obs.producer_sends_retryable_errors == obs.expected_producer_sends
        and obs.producer_sends_non_retryable_errors == 0
        and obs.producer_sends_other_errors == 0
        and obs.producer_cancelled_waiters_count == 0
        and obs.producer_primary_committed_count == 0
        and not obs.end_ack_before_kill
        and obs.end_cancelled_waiters_count == 0
        and obs.end_waiters_exceeded_deadline_plus_e_count >= 1
        and not obs.end_primary_committed_locally
        and obs.finalize_retries_delta >= 1
        and obs.held_ends_pre_kill >= 1
        and obs.span_ended_delta == 0
        and obs.worker_alive_zero_restarts
        and not obs.terminal_wait_timed_out
        and obs.final_completed
        and obs.final_result_exact
        and obs.final_attempt_count == 1
        and not obs.final_recorded_by_recovery
        and obs.end_ack_after_promotion
        and obs.held_ends_after_promotion == 0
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


# --------------------------------------------------------------------------- #
# L28: statement cancel through PgBouncer transaction mode (with & without peering)
# --------------------------------------------------------------------------- #

# Core cancel bounds imported from faults/tier1/app/config.py (pinned against core/src).
L28_CANCEL_REQUEST_BOUND_S: Final = CANCEL_REQUEST_BOUND_MS / 1_000.0
L28_CANCEL_GRACE_S: Final = CANCEL_GRACE_MS / 1_000.0
L28_CANCELLED_WRITE_END_S: Final = WORST_END_AFTER_DEADLINE_MS / 1_000.0
# The deadline P of one send, the same in every profile.
L28_SEND_DEADLINE_S: Final = CALLER_WORK_BOUND_MS / 1_000.0
# The wait of a send for its connection. It is shorter than P, so P stays the bound of the core.
L28_ACQUIRE_TIMEOUT_S: Final = 2
# Named timing margins around P and P + CANCEL_GRACE / P + WORST_END_AFTER_DEADLINE.
L28_TIMING_LOWER_SLACK_S: Final = 0.25
L28_PEERED_UPPER_MARGIN_S: Final = 1.0
L28_UNPEERED_UPPER_SLACK_S: Final = 2.0
L28_PG_QUERY_CANCELED_SQLSTATE: Final = '57014'


class L28ErrorKind(str, Enum):
    """Typed public classification of the outcome of a blocked call (no English text parsing)."""

    SERVER_57014 = 'server_57014'
    CONNECTION_ERROR = 'connection_error'
    OTHER_SERVER_ERROR = 'other_server_error'
    OTHER_ENQUEUE_ERROR = 'other_enqueue_error'
    OTHER_SEND_ERROR = 'other_send_error'
    NOT_AN_ERROR = 'not_an_error'


@dataclass(frozen=True, slots=True)
class L28ErrorClassification:
    """Closed classification of the reason of a blocked call."""

    kind: L28ErrorKind
    retryable: bool
    cause_class: str | None = None
    cause_sqlstate: str | None = None


def classify_l28_outcome(outcome: object) -> L28ErrorClassification:
    """Classify the outcome of a read or a send without parsing English error text. Pure."""
    from perennial import LostReply, MaybeSent, NotRead, NotSent, RetryCondition, TransientError

    if isinstance(outcome, (NotRead, NotSent)):
        reason = outcome.reason
        if isinstance(reason, TransientError):
            retryable = reason.retry is RetryCondition.LATER
            code_name = reason.code.name
            if code_name == 'DATABASE_STATEMENT_TIMED_OUT':
                return L28ErrorClassification(
                    kind=L28ErrorKind.SERVER_57014,
                    retryable=retryable,
                    cause_class=type(reason).__name__,
                    cause_sqlstate=L28_PG_QUERY_CANCELED_SQLSTATE,
                )
            if code_name in (
                'DATABASE_CONNECTION_LOST',
                'DATABASE_CONNECTION_CLOSED',
                'DATABASE_CONNECTION_DISCARDED',
                'DATABASE_STATEMENT_COMPLETION_UNKNOWN',
            ):
                return L28ErrorClassification(
                    kind=L28ErrorKind.CONNECTION_ERROR,
                    retryable=retryable,
                    cause_class=f'{type(reason).__name__}({code_name})',
                )
            return L28ErrorClassification(
                kind=L28ErrorKind.OTHER_SERVER_ERROR,
                retryable=retryable,
                cause_class=f'{type(reason).__name__}({code_name})',
            )
        return L28ErrorClassification(
            kind=L28ErrorKind.OTHER_SEND_ERROR,
            retryable=False,
            cause_class=type(reason).__name__,
        )

    if isinstance(outcome, MaybeSent):
        reason = outcome.reason
        if isinstance(reason, LostReply):
            return L28ErrorClassification(
                kind=L28ErrorKind.CONNECTION_ERROR,
                retryable=True,
                cause_class=f'{type(reason).__name__}({reason.retry.name})',
            )
        return L28ErrorClassification(
            kind=L28ErrorKind.OTHER_ENQUEUE_ERROR,
            retryable=False,
            cause_class=type(reason).__name__,
        )

    return L28ErrorClassification(
        kind=L28ErrorKind.NOT_AN_ERROR,
        retryable=False,
        cause_class=type(outcome).__name__,
    )


@dataclass(frozen=True, slots=True)
class L28CancelBounds:
    """Timing bounds for L28 peered (57014) vs unpeered (OutcomeUnknown) cancel."""

    send_deadline_s: float
    cancel_request_bound_s: float
    cancel_grace_s: float
    cancelled_write_end_s: float
    peered_lower_s: float
    peered_upper_s: float
    unpeered_lower_s: float
    unpeered_upper_s: float


def derive_l28_cancel_bounds() -> L28CancelBounds:
    """Derive L28 peered and unpeered statement-cancel timing bounds strictly from named constants. Pure."""
    send_deadline_s = L28_SEND_DEADLINE_S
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
    """Observed public state for ``L28-peered`` (``P12/cancel`` with PgBouncer peering)."""

    bounds: L28CancelBounds
    setup_failed: bool
    post_fault_error: str | None
    pgbouncer_config_verified: bool
    warmup_send_ok: bool
    lock_waiter_observed: bool
    blocked_read_new_connections: int
    cancel_packets_routed_to_peer2: int
    lock_waiter_cleared_while_locked: bool
    read_timed_out_past_safety: bool
    read_returned_error: bool
    error_retryable: bool
    read_error_kind: L28ErrorKind
    cause_class: str | None
    cause_sqlstate: str | None
    elapsed_s: float | None
    blocked_send_maybe_sent: bool
    blocked_send_cancel_packets: int
    blocked_send_elapsed_s: float | None
    blocked_send_waiter_persisted: bool
    blocked_send_committed_rows: int
    followup_send_ok: bool
    followup_task_completed_ok: bool
    followup_new_connections: int
    worker_alive_zero_restarts: bool
    all_committed_tasks_drained: bool


@dataclass(frozen=True, slots=True)
class L28UnpeeredObservation:
    """Observed public state for ``L28-unpeered`` (``P12/cancel`` without PgBouncer peering)."""

    bounds: L28CancelBounds
    setup_failed: bool
    post_fault_error: str | None
    pgbouncer_config_verified: bool
    warmup_send_ok: bool
    lock_waiter_observed: bool
    blocked_read_new_connections: int
    cancel_packets_routed_to_peer2: int
    lock_waiter_persisted_after_cancel: bool
    read_timed_out_past_safety: bool
    read_returned_error: bool
    error_retryable: bool
    read_error_kind: L28ErrorKind
    cause_class: str | None
    cause_sqlstate: str | None
    elapsed_s: float | None
    followup_send_ok: bool
    followup_task_completed_ok: bool
    followup_new_connections: int
    worker_alive_zero_restarts: bool
    all_committed_tasks_drained: bool


def decide_l28_peered_verdict(obs: L28PeeredObservation) -> Tier2VerdictDecision:
    """Decide ``L28-peered`` verdict (a blocked read: cross-peer cancel -> 57014, discard; a blocked send: no cancel). Pure.

    SETUP_FAILED and INCONCLUSIVE gates precede RED. A read that hangs past the safety bound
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
    if obs.blocked_read_new_connections != 0:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.CONNECTION_REUSE_NOT_PROVEN.value,
        )
    if not obs.read_timed_out_past_safety:
        if not obs.read_returned_error:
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
        f'P={obs.bounds.send_deadline_s:g}s, peered=('
        f'reused_warm_conn={obs.blocked_read_new_connections == 0},'
        f'cancel_peer2={obs.cancel_packets_routed_to_peer2},'
        f'cleared_locked={obs.lock_waiter_cleared_while_locked},'
        f'hung={obs.read_timed_out_past_safety},elapsed={obs.elapsed_s}s,'
        f'kind={obs.read_error_kind.value},cause={obs.cause_class},sqlstate={obs.cause_sqlstate},'
        f'retryable={obs.error_retryable},'
        f'send(maybe={obs.blocked_send_maybe_sent},cancels={obs.blocked_send_cancel_packets},'
        f'elapsed={obs.blocked_send_elapsed_s}s,persisted={obs.blocked_send_waiter_persisted},'
        f'committed={obs.blocked_send_committed_rows}),'
        f'followup_ok={obs.followup_send_ok},followup_done={obs.followup_task_completed_ok},'
        f'followup_new_conns={obs.followup_new_connections},'
        f'worker_alive={obs.worker_alive_zero_restarts},drained={obs.all_committed_tasks_drained})'
    )

    peered_ok = (
        not obs.read_timed_out_past_safety
        and obs.cancel_packets_routed_to_peer2 >= 1
        and obs.lock_waiter_cleared_while_locked
        and obs.read_returned_error
        and obs.error_retryable
        and obs.read_error_kind is L28ErrorKind.SERVER_57014
        and obs.elapsed_s is not None
        and obs.bounds.peered_lower_s <= obs.elapsed_s <= obs.bounds.peered_upper_s
        and obs.blocked_send_maybe_sent
        and obs.blocked_send_cancel_packets == 0
        and obs.blocked_send_elapsed_s is not None
        and obs.bounds.peered_lower_s <= obs.blocked_send_elapsed_s <= obs.bounds.peered_upper_s
        and obs.blocked_send_waiter_persisted
        and obs.blocked_send_committed_rows == 1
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

    SETUP_FAILED and INCONCLUSIVE gates precede RED. A read that hangs past the safety bound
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
    if obs.blocked_read_new_connections != 0:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.CONNECTION_REUSE_NOT_PROVEN.value,
        )
    if not obs.read_timed_out_past_safety:
        if not obs.read_returned_error:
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
        f'P={obs.bounds.send_deadline_s:g}s, unpeered=('
        f'reused_warm_conn={obs.blocked_read_new_connections == 0},'
        f'cancel_peer2={obs.cancel_packets_routed_to_peer2},'
        f'persisted_locked={obs.lock_waiter_persisted_after_cancel},'
        f'hung={obs.read_timed_out_past_safety},elapsed={obs.elapsed_s}s,'
        f'kind={obs.read_error_kind.value},cause={obs.cause_class},sqlstate={obs.cause_sqlstate},'
        f'retryable={obs.error_retryable},followup_ok={obs.followup_send_ok},'
        f'followup_done={obs.followup_task_completed_ok},'
        f'followup_new_conns={obs.followup_new_connections},'
        f'worker_alive={obs.worker_alive_zero_restarts},drained={obs.all_committed_tasks_drained})'
    )

    unpeered_ok = (
        not obs.read_timed_out_past_safety
        and obs.cancel_packets_routed_to_peer2 >= 1
        and obs.lock_waiter_persisted_after_cancel
        and obs.read_returned_error
        and obs.error_retryable
        and obs.read_error_kind is L28ErrorKind.CONNECTION_ERROR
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
# L19: libfaketime DB clock forward jump past running_stale_threshold_ms
# --------------------------------------------------------------------------- #

# The jump is this much longer than the span after which the attempts of a lost worker end. With default bounds it must also
# stay below the 300 s by which a client may differ from the database clock, or the follow-up send is refused.
L19_CLOCK_JUMP_FAST_MARGIN_S: Final = 52
L19_CLOCK_JUMP_DEFAULT_MARGIN_S: Final = 10
L19_MIN_PROVEN_JUMP_MARGIN_S: Final = 5.0
L19_MAX_JUMP_WALL_S: Final = 5.0
L19_SCHEDULE_MIN_PRE_JUMP_RUNS: Final = 2
L19_SCHEDULE_MIN_POST_JUMP_SLOTS: Final = 2
L19_SCHED_DRAIN_BASE_S: Final = 30.0
L19_SCHED_DRAIN_PER_WAVE_S: Final = 3.0


def derive_l19_schedule_drain_timeout_s(
    pending_rows: int,
    *,
    worker_seats: int = WORKER_ISOLATED_COUNT,
) -> float:
    """Derive scheduled-task drain timeout from backlog row count and ISOLATED seat count. Pure."""
    if pending_rows < 0:
        raise ValueError(f'pending_rows must be >= 0, got {pending_rows}')
    if worker_seats < 1:
        raise ValueError(f'worker_seats must be >= 1, got {worker_seats}')
    waves = max(1, math.ceil(pending_rows / worker_seats))
    return round(L19_SCHED_DRAIN_BASE_S + waves * L19_SCHED_DRAIN_PER_WAVE_S, 3)


@dataclass(frozen=True, slots=True)
class L19ClockForwardBounds:
    """Profile-derived clock jump bounds for L19."""

    lost_attempt_end_span_s: float
    step_jump_s: int
    min_proven_jump_s: float
    max_jump_wall_s: float


def derive_l19_clock_forward_bounds(timing: ProfileTiming) -> L19ClockForwardBounds:
    """Derive L19 DB clock-jump bounds strictly from named constants. Pure."""
    lost_attempt_end_span_s = timing.lost_attempt_end_span_s
    jump_margin_s = (
        L19_CLOCK_JUMP_FAST_MARGIN_S
        if timing.name == 'fast'
        else L19_CLOCK_JUMP_DEFAULT_MARGIN_S
    )
    step_jump_s = int(round(lost_attempt_end_span_s)) + jump_margin_s
    min_proven_jump_s = round(lost_attempt_end_span_s + L19_MIN_PROVEN_JUMP_MARGIN_S, 3)

    return L19ClockForwardBounds(
        lost_attempt_end_span_s=lost_attempt_end_span_s,
        step_jump_s=step_jump_s,
        min_proven_jump_s=min_proven_jump_s,
        max_jump_wall_s=L19_MAX_JUMP_WALL_S,
    )


@dataclass(frozen=True, slots=True)
class L19ClockJumpProof:
    """Shared source-level proof that ``pg-faketime`` stepped forward without restarting."""

    faketime_pg_no_restart: bool
    pg_jump_observed_s: float | None
    jump_wall_elapsed_s: float | None
    step_count: int
    total_offset_s: int


def _is_l19_clock_jump_proven(
    jump: L19ClockJumpProof,
    bounds: L19ClockForwardBounds,
) -> bool:
    """Return True iff PostgreSQL's clock stepped >= ``min_proven_jump_s`` without restart. Pure."""
    if not jump.faketime_pg_no_restart or jump.step_count < 1:
        return False
    if jump.pg_jump_observed_s is None or jump.jump_wall_elapsed_s is None:
        return False
    net_jump_s = jump.pg_jump_observed_s - jump.jump_wall_elapsed_s
    return (
        net_jump_s >= bounds.min_proven_jump_s
        and jump.jump_wall_elapsed_s <= bounds.max_jump_wall_s
    )


@dataclass(frozen=True, slots=True)
class L19DbForwardObservation:
    """Observables for ``L19-db-forward`` (``L1/db-forward``)."""

    bounds: L19ClockForwardBounds
    jump: L19ClockJumpProof
    pre_worker_livez_ok: bool
    during_worker_livez_all_ok: bool
    during_worker_livez_samples: int
    post_worker_livez_ok: bool
    post_worker_readyz_ok: bool
    worker_alive_zero_restarts: bool
    reaper_alive_zero_restarts: bool
    followup_task_completed_exact: bool
    followup_started_on_jumped_clock: bool
    setup_failed: bool
    post_fault_error: str | None


def decide_l19_db_forward_verdict(obs: L19DbForwardObservation) -> Tier2VerdictDecision:
    """Decide ``L19-db-forward`` (``L1/db-forward``). Pure."""
    if obs.setup_failed:
        return Tier2VerdictDecision(Verdict.SETUP_FAILED, Tier2VerdictReason.SETUP_FAILED.value)
    if obs.post_fault_error is not None:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.POST_FAULT_HARNESS_ERROR.value,
        )
    if not obs.pre_worker_livez_ok:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.PRE_WORKLOAD_NOT_READY.value,
        )
    if not _is_l19_clock_jump_proven(obs.jump, obs.bounds):
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.CLOCK_JUMP_NOT_PROVEN.value,
        )
    if obs.during_worker_livez_samples < 1:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.POST_FAULT_HARNESS_ERROR.value,
        )

    proof = (
        f'pg_jump={obs.jump.pg_jump_observed_s}s(wall={obs.jump.jump_wall_elapsed_s}s,'
        f'offset=+{obs.jump.total_offset_s}s), '
        f'worker_alive={obs.worker_alive_zero_restarts}, '
        f'reaper_alive={obs.reaper_alive_zero_restarts}, '
        f'livez_samples={obs.during_worker_livez_samples}(all_ok={obs.during_worker_livez_all_ok}), '
        f'followup_ok={obs.followup_task_completed_exact}(jumped_clock={obs.followup_started_on_jumped_clock})'
    )

    product_ok = (
        obs.worker_alive_zero_restarts
        and obs.reaper_alive_zero_restarts
        and obs.during_worker_livez_all_ok
        and obs.post_worker_livez_ok
        and obs.post_worker_readyz_ok
        and obs.followup_task_completed_exact
        and obs.followup_started_on_jumped_clock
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
class L19ScheduleSlotObservation:
    """Observables for ``L19-schedule-slot`` (``SC3/clock``)."""

    bounds: L19ClockForwardBounds
    jump: L19ClockJumpProof
    pre_latest_runs: int
    pre_catchup_runs: int
    post_latest_runs: int
    post_catchup_runs: int
    post_jump_wait_timed_out: bool
    latest_last_run_epoch: float | None
    catchup_last_run_epoch: float | None
    latest_total_rows: int
    latest_duplicate_slots: int
    latest_duplicate_ids: int
    latest_mismatched_slot_ids: int
    latest_failed_or_aborted_rows: int
    latest_pending_or_active_rows: int
    latest_post_jump_slots: int
    latest_missed_gap_slots: int
    gap_window_measured: bool
    latest_last_run_advanced_past_jump: bool
    catchup_total_rows: int
    catchup_duplicate_slots: int
    catchup_duplicate_ids: int
    catchup_mismatched_slot_ids: int
    catchup_failed_or_aborted_rows: int
    catchup_pending_or_active_rows: int
    catchup_post_jump_slots: int
    catchup_last_run_advanced_past_jump: bool
    scheduler_alive_zero_restarts: bool
    setup_failed: bool
    post_fault_error: str | None


def decide_l19_schedule_slot_verdict(obs: L19ScheduleSlotObservation) -> Tier2VerdictDecision:
    """Decide ``L19-schedule-slot`` (``SC3/clock``). Pure.

    A scheduler that stops firing after the forward jump, fires duplicate slots/IDs, emits
    latest-only rows inside the skipped gap (``latest_missed_gap_slots > 0``), or leaves
    ``FAILED``/aborted scheduled tasks returns ``RED`` with run counts and ``last_run_at``
    epochs in ``fault_proof``. Rows still ``PENDING``/active after the derived drain bound
    with zero product defects yield ``INCONCLUSIVE`` (``schedule_drain_timed_out``). A jump
    bracket too loose to name a gap window (``gap_window_measured`` False) yields
    ``INCONCLUSIVE`` (``clock_jump_not_proven``).
    """
    if obs.setup_failed:
        return Tier2VerdictDecision(Verdict.SETUP_FAILED, Tier2VerdictReason.SETUP_FAILED.value)
    if obs.post_fault_error is not None:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.POST_FAULT_HARNESS_ERROR.value,
        )
    if (
        obs.pre_latest_runs < L19_SCHEDULE_MIN_PRE_JUMP_RUNS
        or obs.pre_catchup_runs < L19_SCHEDULE_MIN_PRE_JUMP_RUNS
    ):
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.SCHEDULE_PRECONDITION_NOT_MET.value,
        )
    if not _is_l19_clock_jump_proven(obs.jump, obs.bounds) or not obs.gap_window_measured:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.CLOCK_JUMP_NOT_PROVEN.value,
        )

    jumped_intervals = max(1, obs.jump.total_offset_s // L19_SCHEDULE_INTERVAL_S)
    proof = (
        f'pg_jump={obs.jump.pg_jump_observed_s}s(offset=+{obs.jump.total_offset_s}s,'
        f'gap_intervals={jumped_intervals},wait_timed_out={obs.post_jump_wait_timed_out}), '
        f'latest=(runs={obs.pre_latest_runs}->{obs.post_latest_runs},'
        f'last_run={obs.latest_last_run_epoch},rows={obs.latest_total_rows},'
        f'post={obs.latest_post_jump_slots},gap_slots={obs.latest_missed_gap_slots},'
        f'dups={obs.latest_duplicate_slots}/{obs.latest_duplicate_ids},'
        f'failed={obs.latest_failed_or_aborted_rows},pending={obs.latest_pending_or_active_rows}), '
        f'catchup=(runs={obs.pre_catchup_runs}->{obs.post_catchup_runs},'
        f'last_run={obs.catchup_last_run_epoch},rows={obs.catchup_total_rows},'
        f'post={obs.catchup_post_jump_slots},'
        f'dups={obs.catchup_duplicate_slots}/{obs.catchup_duplicate_ids},'
        f'failed={obs.catchup_failed_or_aborted_rows},pending={obs.catchup_pending_or_active_rows})'
    )

    latest_product_ok = (
        obs.post_latest_runs >= obs.pre_latest_runs + L19_SCHEDULE_MIN_POST_JUMP_SLOTS
        and obs.latest_total_rows >= obs.post_latest_runs
        and obs.latest_duplicate_slots == 0
        and obs.latest_duplicate_ids == 0
        and obs.latest_mismatched_slot_ids == 0
        and obs.latest_failed_or_aborted_rows == 0
        and obs.latest_post_jump_slots >= L19_SCHEDULE_MIN_POST_JUMP_SLOTS
        and obs.latest_missed_gap_slots == 0
        and obs.latest_last_run_advanced_past_jump
    )
    catchup_product_ok = (
        obs.post_catchup_runs >= obs.pre_catchup_runs + L19_SCHEDULE_MIN_POST_JUMP_SLOTS
        and obs.catchup_total_rows >= obs.post_catchup_runs
        and obs.catchup_duplicate_slots == 0
        and obs.catchup_duplicate_ids == 0
        and obs.catchup_mismatched_slot_ids == 0
        and obs.catchup_failed_or_aborted_rows == 0
        and obs.catchup_post_jump_slots >= L19_SCHEDULE_MIN_POST_JUMP_SLOTS
        and obs.catchup_last_run_advanced_past_jump
    )
    if not (latest_product_ok and catchup_product_ok and obs.scheduler_alive_zero_restarts):
        return Tier2VerdictDecision(
            Verdict.RED,
            Tier2VerdictReason.PRODUCT_DEFECT.value,
            fault_proof=proof,
        )
    if obs.latest_pending_or_active_rows > 0 or obs.catchup_pending_or_active_rows > 0:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.SCHEDULE_DRAIN_TIMED_OUT.value,
        )
    return Tier2VerdictDecision(
        Verdict.GREEN,
        Tier2VerdictReason.ALL_CHECKS_PASSED.value,
        fault_proof=proof,
    )


@dataclass(frozen=True, slots=True)
class L19RedesignedClaimLossObservation:
    """Observables for L19-claim-loss under the redesigned local monotonic liveness clock.

    A database wall-clock step must not kill live workers, release live claims or replace a
    running attempt. The row proves no false claim loss while four isolated bodies hold.
    """

    bounds: L19ClockForwardBounds
    jump: L19ClockJumpProof
    pre_tasks_running: bool
    pre_pids_distinct: bool
    recovery_metrics_scraped: bool
    recovery_claim_lease_expired_delta: int
    recovery_worker_declared_dead_delta: int
    recovery_dead_claim_released_delta: int
    all_attempts_open_one_attempt: bool
    all_children_running_same_pid: bool
    livez_all_ok: bool
    beat_count_advanced: bool
    post_attempts_one_for_all: bool
    post_tasks_completed_exact: bool
    post_external_attempt1_commits: int
    worker_alive_zero_restarts: bool
    reaper_alive_zero_restarts: bool
    setup_failed: bool
    post_fault_error: str | None


def decide_l19_redesigned_claim_loss_verdict(
    obs: L19RedesignedClaimLossObservation,
) -> Tier2VerdictDecision:
    """Decide ``L19-claim-loss`` on the redesigned monotonic liveness promise. Pure."""
    if obs.setup_failed:
        return Tier2VerdictDecision(Verdict.SETUP_FAILED, Tier2VerdictReason.SETUP_FAILED.value)
    if obs.post_fault_error is not None:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.POST_FAULT_HARNESS_ERROR.value,
        )
    if not obs.pre_tasks_running or not obs.pre_pids_distinct:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.PRE_WORKLOAD_NOT_READY.value,
        )
    if not _is_l19_clock_jump_proven(obs.jump, obs.bounds):
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.CLOCK_JUMP_NOT_PROVEN.value,
        )
    if not obs.recovery_metrics_scraped:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.METRICS_SCRAPE_FAILED.value,
        )
    proof = (
        f'pg_jump={obs.jump.pg_jump_observed_s}s(wall={obs.jump.jump_wall_elapsed_s}s,'
        f'steps={obs.jump.step_count},offset=+{obs.jump.total_offset_s}s,'
        f'lost_attempt_end_span={obs.bounds.lost_attempt_end_span_s:g}s), '
        f'recovery_delta=(lease_expired={obs.recovery_claim_lease_expired_delta},'
        f'worker_declared_dead={obs.recovery_worker_declared_dead_delta},'
        f'dead_claim_released={obs.recovery_dead_claim_released_delta}), '
        f'open_one_attempt={obs.all_attempts_open_one_attempt}, '
        f'same_pids={obs.all_children_running_same_pid}, livez_all_ok={obs.livez_all_ok}, '
        f'beats_advanced={obs.beat_count_advanced}, '
        f'completed_attempt1={obs.post_attempts_one_for_all}/{obs.post_tasks_completed_exact}, '
        f'fenced_attempt1={obs.post_external_attempt1_commits}, '
        f'worker_alive={obs.worker_alive_zero_restarts}, '
        f'reaper_alive={obs.reaper_alive_zero_restarts}'
    )
    product_ok = (
        obs.recovery_claim_lease_expired_delta == 0
        and obs.recovery_worker_declared_dead_delta == 0
        and obs.recovery_dead_claim_released_delta == 0
        and obs.all_attempts_open_one_attempt
        and obs.all_children_running_same_pid
        and obs.livez_all_ok
        and obs.beat_count_advanced
        and obs.post_attempts_one_for_all
        and obs.post_tasks_completed_exact
        and obs.post_external_attempt1_commits == 4
        and obs.worker_alive_zero_restarts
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
class L13Observation:
    """Observables for L13 (``db.disk-full`` / ``pg_wal`` tmpfs full under load)."""

    wal_tmpfs_full_proven: bool
    wal_free_kb_before_fault: int
    send_deploy_disk_full: bool
    send_error_code: str | None
    send_outcome_accepted: bool
    repeat_resolved_exact_once: bool
    repeat_run_count_delta: int
    worker_self_stopped: bool
    worker_exit_code: int | None
    reaper_self_stopped: bool
    reaper_exit_code: int | None
    space_restored: bool
    postgres_recovered: bool
    committed_before_count: int
    committed_after_exact_count: int
    followup_completed_exact: bool
    setup_failed: bool
    post_fault_error: str | None


def decide_l13_disk_full_verdict(obs: L13Observation) -> Tier2VerdictDecision:
    """Decide L13: workers self-stop cleanly, sends return DeployError(DATABASE_SERVER_DISK_FULL), no committed state lost."""
    if obs.setup_failed:
        return Tier2VerdictDecision(Verdict.SETUP_FAILED, Tier2VerdictReason.SETUP_FAILED.value)
    if obs.post_fault_error is not None:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.POST_FAULT_HARNESS_ERROR.value,
        )
    if not obs.wal_tmpfs_full_proven:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.PRE_WORKLOAD_NOT_READY.value,
        )
    proof = (
        f'wal_free_kb={obs.wal_free_kb_before_fault}, '
        f'send_code={obs.send_error_code}(disk_full={obs.send_deploy_disk_full},'
        f'accepted={obs.send_outcome_accepted}), '
        f'repeat_exact_once={obs.repeat_resolved_exact_once}(run_delta={obs.repeat_run_count_delta}), '
        f'worker_stopped={obs.worker_self_stopped}(exit={obs.worker_exit_code}), '
        f'reaper_stopped={obs.reaper_self_stopped}(exit={obs.reaper_exit_code}), '
        f'space_restored={obs.space_restored}, pg_recovered={obs.postgres_recovered}, '
        f'committed_exact={obs.committed_after_exact_count}/{obs.committed_before_count}, '
        f'followup_exact={obs.followup_completed_exact}'
    )
    documented_exit = obs.worker_exit_code is not None and obs.worker_exit_code in range(0, 6)
    reaper_exit_ok = obs.reaper_exit_code is not None and obs.reaper_exit_code in range(0, 6)
    product_ok = (
        obs.wal_free_kb_before_fault <= 1024 * 1024 * 1024
        and obs.send_outcome_accepted
        and obs.repeat_resolved_exact_once
        and obs.repeat_run_count_delta == 1
        and obs.worker_self_stopped
        and documented_exit
        and obs.reaper_self_stopped
        and reaper_exit_ok
        and obs.space_restored
        and obs.postgres_recovered
        and obs.committed_before_count > 0
        and obs.committed_after_exact_count == obs.committed_before_count
        and obs.followup_completed_exact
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
class L13DataDiskObservation:
    """Observables for the L13 data-directory tmpfs sub-row."""

    data_tmpfs_full_proven: bool
    data_free_kb_before_fault: int
    send_deploy_disk_full: bool
    send_error_code: str | None
    task_runs_unchanged: bool
    setup_failed: bool
    post_fault_error: str | None


def decide_l13_data_disk_verdict(obs: L13DataDiskObservation) -> Tier2VerdictDecision:
    """Decide L13 data-disk sub-row: a full data tmpfs returns NotSent(DeployError(DATABASE_SERVER_DISK_FULL))."""
    if obs.setup_failed:
        return Tier2VerdictDecision(Verdict.SETUP_FAILED, Tier2VerdictReason.SETUP_FAILED.value)
    if obs.post_fault_error is not None:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.POST_FAULT_HARNESS_ERROR.value,
        )
    if not obs.data_tmpfs_full_proven:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.PRE_WORKLOAD_NOT_READY.value,
        )
    proof = (
        f'data_free_kb={obs.data_free_kb_before_fault}, '
        f'send_code={obs.send_error_code}(disk_full={obs.send_deploy_disk_full}), '
        f'task_runs_unchanged={obs.task_runs_unchanged}'
    )
    product_ok = (
        obs.data_free_kb_before_fault <= 4096
        and obs.send_deploy_disk_full
        and obs.send_error_code == 'DeployError:DATABASE_SERVER_DISK_FULL'
        and obs.task_runs_unchanged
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
class L42Observation:
    """Observables for L42 (``C6/db-backward``)."""

    pg_jump_backward_s: float | None
    jump_wall_elapsed_s: float | None
    pg_no_restart: bool
    pre_claim_generations: tuple[int, ...]
    post_claim_generations: tuple[int, ...]
    post_claim_time_precedes_pre_claim_time: bool
    gated_claim_generation_before: int | None
    gated_claim_generation_after: int | None
    gated_completed_attempt1_exact: bool
    livez_all_ok: bool
    beat_count_advanced: bool
    recovery_deltas_zero: bool
    worker_alive_zero_restarts: bool
    reaper_alive_zero_restarts: bool
    scheduler_alive_zero_restarts: bool
    latest_duplicate_slots: int
    latest_duplicate_ids: int
    latest_mismatched_slot_ids: int
    latest_failed_or_aborted_rows: int
    latest_pending_or_active_rows: int
    latest_post_jump_slots: int
    catchup_duplicate_slots: int
    catchup_duplicate_ids: int
    catchup_mismatched_slot_ids: int
    catchup_failed_or_aborted_rows: int
    catchup_pending_or_active_rows: int
    catchup_post_jump_slots: int
    post_tasks_completed_exact: bool
    setup_failed: bool
    post_fault_error: str | None


def decide_l42_db_backward_verdict(obs: L42Observation) -> Tier2VerdictDecision:
    """Decide L42: monotonic claim generations, no schedule slot double-fire, liveness unaffected."""
    if obs.setup_failed:
        return Tier2VerdictDecision(Verdict.SETUP_FAILED, Tier2VerdictReason.SETUP_FAILED.value)
    if obs.post_fault_error is not None:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.POST_FAULT_HARNESS_ERROR.value,
        )
    if (
        obs.pg_jump_backward_s is None
        or obs.jump_wall_elapsed_s is None
        or obs.pg_jump_backward_s < L19_MIN_PROVEN_JUMP_MARGIN_S
        or obs.jump_wall_elapsed_s > L19_MAX_JUMP_WALL_S
        or not obs.pg_no_restart
    ):
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.CLOCK_JUMP_NOT_PROVEN.value,
        )
    pre = obs.pre_claim_generations
    post = obs.post_claim_generations
    gens_distinct = len(set(pre)) == len(pre) and len(set(post)) == len(post)
    gens_ordered = bool(pre) and bool(post) and max(pre) < min(post)
    if not (gens_distinct and gens_ordered and obs.post_claim_time_precedes_pre_claim_time):
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.PRE_WORKLOAD_NOT_READY.value,
        )
    proof = (
        f'pg_jump_backward={obs.pg_jump_backward_s}s(wall={obs.jump_wall_elapsed_s}s), '
        f'claim_generations pre={pre} post={post} ordered={gens_ordered}, '
        f'post_claim_before_pre={obs.post_claim_time_precedes_pre_claim_time}, '
        f'gated_gen={obs.gated_claim_generation_before}->{obs.gated_claim_generation_after} '
        f'gated_exact={obs.gated_completed_attempt1_exact}, '
        f'livez_all_ok={obs.livez_all_ok}, beats_advanced={obs.beat_count_advanced}, '
        f'recovery_zero={obs.recovery_deltas_zero}, '
        f'worker_alive={obs.worker_alive_zero_restarts}, '
        f'reaper_alive={obs.reaper_alive_zero_restarts}, '
        f'scheduler_alive={obs.scheduler_alive_zero_restarts}, '
        f'latest(dups={obs.latest_duplicate_slots}/{obs.latest_duplicate_ids},'
        f'mismatch={obs.latest_mismatched_slot_ids},failed={obs.latest_failed_or_aborted_rows},'
        f'pending={obs.latest_pending_or_active_rows},post={obs.latest_post_jump_slots}), '
        f'catchup(dups={obs.catchup_duplicate_slots}/{obs.catchup_duplicate_ids},'
        f'mismatch={obs.catchup_mismatched_slot_ids},failed={obs.catchup_failed_or_aborted_rows},'
        f'pending={obs.catchup_pending_or_active_rows},post={obs.catchup_post_jump_slots})'
    )
    product_ok = (
        gens_distinct
        and gens_ordered
        and obs.post_claim_time_precedes_pre_claim_time
        and obs.gated_claim_generation_before is not None
        and obs.gated_claim_generation_after is not None
        and obs.gated_claim_generation_after == obs.gated_claim_generation_before
        and obs.gated_claim_generation_before > max(pre)
        and obs.gated_completed_attempt1_exact
        and obs.livez_all_ok
        and obs.beat_count_advanced
        and obs.recovery_deltas_zero
        and obs.worker_alive_zero_restarts
        and obs.reaper_alive_zero_restarts
        and obs.scheduler_alive_zero_restarts
        and obs.latest_duplicate_slots == 0
        and obs.latest_duplicate_ids == 0
        and obs.latest_mismatched_slot_ids == 0
        and obs.latest_failed_or_aborted_rows == 0
        and obs.latest_pending_or_active_rows == 0
        and obs.latest_post_jump_slots >= 2
        and obs.catchup_duplicate_slots == 0
        and obs.catchup_duplicate_ids == 0
        and obs.catchup_mismatched_slot_ids == 0
        and obs.catchup_failed_or_aborted_rows == 0
        and obs.catchup_pending_or_active_rows == 0
        and obs.catchup_post_jump_slots >= 2
        and obs.post_tasks_completed_exact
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
class L12Observation:
    """Observables for L12 (``H11/partition-lapse``)."""

    create_revoked_role_worker: bool
    ranges_ahead_before: int | None
    health_alarm_before_lapse: bool
    alarm_detail: str
    work_before_lapse_completed_exact: bool
    ranges_ahead_after: int | None
    send_refused_id_range_not_open: bool
    send_error_code: str | None
    committed_tasks_before: int
    committed_tasks_after_exact: int
    task_run_count_unchanged: bool
    worker_alive_zero_restarts: bool
    pg_no_restart: bool
    setup_failed: bool
    post_fault_error: str | None


def decide_l12_partition_lapse_verdict(obs: L12Observation) -> Tier2VerdictDecision:
    """Decide L12: alarm before lapse, writers return TransientError(ID_RANGE_NOT_OPEN) cleanly."""
    if obs.setup_failed:
        return Tier2VerdictDecision(Verdict.SETUP_FAILED, Tier2VerdictReason.SETUP_FAILED.value)
    if obs.post_fault_error is not None:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.POST_FAULT_HARNESS_ERROR.value,
        )
    proof = (
        f'role_worker={obs.create_revoked_role_worker}, '
        f'ranges_ahead={obs.ranges_ahead_before}->{obs.ranges_ahead_after}, '
        f'alarm_before_lapse={obs.health_alarm_before_lapse}({obs.alarm_detail}), '
        f'work_before_lapse={obs.work_before_lapse_completed_exact}, '
        f'send_code={obs.send_error_code}(id_range_not_open={obs.send_refused_id_range_not_open}), '
        f'committed_exact={obs.committed_tasks_after_exact}/{obs.committed_tasks_before}, '
        f'task_rows_unchanged={obs.task_run_count_unchanged}, '
        f'worker_alive={obs.worker_alive_zero_restarts}, pg_no_restart={obs.pg_no_restart}'
    )
    product_ok = (
        obs.create_revoked_role_worker
        and obs.ranges_ahead_before is not None
        and obs.ranges_ahead_before < 2
        and obs.health_alarm_before_lapse
        and obs.work_before_lapse_completed_exact
        and obs.ranges_ahead_after == 0
        and obs.send_refused_id_range_not_open
        and obs.send_error_code == 'ID_RANGE_NOT_OPEN'
        and obs.committed_tasks_before > 0
        and obs.committed_tasks_after_exact == obs.committed_tasks_before
        and obs.task_run_count_unchanged
        and obs.worker_alive_zero_restarts
        and obs.pg_no_restart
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
class L8Observation:
    """Observables for L8 (``P14/worker-skew``)."""

    worker_skews_s: tuple[int, ...]
    workers_alive: bool
    beats_advanced: bool
    leases_held_attempt1_exact: bool
    retries_attempt2_delay_s: float | None
    retries_due_delay_s: float | None
    retries_within_db_bound: bool
    retries_completed_exact: bool
    schedules_fired_on_db_clock: bool
    schedule_duplicate_slots: int
    schedule_duplicate_ids: int
    schedule_mismatched_ids: int
    schedule_failed_or_pending: int
    producer_plus_600_kind: str
    producer_plus_600_code: str
    producer_minus_600_kind: str
    producer_minus_600_code: str
    producer_over_bound_no_write: bool
    producer_plus_60_exact: bool
    producer_minus_60_exact: bool
    key_window_db_clock_ok: bool
    relative_deadline_delta_s: float | None
    absolute_deadline_delta_s: float | None
    producer_deadline_skew_s: int
    relative_deadline_unaffected: bool
    absolute_deadline_drift_matches_skew: bool
    setup_failed: bool
    post_fault_error: str | None


def decide_l8_clock_skew_verdict(obs: L8Observation) -> Tier2VerdictDecision:
    """Decide L8: DB-clock leases, retries, schedules and key windows; producer clock skew only drifts absolute deadlines."""
    if obs.setup_failed:
        return Tier2VerdictDecision(Verdict.SETUP_FAILED, Tier2VerdictReason.SETUP_FAILED.value)
    if obs.post_fault_error is not None:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.POST_FAULT_HARNESS_ERROR.value,
        )
    plus_rejected = obs.producer_plus_600_kind == 'NotSent' and obs.producer_plus_600_code == 'CLIENT_CLOCK_SKEW_TOO_LARGE'
    minus_rejected = obs.producer_minus_600_kind == 'NotSent' and obs.producer_minus_600_code == 'CLIENT_CLOCK_SKEW_TOO_LARGE'
    proof = (
        f'worker_skews={obs.worker_skews_s}, workers_alive={obs.workers_alive}, '
        f'beats_advanced={obs.beats_advanced}, leases_held_attempt1={obs.leases_held_attempt1_exact}, '
        f'retry_delay={obs.retries_attempt2_delay_s}s(due={obs.retries_due_delay_s}s,db_bound={obs.retries_within_db_bound},'
        f'exact={obs.retries_completed_exact}), '
        f'schedules_db_clock={obs.schedules_fired_on_db_clock}'
        f'(dups={obs.schedule_duplicate_slots}/{obs.schedule_duplicate_ids},'
        f'mismatch={obs.schedule_mismatched_ids},failed_pending={obs.schedule_failed_or_pending}), '
        f'producer_plus600={obs.producer_plus_600_kind}:{obs.producer_plus_600_code}(rejected={plus_rejected}), '
        f'producer_minus600={obs.producer_minus_600_kind}:{obs.producer_minus_600_code}(rejected={minus_rejected}), '
        f'producer_over_bound_no_write={obs.producer_over_bound_no_write}, '
        f'producer_plus60_exact={obs.producer_plus_60_exact}, '
        f'producer_minus60_exact={obs.producer_minus_60_exact}, '
        f'key_window_db_clock={obs.key_window_db_clock_ok}, '
        f'relative_deadline_delta={obs.relative_deadline_delta_s}s, '
        f'absolute_deadline_delta={obs.absolute_deadline_delta_s}s '
        f'(producer_skew={obs.producer_deadline_skew_s}s, drift_matches={obs.absolute_deadline_drift_matches_skew})'
    )
    product_ok = (
        obs.workers_alive
        and obs.beats_advanced
        and obs.leases_held_attempt1_exact
        and obs.retries_within_db_bound
        and obs.retries_completed_exact
        and obs.schedules_fired_on_db_clock
        and obs.schedule_duplicate_slots == 0
        and obs.schedule_duplicate_ids == 0
        and obs.schedule_mismatched_ids == 0
        and obs.schedule_failed_or_pending == 0
        and plus_rejected
        and minus_rejected
        and obs.producer_over_bound_no_write
        and obs.producer_plus_60_exact
        and obs.producer_minus_60_exact
        and obs.key_window_db_clock_ok
        and obs.relative_deadline_unaffected
        and obs.absolute_deadline_drift_matches_skew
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
class L46Observation:
    """Observables for L46 (asynchronous standby failover negative control)."""

    async_replication_ready: bool
    baseline_replicated: bool
    baseline_echo_preserved: bool
    baseline_keyed_replay_preserved: bool
    baseline_workflow_preserved: bool
    baseline_cancel_preserved: bool
    baseline_feed_events: int
    standby_feed_events_before_replay: int
    replication_cut: bool
    lost_plain_send_absent: bool
    lost_keyed_send_absent: bool
    lost_keyed_send_repeat_new_run: bool
    lost_workflow_start_absent: bool
    lost_workflow_start_repeat_new_run: bool
    lost_cancel_commit_lost: bool
    lost_cancel_applied_after_failover: bool
    lost_lease_renewal_kept_post_cut: bool
    lost_lease_renewal_reverted: bool
    lost_claim_task_pending_on_standby: bool
    lost_claim_body_runs: int
    lost_end_running_on_standby: bool
    lost_end_recovered_worker_crashed: bool
    lost_progress_workflow_replayed_completed: bool
    followup_completed_exact: bool
    setup_failed: bool
    post_fault_error: str | None


def decide_l46_async_failover_verdict(obs: L46Observation) -> Tier2VerdictDecision:
    """Decide L46: lost async commits and effects match the async-failover table; replicated baseline survives."""
    if obs.setup_failed:
        return Tier2VerdictDecision(Verdict.SETUP_FAILED, Tier2VerdictReason.SETUP_FAILED.value)
    if obs.post_fault_error is not None:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.POST_FAULT_HARNESS_ERROR.value,
        )
    proof = (
        f'async_ready={obs.async_replication_ready}, baseline_replicated={obs.baseline_replicated}, '
        f'survived=echo:{obs.baseline_echo_preserved}/keyed:{obs.baseline_keyed_replay_preserved}/'
        f'workflow:{obs.baseline_workflow_preserved}/cancel:{obs.baseline_cancel_preserved}, '
        f'feed={obs.standby_feed_events_before_replay}/{obs.baseline_feed_events}, '
        f'cut={obs.replication_cut}, lost=send:{obs.lost_plain_send_absent}/'
        f'keyed:{obs.lost_keyed_send_absent}/wf:{obs.lost_workflow_start_absent}, '
        f'repeat_new=keyed:{obs.lost_keyed_send_repeat_new_run}/wf:{obs.lost_workflow_start_repeat_new_run}, '
        f'cancel_lost={obs.lost_cancel_commit_lost}(applied_after={obs.lost_cancel_applied_after_failover}), '
        f'lease_renewal_lost={obs.lost_lease_renewal_kept_post_cut}/'
        f'{obs.lost_lease_renewal_reverted}, '
        f'lost_claim_pending={obs.lost_claim_task_pending_on_standby}'
        f'(body_runs={obs.lost_claim_body_runs}), '
        f'lost_end_running={obs.lost_end_running_on_standby}'
        f'(recovered_worker_crashed={obs.lost_end_recovered_worker_crashed}), '
        f'progress_replayed={obs.lost_progress_workflow_replayed_completed}, '
        f'followup={obs.followup_completed_exact}'
    )
    product_ok = (
        obs.async_replication_ready
        and obs.baseline_replicated
        and obs.baseline_echo_preserved
        and obs.baseline_keyed_replay_preserved
        and obs.baseline_workflow_preserved
        and obs.baseline_cancel_preserved
        and obs.baseline_feed_events > 0
        and obs.standby_feed_events_before_replay == obs.baseline_feed_events
        and obs.replication_cut
        and obs.lost_plain_send_absent
        and obs.lost_keyed_send_absent
        and obs.lost_keyed_send_repeat_new_run
        and obs.lost_workflow_start_absent
        and obs.lost_workflow_start_repeat_new_run
        and obs.lost_cancel_commit_lost
        and obs.lost_cancel_applied_after_failover
        and obs.lost_lease_renewal_kept_post_cut
        and obs.lost_lease_renewal_reverted
        and obs.lost_claim_task_pending_on_standby
        and obs.lost_claim_body_runs == 2
        and obs.lost_end_running_on_standby
        and obs.lost_end_recovered_worker_crashed
        and obs.lost_progress_workflow_replayed_completed
        and obs.followup_completed_exact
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
class L43Observation:
    """Observables for L43 (standby clock offset + synchronous failover)."""

    standby_offset_s: float | None
    expected_offset_s: int
    standby_offset_exceeds_stale: bool
    pre_sync_ready: bool
    failover_promoted: bool
    pre_echo_preserved: bool
    pre_schedules_fired: bool
    gated_task_count: int
    gated_running_before: bool
    gated_still_open_after_promote: bool
    leases_held: bool
    recovery_deltas_zero: bool
    worker_alive_zero_restarts: bool
    reaper_alive_zero_restarts: bool
    scheduler_alive_zero_restarts: bool
    worker_beat_advanced: bool
    reaper_beat_advanced: bool
    post_latest_slots: int
    post_catchup_slots: int
    duplicate_slots: int
    duplicate_ids: int
    mismatched_ids: int
    schedule_failed_or_pending: int
    gated_completed_attempt1_exact: bool
    followup_completed_exact: bool
    setup_failed: bool
    post_fault_error: str | None


def decide_l43_standby_clock_failover_verdict(obs: L43Observation) -> Tier2VerdictDecision:
    """Decide L43: offset standby failover has no early stale recovery, no double schedule fire, leases hold."""
    if obs.setup_failed:
        return Tier2VerdictDecision(Verdict.SETUP_FAILED, Tier2VerdictReason.SETUP_FAILED.value)
    if obs.post_fault_error is not None:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.POST_FAULT_HARNESS_ERROR.value,
        )
    proof = (
        f'standby_offset={obs.standby_offset_s}s(expected={obs.expected_offset_s}s,'
        f'exceeds_stale={obs.standby_offset_exceeds_stale}), '
        f'pre_sync_ready={obs.pre_sync_ready}, failover_promoted={obs.failover_promoted}, '
        f'pre_echo_preserved={obs.pre_echo_preserved}, pre_schedules={obs.pre_schedules_fired}, '
        f'gated_running_before={obs.gated_running_before}({obs.gated_task_count}), '
        f'still_open_after_promote={obs.gated_still_open_after_promote}, '
        f'leases_held={obs.leases_held}, recovery_zero={obs.recovery_deltas_zero}, '
        f'worker_alive={obs.worker_alive_zero_restarts}, reaper_alive={obs.reaper_alive_zero_restarts}, '
        f'scheduler_alive={obs.scheduler_alive_zero_restarts}, '
        f'beats_advanced=worker:{obs.worker_beat_advanced}/reaper:{obs.reaper_beat_advanced}, '
        f'post_schedule_slots=latest:{obs.post_latest_slots}/catchup:{obs.post_catchup_slots}, '
        f'schedule_audit=dups:{obs.duplicate_slots}/{obs.duplicate_ids},'
        f'mismatch:{obs.mismatched_ids},failed_pending:{obs.schedule_failed_or_pending}, '
        f'gated_completed_attempt1={obs.gated_completed_attempt1_exact}, '
        f'followup_exact={obs.followup_completed_exact}'
    )
    product_ok = (
        obs.standby_offset_s is not None
        and abs(obs.standby_offset_s - obs.expected_offset_s) <= 5.0
        and obs.standby_offset_exceeds_stale
        and obs.pre_sync_ready
        and obs.failover_promoted
        and obs.pre_echo_preserved
        and obs.pre_schedules_fired
        and obs.gated_task_count > 0
        and obs.gated_running_before
        and obs.gated_still_open_after_promote
        and obs.leases_held
        and obs.recovery_deltas_zero
        and obs.worker_alive_zero_restarts
        and obs.reaper_alive_zero_restarts
        and obs.scheduler_alive_zero_restarts
        and obs.worker_beat_advanced
        and obs.reaper_beat_advanced
        and obs.post_latest_slots >= 2
        and obs.post_catchup_slots >= 2
        and obs.duplicate_slots == 0
        and obs.duplicate_ids == 0
        and obs.mismatched_ids == 0
        and obs.schedule_failed_or_pending == 0
        and obs.gated_completed_attempt1_exact
        and obs.followup_completed_exact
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
class L41Observation:
    """Observables for L41 (PgBouncer restart under load with split session URL)."""

    split_session_url_configured: bool
    session_listener_connected: bool
    pgbouncer_transaction_mode: bool
    pgbouncer_clients_before: int
    load_task_count: int
    load_tasks_running_before: bool
    pgbouncer_stopped_during_fault: bool
    tasks_still_open_during_outage: bool
    downtime_s: float | None
    below_tself: bool
    pgbouncer_restarted: bool
    load_tasks_completed_exact: int
    worker_alive_zero_restarts: bool
    worker_beats_advanced: bool
    pgbouncer_clients_after: int
    followup_completed_exact: bool
    setup_failed: bool
    post_fault_error: str | None


def decide_l41_pgbouncer_restart_verdict(obs: L41Observation) -> Tier2VerdictDecision:
    """Decide L41: PgBouncer restart under load keeps all ends, reconnects and resumes."""
    if obs.setup_failed:
        return Tier2VerdictDecision(Verdict.SETUP_FAILED, Tier2VerdictReason.SETUP_FAILED.value)
    if obs.post_fault_error is not None:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.POST_FAULT_HARNESS_ERROR.value,
        )
    proof = (
        f'split_session_url={obs.split_session_url_configured}, '
        f'session_listener={obs.session_listener_connected}, '
        f'pgbouncer_transaction={obs.pgbouncer_transaction_mode}, '
        f'clients_before={obs.pgbouncer_clients_before}, '
        f'load_running_before={obs.load_tasks_running_before}({obs.load_task_count}), '
        f'stopped={obs.pgbouncer_stopped_during_fault}, '
        f'open_during_outage={obs.tasks_still_open_during_outage}, '
        f'downtime={obs.downtime_s}s(below_T_self={obs.below_tself}), '
        f'pgbouncer_restarted={obs.pgbouncer_restarted}, '
        f'completed_exact={obs.load_tasks_completed_exact}/{obs.load_task_count}, '
        f'worker_alive={obs.worker_alive_zero_restarts}, '
        f'beats_advanced={obs.worker_beats_advanced}, '
        f'clients_after={obs.pgbouncer_clients_after}, '
        f'followup_exact={obs.followup_completed_exact}'
    )
    product_ok = (
        obs.split_session_url_configured
        and obs.session_listener_connected
        and obs.pgbouncer_transaction_mode
        and obs.pgbouncer_clients_before > 0
        and obs.load_task_count > 0
        and obs.load_tasks_running_before
        and obs.pgbouncer_stopped_during_fault
        and obs.tasks_still_open_during_outage
        and obs.downtime_s is not None
        and obs.below_tself
        and obs.pgbouncer_restarted
        and obs.load_tasks_completed_exact == obs.load_task_count
        and obs.worker_alive_zero_restarts
        and obs.worker_beats_advanced
        and obs.pgbouncer_clients_after > 0
        and obs.followup_completed_exact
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
    """Classify an L26 probe send error using typed ``perennial`` core causes. Pure.

    Separates refusal after cancel (``CoreServerError`` with SQLSTATE ``57014``) from
    ``OutcomeUnknown`` / no-reply / connect timeout (``CoreConnectionError``) without
    reading error text or falling back to ``getattr``.
    """
    from perennial import CoreConnectionError, CoreServerError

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


def classify_l26_send_outcome(outcome: object) -> L26SendErrorClassification:
    """Classify the outcome of a send or a read for L26 without parsing error text. Pure."""
    from perennial import LostReply, MaybeSent, NotRead, NotSent, RetryCondition, TransientError

    if isinstance(outcome, (NotRead, NotSent)):
        reason = outcome.reason
        if isinstance(reason, TransientError):
            retryable = reason.retry is RetryCondition.LATER
            code_name = reason.code.name
            if code_name == 'DATABASE_STATEMENT_TIMED_OUT':
                return L26SendErrorClassification(
                    kind=L26FrozenStmtOutcomeKind.REFUSED_AFTER_CANCEL,
                    retryable=retryable,
                    cause_class=type(reason).__name__,
                    cause_sqlstate='57014',
                )
            if code_name in (
                'DATABASE_UNREACHABLE',
                'DATABASE_CONNECTION_LOST',
                'DATABASE_CONNECTION_CLOSED',
                'DATABASE_CONNECTION_DISCARDED',
                'DATABASE_CONNECTION_EXCEPTION',
                'DATABASE_POOL_WAIT_TIMED_OUT',
                'DATABASE_STATEMENT_COMPLETION_UNKNOWN',
            ):
                return L26SendErrorClassification(
                    kind=L26FrozenStmtOutcomeKind.OUTCOME_UNKNOWN,
                    retryable=retryable,
                    cause_class=f'{type(reason).__name__}({code_name})',
                )
            return L26SendErrorClassification(
                kind=L26FrozenStmtOutcomeKind.OTHER_SERVER_ERROR,
                retryable=retryable,
                cause_class=f'{type(reason).__name__}({code_name})',
            )
        return L26SendErrorClassification(
            kind=L26FrozenStmtOutcomeKind.OTHER_SEND_ERROR,
            retryable=False,
            cause_class=type(reason).__name__,
        )

    if isinstance(outcome, MaybeSent):
        reason = outcome.reason
        if isinstance(reason, LostReply):
            return L26SendErrorClassification(
                kind=L26FrozenStmtOutcomeKind.OUTCOME_UNKNOWN,
                retryable=True,
                cause_class=f'{type(reason).__name__}({reason.retry.name})',
            )
        return L26SendErrorClassification(
            kind=L26FrozenStmtOutcomeKind.OTHER_ENQUEUE_ERROR,
            retryable=False,
            cause_class=type(reason).__name__,
        )

    return L26SendErrorClassification(
        kind=L26FrozenStmtOutcomeKind.OTHER_SEND_ERROR,
        retryable=False,
        cause_class=type(outcome).__name__,
    )


@dataclass(frozen=True, slots=True)
class L26FrozenPrimaryBounds:
    """Profile-derived bounds for L26 (frozen old primary with live TCP sockets)."""

    probe_pool_timeout_s: int
    stmt_min_elapsed_s: float
    stmt_max_elapsed_s: float
    first_send_max_elapsed_s: float
    second_send_min_elapsed_s: float
    second_send_max_elapsed_s: float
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

    A send ends at ``L26_PROBE_STATEMENT_BOUND_S`` (30 s, the time of one unit of work for a
    caller): the core sends no cancel for a statement that can write. A read ends at the same time
    plus the cancel request and its grace (``stmt_max_elapsed_s``).

    ``probe_pool_timeout_s`` bounds only the wait for a connection. The second send waits for the
    place of the first one that long, and the call after the read opens a connection that long. It follows ``timing.runner_heartbeat_interval_ms // 1000`` clamped to
    ``[L26_PROBE_TIMEOUT_MIN_S, L26_PROBE_TIMEOUT_CAP_S]`` (1 s on ``fast``, 5 s on
    ``default-bounds``). The producer proxy moves to the new primary after both probes.

    Held-end sample window, measured from the pause on the runner's monotonic clock:
    - ``held_ends_due_after_gates_s`` = ``FINALIZING_MARKER_END`` (20 s: the longest finalizing
      marker written through the core, ``FINALIZING_MARKER_BOUND`` plus the cancel request and
      its grace, ``core/store/src/broker/child_writes.rs``) + ``L26_HELD_END_REPORT_SLACK_S``. A
      ``SHARED_ASYNC`` body released by its gate writes the marker on the frozen primary; the
      seat stops waiting for it at ``FINALIZING_MARKER_TIMEOUT_S`` (10 s, within the core
      bound), the run reports its end, and the parent's read of the end reserves it in the
      held ends. The gauge
      ``perennial_finalize_held_ends`` is set in the same critical section as the reservation and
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
    stmt_min_elapsed_s = round(L26_PROBE_STATEMENT_BOUND_S - L26_STMT_LOWER_SLACK_S, 3)
    stmt_max_elapsed_s = round(
        L26_PROBE_STATEMENT_BOUND_S + L26_CANCELLED_WRITE_END_S + L26_STMT_UPPER_SLACK_S,
        3,
    )
    second_send_min_elapsed_s = round(probe_pool_timeout_s - L26_STMT_LOWER_SLACK_S, 3)
    second_send_max_elapsed_s = round(
        probe_pool_timeout_s + L26_CANCEL_GRACE_S - L26_SECOND_SEND_GRACE_MARGIN_S,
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
        first_send_max_elapsed_s=round(L26_PROBE_STATEMENT_BOUND_S + L26_STMT_UPPER_SLACK_S, 3),
        second_send_min_elapsed_s=second_send_min_elapsed_s,
        second_send_max_elapsed_s=second_send_max_elapsed_s,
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

    sample: HeldEndsSample
    expected: int
    due_s: float


@dataclass(frozen=True, slots=True)
class L26HeldEndsHeldThroughPause:
    """Every sample from the due time to the repoint read at least the expected held ends."""

    first: HeldEndsSample
    last: HeldEndsSample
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
    samples: Sequence[HeldEndsSample],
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
                f'below_expected({describe_held_end_sample(evidence.sample)}'
                f'<{evidence.expected},due={evidence.due_s:g}s)'
            )
        case L26HeldEndsHeldThroughPause():
            return (
                f'held_through_pause(first={describe_held_end_sample(evidence.first)},'
                f'last={describe_held_end_sample(evidence.last)},'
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
    """Observed public state of ``L26`` (``P13/frozen-old-primary``)."""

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
    second_send_min_elapsed_s: float
    second_send_max_elapsed_s: float
    second_send_elapsed_s: float | None
    second_send_timed_out: bool
    second_send_succeeded: bool
    second_send_failed_retryable: bool
    second_send_outcome_kind: L26FrozenStmtOutcomeKind | None
    second_send_cause_class: str | None
    second_send_new_connections: int
    first_send_max_elapsed_s: float
    read_elapsed_s: float | None
    read_failed_retryable: bool
    read_outcome_kind: L26FrozenStmtOutcomeKind | None
    after_read_elapsed_s: float | None
    after_read_failed_retryable: bool
    after_read_new_connections: int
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

    RED if the first send hung, or did not end at its deadline with an unknown outcome; if the second
    send on the same client (``pool_size=1``) opened a connection, because the unanswered first one
    must keep its place, or if it did not end at the limit of its wait for that place; if the read of
    the other client did not end within ``P + E``, or if the call after it opened no new connection,
    because a cancelled read must not leave its connection in the pool; if the client of the sends
    failed to reach the promoted standby after the repoint, which closes its connection; if any
    pre-failover or held commit was lost; or if worker/reaper failed to regain within ``RB`` with zero
    restarts.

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
    if obs.frozen_stmt_succeeded or obs.second_send_succeeded:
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
    # If Probe 1 completed without hanging and Probe 2 returned before second_send_min_elapsed_s
    # without hanging, TCP did not stay frozen during the pre-repoint discard probe.
    if (
        not obs.frozen_stmt_timed_out
        and not obs.second_send_timed_out
        and (
            obs.second_send_elapsed_s is None
            or obs.second_send_elapsed_s < obs.second_send_min_elapsed_s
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
        obs.second_send_outcome_kind.value
        if obs.second_send_outcome_kind is not None
        else 'none'
    )
    proof = (
        f'primary_paused=True, timeline={obs.pre_primary_timeline}->{obs.post_standby_timeline}, '
        f'worker_outage={obs.actual_worker_outage_s:.2f}s(<T={obs.outage_upper_bound_s:g}s), '
        f'frozen_stmt={obs.frozen_stmt_elapsed_s}s(bound=[{obs.stmt_min_elapsed_s:g},'
        f'{obs.first_send_max_elapsed_s:g}]s,timed_out={obs.frozen_stmt_timed_out},'
        f'outcome={probe1_kind},cause={obs.frozen_stmt_cause_class},'
        f'retryable={obs.frozen_stmt_failed_retryable}), '
        f'second_send={obs.second_send_elapsed_s}s(bound=[{obs.second_send_min_elapsed_s:g},'
        f'{obs.second_send_max_elapsed_s:g}]s,timed_out={obs.second_send_timed_out},'
        f'outcome={probe2_kind},cause={obs.second_send_cause_class},'
        f'retryable={obs.second_send_failed_retryable},new_conns={obs.second_send_new_connections}), '
        f'read={obs.read_elapsed_s}s(retryable={obs.read_failed_retryable},'
        f'then={obs.after_read_elapsed_s}s,new_conns={obs.after_read_new_connections}), '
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
        and obs.frozen_stmt_outcome_kind is L26FrozenStmtOutcomeKind.OUTCOME_UNKNOWN
        and obs.frozen_stmt_elapsed_s is not None
        and obs.stmt_min_elapsed_s <= obs.frozen_stmt_elapsed_s <= obs.first_send_max_elapsed_s
    )
    second_send_ok = (
        not obs.second_send_timed_out
        and not obs.second_send_succeeded
        and obs.second_send_failed_retryable
        and obs.second_send_outcome_kind in valid_outcomes
        and obs.second_send_elapsed_s is not None
        and obs.second_send_min_elapsed_s <= obs.second_send_elapsed_s <= obs.second_send_max_elapsed_s
        and obs.second_send_new_connections == 0
    )
    read_ok = (
        obs.read_failed_retryable
        and obs.read_outcome_kind in valid_outcomes
        and obs.read_elapsed_s is not None
        and obs.stmt_min_elapsed_s <= obs.read_elapsed_s <= obs.stmt_max_elapsed_s
        and obs.after_read_failed_retryable
        and obs.after_read_elapsed_s is not None
        and obs.after_read_elapsed_s <= obs.second_send_max_elapsed_s
        and obs.after_read_new_connections >= 1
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
    if not (frozen_stmt_ok and second_send_ok and read_ok and new_primary_ok and durable_ok and liveness_ok):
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


# --------------------------------------------------------------------------- #
# L49: failover under load through PgBouncer (4 workers x 16 busy seats)
# --------------------------------------------------------------------------- #

# Declared by the row definition: the overhead of one held end.
L49_PER_END_OVERHEAD_BYTES: Final = 256 * 1024
L49_BYTES_VARIANT_ENDS_PER_WORKER: Final = 8
# Four waves of the 16 seats: the child RSS slope (diagnostics) then has several held counts.
L49_COUNT_FILL_WAVE_ENDS: Final = L49_SEATS_PER_WORKER // 4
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
L49_PAST_SPAN_UPPER_SLACK_S: Final = 25.0
# L49-past-span releases the 8 cut ends of each worker in two waves: the first 4 right after the
# cut, the other 4 at L49PastSpanLayout.wave_two_release_s.
L49_PAST_SPAN_WAVE_ONE_ENDS_PER_WORKER: Final = L49_BYTES_VARIANT_ENDS_PER_WORKER // 2
# The longest the repoint of ``worker-pg`` takes: one Toxiproxy delete, create and two read-backs on
# the loopback of the harness host (0.1 s measured on the lab). The run is INCONCLUSIVE when it takes
# longer (``L49CutWindow.repoint_within_bound``), so the layout can place wave two after it.
L49_REPOINT_BOUND_S: Final = 1.0
L49_SESSION_RESTORE_FAST_S: Final = 6.0
L49_SESSION_RESTORE_DEFAULT_S: Final = 20.0
L49_OUTAGE_LOWER_SLACK_S: Final = 0.5
# Memory limit of one worker container: an allowance for the idle parent and child, the declared
# parent growth bound, and L49_RESULT_COPIES copies of each result the child builds at once (the
# result value, its encoded envelope, the frame, the parent's envelope, the statement parameter).
L49_WORKER_BASELINE_MEMORY_BYTES: Final = 512 * 1024 * 1024
L49_RESULT_COPIES: Final = 5
# The reads of a result at the same time in one worker parent (R): one per child link.
L49_RESULT_READS_AT_ONCE: Final = L49_SHARED_CHILDREN_PER_WORKER
# While the parent reads a result, two more copies of it exist: the frame that it read, and the
# stored envelope that it builds from the frame before it keeps one copy.
L49_READ_COPIES_PER_RESULT: Final = 2
# The database driver keeps two copies of a statement: the encoded statement, and its copy in the
# write buffer of the connection. A pooled connection keeps both after the statement ends.
L49_DRIVER_COPIES_PER_STATEMENT: Final = 2
# Rows in the finalize queue of one worker: at most the held ends (at most the seats) plus the tasks
# in flight (at most the seats: the fault app sets no prefetch buffer).
L49_MOST_QUEUED_ROWS_PER_WORKER: Final = 2 * L49_SEATS_PER_WORKER
# The statements in flight at once (F): a surge flusher starts only when FUSED_BATCH_MAX_ROWS rows
# wait, so below that count only the steady flushers write.
L49_STATEMENTS_IN_FLIGHT: Final = (
    FINALIZE_BATCH_FLUSHERS if L49_MOST_QUEUED_ROWS_PER_WORKER < FUSED_BATCH_MAX_ROWS else L49_FLUSHER_BOUND
)
# fast: while a worker holds its ends, the glibc bytes in use of its parent must have grown by at
# least this share of its peak held bytes. Less growth means that the counter does not see the held
# results (an allocator other than glibc malloc), and the memory claims are not proven.
L49_HEAP_IN_USE_FLOOR_RATIO: Final = 0.9
# Measured: the largest growth of the glibc bytes in use of a worker parent beyond its peak held
# bytes at the holding point, over 28 worker samples (4 workers each of 3 fast bytes-fill, 1 fast
# count-fill, 2 default-bounds bytes-fill and 1 default-bounds count-fill sub-cases on a 2 vCPU
# host): 29,160 B to 180,280 B. Two default-bounds workers that held under 1 KiB grew 159,968 B
# and 176,080 B. The parent allocates and frees these bytes (claim results, failed
# sends, log lines) at times unrelated to the held ends, so the baseline reading can hold them as
# well as the holding reading: the growth of a counter that sees the held results can fall short of
# them by this much.
L49_HEAP_IN_USE_NOISE_BYTES: Final = 180_280
# The floor applies to a worker whose peak held bytes reach this: from there its margin
# (1 - L49_HEAP_IN_USE_FLOOR_RATIO) x peak held bytes covers L49_HEAP_IN_USE_NOISE_BYTES. One fast
# bytes-fill worker holds 8 results of 4,190,208 B; one count-fill worker at most 16 results of
# 64 KiB (1,049,296 B with their envelopes), below it.
L49_HEAP_IN_USE_FLOOR_MIN_HELD_BYTES: Final = math.ceil(
    Fraction(L49_HEAP_IN_USE_NOISE_BYTES) / (1 - Fraction(str(L49_HEAP_IN_USE_FLOOR_RATIO))),
)


class L49Variant(str, Enum):
    """The two short-outage variants of L49."""

    BYTES_FILL = 'bytes-fill'
    COUNT_FILL = 'count-fill'


class ParentMemorySource(str, Enum):
    """The memory of the worker parent that the short-outage claims read.

    The sampler of the worker parent (``faults.tier2.app.l49_parent_memory``) records both every
    0.1 s. default-bounds: ``VmRSS``. fast: the bytes in use of glibc ``malloc`` (``uordblks +
    hblkhd`` of ``mallinfo2()``): with results of 4 MiB, glibc keeps freed blocks resident in the
    heaps of the threads, so there the RSS is diagnostics. The Rust core of the worker allocates
    through glibc ``malloc`` on glibc targets.
    """

    PROC_STATUS_VMRSS = 'proc_status_vmrss'
    GLIBC_HEAP_IN_USE = 'glibc_heap_in_use'


class ParentMemoryRole(str, Enum):
    """Whether the parent memory of one worker carries the memory claims of its variant."""

    CLAIMED = 'claimed'
    # The glibc bytes in use of a worker whose peak held bytes are below
    # L49_HEAP_IN_USE_FLOOR_MIN_HELD_BYTES: the floor cannot tell a counter that sees the held results
    # from one that does not, so both series are diagnostics and no memory claim applies.
    DIAGNOSTICS_BELOW_FLOOR_MINIMUM = 'diagnostics_below_floor_minimum'


def l49_parent_memory_role(source: ParentMemorySource, peak_held_bytes: int) -> ParentMemoryRole:
    """The role of one worker's parent memory read from ``source``. Pure.

    ``VmRSS`` sees every resident byte and always carries the claims. The glibc bytes in use carry
    them only at a peak of at least ``L49_HEAP_IN_USE_FLOOR_MIN_HELD_BYTES`` held bytes.
    """
    match source:
        case ParentMemorySource.PROC_STATUS_VMRSS:
            return ParentMemoryRole.CLAIMED
        case ParentMemorySource.GLIBC_HEAP_IN_USE:
            if peak_held_bytes >= L49_HEAP_IN_USE_FLOOR_MIN_HELD_BYTES:
                return ParentMemoryRole.CLAIMED
            return ParentMemoryRole.DIAGNOSTICS_BELOW_FLOOR_MINIMUM


@dataclass(frozen=True, slots=True)
class PostDrainBelowOneResult:
    """The variant's results are above ``FUSED_BATCH_MAX_BYTES``: each one is written alone, and its
    connection leaves the pool on return. After the drain, the growth stays below one result
    payload: a result copy, or a driver buffer of an oversized statement, that stays resident adds
    at least one payload."""

    bound_bytes: int


@dataclass(frozen=True, slots=True)
class PostDrainNotClaimed:
    """The variant's results go in statements of at most ``FUSED_BATCH_MAX_BYTES``, whose connections
    stay in the pool with their two driver buffers."""


PostDrainClaim = PostDrainBelowOneResult | PostDrainNotClaimed


@dataclass(frozen=True, slots=True)
class L49ParentMemoryBounds:
    """The parent memory claims of one short-outage variant on one profile, as growth over the baseline.

    ``result_bytes`` (S): one result envelope, at most its payload plus ``L49_ENVELOPE_HEADROOM_BYTES``.
    Holding (the last reading before the repoint): ``M + H x 256 KiB + R x 2 x S``. Flush peak:
    the holding bound ``+ F x 2 x max(FUSED_BATCH_MAX_BYTES, S)`` (statements in flight) ``+ P x 2 x
    FUSED_BATCH_MAX_BYTES`` (pooled connections that keep a statement of at most 8 MiB) when the
    results go in such statements; 0 for the pool when each result's connection leaves it.
    """

    source: ParentMemorySource
    result_bytes: int
    holding_bound_bytes: int
    flush_bound_bytes: int
    post_drain: PostDrainClaim


def derive_l49_parent_memory_bounds(
    *,
    budget_bytes: int,
    payload_bytes: int,
    source: ParentMemorySource,
) -> L49ParentMemoryBounds:
    """Derive the parent memory bounds of a variant whose results carry ``payload_bytes``. Pure.

    Raises ``ValueError`` when the declared overhead of the held ends could reach the post-drain
    bound: a programmer defect of this module, not a verdict.
    """
    result_bytes = payload_bytes + L49_ENVELOPE_HEADROOM_BYTES
    overhead_bytes = L49_SEATS_PER_WORKER * L49_PER_END_OVERHEAD_BYTES
    holding_bound = budget_bytes + overhead_bytes + L49_RESULT_READS_AT_ONCE * L49_READ_COPIES_PER_RESULT * result_bytes
    statements_bytes = L49_STATEMENTS_IN_FLIGHT * L49_DRIVER_COPIES_PER_STATEMENT * max(FUSED_BATCH_MAX_BYTES, result_bytes)
    # A connection whose statement carried more than FUSED_BATCH_MAX_BYTES leaves the pool on return.
    leaves_pool = payload_bytes > FUSED_BATCH_MAX_BYTES
    pooled_bytes = 0 if leaves_pool else L49_PARENT_POOL_CONNECTIONS * L49_DRIVER_COPIES_PER_STATEMENT * FUSED_BATCH_MAX_BYTES
    if leaves_pool and overhead_bytes >= payload_bytes:
        raise ValueError(f'L49 overhead of {overhead_bytes} B for the held ends reaches one result of {payload_bytes} B')
    return L49ParentMemoryBounds(
        source=source,
        result_bytes=result_bytes,
        holding_bound_bytes=holding_bound,
        flush_bound_bytes=holding_bound + statements_bytes + pooled_bytes,
        post_drain=PostDrainBelowOneResult(bound_bytes=payload_bytes) if leaves_pool else PostDrainNotClaimed(),
    )


@dataclass(frozen=True, slots=True)
class L49PastSpanLayout:
    """The return allowance and the two-wave timeline of ``L49-past-span``, in seconds after the cut start.

    ``derive_l49_past_span_layout`` gives the derivation of each field.
    """

    return_allowance_s: float
    beat_read_bound_s: float
    wave_two_read_by_s: float
    read_budget_s: float
    wave_two_release_s: float
    outage_s: float
    session_restore_s: float


@dataclass(frozen=True, slots=True)
class L49Bounds:
    """Profile-derived budgets, payloads, parent memory bounds, send bounds and outage windows for L49."""

    held_budget_bytes: int
    share_bytes: int
    seats_per_worker: int
    flusher_bound: int
    bytes_variant_payload_bytes: int
    bytes_variant_gate_close_ends: int
    count_variant_payload_bytes: int
    above_budget_payload_bytes: int
    bytes_fill_parent_memory: L49ParentMemoryBounds
    count_fill_parent_memory: L49ParentMemoryBounds
    statement_bound_s: float
    single_send_end_bound_s: float
    held_span_s: float
    short_outage_s: float
    past_span: L49PastSpanLayout


def l49_held_landing_s(*, outage_s: float, held_span_s: float) -> float:
    """Latest first send after the repoint of a held end read at the outage start, plus the margin. Pure.

    One liveness probe interval until the lock confirmation, then the reconnect jitter
    ``min(J, left / 2)`` with ``left`` the span left at the confirmation.
    """
    confirmed_s = outage_s + LIVENESS_PROBE_INTERVAL_MS / 1_000.0
    jitter_s = min(RECONNECT_JITTER_MS / 1_000.0, max(0.0, held_span_s - confirmed_s) / 2.0)
    return confirmed_s + jitter_s + L49_HELD_LANDING_MARGIN_S


def l49_pgbouncer_ready_after_return_s() -> float:
    """The longest time from the return of the main pool until PgBouncer serves a client again. Pure.

    PgBouncer 1.24 (``objects.c``): after a failed server login, a client request that finds no
    server is refused at once with the cached error, and it starts a new login only when
    ``server_login_retry`` has passed since the last login started. Logins start only on a client
    request. So after the return: the login in flight ends within ``server_connect_timeout`` (C);
    the next login can start ``max(C, server_login_retry)`` after the return; a held end sends
    again within ``END_SEND_LONGEST_WAIT``, and a refused send fails at once; that login takes at
    most C. 3 + 5 + 3 = 11 s.
    """
    connect_s = L49_PGBOUNCER_SERVER_CONNECT_TIMEOUT_S
    next_login_s = max(connect_s, L49_PGBOUNCER_SERVER_LOGIN_RETRY_S)
    return next_login_s + END_SEND_LONGEST_WAIT_MS / 1_000.0 + connect_s


def l49_send_span_after_ready_s(statement_bound_s: float) -> float:
    """The span left when PgBouncer is ready that gives a held end one send with the full I. Pure.

    The wait of the worker before the next send of a held end is ``min(backoff, left / 2)`` when
    ``left >= 2 x END_SEND_FIRST_WAIT``, else ``min(backoff, left)``, with ``backoff <=
    END_SEND_LONGEST_WAIT`` (5 s). Sends before PgBouncer is ready fail at once, so the first send
    after it ends the wait chosen at the last failed send. With ``left`` the span left when
    PgBouncer is ready, that send has at least ``max(left - 5, left / 2)`` left: at least I when
    ``left >= min(I + 5, 2 x I)``, 2 s fast and 35 s default-bounds. Under the wait
    ``min(backoff, left)`` alone the bound is ``I + 5``: 6 s fast, the same 35 s default-bounds.
    """
    longest_wait_s = END_SEND_LONGEST_WAIT_MS / 1_000.0
    return min(statement_bound_s + longest_wait_s, 2 * statement_bound_s)


def l49_past_span_return_allowance_s(statement_bound_s: float) -> float:
    """After the return of the main pool, the time within which a held end with its span open is stored. Pure.

    PgBouncer is ready within ``l49_pgbouncer_ready_after_return_s``. An end with
    ``l49_send_span_after_ready_s`` of its span left then sends with the full I, and one write fits
    I at peak load (the deployment rule of I). So an end whose span ends at least this long after
    the return must be stored; an end whose span ends before that may be given up. fast (I = 1 s):
    11 + 2 = 13 s; default-bounds (I = 30 s): 11 + 35 = 46 s.
    """
    return l49_pgbouncer_ready_after_return_s() + l49_send_span_after_ready_s(statement_bound_s)


def l49_beat_read_bound_s(timing: ProfileTiming) -> float:
    """The latest read of a cut end, in seconds after the cut start, that keeps its worker up. Pure.

    A running dispatch keeps the beat registry of its worker non-empty, and in the cut no beat
    lands. The worker fails closed ``fail_closed_window`` after its last landed beat, which landed
    less than one beat interval I before the cut. A beat pass with an empty registry confirms the
    coverage without a write, and failed passes repeat after ``min(BEAT_RETRY_MAX_DELAY, I)``. The
    registry is checked only at the start of a pass, so a pass that started before the last task
    finished can still write: through PgBouncer, with no server, that write waits at most
    ``server_connect_timeout`` (C). So the last read of a worker must come by
    ``fail_closed_window - I - min(BEAT_RETRY_MAX_DELAY, I) - C``: fast 25 - 1 - 1 - 3 = 20 s,
    default-bounds 150 - 30 - 5 - 3 = 112 s.
    """
    interval_s = timing.runner_heartbeat_s
    retry_s = min(BEAT_RETRY_MAX_DELAY_MS / 1_000.0, interval_s)
    return timing.fail_closed_window_s - interval_s - retry_s - L49_PGBOUNCER_SERVER_CONNECT_TIMEOUT_S


def l49_past_span_applicable(timing: ProfileTiming) -> bool:
    """True iff the profile leaves an outage window strictly between ``held_span_s`` and ``self_stop_after_s``. Pure."""
    return timing.held_span_s < timing.self_stop_after_s


def derive_l49_past_span_layout(timing: ProfileTiming) -> L49PastSpanLayout:
    """Derive the return allowance A and the two-wave timeline of ``L49-past-span``. Pure.

    Times are after the cut start; H is the held span.

    - Wave two must be read by ``min(H, l49_beat_read_bound_s)``. The beat bound keeps the
      workers up. H keeps every cut end held at one time: a wave-one end read at ``t >= 0`` is
      held until ``t + H``.
    - Read budget ``R = (wave_two_read_by - A - D) / 2``, with D ``L49_REPOINT_BOUND_S``. Wave one
      is released at the cut and read by R, so its spans end by ``H + R``, the outage:
      ``ended_in_cut``.
    - Wave two is released at ``R + A + D``, so its spans end after ``H + R + A + D``. The repoint
      returns by the outage plus D, so they end at least A after it: ``open_after_return``. Wave
      two is read by ``R + A + D + R = wave_two_read_by``.
    - The liveness session, the reaper and the producer return before the wave-two release.

    fast: A 13, D 1, read by 20, R 3, release 17, outage 28. default-bounds: A 46, D 1, read by
    95, R 24, release 71, outage 119.

    Raises ``ValueError`` when the constants leave no read budget, put the session return at or
    after the wave-two release, or make I shorter than ``END_SEND_FIRST_WAIT`` (then the half
    term of the wait rule does not apply at ``2 x I`` left): a programmer defect of this module,
    not a verdict.
    """
    statement_bound_s = timing.runner_heartbeat_s
    if statement_bound_s < END_SEND_FIRST_WAIT_MS / 1_000.0:
        raise ValueError(f'I={statement_bound_s}s is shorter than END_SEND_FIRST_WAIT={END_SEND_FIRST_WAIT_MS}ms')
    return_allowance_s = l49_past_span_return_allowance_s(statement_bound_s)
    beat_read_bound_s = l49_beat_read_bound_s(timing)
    wave_two_read_by_s = min(timing.held_span_s, beat_read_bound_s)
    repoint_bound_s = L49_REPOINT_BOUND_S
    read_budget_s = (wave_two_read_by_s - return_allowance_s - repoint_bound_s) / 2
    if read_budget_s <= 0:
        raise ValueError(
            f'wave two read by {wave_two_read_by_s}s leaves no read budget after A={return_allowance_s}s '
            f'and D={repoint_bound_s}s',
        )
    wave_two_release_s = read_budget_s + return_allowance_s + repoint_bound_s
    session_restore_s = L49_SESSION_RESTORE_FAST_S if timing.name == 'fast' else L49_SESSION_RESTORE_DEFAULT_S
    if session_restore_s >= wave_two_release_s:
        raise ValueError(f'session restore at {session_restore_s}s is not before the wave-two release at {wave_two_release_s}s')
    return L49PastSpanLayout(
        return_allowance_s=return_allowance_s,
        beat_read_bound_s=beat_read_bound_s,
        wave_two_read_by_s=wave_two_read_by_s,
        read_budget_s=read_budget_s,
        wave_two_release_s=wave_two_release_s,
        outage_s=timing.held_span_s + read_budget_s,
        session_restore_s=session_restore_s,
    )


def l49_release_waves[T](variant: L49Variant, ends_of_worker: Sequence[T]) -> tuple[tuple[T, ...], ...]:
    """The ends of one worker in the order of their release: each wave is released when the one before it is held. Pure.

    A large result is released alone. The runs of one shared async child that return together are encoded in one turn of
    its event loop, and that time counts toward the block limit of the loop (5 s). The row tests the holding of ends, not
    the speed of the encode.
    """
    match variant:
        case L49Variant.BYTES_FILL:
            wave_size = 1
        case L49Variant.COUNT_FILL:
            wave_size = L49_COUNT_FILL_WAVE_ENDS
    return tuple(tuple(ends_of_worker[start:start + wave_size]) for start in range(0, len(ends_of_worker), wave_size))


def l49_past_span_waves[T](cut_ends_of_worker: Sequence[T]) -> tuple[tuple[T, ...], tuple[T, ...]]:
    """Split the 8 cut ends of one worker into wave one (the first 4) and wave two (the other 4). Pure."""
    assert len(cut_ends_of_worker) == L49_BYTES_VARIANT_ENDS_PER_WORKER, (
        f'{len(cut_ends_of_worker)} cut ends, not {L49_BYTES_VARIANT_ENDS_PER_WORKER}'
    )
    wave_one = tuple(cut_ends_of_worker[:L49_PAST_SPAN_WAVE_ONE_ENDS_PER_WORKER])
    wave_two = tuple(cut_ends_of_worker[L49_PAST_SPAN_WAVE_ONE_ENDS_PER_WORKER:])
    return wave_one, wave_two


def derive_l49_bounds(timing: ProfileTiming) -> L49Bounds:
    """Derive the L49 payload sizes, parent memory bounds, send bounds and outage windows from profile constants. Pure.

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
    memory_source = (
        ParentMemorySource.GLIBC_HEAP_IN_USE if timing.name == 'fast' else ParentMemorySource.PROC_STATUS_VMRSS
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
        bytes_fill_parent_memory=derive_l49_parent_memory_bounds(
            budget_bytes=budget_bytes,
            payload_bytes=bytes_payload,
            source=memory_source,
        ),
        count_fill_parent_memory=derive_l49_parent_memory_bounds(
            budget_bytes=budget_bytes,
            payload_bytes=L49_COUNT_VARIANT_PAYLOAD_BYTES,
            source=memory_source,
        ),
        statement_bound_s=statement_bound_s,
        single_send_end_bound_s=single_send_span_s + WORST_END_AFTER_DEADLINE_MS / 1_000.0,
        held_span_s=held_span_s,
        short_outage_s=short_outage_s,
        past_span=derive_l49_past_span_layout(timing),
    )


def l49_variant_shape(bounds: L49Bounds, variant: L49Variant) -> tuple[int, int]:
    """The result payload bytes and the held ends per worker of a short-outage variant. Pure."""
    match variant:
        case L49Variant.BYTES_FILL:
            return bounds.bytes_variant_payload_bytes, L49_BYTES_VARIANT_ENDS_PER_WORKER
        case L49Variant.COUNT_FILL:
            return bounds.count_variant_payload_bytes, L49_SEATS_PER_WORKER


def l49_parent_memory_bounds(bounds: L49Bounds, variant: L49Variant) -> L49ParentMemoryBounds:
    """The parent memory bounds of a short-outage variant. Pure."""
    match variant:
        case L49Variant.BYTES_FILL:
            return bounds.bytes_fill_parent_memory
        case L49Variant.COUNT_FILL:
            return bounds.count_fill_parent_memory


def l49_worker_memory_limit_bytes(bounds: L49Bounds, *, payload_bytes: int, results_per_worker: int) -> int:
    """Memory limit of one L49 worker container for a variant whose child builds the given results. Pure.

    The parent term is the larger flush bound of the two short-outage variants.
    """
    return (
        L49_WORKER_BASELINE_MEMORY_BYTES
        + max(bounds.bytes_fill_parent_memory.flush_bound_bytes, bounds.count_fill_parent_memory.flush_bound_bytes)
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
class ParentMemoryPoint:
    """The parent memory at one named point of a sub-case and its growth over the baseline (negative below it)."""

    value_bytes: int
    growth_bytes: int


@dataclass(frozen=True, slots=True)
class ParentMemoryPointNotSampled:
    """No reading of the worker parent in the window of the point."""


ParentMemoryAtPoint = ParentMemoryPoint | ParentMemoryPointNotSampled


@dataclass(frozen=True, slots=True)
class ParentMemoryPoints:
    """The memory of one worker parent at the named points of a short-outage sub-case, from one source.

    ``baseline_bytes``: the last reading before the baseline mark (every seat busy, no end held).
    ``holding``: the last reading before the repoint, every held end held. ``flush_peak``: the peak
    reading from the repoint to the end of the flush window. ``post_drain``: the first reading after
    every held end and every remaining task completed.
    """

    baseline_bytes: int
    holding: ParentMemoryAtPoint
    flush_peak: ParentMemoryAtPoint
    post_drain: ParentMemoryAtPoint


@dataclass(frozen=True, slots=True)
class ParentMemoryNotSampled:
    """The memory log of the worker could not be read, or holds no reading of the worker parent
    before the baseline mark."""

    cause: str


@dataclass(frozen=True, slots=True)
class HeapInUseNotCounted:
    """The worker parent has no ``mallinfo2`` (the source of fast): a C library other than glibc,
    or glibc before 2.33."""

    cause: str


L49ParentMemory = ParentMemoryPoints | ParentMemoryNotSampled | HeapInUseNotCounted


class L49Drain(str, Enum):
    """Whether one worker's held count was seen at 0 after the repoint, within the span."""

    DRAINED_WITHIN_SPAN = 'drained_within_span'
    HELD_AT_SPAN_END = 'held_at_span_end'
    NOT_SAMPLED_AT_SPAN_END = 'not_sampled_at_span_end'


@dataclass(frozen=True, slots=True)
class L49OutageSamples:
    """The successful scrapes of one worker from the fault start to the end of the flush window.

    ``child_rss_slope`` is diagnostics (``RssSlope``).
    """

    count: int
    peak_held_ends: int
    peak_held_bytes: int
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
    parent_memory: L49ParentMemory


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
    """INCONCLUSIVE when a scrape, the wire tap or the parent memory cannot carry the claims. Pure."""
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
    return _parent_memory_gate(obs)


def _memory_points_missing(points: ParentMemoryPoints, post_drain: PostDrainClaim) -> list[str]:
    """The names of the claimed points with no reading. Pure."""
    claimed: list[tuple[str, ParentMemoryAtPoint]] = [('holding', points.holding), ('flush_peak', points.flush_peak)]
    match post_drain:
        case PostDrainBelowOneResult():
            claimed.append(('post_drain', points.post_drain))
        case PostDrainNotClaimed():
            pass
    return [name for name, point in claimed if isinstance(point, ParentMemoryPointNotSampled)]


def _heap_in_use_below_floor(worker: L49WorkerObservation) -> str | None:
    """The proof text when the holding growth of the glibc bytes in use is below the floor; ``None`` at or above it. Pure."""
    assert isinstance(worker.outage, L49OutageSamples), f'{worker.service}: the evidence gate passed an outage gap'
    assert isinstance(worker.parent_memory, ParentMemoryPoints), f'{worker.service}: the memory gate passed a gap'
    holding = worker.parent_memory.holding
    assert isinstance(holding, ParentMemoryPoint), f'{worker.service}: the memory gate passed a holding gap'
    floor_bytes = L49_HEAP_IN_USE_FLOOR_RATIO * worker.outage.peak_held_bytes
    if holding.growth_bytes >= floor_bytes:
        return None
    return (
        f'{worker.service}: glibc bytes in use grew {holding.growth_bytes} B when holding, below '
        f'{L49_HEAP_IN_USE_FLOOR_RATIO} x peak held bytes {worker.outage.peak_held_bytes}: the counter '
        'does not see the held results'
    )


def _worker_memory_role(obs: L49ShortFailoverObservation, worker: L49WorkerObservation) -> ParentMemoryRole:
    """The role of the parent memory of one worker whose outage the evidence gate sampled. Pure."""
    assert isinstance(worker.outage, L49OutageSamples), f'{worker.service}: the evidence gate passed an outage gap'
    source = l49_parent_memory_bounds(obs.bounds, obs.variant).source
    return l49_parent_memory_role(source, worker.outage.peak_held_bytes)


def _claimed_workers(obs: L49ShortFailoverObservation) -> list[L49WorkerObservation]:
    """The workers whose parent memory carries the memory claims, in worker order. Pure."""
    claimed: list[L49WorkerObservation] = []
    for worker in obs.workers:
        match _worker_memory_role(obs, worker):
            case ParentMemoryRole.CLAIMED:
                claimed.append(worker)
            case ParentMemoryRole.DIAGNOSTICS_BELOW_FLOOR_MINIMUM:
                pass
    return claimed


def _parent_memory_gate(obs: L49ShortFailoverObservation) -> Tier2VerdictDecision | None:
    """INCONCLUSIVE when the parent memory of a claimed worker cannot carry the memory claims. Pure.

    Only the workers whose memory role is ``CLAIMED``, in worker order: the log not read or no
    baseline reading, then no ``mallinfo2`` (fast), then a claimed point with no reading. Then, on
    fast, the floor: the bytes in use must have grown by at least ``L49_HEAP_IN_USE_FLOOR_RATIO`` x
    the peak held bytes when holding. ``HEAP_IN_USE_NOT_PROVEN`` is in no
    ``fast_inconclusive_reasons`` of the manifest, so the group judge fails the job: an allocator
    that hides the held results never passes.
    """
    memory = l49_parent_memory_bounds(obs.bounds, obs.variant)
    claimed = _claimed_workers(obs)
    for worker in claimed:
        match worker.parent_memory:
            case ParentMemoryNotSampled(cause=cause):
                return Tier2VerdictDecision(
                    Verdict.INCONCLUSIVE,
                    Tier2VerdictReason.PARENT_MEMORY_SAMPLE_NOT_PROVEN.value,
                    fault_proof=f'{worker.service}: {cause}',
                )
            case HeapInUseNotCounted(cause=cause):
                return Tier2VerdictDecision(
                    Verdict.INCONCLUSIVE,
                    Tier2VerdictReason.HEAP_IN_USE_NOT_PROVEN.value,
                    fault_proof=f'{worker.service}: no mallinfo2: {cause}',
                )
            case ParentMemoryPoints() as points:
                missing = _memory_points_missing(points, memory.post_drain)
                if missing:
                    return Tier2VerdictDecision(
                        Verdict.INCONCLUSIVE,
                        Tier2VerdictReason.PARENT_MEMORY_SAMPLE_NOT_PROVEN.value,
                        fault_proof=f'{worker.service}: no {memory.source.value} reading at {missing}',
                    )
    match memory.source:
        case ParentMemorySource.GLIBC_HEAP_IN_USE:
            for worker in claimed:
                below = _heap_in_use_below_floor(worker)
                if below is not None:
                    return Tier2VerdictDecision(
                        Verdict.INCONCLUSIVE,
                        Tier2VerdictReason.HEAP_IN_USE_NOT_PROVEN.value,
                        fault_proof=below,
                    )
        case ParentMemorySource.PROC_STATUS_VMRSS:
            pass
    return None


class L49WorkerClaim(str, Enum):
    """One per-worker claim of a short-outage variant; the proof names each failed one with its worker."""

    FILL = 'fill'
    HELD_ENDS_CAP = 'held_ends_cap'
    HELD_BYTES_CAP = 'held_bytes_cap'
    HOLDING_MEMORY = 'holding_memory'
    FLUSH_MEMORY = 'flush_memory'
    POST_DRAIN_MEMORY = 'post_drain_memory'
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
    checks = [
        (L49WorkerClaim.FILL, fill_ok),
        (L49WorkerClaim.HELD_ENDS_CAP, outage.peak_held_ends <= obs.bounds.seats_per_worker),
        (L49WorkerClaim.HELD_BYTES_CAP, outage.peak_held_bytes <= obs.bounds.held_budget_bytes),
    ]
    match _worker_memory_role(obs, worker):
        case ParentMemoryRole.CLAIMED:
            checks += _memory_claim_checks(obs, worker)
        case ParentMemoryRole.DIAGNOSTICS_BELOW_FLOOR_MINIMUM:
            pass
    checks += [
        (L49WorkerClaim.DRAIN, outage.drain is L49Drain.DRAINED_WITHIN_SPAN),
        # The outage is shorter than the span: no end may be given up at its span end. A given-up
        # end also lowers the held count to 0, so the drain claim alone does not see it.
        (L49WorkerClaim.SPAN_ENDED, final.span_ended_delta == 0),
        (L49WorkerClaim.FINAL_HELD_ENDS, final.held_ends == 0),
        (L49WorkerClaim.FINAL_HELD_BYTES, final.held_bytes == 0),
        (L49WorkerClaim.QUEUE_FULL, final.queue_full_delta == 0),
    ]
    return [L49WorkerClaimFailed(service=worker.service, claim=claim) for claim, holds in checks if not holds]


def _memory_claim_checks(
    obs: L49ShortFailoverObservation,
    worker: L49WorkerObservation,
) -> list[tuple[L49WorkerClaim, bool]]:
    """The memory claims of one worker whose parent memory carries them, in claim order. Pure."""
    memory = l49_parent_memory_bounds(obs.bounds, obs.variant)
    points = worker.parent_memory
    assert isinstance(points, ParentMemoryPoints), f'{worker.service}: the memory gate passed a gap'
    assert isinstance(points.holding, ParentMemoryPoint), f'{worker.service}: the gate passed a holding gap'
    assert isinstance(points.flush_peak, ParentMemoryPoint), f'{worker.service}: the gate passed a flush gap'
    checks = [
        (L49WorkerClaim.HOLDING_MEMORY, points.holding.growth_bytes <= memory.holding_bound_bytes),
        (L49WorkerClaim.FLUSH_MEMORY, points.flush_peak.growth_bytes <= memory.flush_bound_bytes),
    ]
    match memory.post_drain:
        case PostDrainBelowOneResult(bound_bytes=post_drain_bound):
            assert isinstance(points.post_drain, ParentMemoryPoint), f'{worker.service}: the gate passed a post-drain gap'
            checks.append((L49WorkerClaim.POST_DRAIN_MEMORY, points.post_drain.growth_bytes < post_drain_bound))
        case PostDrainNotClaimed():
            pass
    return checks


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


def _max_point_growth(at_points: Sequence[ParentMemoryAtPoint]) -> str:
    """The largest growth over the workers at one point; ``not_sampled`` when no worker has a reading. Pure."""
    growths = [point.growth_bytes for point in at_points if isinstance(point, ParentMemoryPoint)]
    return str(max(growths)) if growths else 'not_sampled'


def _post_drain_bound_text(post_drain: PostDrainClaim) -> str:
    match post_drain:
        case PostDrainBelowOneResult(bound_bytes=bound_bytes):
            return f'<{bound_bytes}'
        case PostDrainNotClaimed():
            return '(not_claimed)'


def _max_child_rss_slope(slopes: Sequence[ChildRssSlope]) -> str:
    values = [slope.bytes_per_end for slope in slopes if isinstance(slope, RssSlope)]
    return f'{max(values):.0f}' if values else 'not_computable'


def _claimed_memory_text(source: ParentMemorySource, sampled: Sequence[L49OutageSamples], workers: int) -> str:
    """The count of workers whose parent memory carries the memory claims, of all workers. Pure."""
    claimed = sum(
        1
        for outage in sampled
        if l49_parent_memory_role(source, outage.peak_held_bytes) is ParentMemoryRole.CLAIMED
    )
    return f'claimed={claimed}/{workers}'


def _short_proof(obs: L49ShortFailoverObservation) -> str:
    sampled = [w.outage for w in obs.workers if isinstance(w.outage, L49OutageSamples)]
    memory = l49_parent_memory_bounds(obs.bounds, obs.variant)
    points = [w.parent_memory for w in obs.workers if isinstance(w.parent_memory, ParentMemoryPoints)]
    return (
        f'variant={obs.variant.value}, outage={obs.actual_outage_s}s<span({obs.bounds.held_span_s:g}s), '
        f'workers={len(obs.workers)}x{obs.bounds.seats_per_worker}, '
        f'peak_held={max((s.peak_held_ends for s in sampled), default=0)}, '
        f'peak_bytes={max((s.peak_held_bytes for s in sampled), default=0)}/{obs.bounds.held_budget_bytes}, '
        f'parent_memory(source={memory.source.value},'
        f'{_claimed_memory_text(memory.source, sampled, len(obs.workers))},'
        f'holding={_max_point_growth([p.holding for p in points])}/{memory.holding_bound_bytes},'
        f'flush_peak={_max_point_growth([p.flush_peak for p in points])}/{memory.flush_bound_bytes},'
        f'post_drain={_max_point_growth([p.post_drain for p in points])}{_post_drain_bound_text(memory.post_drain)}), '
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
    that did not stay up (RED, proven from ``docker inspect``); scrape, wire-tap and parent memory
    gaps, and on fast the floor of the glibc bytes in use (INCONCLUSIVE); then the claims. The
    memory gaps, the floor and the memory claims apply to the workers whose memory role is
    ``CLAIMED`` (``l49_parent_memory_role``); the memory of the other workers is diagnostics.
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
    ``perennial_finalize_unheld_ends_total`` above its baseline (``None``: never seen before the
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


@dataclass(frozen=True, slots=True)
class L49HeldBoundExceededObservation:
    """Observables for the 0.9.0 ``L49-above-budget`` row around ``HELD_ENDS_BYTE_BOUND``."""

    failover: L49FailoverFacts
    ends_to_exceed: int
    started_count: int
    refused_bytes_delta: int
    refused_log_seen: bool
    worker_exited_code: int | None
    ack_during_outage_count: int
    dead_at_set: bool
    recovered_count: int
    single_attempt_count: int
    recovery_recorded_count: int
    sends_above_per_end_on_wire: int
    reaper_alive_zero_restarts: bool
    setup_failed: bool
    post_fault_error: str | None


def decide_l49_held_bound_exceeded_verdict(
    obs: L49HeldBoundExceededObservation,
) -> Tier2VerdictDecision:
    """Decide redesigned ``L49-above-budget`` (real 0.9.0 ``HELD_ENDS_BYTE_BOUND``). Pure."""
    if obs.setup_failed:
        return Tier2VerdictDecision(Verdict.SETUP_FAILED, Tier2VerdictReason.SETUP_FAILED.value)
    if obs.post_fault_error is not None:
        return _inconclusive(Tier2VerdictReason.POST_FAULT_HARNESS_ERROR)
    failover_gate = _failover_gate(obs.failover)
    if failover_gate is not None:
        return failover_gate
    if obs.started_count != obs.ends_to_exceed:
        return _inconclusive(Tier2VerdictReason.WORKER_LOAD_NOT_PROVEN)

    proof = (
        f'ends_to_exceed={obs.ends_to_exceed}, started={obs.started_count}/{obs.ends_to_exceed}, '
        f'refused_bytes_delta={obs.refused_bytes_delta}, refused_log={obs.refused_log_seen}, '
        f'worker_exit={obs.worker_exited_code}, ack_outage={obs.ack_during_outage_count}, '
        f'dead_at_set={obs.dead_at_set}, recovered={obs.recovered_count}/{obs.ends_to_exceed}, '
        f'single_att={obs.single_attempt_count}/{obs.ends_to_exceed}, '
        f'rec_by_recovery={obs.recovery_recorded_count}/{obs.ends_to_exceed}, '
        f'sends_on_wire={obs.sends_above_per_end_on_wire}, reaper_alive={obs.reaper_alive_zero_restarts}'
    )
    ok = (
        (obs.refused_bytes_delta >= 1 or obs.refused_log_seen)
        and obs.worker_exited_code == LIVENESS_LOCK_LOST_EXIT_CODE
        and obs.ack_during_outage_count == 0
        and obs.dead_at_set
        and obs.recovered_count == obs.ends_to_exceed
        and obs.single_attempt_count == obs.ends_to_exceed
        and obs.recovery_recorded_count == obs.ends_to_exceed
        and obs.sends_above_per_end_on_wire < obs.ends_to_exceed
        and obs.reaper_alive_zero_restarts
    )
    if ok:
        return Tier2VerdictDecision(Verdict.GREEN, Tier2VerdictReason.ALL_CHECKS_PASSED.value, fault_proof=proof)
    return Tier2VerdictDecision(Verdict.RED, Tier2VerdictReason.PRODUCT_DEFECT.value, fault_proof=proof)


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
class L49CutWindow:
    """The wall times (``time.time()``; the containers share the clock of the host) of the main-pool cut.

    ``cut_start_wall``: just before the primary is killed. ``repoint_start_wall``: just before
    ``worker-pg`` is repointed to the standby. ``repoint_end_wall``: when that repoint returned.
    """

    cut_start_wall: float
    repoint_start_wall: float
    repoint_end_wall: float

    @property
    def outage_s(self) -> float:
        """The cut of the main pool: from the cut start to the return of the repoint."""
        return self.repoint_end_wall - self.cut_start_wall

    @property
    def repoint_duration_s(self) -> float:
        """The time the repoint of ``worker-pg`` took."""
        return self.repoint_end_wall - self.repoint_start_wall

    @property
    def repoint_within_bound(self) -> bool:
        """Whether the repoint took at most ``L49_REPOINT_BOUND_S``, the D that places wave two."""
        return self.repoint_duration_s <= L49_REPOINT_BOUND_S


@dataclass(frozen=True, slots=True)
class L49CutNotRepointed:
    """The sub-case stopped before the repoint of ``worker-pg`` returned."""


class L49SpanEndedEvent(str, Enum):
    """The span-ended event of one cut end: none, or its ``last_send``."""

    NOT_EMITTED = 'not_emitted'
    ROW_UNCHANGED = 'row_unchanged'
    COMMIT_UNKNOWN = 'commit_unknown'


class L49CutEndRow(str, Enum):
    """The final task row of one cut end."""

    # COMPLETED with one attempt and the exact result, recorded by the worker.
    STORED_ONCE_BY_WORKER = 'stored_once_by_worker'
    # FAILED with WORKER_CRASHED and one attempt, recorded by recovery.
    RECOVERED_WORKER_CRASHED = 'recovered_worker_crashed'
    OTHER = 'other'


@dataclass(frozen=True, slots=True)
class L49CutEnd:
    """One cut end: its worker, the wall time its span started (``AttemptEnded.at``: the worker
    holds the end and starts its span when the end reaches it), its span-ended event and its row."""

    task_id: str
    service: str
    span_start_wall: float
    span_event: L49SpanEndedEvent
    row: L49CutEndRow


@dataclass(frozen=True, slots=True)
class L49CutEnds:
    """Every cut end, each with its span start."""

    ends: tuple[L49CutEnd, ...]


@dataclass(frozen=True, slots=True)
class L49SpanEventsNotRead:
    """The span-ended events could not be read completely."""

    cause: str


@dataclass(frozen=True, slots=True)
class L49SpanStartsNotRead:
    """The ``AttemptEnded`` events could not be read completely, or a cut end has none."""

    cause: str


L49CutEndsRead = L49CutEnds | L49SpanEventsNotRead | L49SpanStartsNotRead


class L49CutEndPlace(str, Enum):
    """Where the span end of one cut end falls against the cut (``l49_cut_end_place``)."""

    # At or before the repoint start: no send could reach the database in the span.
    ENDED_IN_CUT = 'ended_in_cut'
    # After the repoint start and before the return allowance: a send may be cut by the span end.
    ENDS_AT_RETURN = 'ends_at_return'
    # At or after the repoint return plus the return allowance: a send had the full statement bound.
    OPEN_AFTER_RETURN = 'open_after_return'


class L49CutEndOutcome(str, Enum):
    """What happened to one cut end (``l49_cut_end_outcome``)."""

    GIVEN_UP_AND_RECOVERED = 'given_up_and_recovered'
    STORED_ONCE = 'stored_once'
    # The worker gave the end up with its last send's commit unknown, and that send committed.
    GIVEN_UP_COMMIT_LANDED = 'given_up_commit_landed'
    NEITHER = 'neither'


def l49_cut_end_place(end: L49CutEnd, window: L49CutWindow, bounds: L49Bounds) -> L49CutEndPlace:
    """Place the span end of one cut end against the cut. Pure.

    The span ends ``held_span_s`` after its start. ``AttemptEnded.at`` is read just after the span
    starts, so the span end computed from it is never earlier than the real one.
    """
    span_end_wall = end.span_start_wall + bounds.held_span_s
    if span_end_wall <= window.repoint_start_wall:
        return L49CutEndPlace.ENDED_IN_CUT
    if span_end_wall >= window.repoint_end_wall + bounds.past_span.return_allowance_s:
        return L49CutEndPlace.OPEN_AFTER_RETURN
    return L49CutEndPlace.ENDS_AT_RETURN


def l49_cut_end_outcome(end: L49CutEnd) -> L49CutEndOutcome:
    """The outcome of one cut end from its span-ended event and its final row. Pure.

    A span-ended event with ``ROW_UNCHANGED`` says that no send reached the database: a stored row
    then is ``NEITHER``. With ``COMMIT_UNKNOWN`` the last send may have committed: a stored row is
    that commit.
    """
    match end.span_event:
        case L49SpanEndedEvent.NOT_EMITTED:
            match end.row:
                case L49CutEndRow.STORED_ONCE_BY_WORKER:
                    return L49CutEndOutcome.STORED_ONCE
                case L49CutEndRow.RECOVERED_WORKER_CRASHED | L49CutEndRow.OTHER:
                    return L49CutEndOutcome.NEITHER
        case L49SpanEndedEvent.ROW_UNCHANGED:
            match end.row:
                case L49CutEndRow.RECOVERED_WORKER_CRASHED:
                    return L49CutEndOutcome.GIVEN_UP_AND_RECOVERED
                case L49CutEndRow.STORED_ONCE_BY_WORKER | L49CutEndRow.OTHER:
                    return L49CutEndOutcome.NEITHER
        case L49SpanEndedEvent.COMMIT_UNKNOWN:
            match end.row:
                case L49CutEndRow.RECOVERED_WORKER_CRASHED:
                    return L49CutEndOutcome.GIVEN_UP_AND_RECOVERED
                case L49CutEndRow.STORED_ONCE_BY_WORKER:
                    return L49CutEndOutcome.GIVEN_UP_COMMIT_LANDED
                case L49CutEndRow.OTHER:
                    return L49CutEndOutcome.NEITHER


def l49_cut_end_outcome_allowed(place: L49CutEndPlace, outcome: L49CutEndOutcome) -> bool:
    """Whether the outcome of a cut end is the one its place requires. Pure.

    Ended in the cut: given up and recovered. Open after the return: stored once. Ends at the
    return: either, or a commit that landed after the give-up. ``NEITHER`` never.
    """
    match place:
        case L49CutEndPlace.ENDED_IN_CUT:
            return outcome is L49CutEndOutcome.GIVEN_UP_AND_RECOVERED
        case L49CutEndPlace.OPEN_AFTER_RETURN:
            return outcome is L49CutEndOutcome.STORED_ONCE
        case L49CutEndPlace.ENDS_AT_RETURN:
            return outcome is not L49CutEndOutcome.NEITHER


@dataclass(frozen=True, slots=True)
class L49PastSpanObservation:
    """Observables for ``L49-past-span``: a span cut of the main pool with the liveness lock held."""

    bounds: L49Bounds
    failover: L49FailoverFacts
    cut: L49CutWindow | L49CutNotRepointed
    expected_cut_tasks: int
    peak_held_ends_total: int
    cut_ends: L49CutEndsRead
    workers: tuple[L49WorkerEnd, ...]
    reaper_alive_zero_restarts: bool
    setup_failed: bool
    post_fault_error: str | None


class L49PastSpanWorkerClaim(str, Enum):
    """One per-worker claim of ``L49-past-span``; the proof names each failed one with its worker."""

    # The span_ended counter rose by the cut ends of the worker that have a span-ended event.
    SPAN_ENDED_METRIC = 'span_ended_metric'
    FINAL_HELD_ENDS = 'final_held_ends'
    FINAL_HELD_BYTES = 'final_held_bytes'
    QUEUE_FULL = 'queue_full'


def _span_ended(event: L49SpanEndedEvent) -> bool:
    match event:
        case L49SpanEndedEvent.ROW_UNCHANGED | L49SpanEndedEvent.COMMIT_UNKNOWN:
            return True
        case L49SpanEndedEvent.NOT_EMITTED:
            return False


def _past_span_failed_claims(
    obs: L49PastSpanObservation,
    judged: Sequence[tuple[L49CutEnd, L49CutEndPlace, L49CutEndOutcome]],
) -> list[str]:
    """Every failed claim: per cut end in harness order, per worker in worker order, then the reaper. Pure."""
    failed = [
        f'{end.task_id}:{end.service}:{place.value}:{outcome.value}'
        for end, place, outcome in judged
        if not l49_cut_end_outcome_allowed(place, outcome)
    ]
    for worker in obs.workers:
        final = worker.final
        assert isinstance(final, L49FinalSample), f'{worker.service}: the final gate passed a gap'
        span_ended = sum(1 for end, _, _ in judged if end.service == worker.service and _span_ended(end.span_event))
        checks = (
            (L49PastSpanWorkerClaim.SPAN_ENDED_METRIC, final.span_ended_delta == span_ended),
            (L49PastSpanWorkerClaim.FINAL_HELD_ENDS, final.held_ends == 0),
            (L49PastSpanWorkerClaim.FINAL_HELD_BYTES, final.held_bytes == 0),
            (L49PastSpanWorkerClaim.QUEUE_FULL, final.queue_full_delta == 0),
        )
        failed += [f'{worker.service}:{claim.value}' for claim, holds in checks if not holds]
    if not obs.reaper_alive_zero_restarts:
        failed.append('row:reaper_alive')
    return failed


def _place_outcome_counts(judged: Sequence[tuple[L49CutEnd, L49CutEndPlace, L49CutEndOutcome]]) -> str:
    """Per place: the count of its ends and the count of each outcome among them. Pure."""
    parts: list[str] = []
    for place in L49CutEndPlace:
        outcomes = [outcome for _, p, outcome in judged if p is place]
        per_outcome = ','.join(f'{o.value}={outcomes.count(o)}' for o in L49CutEndOutcome if o in outcomes)
        parts.append(f'{place.value}={len(outcomes)}({per_outcome})')
    return ', '.join(parts)


@dataclass(frozen=True, slots=True)
class L49PastSpanSelfStopWindow:
    """0.9.0 ``L49-past-span`` outage window and per-worker self-stop bounds.

    In 0.9.0 the end-write span equals ``self_stop_after`` (``core/worker/src/worker/end_write_span.rs``),
    so there is no separate window strictly between the span and self-stop. An outage longer than
    ``self_stop_after`` must stop every worker with exit code ``5`` within its liveness bound.
    """

    self_stop_after_s: float
    beat_interval_s: float
    watch_margin_s: float
    exit_lower_bound_s: float
    exit_upper_bound_s: float
    outage_margin_s: float
    outage_s: float


L49_PAST_SPAN_EARLY_EXIT_MARGIN_S: Final = 1.0
L49_PAST_SPAN_EXIT_POLL_LAG_BOUND_S: Final = 1.0
L49_PAST_SPAN_EXIT_UPPER_MARGIN_S: Final = 1.5
L49_PAST_SPAN_EXIT_WATCH_MARGIN_S: Final = (
    LIVENESS_WATCH_INTERVAL_MS / 1_000.0
    + L49_PAST_SPAN_EXIT_POLL_LAG_BOUND_S
    + L49_PAST_SPAN_EXIT_UPPER_MARGIN_S
)


def derive_l49_past_span_self_stop_window(timing: ProfileTiming) -> L49PastSpanSelfStopWindow:
    """Derive 0.9.0 ``L49-past-span`` outage and self-stop bounds from profile settings. Pure.

    - ``exit_lower_bound_s``: ``max(0, self_stop_after_s - beat_interval_s - L49_PAST_SPAN_EARLY_EXIT_MARGIN_S)``
      (last landed beat may be up to one ``beat_interval`` before the cut).
    - ``exit_upper_bound_s``: ``self_stop_after_s + L49_PAST_SPAN_EXIT_WATCH_MARGIN_S``
      (liveness watch interval + exit poll lag bound + upper margin).
    - ``outage_margin_s``: ``L49_PAST_SPAN_EXIT_WATCH_MARGIN_S + beat_interval_s``.
    - ``outage_s``: ``self_stop_after_s + outage_margin_s`` (strictly past ``exit_upper_bound_s``).
    """
    self_stop_after_s = timing.self_stop_after_s
    beat_interval_s = timing.runner_heartbeat_s
    exit_lower_bound_s = round(
        max(0.0, self_stop_after_s - beat_interval_s - L49_PAST_SPAN_EARLY_EXIT_MARGIN_S),
        2,
    )
    exit_upper_bound_s = round(self_stop_after_s + L49_PAST_SPAN_EXIT_WATCH_MARGIN_S, 2)
    outage_margin_s = round(L49_PAST_SPAN_EXIT_WATCH_MARGIN_S + beat_interval_s, 2)
    outage_s = round(self_stop_after_s + outage_margin_s, 2)
    return L49PastSpanSelfStopWindow(
        self_stop_after_s=self_stop_after_s,
        beat_interval_s=beat_interval_s,
        watch_margin_s=round(L49_PAST_SPAN_EXIT_WATCH_MARGIN_S, 2),
        exit_lower_bound_s=exit_lower_bound_s,
        exit_upper_bound_s=exit_upper_bound_s,
        outage_margin_s=outage_margin_s,
        outage_s=outage_s,
    )


@dataclass(frozen=True, slots=True)
class L49PastSpanWorkerStop:
    """Exit observation for one worker in 0.9.0 ``L49-past-span``."""

    service: str
    exit_code: int | None
    time_to_exit_s: float | None


@dataclass(frozen=True, slots=True)
class L49PastSpanSelfStopObservation:
    """Observables for the 0.9.0 ``L49-past-span`` self-stop rule under load."""

    window: L49PastSpanSelfStopWindow
    failover: L49FailoverFacts
    actual_outage_s: float | None
    expected_cut_tasks: int
    peak_held_ends_total: int
    worker_stops: tuple[L49PastSpanWorkerStop, ...]
    ack_during_outage_count: int
    dead_workers_count: int
    recovered_count: int
    single_attempt_count: int
    recovery_recorded_count: int
    reaper_alive_zero_restarts: bool
    setup_failed: bool
    post_fault_error: str | None


def decide_l49_past_span_self_stop_verdict(
    obs: L49PastSpanSelfStopObservation,
) -> Tier2VerdictDecision:
    """Decide 0.9.0 ``L49-past-span`` (outage > ``self_stop_after`` under load). Pure."""
    if obs.setup_failed:
        return Tier2VerdictDecision(Verdict.SETUP_FAILED, Tier2VerdictReason.SETUP_FAILED.value)
    if obs.post_fault_error is not None:
        return _inconclusive(Tier2VerdictReason.POST_FAULT_HARNESS_ERROR)
    if len(obs.worker_stops) != L49_WORKER_COUNT:
        return _inconclusive(Tier2VerdictReason.WORKER_LOAD_NOT_PROVEN)
    failover_gate = _failover_gate(obs.failover)
    if failover_gate is not None:
        return failover_gate
    if obs.actual_outage_s is None or obs.actual_outage_s <= obs.window.self_stop_after_s:
        return _inconclusive(Tier2VerdictReason.OUTAGE_WINDOW_NOT_IN_BOUNDS)

    exits_ok = all(
        w.exit_code == LIVENESS_LOCK_LOST_EXIT_CODE
        and w.time_to_exit_s is not None
        and obs.window.exit_lower_bound_s <= w.time_to_exit_s <= obs.window.exit_upper_bound_s
        for w in obs.worker_stops
    )
    stops_desc = ','.join(
        f'{w.service}={w.exit_code}@{w.time_to_exit_s}s' for w in obs.worker_stops
    )
    proof = (
        f'outage={obs.actual_outage_s:.2f}s>self_stop_after({obs.window.self_stop_after_s:g}s), '
        f'margin={obs.window.outage_margin_s:g}s, '
        f'exit_bound=[{obs.window.exit_lower_bound_s:g},{obs.window.exit_upper_bound_s:g}]s, '
        f'stops=[{stops_desc}], peak_held={obs.peak_held_ends_total}/{obs.expected_cut_tasks}, '
        f'ack_outage={obs.ack_during_outage_count}, '
        f'dead_workers={obs.dead_workers_count}/{L49_WORKER_COUNT}, '
        f'recovered={obs.recovered_count}/{obs.expected_cut_tasks}, '
        f'single_att={obs.single_attempt_count}/{obs.expected_cut_tasks}, '
        f'rec_by_recovery={obs.recovery_recorded_count}/{obs.expected_cut_tasks}, '
        f'reaper_alive={obs.reaper_alive_zero_restarts}'
    )
    ok = (
        exits_ok
        and obs.ack_during_outage_count == 0
        and obs.dead_workers_count == L49_WORKER_COUNT
        and obs.recovered_count == obs.expected_cut_tasks
        and obs.single_attempt_count == obs.expected_cut_tasks
        and obs.recovery_recorded_count == obs.expected_cut_tasks
        and obs.reaper_alive_zero_restarts
    )
    if ok:
        return Tier2VerdictDecision(Verdict.GREEN, Tier2VerdictReason.ALL_CHECKS_PASSED.value, fault_proof=proof)
    return Tier2VerdictDecision(Verdict.RED, Tier2VerdictReason.PRODUCT_DEFECT.value, fault_proof=proof)


def decide_l49_past_span_verdict(obs: L49PastSpanObservation) -> Tier2VerdictDecision:
    """Decide ``L49-past-span``. Pure.

    Each cut end is judged by its own span (``l49_cut_end_place``, ``l49_cut_end_outcome_allowed``).
    Order: setup, harness error, the worker count, the failover facts, the cut window, the held
    ends (INCONCLUSIVE); a worker that did not stay up (RED); a missing final scrape, span-ended
    events or span starts, no span that ended in the cut, and no span open after the return
    (INCONCLUSIVE); then the claims.
    """
    if obs.setup_failed:
        return Tier2VerdictDecision(Verdict.SETUP_FAILED, Tier2VerdictReason.SETUP_FAILED.value)
    if obs.post_fault_error is not None:
        return _inconclusive(Tier2VerdictReason.POST_FAULT_HARNESS_ERROR)
    if len(obs.workers) != L49_WORKER_COUNT:
        return _inconclusive(Tier2VerdictReason.WORKER_LOAD_NOT_PROVEN)
    failover_gate = _failover_gate(obs.failover)
    if failover_gate is not None:
        return failover_gate
    match obs.cut:
        case L49CutNotRepointed():
            return _inconclusive(Tier2VerdictReason.OUTAGE_WINDOW_NOT_IN_BOUNDS)
        case L49CutWindow() as window:
            pass
    if (
        window.outage_s <= obs.bounds.held_span_s
        or window.outage_s > obs.bounds.past_span.outage_s + L49_PAST_SPAN_UPPER_SLACK_S
    ):
        return _inconclusive(Tier2VerdictReason.OUTAGE_WINDOW_NOT_IN_BOUNDS)
    if obs.peak_held_ends_total < obs.expected_cut_tasks:
        return _inconclusive(Tier2VerdictReason.HELD_ENDS_NOT_PROVEN)

    finals = [w.final for w in obs.workers]
    sampled = [f for f in finals if isinstance(f, L49FinalSample)]
    proof = (
        f'pgb_outage={window.outage_s:.2f}s>span({obs.bounds.held_span_s:g}s), '
        f'repoint=[{window.repoint_start_wall - window.cut_start_wall:.2f}s,'
        f'{window.outage_s:.2f}s], return_allowance={obs.bounds.past_span.return_allowance_s:g}s, '
        f'peak_held={obs.peak_held_ends_total}/{obs.expected_cut_tasks}, '
        f'span_ended_metric={sum(f.span_ended_delta for f in sampled)}, '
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
    match obs.cut_ends:
        case L49SpanEventsNotRead(cause=cause):
            return Tier2VerdictDecision(
                Verdict.INCONCLUSIVE,
                Tier2VerdictReason.SPAN_EVENTS_NOT_READ.value,
                fault_proof=cause,
            )
        case L49SpanStartsNotRead(cause=cause):
            return Tier2VerdictDecision(
                Verdict.INCONCLUSIVE,
                Tier2VerdictReason.SPAN_STARTS_NOT_READ.value,
                fault_proof=cause,
            )
        case L49CutEnds(ends=ends):
            pass
    assert len(ends) == obs.expected_cut_tasks, f'{len(ends)} cut ends read, {obs.expected_cut_tasks} cut'
    judged = [(end, l49_cut_end_place(end, window, obs.bounds), l49_cut_end_outcome(end)) for end in ends]
    proof = f'{proof}, {_place_outcome_counts(judged)}'
    if not any(place is L49CutEndPlace.ENDED_IN_CUT for _, place, _ in judged):
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.NO_SPAN_ENDED_IN_CUT.value,
            fault_proof=proof,
        )
    if not any(place is L49CutEndPlace.OPEN_AFTER_RETURN for _, place, _ in judged):
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.NO_SPAN_OPEN_AFTER_RETURN.value,
            fault_proof=proof,
        )

    failed = _past_span_failed_claims(obs, judged)
    proof = f'{proof}, failed=[{", ".join(failed)}]'
    if not failed:
        return Tier2VerdictDecision(Verdict.GREEN, Tier2VerdictReason.ALL_CHECKS_PASSED.value, fault_proof=proof)
    return Tier2VerdictDecision(Verdict.RED, Tier2VerdictReason.PRODUCT_DEFECT.value, fault_proof=proof)


# --------------------------------------------------------------------------- #
# B6-style partition and retention boundaries over compressed days
# --------------------------------------------------------------------------- #


class PartitionDaysReason(str, Enum):
    """Closed reason explaining every partition-and-retention boundary verdict."""

    SETUP_FAILED = 'setup_failed'
    POST_FAULT_HARNESS_ERROR = 'post_fault_harness_error'
    SCHEDULE_FIRE_NOT_ACROSS_BOUNDARY = 'schedule_fire_not_across_boundary'
    SCHEDULE_FIRE_DUPLICATED = 'schedule_fire_duplicated'
    SCHEDULE_FIRE_MISSED = 'schedule_fire_missed'
    DEFERRED_FIRE_NOT_PROVEN = 'deferred_fire_not_proven'
    DEFERRED_FIRE_LOST = 'deferred_fire_lost'
    DEFERRED_FIRE_DUPLICATED = 'deferred_fire_duplicated'
    DEFERRED_FIRE_REFUSED = 'deferred_fire_refused'
    RANGE_CLOSED_UNDER_OPEN_RUN = 'range_closed_under_open_run'
    OPEN_RUN_ROWS_DROPPED = 'open_run_rows_dropped'
    CLOSED_RANGE_NOT_DROPPED = 'closed_range_not_dropped'
    OPEN_RUN_DID_NOT_SURVIVE = 'open_run_did_not_survive'
    WORKER_STALLED = 'worker_stalled'
    ALL_CHECKS_PASSED = 'all_checks_passed'


@dataclass(frozen=True, slots=True)
class PartitionDaysBounds:
    """Derived boundary geometry and wait bounds of the partition boundary row."""

    interval_s: int
    leaf_days: int
    close_skew_s: int
    period_days_open_class: int
    period_days_dropped_class: int


@dataclass(frozen=True, slots=True)
class PartitionDaysObservation:
    """Observables of schedule fires, range close/drop and open runs across compressed days."""

    bounds: PartitionDaysBounds
    boundary_epoch: float
    clock_jumps: int
    latest_pre_boundary_slots: int
    latest_post_boundary_slots: int
    catch_up_pre_boundary_slots: int
    catch_up_post_boundary_slots: int
    latest_duplicate_ids: int
    latest_duplicate_slots: int
    latest_mismatched_ids: int
    latest_missing_boundary_slots: int
    catch_up_duplicate_ids: int
    catch_up_duplicate_slots: int
    catch_up_mismatched_ids: int
    catch_up_missing_boundary_slots: int
    deferred_fire_observed: bool
    deferred_range_closed: bool
    deferred_fire_count: int
    deferred_fire_deterministic_id: bool
    deferred_fire_refused: int
    deferred_cleared_after_fire: bool
    closed_class_range_closed: bool
    closed_class_range_dropped: bool
    closed_class_rows_absent: bool
    open_class_close_eligible: bool
    open_work_ranges_open: bool
    open_work_ranges_not_dropped: bool
    held_run_open_at_drop: bool
    held_run_completed_once: bool
    workers_alive_zero_restarts: bool
    setup_failed: bool
    post_fault_error: str | None


def decide_partition_days_verdict(obs: PartitionDaysObservation) -> Tier2VerdictDecision:
    """Decide partition boundaries over days: unique boundary fires, live work keeps ranges open, closed ranges drop."""
    if obs.setup_failed:
        return Tier2VerdictDecision(Verdict.SETUP_FAILED, PartitionDaysReason.SETUP_FAILED.value)
    if obs.post_fault_error is not None:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            PartitionDaysReason.POST_FAULT_HARNESS_ERROR.value,
        )
    proof = (
        f'boundary={obs.boundary_epoch:g}, jumps={obs.clock_jumps}, '
        f'latest_fires=pre:{obs.latest_pre_boundary_slots}/post:{obs.latest_post_boundary_slots}'
        f'(dup_ids={obs.latest_duplicate_ids},dup_slots={obs.latest_duplicate_slots},'
        f'mismatch={obs.latest_mismatched_ids},missing={obs.latest_missing_boundary_slots}), '
        f'catch_up_fires=pre:{obs.catch_up_pre_boundary_slots}/post:{obs.catch_up_post_boundary_slots}'
        f'(dup_ids={obs.catch_up_duplicate_ids},dup_slots={obs.catch_up_duplicate_slots},'
        f'mismatch={obs.catch_up_mismatched_ids},missing={obs.catch_up_missing_boundary_slots}), '
        f'deferred(observed={obs.deferred_fire_observed},range_closed={obs.deferred_range_closed},'
        f'fired={obs.deferred_fire_count},deterministic={obs.deferred_fire_deterministic_id},'
        f'refused={obs.deferred_fire_refused},cleared={obs.deferred_cleared_after_fire}), '
        f'closed_class=closed:{obs.closed_class_range_closed},dropped:{obs.closed_class_range_dropped},'
        f'rows_absent:{obs.closed_class_rows_absent}, '
        f'open_class=eligible:{obs.open_class_close_eligible},ranges_open:{obs.open_work_ranges_open},'
        f'not_dropped:{obs.open_work_ranges_not_dropped},held_open_at_drop:{obs.held_run_open_at_drop}, '
        f'completed_once={obs.held_run_completed_once}, workers_alive={obs.workers_alive_zero_restarts}'
    )
    boundary_fires_ok = (
        obs.latest_pre_boundary_slots > 0
        and obs.latest_post_boundary_slots > 0
        and obs.catch_up_pre_boundary_slots > 0
        and obs.catch_up_post_boundary_slots > 0
    )
    if not boundary_fires_ok:
        return Tier2VerdictDecision(
            Verdict.RED,
            PartitionDaysReason.SCHEDULE_FIRE_NOT_ACROSS_BOUNDARY.value,
            fault_proof=proof,
        )
    duplicates = (
        obs.latest_duplicate_ids
        + obs.latest_duplicate_slots
        + obs.catch_up_duplicate_ids
        + obs.catch_up_duplicate_slots
    )
    if duplicates > 0:
        return Tier2VerdictDecision(
            Verdict.RED,
            PartitionDaysReason.SCHEDULE_FIRE_DUPLICATED.value,
            fault_proof=proof,
        )
    missing = (
        obs.latest_missing_boundary_slots
        + obs.catch_up_missing_boundary_slots
        + obs.latest_mismatched_ids
        + obs.catch_up_mismatched_ids
    )
    if missing > 0:
        return Tier2VerdictDecision(
            Verdict.RED,
            PartitionDaysReason.SCHEDULE_FIRE_MISSED.value,
            fault_proof=proof,
        )
    if not (obs.deferred_fire_observed and obs.deferred_range_closed):
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            PartitionDaysReason.DEFERRED_FIRE_NOT_PROVEN.value,
            fault_proof=proof,
        )
    if obs.deferred_fire_count == 0 or not obs.deferred_fire_deterministic_id or not obs.deferred_cleared_after_fire:
        return Tier2VerdictDecision(
            Verdict.RED,
            PartitionDaysReason.DEFERRED_FIRE_LOST.value,
            fault_proof=proof,
        )
    if obs.deferred_fire_count > 1:
        return Tier2VerdictDecision(
            Verdict.RED,
            PartitionDaysReason.DEFERRED_FIRE_DUPLICATED.value,
            fault_proof=proof,
        )
    if obs.deferred_fire_refused > 0:
        return Tier2VerdictDecision(
            Verdict.RED,
            PartitionDaysReason.DEFERRED_FIRE_REFUSED.value,
            fault_proof=proof,
        )
    if not obs.closed_class_range_closed or not obs.closed_class_range_dropped:
        return Tier2VerdictDecision(
            Verdict.RED,
            PartitionDaysReason.CLOSED_RANGE_NOT_DROPPED.value,
            fault_proof=proof,
        )
    if not obs.closed_class_rows_absent:
        return Tier2VerdictDecision(
            Verdict.RED,
            PartitionDaysReason.CLOSED_RANGE_NOT_DROPPED.value,
            fault_proof=proof,
        )
    if not obs.open_class_close_eligible or not obs.open_work_ranges_open:
        return Tier2VerdictDecision(
            Verdict.RED,
            PartitionDaysReason.RANGE_CLOSED_UNDER_OPEN_RUN.value,
            fault_proof=proof,
        )
    if not obs.open_work_ranges_not_dropped or not obs.held_run_open_at_drop:
        return Tier2VerdictDecision(
            Verdict.RED,
            PartitionDaysReason.OPEN_RUN_ROWS_DROPPED.value,
            fault_proof=proof,
        )
    if not obs.held_run_completed_once:
        return Tier2VerdictDecision(
            Verdict.RED,
            PartitionDaysReason.OPEN_RUN_DID_NOT_SURVIVE.value,
            fault_proof=proof,
        )
    if not obs.workers_alive_zero_restarts:
        return Tier2VerdictDecision(
            Verdict.RED,
            PartitionDaysReason.WORKER_STALLED.value,
            fault_proof=proof,
        )
    return Tier2VerdictDecision(
        Verdict.GREEN,
        PartitionDaysReason.ALL_CHECKS_PASSED.value,
        fault_proof=proof,
    )


# --------------------------------------------------------------------------- #
# B21: a result that a program read is not taken back by a failover
# --------------------------------------------------------------------------- #

# How long a reader asks for the result while the standby is away: three times the longest end write deadline.
B21_READ_S: Final = 95.0
# Time that the worker keeps before it stops itself: the failover and its first beat on the new primary.
B21_FAILOVER_RESERVE_S: Final = 30.0


def derive_b21_read_s(timing: ProfileTiming) -> float:
    """How long the reader asks: ``B21_READ_S``, or less where the worker would stop itself first (0: no time). Pure."""
    return round(max(0.0, min(B21_READ_S, timing.fail_closed_window_s - B21_FAILOVER_RESERVE_S)), 3)


@dataclass(frozen=True, slots=True)
class B21Observation:
    """What a reader and the two servers said about one task end that no standby has."""

    setup_failed: bool
    post_fault_error: str | None
    pre_sync_primary_ready: bool
    standby_stopped_proven: bool
    standby_absent_during_reads: bool
    end_wait_observed: bool
    end_waits_ended: int
    read_s: float
    end_write_deadline_s: float
    worst_end_after_deadline_s: float
    operator_cancels: int
    reads: int
    reads_failed: int
    completed_read_after_s: float | None
    primary_killed_fenced: bool
    standby_promoted_new_timeline: bool
    completed_on_new_primary: bool
    final_completed: bool
    final_result_exact: bool
    final_attempt_count: int
    worker_alive_zero_restarts: bool


def _b21_proof(obs: B21Observation) -> str:
    return (
        f'read_s={obs.read_s:g} (end deadline {obs.end_write_deadline_s:g}s), reads={obs.reads}'
        f'(failed={obs.reads_failed}), end_waits_ended={obs.end_waits_ended}, '
        f'operator_cancels={obs.operator_cancels}, completed_read_after={obs.completed_read_after_s}s, '
        f'completed_on_new_primary={obs.completed_on_new_primary}, '
        f'final(completed={obs.final_completed},exact={obs.final_result_exact},att={obs.final_attempt_count}), '
        f'worker_alive={obs.worker_alive_zero_restarts}'
    )


def _b21_gate(obs: B21Observation) -> Tier2VerdictDecision | None:
    """The end of a run whose fault did not hold; ``None`` when it held. Pure."""
    if obs.setup_failed:
        return Tier2VerdictDecision(Verdict.SETUP_FAILED, Tier2VerdictReason.SETUP_FAILED.value)
    reason: Tier2VerdictReason | None = None
    if obs.post_fault_error is not None:
        reason = Tier2VerdictReason.POST_FAULT_HARNESS_ERROR
    elif not obs.pre_sync_primary_ready:
        reason = Tier2VerdictReason.SYNC_PRECONDITION_NOT_MET
    elif not obs.standby_stopped_proven or not obs.standby_absent_during_reads:
        reason = Tier2VerdictReason.STANDBY_LOSS_NOT_PROVEN
    elif not obs.end_wait_observed or obs.reads <= obs.reads_failed:
        reason = Tier2VerdictReason.WAITER_SAMPLE_NOT_PROVEN
    elif not obs.primary_killed_fenced:
        reason = Tier2VerdictReason.PRIMARY_FENCE_BROKEN
    elif not obs.standby_promoted_new_timeline:
        reason = Tier2VerdictReason.STANDBY_PROMOTION_NOT_PROVEN
    if reason is None:
        return None
    return Tier2VerdictDecision(Verdict.INCONCLUSIVE, reason.value, fault_proof=_b21_proof(obs))


def decide_b21_verdict(obs: B21Observation) -> Tier2VerdictDecision:
    """Decide ``B21``: no reader sees an end that no standby has. Pure.

    INCONCLUSIVE when the reads did not go on past the deadline of the end write and its worst end. RED when a read
    gave the result, when the wait of the end ended without the standby, or when the run did not complete once with
    its result after the failover.
    """
    gate = _b21_gate(obs)
    if gate is not None:
        return gate
    proof = _b21_proof(obs)
    ok = (
        obs.completed_read_after_s is None
        and obs.end_waits_ended == 0
        and not obs.completed_on_new_primary
        and obs.final_completed
        and obs.final_result_exact
        and obs.final_attempt_count == 1
        and obs.worker_alive_zero_restarts
    )
    if not ok:
        return Tier2VerdictDecision(Verdict.RED, Tier2VerdictReason.PRODUCT_DEFECT.value, fault_proof=proof)
    if obs.read_s <= obs.end_write_deadline_s + obs.worst_end_after_deadline_s:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.OUTAGE_WINDOW_NOT_IN_BOUNDS.value,
            fault_proof=proof,
        )
    return Tier2VerdictDecision(Verdict.GREEN, Tier2VerdictReason.ALL_CHECKS_PASSED.value, fault_proof=proof)


def decide_b21_control_verdict(obs: B21Observation) -> Tier2VerdictDecision:
    """Decide ``B21-control``: the method of ``B21`` sees a result that is taken back. Pure.

    An operator cancels the wait of the end. GREEN when a read then gave the result and the new primary does not have
    it. INCONCLUSIVE when that did not show: ``B21`` proves nothing then.
    """
    gate = _b21_gate(obs)
    if gate is not None:
        return gate
    proof = _b21_proof(obs)
    if obs.operator_cancels < 1 or obs.completed_read_after_s is None or obs.completed_on_new_primary:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.PRIMARY_LOCAL_COMMIT_NOT_PROVEN.value,
            fault_proof=proof,
        )
    return Tier2VerdictDecision(Verdict.GREEN, Tier2VerdictReason.ALL_CHECKS_PASSED.value, fault_proof=proof)


# --------------------------------------------------------------------------- #
# L53: the endpoint moves to the new primary, and the connections to the old one stay open
# --------------------------------------------------------------------------- #

# The time that a client has to reach the new primary, from the end of its first send: the wait before a look at the
# server (``LOOK_INTERVAL``, 10 s), one connection attempt of a look that began before the move (10 s), and slack.
L53_REACH_BOUND_S: Final = 30.0


@dataclass(frozen=True, slots=True)
class L53Observation:
    """What one client with one connection saw after a send with no answer on a paused primary."""

    setup_failed: bool
    post_fault_error: str | None
    primary_paused_proven: bool
    primary_remained_paused: bool
    standby_promoted_new_timeline: bool
    endpoint_moved: bool
    first_send_unknown: bool
    first_send_elapsed_s: float | None
    send_deadline_s: float
    old_connections_open_after_first_send: int
    connections_opened_after_first_send: int
    other_answers: tuple[str, ...]
    reached_after_s: float | None
    watched_s: float
    tasks_completed: bool


def _l53_proof(obs: L53Observation) -> str:
    return (
        f'endpoint_moved={obs.endpoint_moved}, first_send={obs.first_send_elapsed_s}s(unknown={obs.first_send_unknown}), '
        f'old_connections_open={obs.old_connections_open_after_first_send}, '
        f'then_opened={obs.connections_opened_after_first_send}, reached_after={obs.reached_after_s}s of '
        f'{obs.watched_s:g}s, other_answers={sorted(set(obs.other_answers))}, tasks_completed={obs.tasks_completed}'
    )


def _l53_gate(obs: L53Observation) -> Tier2VerdictDecision | None:
    """The end of a run whose fault did not hold; ``None`` when it held. Pure."""
    if obs.setup_failed:
        return Tier2VerdictDecision(Verdict.SETUP_FAILED, Tier2VerdictReason.SETUP_FAILED.value)
    reason: Tier2VerdictReason | None = None
    if obs.post_fault_error is not None:
        reason = Tier2VerdictReason.POST_FAULT_HARNESS_ERROR
    elif not obs.primary_paused_proven or not obs.primary_remained_paused:
        reason = Tier2VerdictReason.PRIMARY_FENCE_BROKEN
    elif not obs.standby_promoted_new_timeline:
        reason = Tier2VerdictReason.STANDBY_PROMOTION_NOT_PROVEN
    elif (
        not obs.first_send_unknown
        or obs.first_send_elapsed_s is None
        or obs.first_send_elapsed_s < obs.send_deadline_s - L26_STMT_LOWER_SLACK_S
        or obs.old_connections_open_after_first_send < 1
    ):
        reason = Tier2VerdictReason.FROZEN_SOCKET_NOT_PROVEN
    if reason is None:
        return None
    return Tier2VerdictDecision(Verdict.INCONCLUSIVE, reason.value, fault_proof=_l53_proof(obs))


def decide_l53_verdict(obs: L53Observation) -> Tier2VerdictDecision:
    """Decide ``L53``: the client reaches the new primary although nothing closed its old connection. Pure."""
    gate = _l53_gate(obs)
    if gate is not None:
        return gate
    if not obs.endpoint_moved:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.PROXY_TRANSITION_NOT_PROVEN.value,
            fault_proof=_l53_proof(obs),
        )
    reached = obs.reached_after_s is not None and obs.reached_after_s <= L53_REACH_BOUND_S
    if not (reached and obs.tasks_completed):
        return Tier2VerdictDecision(
            Verdict.RED, Tier2VerdictReason.PRODUCT_DEFECT.value, fault_proof=_l53_proof(obs)
        )
    return Tier2VerdictDecision(
        Verdict.GREEN, Tier2VerdictReason.ALL_CHECKS_PASSED.value, fault_proof=_l53_proof(obs)
    )


def decide_l53_control_verdict(obs: L53Observation) -> Tier2VerdictDecision:
    """Decide ``L53-control``: with no move of the endpoint, the place stays taken for the same time. Pure.

    GREEN when no send got through and the pool opened connections of its looks. RED when a place came back: the client
    then closes connections whose server is still the one of its URL, and ``L53`` proves nothing.
    """
    gate = _l53_gate(obs)
    if gate is not None:
        return gate
    if obs.endpoint_moved or obs.watched_s < L53_REACH_BOUND_S or obs.connections_opened_after_first_send < 1:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.OUTAGE_WINDOW_NOT_IN_BOUNDS.value,
            fault_proof=_l53_proof(obs),
        )
    if obs.reached_after_s is not None or set(obs.other_answers) != {'DATABASE_POOL_WAIT_TIMED_OUT'}:
        return Tier2VerdictDecision(
            Verdict.RED, Tier2VerdictReason.PRODUCT_DEFECT.value, fault_proof=_l53_proof(obs)
        )
    return Tier2VerdictDecision(
        Verdict.GREEN, Tier2VerdictReason.ALL_CHECKS_PASSED.value, fault_proof=_l53_proof(obs)
    )


# --------------------------------------------------------------------------- #
# Synchronous replication under load across standby loss and proxy cut
# --------------------------------------------------------------------------- #


class SyncReplicationLoadReason(str, Enum):
    """Closed reason explaining every synchronous replication under-load verdict."""

    SETUP_FAILED = 'setup_failed'
    POST_FAULT_HARNESS_ERROR = 'post_fault_harness_error'
    SYNC_PRECONDITION_NOT_MET = 'sync_precondition_not_met'
    STANDBY_STOP_NOT_PROVEN = 'standby_stop_not_proven'
    STANDBY_RETURN_NOT_PROVEN = 'standby_return_not_proven'
    PROXY_CUT_NOT_PROVEN = 'proxy_cut_not_proven'
    PROXY_RETURN_NOT_PROVEN = 'proxy_return_not_proven'
    WAITER_SAMPLE_NOT_PROVEN = 'waiter_sample_not_proven'
    WORKLOAD_NOT_LOADED = 'workload_not_loaded'
    COMMIT_ENDED_WITHOUT_STANDBY = 'commit_ended_without_standby'
    END_WRITE_WAITERS_NOT_PROVEN = 'end_write_waiters_not_proven'
    PRODUCER_WAITERS_NOT_PROVEN = 'producer_waiters_not_proven'
    LOAD_CALL_EXCEEDED_DEADLINE = 'load_call_exceeded_deadline'
    LOAD_CALL_UNEXPECTED_EXCEPTION = 'load_call_unexpected_exception'
    WORKER_STALLED_PAST_BOUND = 'worker_stalled_past_bound'
    STAGED_WORK_NOT_COMPLETED = 'staged_work_not_completed'
    PRIMARY_FENCE_BROKEN = 'primary_fence_broken'
    STANDBY_PROMOTION_NOT_PROVEN = 'standby_promotion_not_proven'
    ACKNOWLEDGED_WRITE_LOST = 'acknowledged_write_lost'
    ACKNOWLEDGED_RESULT_NOT_EXACT = 'acknowledged_result_not_exact'
    HISTORY_CHECK_FAILED = 'history_check_failed'
    ALL_CHECKS_PASSED = 'all_checks_passed'


@dataclass(frozen=True, slots=True)
class SyncReplicationLoadBounds:
    """Profile-derived stated deadlines of the load row's writer kinds."""

    end_write_deadline_ms: int
    end_write_deadline_s: float
    producer_deadline_s: float
    waiter_deadline_lower_tolerance_s: float
    worst_end_after_deadline_s: float
    load_call_return_allowance_s: float
    hold_s: float


@dataclass(frozen=True, slots=True)
class SyncReplicationWaiterPhaseObservation:
    """Server-clock SyncRep waiter lifecycle of one fault phase."""

    worker_samples: int
    # Waits that ended while the standby was away.
    worker_ended: int
    # Waits that were longer than the deadline of their call and its worst end.
    worker_waits_past_bound: int
    producer_samples: int
    producer_ended: int
    producer_waits_past_bound: int
    max_waiter_wait_s: float | None


@dataclass(frozen=True, slots=True)
class SyncReplicationLoadObservation:
    """Observables of steady load, standby loss, proxy cut, return and failover."""

    bounds: SyncReplicationLoadBounds
    sync_ready_before_faults: bool
    standby_stopped_proven: bool
    standby_absent_during_stop_hold: bool
    standby_returned_after_stop: bool
    proxy_cut_proven: bool
    proxy_stuck_absent_during_cut_hold: bool
    proxy_returned_after_cut: bool
    stopped_phase: SyncReplicationWaiterPhaseObservation
    cut_phase: SyncReplicationWaiterPhaseObservation
    staged_tasks_per_phase: int
    stopped_staged_tasks_completed: int
    stopped_staged_workflow_completed: bool
    cut_staged_tasks_completed: int
    cut_staged_workflow_completed: bool
    load_send_outcomes: int
    load_send_unexpected: int
    load_start_outcomes: int
    load_start_unexpected: int
    load_max_call_s: float
    workers_alive_zero_restarts: bool
    acknowledged_tasks: int
    acknowledged_workflows: int
    primary_killed_fenced: bool
    standby_promoted_new_timeline: bool
    acknowledged_tasks_preserved: int
    acknowledged_workflows_preserved: int
    acknowledged_results_exact: bool
    history_check_passed: bool
    setup_failed: bool
    post_fault_error: str | None


def decide_sync_replication_load_verdict(obs: SyncReplicationLoadObservation) -> Tier2VerdictDecision:
    """Decide synchronous replication under load: typed deadlines, no stall, no acknowledged write lost."""
    if obs.setup_failed:
        return Tier2VerdictDecision(Verdict.SETUP_FAILED, SyncReplicationLoadReason.SETUP_FAILED.value)
    if obs.post_fault_error is not None:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            SyncReplicationLoadReason.POST_FAULT_HARNESS_ERROR.value,
        )
    if not obs.sync_ready_before_faults:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            SyncReplicationLoadReason.SYNC_PRECONDITION_NOT_MET.value,
        )
    if not obs.standby_stopped_proven or not obs.standby_absent_during_stop_hold:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            SyncReplicationLoadReason.STANDBY_STOP_NOT_PROVEN.value,
        )
    if not obs.standby_returned_after_stop:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            SyncReplicationLoadReason.STANDBY_RETURN_NOT_PROVEN.value,
        )
    if not obs.proxy_cut_proven or not obs.proxy_stuck_absent_during_cut_hold:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            SyncReplicationLoadReason.PROXY_CUT_NOT_PROVEN.value,
        )
    if not obs.proxy_returned_after_cut:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            SyncReplicationLoadReason.PROXY_RETURN_NOT_PROVEN.value,
        )
    phases = (obs.stopped_phase, obs.cut_phase)
    proof = (
        f'deadline(end={obs.bounds.end_write_deadline_ms}ms,producer={obs.bounds.producer_deadline_s:g}s), '
        f'phases(ended/past bound: '
        f'stop=worker[{obs.stopped_phase.worker_ended}/{obs.stopped_phase.worker_waits_past_bound}],'
        f'producer[{obs.stopped_phase.producer_ended}/{obs.stopped_phase.producer_waits_past_bound}]; '
        f'cut=worker[{obs.cut_phase.worker_ended}/{obs.cut_phase.worker_waits_past_bound}],'
        f'producer[{obs.cut_phase.producer_ended}/{obs.cut_phase.producer_waits_past_bound}]), '
        f'max_waiter_s=({obs.stopped_phase.max_waiter_wait_s},{obs.cut_phase.max_waiter_wait_s}), '
        f'staged(stop_tasks={obs.stopped_staged_tasks_completed}/{obs.staged_tasks_per_phase},'
        f'stop_wf={obs.stopped_staged_workflow_completed},'
        f'cut_tasks={obs.cut_staged_tasks_completed}/{obs.staged_tasks_per_phase},'
        f'cut_wf={obs.cut_staged_workflow_completed}), '
        f'load(sends={obs.load_send_outcomes},send_unexpected={obs.load_send_unexpected},'
        f'starts={obs.load_start_outcomes},start_unexpected={obs.load_start_unexpected},'
        f'max_call_s={obs.load_max_call_s:.3f}), workers_alive={obs.workers_alive_zero_restarts}, '
        f'failover(fenced={obs.primary_killed_fenced},promoted={obs.standby_promoted_new_timeline},'
        f'tasks={obs.acknowledged_tasks_preserved}/{obs.acknowledged_tasks},'
        f'workflows={obs.acknowledged_workflows_preserved}/{obs.acknowledged_workflows},'
        f'exact={obs.acknowledged_results_exact},history={obs.history_check_passed})'
    )
    if any(phase.worker_samples == 0 or phase.producer_samples == 0 for phase in phases):
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            SyncReplicationLoadReason.WAITER_SAMPLE_NOT_PROVEN.value,
            fault_proof=proof,
        )
    if obs.load_send_outcomes == 0 or obs.load_start_outcomes == 0:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            SyncReplicationLoadReason.WORKLOAD_NOT_LOADED.value,
            fault_proof=proof,
        )
    if any(phase.worker_ended > 0 or phase.producer_ended > 0 for phase in phases):
        return Tier2VerdictDecision(
            Verdict.RED,
            SyncReplicationLoadReason.COMMIT_ENDED_WITHOUT_STANDBY.value,
            fault_proof=proof,
        )
    if any(phase.worker_waits_past_bound < 1 for phase in phases):
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            SyncReplicationLoadReason.END_WRITE_WAITERS_NOT_PROVEN.value,
            fault_proof=proof,
        )
    if any(phase.producer_waits_past_bound < 1 for phase in phases):
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            SyncReplicationLoadReason.PRODUCER_WAITERS_NOT_PROVEN.value,
            fault_proof=proof,
        )
    if obs.load_send_unexpected > 0 or obs.load_start_unexpected > 0:
        return Tier2VerdictDecision(
            Verdict.RED,
            SyncReplicationLoadReason.LOAD_CALL_UNEXPECTED_EXCEPTION.value,
            fault_proof=proof,
        )
    if obs.load_max_call_s > (
        obs.bounds.producer_deadline_s + obs.bounds.load_call_return_allowance_s
    ):
        return Tier2VerdictDecision(
            Verdict.RED,
            SyncReplicationLoadReason.LOAD_CALL_EXCEEDED_DEADLINE.value,
            fault_proof=proof,
        )
    if not obs.workers_alive_zero_restarts:
        return Tier2VerdictDecision(
            Verdict.RED,
            SyncReplicationLoadReason.WORKER_STALLED_PAST_BOUND.value,
            fault_proof=proof,
        )
    if (
        obs.stopped_staged_tasks_completed < obs.staged_tasks_per_phase
        or obs.cut_staged_tasks_completed < obs.staged_tasks_per_phase
        or not obs.stopped_staged_workflow_completed
        or not obs.cut_staged_workflow_completed
    ):
        return Tier2VerdictDecision(
            Verdict.RED,
            SyncReplicationLoadReason.STAGED_WORK_NOT_COMPLETED.value,
            fault_proof=proof,
        )
    if not obs.primary_killed_fenced:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            SyncReplicationLoadReason.PRIMARY_FENCE_BROKEN.value,
            fault_proof=proof,
        )
    if not obs.standby_promoted_new_timeline:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            SyncReplicationLoadReason.STANDBY_PROMOTION_NOT_PROVEN.value,
            fault_proof=proof,
        )
    if (
        obs.acknowledged_tasks_preserved < obs.acknowledged_tasks
        or obs.acknowledged_workflows_preserved < obs.acknowledged_workflows
    ):
        return Tier2VerdictDecision(
            Verdict.RED,
            SyncReplicationLoadReason.ACKNOWLEDGED_WRITE_LOST.value,
            fault_proof=proof,
        )
    if not obs.acknowledged_results_exact:
        return Tier2VerdictDecision(
            Verdict.RED,
            SyncReplicationLoadReason.ACKNOWLEDGED_RESULT_NOT_EXACT.value,
            fault_proof=proof,
        )
    if not obs.history_check_passed:
        return Tier2VerdictDecision(
            Verdict.RED,
            SyncReplicationLoadReason.HISTORY_CHECK_FAILED.value,
            fault_proof=proof,
        )
    return Tier2VerdictDecision(
        Verdict.GREEN,
        SyncReplicationLoadReason.ALL_CHECKS_PASSED.value,
        fault_proof=proof,
    )
