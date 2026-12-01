"""Pure verdict decision functions for Tier 2 durability fault rows (L24, L25)."""

from __future__ import annotations

from dataclasses import dataclass

from faults.tier1.app.config import LIVENESS_LOCK_LOST_EXIT_CODE
from faults.tier1.harness.report import Verdict
from faults.tier1.harness.verdicts import RecoveryEvidenceKind, VerdictDecision


@dataclass(frozen=True, slots=True)
class L24Observation:
    """Empirical observables for Fault Row L24 (synchronous failover shorter than tolerance)."""

    expected_held_tasks: int
    outage_tolerance_s: float
    outage_lower_bound_s: float
    regain_bound_s: float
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

    # Failover trigger observables
    primary_killed_fenced: bool
    primary_remained_fenced: bool
    standby_promoted: bool
    post_standby_in_recovery: bool
    post_standby_timeline: int
    proxies_disabled_during_outage: bool
    proxies_repointed_to_standby: bool
    metrics_scraped_during_outage: bool
    held_ends_observed_during_outage: int
    expected_total_held_ends_during_outage: int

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

    setup_failed: bool = False
    post_fault_error: str | None = None


def decide_l24_verdict(obs: L24Observation) -> VerdictDecision:
    """Pure verdict classifier for L24 (short synchronous failover < tolerance).

    All ``SETUP_FAILED`` and ``INCONCLUSIVE`` precondition/fault-proof checks run
    strictly before any ``RED`` check.
    """
    if obs.setup_failed:
        return VerdictDecision(Verdict.SETUP_FAILED, fault_proof='')
    if obs.post_fault_error is not None:
        return VerdictDecision(Verdict.INCONCLUSIVE, fault_proof='')

    # 1. Preconditions and fault-trigger proof (any missing proof -> INCONCLUSIVE).
    if not obs.pre_sync_primary_ready or obs.pre_primary_timeline < 1 or not obs.pre_standby_in_recovery:
        return VerdictDecision(Verdict.INCONCLUSIVE, fault_proof='')
    if not obs.pre_worker_lock_held or not obs.pre_reaper_lock_held:
        return VerdictDecision(Verdict.INCONCLUSIVE, fault_proof='')
    if obs.pre_worker_generation is None or obs.pre_reaper_generation is None:
        return VerdictDecision(Verdict.INCONCLUSIVE, fault_proof='')
    if (
        not obs.pre_completed_task_ok
        or not obs.pre_keyed_send_ok
        or not obs.pre_completed_workflow_ok
        or not obs.held_tasks_started_before_fault
        or not obs.inflight_wf_step_a_started_before_fault
    ):
        return VerdictDecision(Verdict.INCONCLUSIVE, fault_proof='')
    if not obs.primary_killed_fenced:
        return VerdictDecision(Verdict.INCONCLUSIVE, fault_proof='')
    if (
        not obs.standby_promoted
        or obs.post_standby_in_recovery
        or obs.post_standby_timeline <= obs.pre_primary_timeline
    ):
        return VerdictDecision(Verdict.INCONCLUSIVE, fault_proof='')
    if not obs.proxies_disabled_during_outage or not obs.proxies_repointed_to_standby:
        return VerdictDecision(Verdict.INCONCLUSIVE, fault_proof='')
    if (
        not obs.metrics_scraped_during_outage
        or obs.held_ends_observed_during_outage < obs.expected_total_held_ends_during_outage
    ):
        return VerdictDecision(Verdict.INCONCLUSIVE, fault_proof='')
    if (
        obs.actual_outage_s is None
        or obs.actual_outage_s < obs.outage_lower_bound_s
        or obs.actual_outage_s >= obs.outage_tolerance_s
    ):
        return VerdictDecision(Verdict.INCONCLUSIVE, fault_proof='')
    if not obs.terminal_epochs_proven:
        return VerdictDecision(Verdict.INCONCLUSIVE, fault_proof='')

    fault_proof = (
        f'primary_fenced=True, timeline={obs.pre_primary_timeline}->{obs.post_standby_timeline}, '
        f'outage={obs.actual_outage_s:.2f}s<T({obs.outage_tolerance_s:g}s), '
        f'held_ends={obs.held_ends_observed_during_outage}/{obs.expected_total_held_ends_during_outage}, '
        f'worker_gen={obs.pre_worker_generation}->{obs.post_worker_generation}, '
        f'reaper_gen={obs.pre_reaper_generation}->{obs.post_reaper_generation}'
    )

    # 2. Product durability checks (all fault proofs established above).
    if not obs.primary_remained_fenced:
        return VerdictDecision(Verdict.RED, fault_proof=fault_proof)
    if not obs.worker_stayed_running or obs.worker_restart_count != 0:
        return VerdictDecision(Verdict.RED, fault_proof=fault_proof)
    if not obs.reaper_stayed_running or obs.reaper_restart_count != 0:
        return VerdictDecision(Verdict.RED, fault_proof=fault_proof)
    if not obs.worker_regained_new_generation or not obs.reaper_regained_new_generation:
        return VerdictDecision(Verdict.RED, fault_proof=fault_proof)
    if (
        obs.liveness_regain_elapsed_s is None
        or obs.liveness_regain_elapsed_s > obs.regain_bound_s
    ):
        return VerdictDecision(Verdict.RED, fault_proof=fault_proof)
    if (
        not obs.pre_completed_task_preserved
        or not obs.pre_keyed_send_preserved
        or not obs.pre_completed_workflow_preserved
    ):
        return VerdictDecision(Verdict.RED, fault_proof=fault_proof)
    if (
        obs.held_tasks_completed_count != obs.expected_held_tasks
        or obs.held_tasks_exact_result_count != obs.expected_held_tasks
        or obs.held_tasks_single_attempt_count != obs.expected_held_tasks
        or obs.held_tasks_worker_recorded_count != obs.expected_held_tasks
        or obs.held_tasks_owner_gone_count > 0
        or obs.held_tasks_completed_before_restore_count > 0
    ):
        return VerdictDecision(Verdict.RED, fault_proof=fault_proof)
    if (
        not obs.inflight_wf_completed
        or obs.inflight_wf_completed_nodes != obs.inflight_wf_expected_nodes
        or obs.inflight_wf_duplicate_node_runs > 0
        or not obs.inflight_wf_join_output_exact
    ):
        return VerdictDecision(Verdict.RED, fault_proof=fault_proof)
    if not obs.followup_healthcheck_ok:
        return VerdictDecision(Verdict.RED, fault_proof=fault_proof)

    return VerdictDecision(Verdict.GREEN, fault_proof=fault_proof)


@dataclass(frozen=True, slots=True)
class L25Observation:
    """Empirical observables for Fault Row L25 (synchronous failover past regain bound)."""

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
    held_tasks_started_before_fault: bool
    returning_markers_match_sent: bool

    # Failover trigger + held-ends-only proof
    primary_killed_fenced: bool
    primary_remained_fenced: bool
    standby_promoted: bool
    post_standby_in_recovery: bool
    post_standby_timeline: int
    worker_proxies_disabled_during_outage: bool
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

    # Peer OWNER_GONE recovery ordering & evidence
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
    owner_gone_not_eligible_before_exit_count: int
    owner_gone_terminal_after_span_count: int
    beat_age_evidence_count: int
    evidence_kinds: tuple[RecoveryEvidenceKind, ...]

    # Post-failover zero-loss of pre-failover commits + reaper health
    pre_completed_task_preserved: bool
    pre_keyed_send_preserved: bool
    reaper_running_after: bool
    reaper_restart_count: int

    setup_failed: bool = False
    post_fault_error: str | None = None


def decide_l25_verdict(obs: L25Observation) -> VerdictDecision:
    """Pure verdict classifier for L25 (long synchronous failover > regain bound).

    Strictly enforces:
    1. ``SETUP_FAILED`` and ALL ``INCONCLUSIVE`` checks precede any ``RED`` check.
    2. Worker held ONLY finished ends (zero running child bodies) so exit 79 is isolated.
    3. Exact exit 79 within ``[exit_lower_bound_s, exit_upper_bound_s]``.
    4. Peer ``OWNER_GONE`` recovery strictly AFTER worker exit 79 and AFTER ``RB + 15s``.
    5. Zero loss of pre-failover committed transactions on the promoted synchronous standby.
    """
    if obs.setup_failed:
        return VerdictDecision(Verdict.SETUP_FAILED, fault_proof='')
    if obs.post_fault_error is not None:
        return VerdictDecision(Verdict.INCONCLUSIVE, fault_proof='')

    # 1. Preconditions and fault-trigger proof (any missing proof -> INCONCLUSIVE).
    if not obs.pre_sync_primary_ready or obs.pre_primary_timeline < 1 or not obs.pre_standby_in_recovery:
        return VerdictDecision(Verdict.INCONCLUSIVE, fault_proof='')
    if not obs.pre_worker_lock_held or not obs.pre_reaper_lock_held:
        return VerdictDecision(Verdict.INCONCLUSIVE, fault_proof='')
    if obs.pre_worker_generation is None or obs.pre_reaper_generation is None:
        return VerdictDecision(Verdict.INCONCLUSIVE, fault_proof='')
    if (
        not obs.pre_completed_task_ok
        or not obs.pre_keyed_send_ok
        or not obs.held_tasks_started_before_fault
        or not obs.returning_markers_match_sent
    ):
        return VerdictDecision(Verdict.INCONCLUSIVE, fault_proof='')
    if not obs.primary_killed_fenced:
        return VerdictDecision(Verdict.INCONCLUSIVE, fault_proof='')
    if (
        not obs.standby_promoted
        or obs.post_standby_in_recovery
        or obs.post_standby_timeline <= obs.pre_primary_timeline
    ):
        return VerdictDecision(Verdict.INCONCLUSIVE, fault_proof='')
    if not obs.worker_proxies_disabled_during_outage or not obs.reaper_repointed_and_regained_lock:
        return VerdictDecision(Verdict.INCONCLUSIVE, fault_proof='')
    if (
        obs.actual_worker_outage_s is None
        or obs.actual_worker_outage_s < obs.regain_bound_s
    ):
        return VerdictDecision(Verdict.INCONCLUSIVE, fault_proof='')
    if (
        not obs.metrics_scraped_before_exit
        or obs.held_ends_before_exit != obs.expected_held_tasks
        or obs.ended_bodies_count_before_exit != obs.expected_held_tasks
        or obs.live_tasks_at_fault != obs.expected_held_tasks
    ):
        return VerdictDecision(Verdict.INCONCLUSIVE, fault_proof='')
    if obs.worker_exited_during_fault and (
        obs.time_to_worker_exit_s is None or obs.pg_worker_exit_epoch is None
    ):
        return VerdictDecision(Verdict.INCONCLUSIVE, fault_proof='')
    if not obs.terminal_epochs_proven or obs.recovered_in_ambiguous_exit_slice_count > 0:
        return VerdictDecision(Verdict.INCONCLUSIVE, fault_proof='')
    if (
        obs.owner_gone_evidence_count == obs.expected_held_tasks
        and obs.owner_gone_lock_free_epochs_parsed_count < obs.expected_held_tasks
    ):
        return VerdictDecision(Verdict.INCONCLUSIVE, fault_proof='')

    fault_proof = (
        f'primary_fenced=True, timeline={obs.pre_primary_timeline}->{obs.post_standby_timeline}, '
        f'outage={obs.actual_worker_outage_s:.2f}s>RB({obs.regain_bound_s:g}s), '
        f'held_only={obs.held_ends_before_exit}/{obs.live_tasks_at_fault}, '
        f'exit={obs.worker_exit_code}@{obs.time_to_worker_exit_s}s, '
        f'reaper_gen={obs.pre_reaper_generation}->{obs.post_reaper_generation}'
    )

    # 2. Product durability checks.
    if not obs.primary_remained_fenced:
        return VerdictDecision(Verdict.RED, fault_proof=fault_proof)
    if not obs.pre_completed_task_preserved or not obs.pre_keyed_send_preserved:
        return VerdictDecision(Verdict.RED, fault_proof=fault_proof)
    if (
        not obs.worker_exited_during_fault
        or obs.worker_exit_code != LIVENESS_LOCK_LOST_EXIT_CODE
        or obs.worker_restart_count != 0
    ):
        return VerdictDecision(Verdict.RED, fault_proof=fault_proof)
    if (
        obs.time_to_worker_exit_s is None
        or obs.time_to_worker_exit_s < obs.exit_lower_bound_s
        or obs.time_to_worker_exit_s > obs.exit_upper_bound_s
    ):
        return VerdictDecision(Verdict.RED, fault_proof=fault_proof)
    if not obs.reaper_running_after or obs.reaper_restart_count != 0:
        return VerdictDecision(Verdict.RED, fault_proof=fault_proof)
    if obs.peer_recovered_while_worker_alive or obs.recovered_before_exit_count > 0:
        return VerdictDecision(Verdict.RED, fault_proof=fault_proof)
    if (
        obs.never_recovered_count > 0
        or obs.recovered_count != obs.expected_held_tasks
        or obs.worker_crashed_count != obs.expected_held_tasks
        or obs.single_attempt_tasks_count != obs.expected_held_tasks
        or obs.recovery_recorded_tasks_count != obs.expected_held_tasks
    ):
        return VerdictDecision(Verdict.RED, fault_proof=fault_proof)
    if (
        obs.beat_age_evidence_count > 0
        or obs.owner_gone_evidence_count != obs.expected_held_tasks
        or obs.owner_gone_not_eligible_before_exit_count != obs.expected_held_tasks
        or obs.owner_gone_terminal_after_span_count != obs.expected_held_tasks
        or obs.recovered_after_exit_count != obs.expected_held_tasks
    ):
        return VerdictDecision(Verdict.RED, fault_proof=fault_proof)

    return VerdictDecision(Verdict.GREEN, fault_proof=fault_proof)
