"""Pure verdict decision functions for every Tier 1 fault row.

Each row constructs a typed observation dataclass from external observables and
calls its pure ``decide_lXX_verdict`` function so every verdict branch is
directly unit-testable without Docker or PostgreSQL.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Final

from faults.tier1.harness.report import Verdict

L2_DOC_LIMIT_REF: Final = 'website/src/content/docs/workers/heartbeats-recovery.md:162-168'
L4_FAIL_CLOSED_DOC_REF: Final = 'website/src/content/docs/workers/worker-architecture.md:416'
L5_DOC_LIMIT_REF: Final = 'website/src/content/docs/workers/heartbeats-recovery.md:78'

FAIL_CLOSED_EXIT_CODES: Final[frozenset[int]] = frozenset({1, 77, 79})
L17_ALLOWED_EXIT_CODES: Final[frozenset[int]] = frozenset({1, 77})
SIGKILL_EXIT_CODE: Final = 137


@dataclass(frozen=True, slots=True)
class VerdictDecision:
    verdict: Verdict
    fault_proof: str | None = None
    doc_limit_ref: str | None = None


# --------------------------------------------------------------------------- #
# L1: DB outage during task finalize
# --------------------------------------------------------------------------- #


@dataclass(frozen=True, slots=True)
class L1SubcaseObservation:
    case_id: str
    mode: str
    outage_s: float
    proxy_outage_proven: bool
    terminal_during_outage: bool
    status: str
    error_code: str | None


@dataclass(frozen=True, slots=True)
class L1Observation:
    is_default_bounds: bool
    fail_closed_window_s: float
    cases: tuple[L1SubcaseObservation, ...]


def decide_l01_verdict(obs: L1Observation) -> VerdictDecision:
    """Decide L1 verdict across refuse and blackhole subcases. Pure."""
    if not obs.cases:
        return VerdictDecision(verdict=Verdict.NOT_EXERCISED)

    unproven = [c.case_id for c in obs.cases if not c.proxy_outage_proven]
    if unproven:
        return VerdictDecision(verdict=Verdict.INCONCLUSIVE)

    # A task that already reached COMPLETED while both proxies were cut missed the outage window.
    missed_window = [
        c.case_id
        for c in obs.cases
        if c.terminal_during_outage and c.status == 'COMPLETED'
    ]
    if missed_window:
        return VerdictDecision(verdict=Verdict.INCONCLUSIVE)

    proof = (
        'toxiproxy_outage_verified:'
        + ','.join(f'{c.case_id}({c.mode})' for c in obs.cases)
    )

    refuse_cases = [c for c in obs.cases if c.mode == 'refuse']
    blackhole_cases = [c for c in obs.cases if c.mode == 'blackhole']

    if any(c.status != 'COMPLETED' for c in refuse_cases):
        return VerdictDecision(verdict=Verdict.RED, fault_proof=proof)

    # Evaluate blackhole subcases: in default-bounds every blackhole failure is RED;
    # in fast profile, an outage longer than fail_closed_window_s is confounded unless it COMPLETED.
    for bh in blackhole_cases:
        if bh.status != 'COMPLETED':
            if obs.is_default_bounds or bh.outage_s < obs.fail_closed_window_s:
                return VerdictDecision(verdict=Verdict.RED, fault_proof=proof)
            return VerdictDecision(verdict=Verdict.INCONCLUSIVE)

    return VerdictDecision(verdict=Verdict.GREEN, fault_proof=proof)


# --------------------------------------------------------------------------- #
# L2: Worker SIGKILL during finalize
# --------------------------------------------------------------------------- #


@dataclass(frozen=True, slots=True)
class L2Observation:
    once_hit_before_commit: bool
    retry_hit_before_commit: bool
    once_kill_exit_code: int
    retry_kill_exit_code: int
    once_status: str
    once_error_code: str | None
    retry_status: str
    retry_attempts: tuple[int, ...]
    retry_fenced_commits: int


def decide_l02_verdict(obs: L2Observation) -> VerdictDecision:
    """Decide L2 verdict from pre-commit kill proof and recovery outcomes. Pure."""
    if not (obs.once_hit_before_commit and obs.retry_hit_before_commit):
        return VerdictDecision(verdict=Verdict.INCONCLUSIVE)

    proof = (
        f'live_running_at_kill=True,once_exit={obs.once_kill_exit_code},'
        f'retry_exit={obs.retry_kill_exit_code}'
    )
    both_killed_137 = (
        obs.once_kill_exit_code == SIGKILL_EXIT_CODE
        and obs.retry_kill_exit_code == SIGKILL_EXIT_CODE
    )
    once_ok = obs.once_status == 'FAILED' and obs.once_error_code == 'WORKER_CRASHED'
    retry_ok = (
        obs.retry_status == 'COMPLETED'
        and obs.retry_attempts == (1, 2)
        and obs.retry_fenced_commits == 1
    )
    if both_killed_137 and once_ok and retry_ok:
        return VerdictDecision(
            verdict=Verdict.AMBER,
            fault_proof=proof,
            doc_limit_ref=L2_DOC_LIMIT_REF,
        )
    return VerdictDecision(verdict=Verdict.RED, fault_proof=proof)


# --------------------------------------------------------------------------- #
# L3: Claim reply reset_peer
# --------------------------------------------------------------------------- #


@dataclass(frozen=True, slots=True)
class L3Observation:
    total_tasks: int
    completed_tasks: int
    worker_running: bool
    reset_toxic_proven: bool
    orphaned_claimed_count: int
    multi_claim_reclaim_count: int
    min_reclaim_delay_s: float | None
    reclaim_floor_s: float
    unstarted_crashed_count: int


def decide_l03_verdict(obs: L3Observation) -> VerdictDecision:
    """Decide L3 verdict: check fault proof first, then product outcome. Pure."""
    if not obs.reset_toxic_proven:
        return VerdictDecision(verdict=Verdict.NOT_EXERCISED)

    claim_fault_proven = (
        obs.orphaned_claimed_count > 0
        and obs.multi_claim_reclaim_count > 0
        and obs.min_reclaim_delay_s is not None
        and obs.min_reclaim_delay_s >= obs.reclaim_floor_s
    )

    if obs.unstarted_crashed_count > 0:
        return VerdictDecision(
            verdict=Verdict.RED,
            fault_proof=(
                f'reset_peer_verified=True,unstarted_crashed={obs.unstarted_crashed_count},'
                f'orphaned_claimed={obs.orphaned_claimed_count}'
            ),
        )

    if not claim_fault_proven:
        if obs.orphaned_claimed_count == 0:
            return VerdictDecision(verdict=Verdict.NOT_EXERCISED)
        return VerdictDecision(verdict=Verdict.INCONCLUSIVE)

    proof = (
        f'reset_peer_verified=True,orphaned_claimed={obs.orphaned_claimed_count},'
        f'multi_claim_reclaimed={obs.multi_claim_reclaim_count},'
        f'min_reclaim_delay_s={obs.min_reclaim_delay_s}'
    )
    if obs.completed_tasks == obs.total_tasks and obs.worker_running:
        return VerdictDecision(verdict=Verdict.GREEN, fault_proof=proof)
    return VerdictDecision(verdict=Verdict.RED, fault_proof=proof)


# --------------------------------------------------------------------------- #
# L4: PostgreSQL restart between workflow phase 1 and phase 2
# --------------------------------------------------------------------------- #


@dataclass(frozen=True, slots=True)
class L4Observation:
    trigger_proven: bool
    workflow_count: int
    completed_workflows: int
    output_mismatch_count: int
    pg_restart_s: float
    fail_closed_window_s: float
    worker_restarted: bool
    reaper_restarted: bool
    exited_codes: tuple[int, ...]
    pre_restart_phase2_pending: int
    pre_restart_completed_nodes: int


def decide_l04_verdict(obs: L4Observation) -> VerdictDecision:
    """Decide L4 verdict: trigger never reached -> NOT_EXERCISED (no restart ran). Pure."""
    if not obs.trigger_proven:
        return VerdictDecision(verdict=Verdict.NOT_EXERCISED)

    proof = (
        f'pg_restarted_mid_flight={obs.pg_restart_s}s,'
        f'pre_restart_p2={obs.pre_restart_phase2_pending},'
        f'pre_restart_nodes={obs.pre_restart_completed_nodes}'
    )
    if obs.completed_workflows != obs.workflow_count or obs.output_mismatch_count > 0:
        return VerdictDecision(verdict=Verdict.RED, fault_proof=proof)

    if obs.worker_restarted or obs.reaper_restarted:
        documented_fail_closed = (
            obs.pg_restart_s >= obs.fail_closed_window_s
            and bool(obs.exited_codes)
            and all(code in FAIL_CLOSED_EXIT_CODES for code in obs.exited_codes)
        )
        if documented_fail_closed:
            return VerdictDecision(
                verdict=Verdict.AMBER,
                fault_proof=proof,
                doc_limit_ref=L4_FAIL_CLOSED_DOC_REF,
            )
        return VerdictDecision(verdict=Verdict.RED, fault_proof=proof)

    return VerdictDecision(verdict=Verdict.GREEN, fault_proof=proof)


# --------------------------------------------------------------------------- #
# L5: Worker parent SIGSTOP (child kept running)
# --------------------------------------------------------------------------- #


@dataclass(frozen=True, slots=True)
class L5Observation:
    parent_stopped_proven: bool
    child_running_while_stopped: bool
    status: str
    attempts: tuple[int, ...]
    committed_attempts: tuple[int, ...]
    unfenced_attempts: tuple[int, ...]
    attempt1_finished_while_parent_stopped: bool
    attempt1_resumed_while_parent_stopped: bool
    post_sigcont_worker_running: bool
    post_sigcont_worker_exit_code: int | None


def decide_l05_verdict(obs: L5Observation) -> VerdictDecision:
    """Decide L5 verdict including post-SIGCONT worker exit behaviour. Pure."""
    if not (obs.parent_stopped_proven and obs.child_running_while_stopped):
        return VerdictDecision(verdict=Verdict.INCONCLUSIVE)

    proof = (
        f'parent_proc_state_T={obs.parent_stopped_proven},'
        f'child_running={obs.child_running_while_stopped}'
    )
    horsies_ok = obs.status == 'COMPLETED' and obs.attempts == (1, 2)
    fenced_ok = obs.committed_attempts == (2,)
    post_sigcont_exit_ok = obs.post_sigcont_worker_running or (
        obs.post_sigcont_worker_exit_code in FAIL_CLOSED_EXIT_CODES
    )
    if not (horsies_ok and fenced_ok and post_sigcont_exit_ok):
        return VerdictDecision(verdict=Verdict.RED, fault_proof=proof)

    overlap_observed = (
        len(obs.unfenced_attempts) > 1
        or obs.attempt1_finished_while_parent_stopped
        or obs.attempt1_resumed_while_parent_stopped
    )
    if overlap_observed:
        return VerdictDecision(
            verdict=Verdict.AMBER,
            fault_proof=proof,
            doc_limit_ref=L5_DOC_LIMIT_REF,
        )
    return VerdictDecision(verdict=Verdict.GREEN, fault_proof=proof)


# --------------------------------------------------------------------------- #
# L7: Network blackhole
# --------------------------------------------------------------------------- #


@dataclass(frozen=True, slots=True)
class L7Observation:
    blackhole_toxic_proven: bool
    liveness_path_reachable: bool
    worker_exited_during_blackhole: bool
    worker_exit_code: int | None
    time_to_worker_exit_s: float | None
    liveness_exit_upper_bound_s: float
    child_process_gone_during_blackhole: bool
    attempt1_finished_normally: bool
    child_stopped_after_blackhole_s: float | None
    child_kill_upper_bound_s: float
    recovered_status: str
    attempts: tuple[int, ...]
    zero_overlap: bool


def decide_l07_verdict(obs: L7Observation) -> VerdictDecision:
    """Decide L7 verdict with upper bounds on child kill and liveness exit-79. Pure."""
    if not obs.blackhole_toxic_proven:
        return VerdictDecision(verdict=Verdict.INCONCLUSIVE)

    proof = (
        f'blackhole_toxic_verified=True,proc_gone={obs.child_process_gone_during_blackhole},'
        f'child_stopped_s={obs.child_stopped_after_blackhole_s}'
    )
    child_killed_in_bounds = (
        obs.child_process_gone_during_blackhole
        and not obs.attempt1_finished_normally
        and obs.child_stopped_after_blackhole_s is not None
        and 0.0 <= obs.child_stopped_after_blackhole_s <= obs.child_kill_upper_bound_s
    )
    recovered_ok = obs.recovered_status == 'COMPLETED' and obs.attempts == (1, 2)

    if obs.liveness_path_reachable:
        exit_in_bounds = (
            obs.worker_exited_during_blackhole
            and obs.worker_exit_code == 79
            and obs.time_to_worker_exit_s is not None
            and obs.time_to_worker_exit_s <= obs.liveness_exit_upper_bound_s
        )
        if exit_in_bounds and child_killed_in_bounds and recovered_ok and obs.zero_overlap:
            return VerdictDecision(verdict=Verdict.GREEN, fault_proof=proof)
        return VerdictDecision(verdict=Verdict.RED, fault_proof=proof)

    # Fast profile cannot reach the compiled 60s LIVENESS_REGAIN_BOUND.
    if (
        child_killed_in_bounds
        and recovered_ok
        and obs.zero_overlap
        and obs.worker_exit_code in FAIL_CLOSED_EXIT_CODES
    ):
        return VerdictDecision(verdict=Verdict.INCONCLUSIVE)
    return VerdictDecision(verdict=Verdict.RED, fault_proof=proof)


# --------------------------------------------------------------------------- #
# L9: Producer send() downstream reset_peer
# --------------------------------------------------------------------------- #


@dataclass(frozen=True, slots=True)
class L9Observation:
    committed_before_rst_9a: bool
    committed_before_rst_9b: bool
    committed_before_rst_9c: bool
    task_count_9a: int
    same_id_9a: bool
    task_count_9b: int
    task_count_9c: int


def decide_l09_verdict(obs: L9Observation) -> VerdictDecision:
    """Decide L9 verdict requiring pre-RST commit proof in all 3 subcases. Pure."""
    all_proven = (
        obs.committed_before_rst_9a
        and obs.committed_before_rst_9b
        and obs.committed_before_rst_9c
    )
    if not all_proven:
        return VerdictDecision(verdict=Verdict.INCONCLUSIVE)

    proof = 'pre_rst_commit_verified=9a+9b+9c'
    ok_9a = obs.task_count_9a == 1 and obs.same_id_9a
    ok_9b = obs.task_count_9b == 1
    ok_9c = obs.task_count_9c == 2
    if ok_9a and ok_9b and ok_9c:
        return VerdictDecision(verdict=Verdict.GREEN, fault_proof=proof)
    return VerdictDecision(verdict=Verdict.RED, fault_proof=proof)


# --------------------------------------------------------------------------- #
# L10: Poison task os._exit(1) x21
# --------------------------------------------------------------------------- #


@dataclass(frozen=True, slots=True)
class L10Observation:
    expected_attempts: int
    marker_body_runs: int
    status: str
    error_code: str | None
    attempts: tuple[int, ...]
    worker_running: bool
    followup_succeeded: bool


def decide_l10_verdict(obs: L10Observation) -> VerdictDecision:
    """Decide L10 verdict requiring proof that child bodies executed and exited. Pure."""
    if obs.marker_body_runs == 0:
        return VerdictDecision(verdict=Verdict.INCONCLUSIVE)

    proof = f'child_os_exit_body_runs={obs.marker_body_runs}'
    expected_dense = tuple(range(1, obs.expected_attempts + 1))
    ok = (
        obs.status == 'FAILED'
        and obs.error_code == 'WORKER_CRASHED'
        and obs.attempts == expected_dense
        and obs.marker_body_runs == obs.expected_attempts
        and obs.worker_running
        and obs.followup_succeeded
    )
    return VerdictDecision(
        verdict=Verdict.GREEN if ok else Verdict.RED,
        fault_proof=proof,
    )


# --------------------------------------------------------------------------- #
# L16: Kill LISTEN backend + isolated beat-miss cancel fallback
# --------------------------------------------------------------------------- #


@dataclass(frozen=True, slots=True)
class L16Observation:
    found_listen_backend_a: bool
    terminated_a_ok: bool
    killed_pids_gone_a: bool
    listen_backends_before_cancel_a: int
    status_a: str
    error_code_a: str | None
    cancel_cause_a: str | None
    latency_a_s: float
    pre_listen_count_b: int
    listener_dropped_b: bool
    proxy_disabled_at_delivery_b: bool
    session_backends_at_delivery_b: int
    status_b: str
    error_code_b: str | None
    cancel_cause_b: str | None
    latency_b_s: float
    allowed_latency_s: float


def decide_l16_verdict(obs: L16Observation) -> VerdictDecision:
    """Decide L16 verdict: missing LISTEN precondition -> NOT_EXERCISED. Pure."""
    if not obs.found_listen_backend_a:
        return VerdictDecision(verdict=Verdict.NOT_EXERCISED)

    fault_proven_a = (
        obs.terminated_a_ok
        and obs.killed_pids_gone_a
        and obs.listen_backends_before_cancel_a == 0
    )
    beat_miss_isolated_b = (
        obs.pre_listen_count_b > 0
        and obs.listener_dropped_b
        and obs.proxy_disabled_at_delivery_b
        and obs.session_backends_at_delivery_b == 0
    )
    if not (fault_proven_a and beat_miss_isolated_b):
        return VerdictDecision(verdict=Verdict.INCONCLUSIVE)

    proof = '16a_listen_zero_before_cancel=True,16b_proxy_disabled=True,16b_session_backends=0'
    ok_a = (
        obs.status_a == 'CANCELLED'
        and obs.error_code_a == 'TASK_CANCELLED'
        and obs.cancel_cause_a == 'OPERATOR'
        and obs.latency_a_s <= obs.allowed_latency_s
    )
    ok_b = (
        obs.status_b == 'CANCELLED'
        and obs.error_code_b == 'TASK_CANCELLED'
        and obs.cancel_cause_b == 'OPERATOR'
        and obs.latency_b_s <= obs.allowed_latency_s
    )
    return VerdictDecision(
        verdict=Verdict.GREEN if (ok_a and ok_b) else Verdict.RED,
        fault_proof=proof,
    )


# --------------------------------------------------------------------------- #
# L17: LOCK TABLE horsies_tasks IN ACCESS EXCLUSIVE MODE
# --------------------------------------------------------------------------- #


@dataclass(frozen=True, slots=True)
class L17Observation:
    worker_blocked_on_lock: bool
    child_process_gone_during_lock: bool
    attempt1_done_normally: bool
    child_stopped_after_lock_s: float | None
    child_kill_upper_bound_s: float
    worker_exit_code: int | None
    recovered_status: str
    attempts: tuple[int, ...]
    worker_crashed_attempts: int


def decide_l17_verdict(obs: L17Observation) -> VerdictDecision:
    """Decide L17 verdict requiring pg_locks proof that the worker blocked on lock. Pure."""
    if not obs.worker_blocked_on_lock:
        return VerdictDecision(verdict=Verdict.INCONCLUSIVE)

    proof = (
        f'pg_locks_worker_blocked=True,proc_gone={obs.child_process_gone_during_lock},'
        f'child_stopped_s={obs.child_stopped_after_lock_s}'
    )
    child_killed_in_window = (
        obs.child_process_gone_during_lock
        and not obs.attempt1_done_normally
        and obs.child_stopped_after_lock_s is not None
        and 0.0 <= obs.child_stopped_after_lock_s <= obs.child_kill_upper_bound_s
    )
    worker_stopped_ok = obs.worker_exit_code in L17_ALLOWED_EXIT_CODES
    recovered_ok = obs.recovered_status == 'COMPLETED' and obs.attempts == (1, 2)
    if (
        child_killed_in_window
        and worker_stopped_ok
        and recovered_ok
        and obs.worker_crashed_attempts >= 1
    ):
        return VerdictDecision(verdict=Verdict.GREEN, fault_proof=proof)
    return VerdictDecision(verdict=Verdict.RED, fault_proof=proof)
