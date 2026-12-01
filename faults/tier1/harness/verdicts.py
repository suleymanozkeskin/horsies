"""Pure verdict decision functions for every Tier 1 fault row.

Each row constructs a typed observation dataclass from external observables and
calls its pure ``decide_lXX_verdict`` function so every verdict branch is
directly unit-testable without Docker or PostgreSQL.
"""

from __future__ import annotations

import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from enum import Enum
from typing import Final, assert_never

from faults.tier1.harness.docker_ctl import ChildProcState
from faults.tier1.harness.report import Verdict


class L1FaultMode(str, Enum):
    """Outage injection mechanism for L1 finalize subcases."""

    REFUSE = 'refuse'
    BLACKHOLE = 'blackhole'
    PAUSE = 'pause'


class L7FaultMechanism(str, Enum):
    """Fault mechanism for L7 worker fail-closed subcases."""

    BLACKHOLE = 'blackhole'
    PAUSE = 'pause'


class TaskExecutionKind(str, Enum):
    """Execution mode exercised by a fault subcase."""

    ISOLATED = 'ISOLATED'
    SHARED_ASYNC = 'SHARED_ASYNC'
    SHARED_THREAD = 'SHARED_THREAD'


def execution_mode_matches_marker(
    mode: TaskExecutionKind,
    marker: Mapping[str, object],
) -> bool:
    """Verify runtime loop and thread observables in a task marker match ``mode``. Pure."""
    has_running_loop = marker.get('has_running_loop')
    thread_name = marker.get('thread_name')
    is_main_thread = marker.get('is_main_thread')
    if not isinstance(has_running_loop, bool):
        return False
    if not isinstance(thread_name, str) or not thread_name:
        return False
    if not isinstance(is_main_thread, bool):
        return False
    match mode:
        case TaskExecutionKind.ISOLATED:
            return (
                not has_running_loop
                and is_main_thread
                and thread_name == 'MainThread'
            )
        case TaskExecutionKind.SHARED_ASYNC:
            return has_running_loop
        case TaskExecutionKind.SHARED_THREAD:
            return (
                not has_running_loop
                and not is_main_thread
                and thread_name != 'MainThread'
            )
        case _ as unreachable:
            assert_never(unreachable)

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
    all_doc_limit_refs: tuple[str, ...] = ()


# --------------------------------------------------------------------------- #
# L1: DB outage during task finalize
# --------------------------------------------------------------------------- #


@dataclass(frozen=True, slots=True)
class L1SubcaseObservation:
    case_id: str
    fault_mode: L1FaultMode
    execution_mode: TaskExecutionKind
    batch_size: int
    outage_s: float
    outage_proven_initial: bool
    outage_proven_after_returning: bool
    outage_proven_before_restore: bool
    mode_proven: bool
    marker_ids_match_sent: bool
    effective_outage_after_last_return_s: float | None
    outage_tolerance_s: float
    returning_spread_ms: float
    max_returning_spread_ms: float
    pause_terminal_epoch_proven: bool
    completed_during_outage: bool
    terminal_during_outage: bool
    completed_count: int
    status: str
    error_code: str | None


@dataclass(frozen=True, slots=True)
class L1Observation:
    is_default_bounds: bool
    fail_closed_window_s: float
    cases: tuple[L1SubcaseObservation, ...]


def _l1_subcase_proof_label(case: L1SubcaseObservation) -> str:
    match case.fault_mode:
        case L1FaultMode.REFUSE:
            mechanism = 'toxiproxy_refuse'
        case L1FaultMode.BLACKHOLE:
            mechanism = 'toxiproxy_blackhole'
        case L1FaultMode.PAUSE:
            mechanism = 'postgres_paused=True'
        case _ as unreachable:
            assert_never(unreachable)
    return f'{case.case_id}({mechanism}/{case.execution_mode.value}x{case.batch_size})'


def decide_l01_verdict(obs: L1Observation) -> VerdictDecision:
    """Decide L1 verdict across refuse, blackhole, pause, shared-mode, and batch subcases. Pure."""
    if not obs.cases:
        return VerdictDecision(verdict=Verdict.NOT_EXERCISED)

    for case in obs.cases:
        outage_proven = (
            case.outage_proven_initial
            and case.outage_proven_after_returning
            and case.outage_proven_before_restore
        )
        if not outage_proven:
            return VerdictDecision(verdict=Verdict.INCONCLUSIVE)
        if not case.mode_proven or not case.marker_ids_match_sent:
            return VerdictDecision(verdict=Verdict.INCONCLUSIVE)
        if (
            case.effective_outage_after_last_return_s is None
            or case.effective_outage_after_last_return_s
            < (case.outage_s - case.outage_tolerance_s)
        ):
            return VerdictDecision(verdict=Verdict.INCONCLUSIVE)
        if case.batch_size > 1 and case.returning_spread_ms > case.max_returning_spread_ms:
            return VerdictDecision(verdict=Verdict.INCONCLUSIVE)
        if case.fault_mode is L1FaultMode.PAUSE and not case.pause_terminal_epoch_proven:
            return VerdictDecision(verdict=Verdict.INCONCLUSIVE)
        # Any task that already reached COMPLETED before the outage lifted missed the outage window.
        # A task reaching FAILED during the outage is not a missed window and is evaluated below.
        if case.completed_during_outage:
            return VerdictDecision(verdict=Verdict.INCONCLUSIVE)

    proof = 'outage_verified:' + ','.join(_l1_subcase_proof_label(c) for c in obs.cases)

    saw_confounded = False
    for case in obs.cases:
        succeeded = case.status == 'COMPLETED' and case.completed_count == case.batch_size
        if succeeded:
            continue
        match case.fault_mode:
            case L1FaultMode.REFUSE | L1FaultMode.BLACKHOLE | L1FaultMode.PAUSE:
                if obs.is_default_bounds or case.outage_s < obs.fail_closed_window_s:
                    return VerdictDecision(verdict=Verdict.RED, fault_proof=proof)
                saw_confounded = True
            case _ as unreachable:
                assert_never(unreachable)

    if saw_confounded:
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
    once_returning_seen: bool = True
    retry_returning_seen: bool = True


def decide_l02_verdict(obs: L2Observation) -> VerdictDecision:
    """Decide L2 verdict from pre-commit kill proof and recovery outcomes. Pure.

    Note: ``finalizing_at_set_at_kill`` / ``attempt1_finalizing_marked`` are
    diagnostic only — the 5 s upstream latency toxic holds ``mark_finalizing``
    in flight alongside the end write, so ``finalizing_at`` stays unset when
    ``SIGKILL`` drops the upstream pipe. The end-in-flight window is proven by
    ``returning_seen`` (body committed external write and returned),
    ``hit_before_commit`` (task still ``RUNNING`` at kill), and exit code 137.
    """
    both_killed_137 = (
        obs.once_kill_exit_code == SIGKILL_EXIT_CODE
        and obs.retry_kill_exit_code == SIGKILL_EXIT_CODE
    )
    fault_proven = (
        obs.once_returning_seen
        and obs.retry_returning_seen
        and obs.once_hit_before_commit
        and obs.retry_hit_before_commit
        and both_killed_137
    )
    if not fault_proven:
        return VerdictDecision(verdict=Verdict.INCONCLUSIVE)

    proof = (
        f'live_running_at_kill=True,returning_seen=True,'
        f'once_exit={obs.once_kill_exit_code},'
        f'retry_exit={obs.retry_kill_exit_code}'
    )
    once_ok = obs.once_status == 'FAILED' and obs.once_error_code == 'WORKER_CRASHED'
    retry_ok = (
        obs.retry_status == 'COMPLETED'
        and obs.retry_attempts == (1, 2)
        and obs.retry_fenced_commits == 1
    )
    if once_ok and retry_ok:
        return VerdictDecision(
            verdict=Verdict.AMBER,
            fault_proof=proof,
            doc_limit_ref=L2_DOC_LIMIT_REF,
        )
    return VerdictDecision(verdict=Verdict.RED, fault_proof=proof)


# --------------------------------------------------------------------------- #
# L3: Claim reply reset_peer and start reply reset_peer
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
    dropped_backend_count: int = 1


def decide_l03_verdict(obs: L3Observation) -> VerdictDecision:
    """Decide L3 claim-reply verdict: check toxic + dropped backends before RED. Pure."""
    if not obs.reset_toxic_proven:
        return VerdictDecision(verdict=Verdict.NOT_EXERCISED)
    if obs.dropped_backend_count < 1:
        return VerdictDecision(verdict=Verdict.INCONCLUSIVE)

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
                f'reset_peer_verified=True,dropped_backends={obs.dropped_backend_count},'
                f'unstarted_crashed={obs.unstarted_crashed_count},'
                f'orphaned_claimed={obs.orphaned_claimed_count}'
            ),
        )

    if not claim_fault_proven:
        if obs.orphaned_claimed_count == 0:
            return VerdictDecision(verdict=Verdict.NOT_EXERCISED)
        return VerdictDecision(verdict=Verdict.INCONCLUSIVE)

    proof = (
        f'reset_peer_verified=True,dropped_backends={obs.dropped_backend_count},'
        f'orphaned_claimed={obs.orphaned_claimed_count},'
        f'multi_claim_reclaimed={obs.multi_claim_reclaim_count},'
        f'min_reclaim_delay_s={obs.min_reclaim_delay_s}'
    )
    if obs.completed_tasks == obs.total_tasks and obs.worker_running:
        return VerdictDecision(verdict=Verdict.GREEN, fault_proof=proof)
    return VerdictDecision(verdict=Verdict.RED, fault_proof=proof)


@dataclass(frozen=True, slots=True)
class L3StartReplyObservation:
    total_tasks: int
    completed_tasks: int
    worker_running: bool
    reset_toxic_proven: bool
    dropped_backend_count: int
    unstarted_running_observed_count: int
    unstarted_crashed_count: int
    double_body_run_count: int


def decide_l3_start_reply_verdict(obs: L3StartReplyObservation) -> VerdictDecision:
    """Decide lost-start-reply verdict (`horsies_start_attempt` reply reset after commit). Pure."""
    if obs.total_tasks <= 0 or not obs.reset_toxic_proven:
        return VerdictDecision(verdict=Verdict.NOT_EXERCISED)
    if obs.dropped_backend_count < 1:
        return VerdictDecision(verdict=Verdict.INCONCLUSIVE)

    proof = (
        f'reset_peer_verified=True,dropped_backends={obs.dropped_backend_count},'
        f'unstarted_running_observed={obs.unstarted_running_observed_count},'
        f'unstarted_crashed={obs.unstarted_crashed_count},'
        f'double_body_runs={obs.double_body_run_count}'
    )
    if obs.unstarted_crashed_count > 0:
        return VerdictDecision(verdict=Verdict.RED, fault_proof=proof)
    if obs.unstarted_running_observed_count <= 0:
        return VerdictDecision(verdict=Verdict.NOT_EXERCISED)
    ok = (
        obs.completed_tasks == obs.total_tasks
        and obs.double_body_run_count == 0
        and obs.worker_running
    )
    return VerdictDecision(
        verdict=Verdict.GREEN if ok else Verdict.RED,
        fault_proof=proof,
    )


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
class L5SubcaseObservation:
    case_id: str
    execution_mode: TaskExecutionKind
    retryable: bool
    mode_proven: bool
    child_running_while_stopped: bool
    attempt2_entry_seen: bool
    attempt2_distinct_host: bool
    attempt2_token_strictly_greater: bool
    status: str
    error_code: str | None
    post_sigcont_status: str
    post_sigcont_attempts: tuple[int, ...]
    attempts: tuple[int, ...]
    committed_attempts: tuple[int, ...]
    refused_attempts: tuple[int, ...]
    unfenced_attempts: tuple[int, ...]
    attempt1_finished_while_parent_stopped: bool
    attempt1_resumed_while_parent_stopped: bool


@dataclass(frozen=True, slots=True)
class L5Observation:
    parent_stopped_proven: bool
    post_sigcont_worker_running: bool
    post_sigcont_worker_exit_code: int | None
    subcases: tuple[L5SubcaseObservation, ...]


def decide_l05_verdict(obs: L5Observation) -> VerdictDecision:
    """Decide L5 verdict across execution modes, default policy, and post-SIGCONT exit. Pure.

    Note:
        Under current worker behavior, the ``GREEN`` branch is unreachable for
        retryable subcases because the unfrozen child process resumes attempt 1
        and executes its unfenced write while the worker parent is ``SIGSTOP``d
        (producing two ``unfenced_attempts`` and
        ``attempt1_resumed_while_parent_stopped=True``). ``GREEN`` is retained
        for completeness in case a future child-side lease prevents attempt 1
        from resuming while its parent is stopped.
    """
    if not obs.subcases:
        return VerdictDecision(verdict=Verdict.NOT_EXERCISED)

    if not obs.parent_stopped_proven or any(
        not s.child_running_while_stopped or not s.mode_proven
        for s in obs.subcases
    ):
        return VerdictDecision(verdict=Verdict.INCONCLUSIVE)

    proof = (
        'parent_proc_state_T=True,subcases='
        + ','.join(
            f'{s.case_id}({s.execution_mode.value}/retry={s.retryable})'
            for s in obs.subcases
        )
    )
    post_sigcont_exit_ok = obs.post_sigcont_worker_running or (
        obs.post_sigcont_worker_exit_code in FAIL_CLOSED_EXIT_CODES
    )
    if not post_sigcont_exit_ok:
        return VerdictDecision(verdict=Verdict.RED, fault_proof=proof)

    overlap_or_zombie_observed = False
    saw_missing_attempt2_entry = False
    for sub in obs.subcases:
        if sub.retryable:
            horsies_ok = (
                sub.status == 'COMPLETED'
                and sub.attempts == (1, 2)
                and sub.post_sigcont_status == 'COMPLETED'
                and sub.post_sigcont_attempts == (1, 2)
            )
            fenced_ok = sub.committed_attempts == (2,)
            refusal_ok = (not sub.attempt1_finished_while_parent_stopped) or (
                sub.refused_attempts == (1,)
            )
            if not (horsies_ok and fenced_ok and refusal_ok):
                return VerdictDecision(verdict=Verdict.RED, fault_proof=proof)
            if not sub.attempt2_entry_seen:
                saw_missing_attempt2_entry = True
                continue
            if not (sub.attempt2_distinct_host and sub.attempt2_token_strictly_greater):
                return VerdictDecision(verdict=Verdict.RED, fault_proof=proof)
            if (
                len(sub.unfenced_attempts) > 1
                or sub.attempt1_finished_while_parent_stopped
                or sub.attempt1_resumed_while_parent_stopped
            ):
                overlap_or_zombie_observed = True
        else:
            horsies_ok = (
                sub.status == 'FAILED'
                and sub.error_code == 'WORKER_CRASHED'
                and sub.attempts == (1,)
                and sub.post_sigcont_status == 'FAILED'
                and sub.post_sigcont_attempts == (1,)
            )
            fenced_ok = len(sub.committed_attempts) <= 1 and all(
                attempt == 1 for attempt in sub.committed_attempts
            )
            no_second_attempt_unfenced = all(
                attempt == 1 for attempt in sub.unfenced_attempts
            )
            if not (
                horsies_ok
                and fenced_ok
                and no_second_attempt_unfenced
                and not sub.attempt2_entry_seen
            ):
                return VerdictDecision(verdict=Verdict.RED, fault_proof=proof)
            if (
                sub.attempt1_finished_while_parent_stopped
                or sub.attempt1_resumed_while_parent_stopped
            ):
                overlap_or_zombie_observed = True

    if saw_missing_attempt2_entry:
        return VerdictDecision(verdict=Verdict.INCONCLUSIVE)

    if overlap_or_zombie_observed:
        return VerdictDecision(
            verdict=Verdict.AMBER,
            fault_proof=proof,
            doc_limit_ref=L5_DOC_LIMIT_REF,
        )
    return VerdictDecision(verdict=Verdict.GREEN, fault_proof=proof)


# --------------------------------------------------------------------------- #
# L7: Network blackhole & frozen PostgreSQL server (docker pause)
# --------------------------------------------------------------------------- #


@dataclass(frozen=True, slots=True)
class L7SubcaseObservation:
    case_id: str
    mechanism: L7FaultMechanism
    fault_proven: bool
    liveness_path_reachable: bool
    worker_exited_during_fault: bool
    worker_exit_code: int | None
    time_to_worker_exit_s: float | None
    liveness_exit_upper_bound_s: float
    child_process_gone_during_fault: bool
    attempt1_finished_normally: bool
    child_stopped_after_fault_s: float | None
    child_kill_upper_bound_s: float
    reaper_running_after_fault: bool
    recovered_status: str
    attempts: tuple[int, ...]
    zero_overlap: bool


@dataclass(frozen=True, slots=True)
class L7Observation:
    subcases: tuple[L7SubcaseObservation, ...]


def _l7_subcase_proof_label(sub: L7SubcaseObservation) -> str:
    match sub.mechanism:
        case L7FaultMechanism.BLACKHOLE:
            kind = 'blackhole_toxic_verified=True'
        case L7FaultMechanism.PAUSE:
            kind = 'postgres_paused=True'
        case _ as unreachable:
            assert_never(unreachable)
    return (
        f'{sub.case_id}({kind},proc_gone={sub.child_process_gone_during_fault},'
        f'child_stopped_s={sub.child_stopped_after_fault_s})'
    )


def decide_l07_verdict(obs: L7Observation) -> VerdictDecision:
    """Decide L7 verdict across blackhole and frozen-server (docker pause) subcases. Pure."""
    if not obs.subcases:
        return VerdictDecision(verdict=Verdict.NOT_EXERCISED)

    if any(not sub.fault_proven for sub in obs.subcases):
        return VerdictDecision(verdict=Verdict.INCONCLUSIVE)

    proof = ';'.join(_l7_subcase_proof_label(sub) for sub in obs.subcases)
    saw_inconclusive = False

    for sub in obs.subcases:
        child_killed_in_bounds = (
            sub.child_process_gone_during_fault
            and not sub.attempt1_finished_normally
            and sub.child_stopped_after_fault_s is not None
            and 0.0 <= sub.child_stopped_after_fault_s <= sub.child_kill_upper_bound_s
        )
        recovered_ok = (
            sub.recovered_status == 'COMPLETED'
            and sub.attempts == (1, 2)
            and sub.reaper_running_after_fault
        )
        if sub.liveness_path_reachable:
            exit_in_bounds = (
                sub.worker_exited_during_fault
                and sub.worker_exit_code == 79
                and sub.time_to_worker_exit_s is not None
                and sub.time_to_worker_exit_s <= sub.liveness_exit_upper_bound_s
            )
            if not (exit_in_bounds and child_killed_in_bounds and recovered_ok and sub.zero_overlap):
                return VerdictDecision(verdict=Verdict.RED, fault_proof=proof)
        else:
            # Profile does not isolate liveness exit-79 from the runner-heartbeat watchdog (W - I <= RB).
            fast_ok = (
                child_killed_in_bounds
                and recovered_ok
                and sub.zero_overlap
                and sub.worker_exit_code in FAIL_CLOSED_EXIT_CODES
            )
            if not fast_ok:
                return VerdictDecision(verdict=Verdict.RED, fault_proof=proof)
            saw_inconclusive = True

    if saw_inconclusive:
        return VerdictDecision(verdict=Verdict.INCONCLUSIVE)
    return VerdictDecision(verdict=Verdict.GREEN, fault_proof=proof)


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


# --------------------------------------------------------------------------- #
# L36: Downstream reset_peer on finalize (all modes + batch) and phase-2 replies
# --------------------------------------------------------------------------- #

L36_MIN_TASK_OVERLAP_FRACTION: Final = 0.5
L36_MIN_WORKFLOW_OVERLAP_FRACTION: Final = 0.5
L36_MIN_BATCH_COALESCED_ROWS: Final = 2


@dataclass(frozen=True, slots=True)
class L36TaskBurstObservation:
    case_id: str
    execution_mode: TaskExecutionKind
    batch_size: int
    toxicity: float
    toxic_proven_initial: bool
    toxic_proven_after_returning: bool
    toxic_proven_before_clear: bool
    mode_proven: bool
    marker_ids_match_sent: bool
    returning_spread_ms: float
    max_returning_spread_ms: float
    dropped_backend_count: int
    tasks_committed_in_window: int
    min_overlap_fraction: float
    warmup_max_same_commit_batch: int
    max_same_commit_batch_in_window: int
    requires_batch_proof: bool
    completed_count: int
    failed_count: int
    worker_crashed_count: int
    payload_mismatch_count: int
    max_attempts: int
    worker_running_after: bool


@dataclass(frozen=True, slots=True)
class L36WorkflowBurstObservation:
    workflow_count: int
    promote_workflow_count: int
    iso_workflow_count: int
    expected_total_tasks: int
    observed_total_tasks: int
    wf_toxicity: float
    toxic_proven_initial: bool
    toxic_proven_before_clear: bool
    pre_fault_mode_proven: bool
    post_fault_mode_proven: bool
    promote_dropped_backend_count: int
    iso_dropped_backend_count: int
    promote_workflows_overlapped: int
    iso_workflows_overlapped: int
    min_overlap_fraction: float
    promote_dependents_started_after_clear: bool
    iso_dependents_started_after_clear: bool
    completed_workflows: int
    output_mismatch_count: int
    failed_task_count: int
    worker_crashed_count: int
    max_task_attempts: int
    worker_running_after: bool


@dataclass(frozen=True, slots=True)
class L36Observation:
    task_bursts: tuple[L36TaskBurstObservation, ...]
    workflow_burst: L36WorkflowBurstObservation | None


def _min_overlapped_count(total: int, fraction: float) -> int:
    """Minimum integer count satisfying ``count / total >= fraction``. Pure."""
    if total <= 0:
        return 0
    return max(1, math.ceil(total * fraction))


def decide_l36_verdict(obs: L36Observation) -> VerdictDecision:
    """Decide L36 verdict requiring public-timestamp overlap proof before RED. Pure."""
    if not obs.task_bursts or obs.workflow_burst is None:
        return VerdictDecision(verdict=Verdict.NOT_EXERCISED)

    wf = obs.workflow_burst

    # 1. Prove fault overlap strictly from public timestamps (and batch coalescing for batch64),
    #    with dropped_backend_count as supporting evidence, BEFORE evaluating RED so resets on
    #    non-target replies (claim/heartbeat/start) become INCONCLUSIVE, never an L36 RED.
    for case in obs.task_bursts:
        toxic_proven = (
            case.toxic_proven_initial
            and case.toxic_proven_after_returning
            and case.toxic_proven_before_clear
        )
        if not (toxic_proven and case.mode_proven and case.marker_ids_match_sent):
            return VerdictDecision(verdict=Verdict.INCONCLUSIVE)
        if case.batch_size > 1 and case.returning_spread_ms > case.max_returning_spread_ms:
            return VerdictDecision(verdict=Verdict.INCONCLUSIVE)
        if case.dropped_backend_count < 1:
            return VerdictDecision(verdict=Verdict.INCONCLUSIVE)
        required_tasks = _min_overlapped_count(case.batch_size, case.min_overlap_fraction)
        if case.tasks_committed_in_window < required_tasks:
            return VerdictDecision(verdict=Verdict.INCONCLUSIVE)
        if case.requires_batch_proof and (
            case.warmup_max_same_commit_batch < L36_MIN_BATCH_COALESCED_ROWS
            or case.max_same_commit_batch_in_window < L36_MIN_BATCH_COALESCED_ROWS
        ):
            return VerdictDecision(verdict=Verdict.INCONCLUSIVE)

    if not (wf.toxic_proven_initial and wf.toxic_proven_before_clear and wf.pre_fault_mode_proven):
        return VerdictDecision(verdict=Verdict.INCONCLUSIVE)
    if wf.promote_dropped_backend_count < 1 or wf.iso_dropped_backend_count < 1:
        return VerdictDecision(verdict=Verdict.INCONCLUSIVE)
    required_promote = _min_overlapped_count(wf.promote_workflow_count, wf.min_overlap_fraction)
    required_iso = _min_overlapped_count(wf.iso_workflow_count, wf.min_overlap_fraction)
    if wf.promote_workflows_overlapped < required_promote:
        return VerdictDecision(verdict=Verdict.INCONCLUSIVE)
    if wf.iso_workflows_overlapped < required_iso:
        return VerdictDecision(verdict=Verdict.INCONCLUSIVE)
    if not (wf.promote_dependents_started_after_clear and wf.iso_dependents_started_after_clear):
        return VerdictDecision(verdict=Verdict.INCONCLUSIVE)

    burst_labels = [
        f'{c.case_id}({c.execution_mode.value}x{c.batch_size},'
        f'toxicity={c.toxicity:g},'
        f'overlapped={c.tasks_committed_in_window}/{c.batch_size},'
        f'max_batch={c.max_same_commit_batch_in_window},'
        f'dropped_pg={c.dropped_backend_count})'
        for c in obs.task_bursts
    ]
    proof = (
        'reset_peer_verified:'
        + ','.join(burst_labels)
        + f';wf(toxicity={wf.wf_toxicity:g},'
        + f'promote_overlapped={wf.promote_workflows_overlapped}/{wf.promote_workflow_count},'
        + f'promote_dropped_pg={wf.promote_dropped_backend_count},'
        + f'iso_overlapped={wf.iso_workflows_overlapped}/{wf.iso_workflow_count},'
        + f'iso_dropped_pg={wf.iso_dropped_backend_count},'
        + 'no_dep_start_in_window=True)'
    )

    # 2. Overlap is empirically proven: any product failure is RED.
    for case in obs.task_bursts:
        task_ok = (
            case.completed_count == case.batch_size
            and case.failed_count == 0
            and case.worker_crashed_count == 0
            and case.payload_mismatch_count == 0
            and case.max_attempts == 1
            and case.worker_running_after
        )
        if not task_ok:
            return VerdictDecision(verdict=Verdict.RED, fault_proof=proof)

    wf_ok = (
        wf.completed_workflows == wf.workflow_count
        and wf.output_mismatch_count == 0
        and wf.observed_total_tasks == wf.expected_total_tasks
        and wf.failed_task_count == 0
        and wf.worker_crashed_count == 0
        and wf.max_task_attempts == 1
        and wf.worker_running_after
    )
    if not wf_ok:
        return VerdictDecision(verdict=Verdict.RED, fault_proof=proof)

    if not wf.post_fault_mode_proven:
        return VerdictDecision(verdict=Verdict.INCONCLUSIVE)

    return VerdictDecision(verdict=Verdict.GREEN, fault_proof=proof)


# --------------------------------------------------------------------------- #
# L37: Rust and TypeScript worker images (L2, L3-claim, L3-start, L5)
# --------------------------------------------------------------------------- #

RUST_SEAT_THREAD_NAME: Final = 'horsies-child-seat'


class L37Client(str, Enum):
    """Closed set of non-Python client families exercised by L37."""

    RUST = 'rust'
    TYPESCRIPT = 'typescript'


def client_execution_mode_matches_marker(
    client: L37Client,
    mode: TaskExecutionKind,
    marker: Mapping[str, object],
    live_execution: str | None,
) -> bool:
    """Verify execution mode honesty for Rust and TypeScript L37 task markers. Pure.

    Observables checked per client:
    - Rust: ``SHARED_THREAD`` runs on a dedicated OS seat thread named
      ``horsies-child-seat`` with no Tokio runtime (``has_running_loop == False``);
      ``ISOLATED`` (``#[blocking_task]`` via ``spawn_blocking``) and
      ``SHARED_ASYNC`` both run inside the child's Tokio runtime
      (``has_running_loop == True`` and ``thread_name != 'horsies-child-seat'``),
      separated by ``body_kind`` (``blocking`` vs ``async``), distinct child PIDs
      in L5, and public ``TaskDetail.execution``.
    - TypeScript: ``SHARED_THREAD`` runs inside a Node ``worker_threads`` isolate
      (``not is_main_thread and thread_id > 0``). Both ``ISOLATED`` and
      ``SHARED_ASYNC`` execute on their child process's main event loop
      (``is_main_thread and thread_id == 0``), so the independent runtime proof
      separating them is the public ``TaskDetail.execution`` field together with
      distinct child PIDs in L5.
    """
    if not isinstance(client, L37Client):
        return False
    if live_execution != mode.value:
        return False
    if marker.get('mode_tag') != mode.value:
        return False
    match client:
        case L37Client.RUST:
            has_loop = marker.get('has_running_loop')
            thread_name = marker.get('thread_name')
            body_kind = marker.get('body_kind')
            if not isinstance(has_loop, bool):
                return False
            if not isinstance(thread_name, str) or not thread_name:
                return False
            match mode:
                case TaskExecutionKind.ISOLATED:
                    return (
                        body_kind == 'blocking'
                        and has_loop
                        and thread_name != RUST_SEAT_THREAD_NAME
                    )
                case TaskExecutionKind.SHARED_ASYNC:
                    return (
                        body_kind == 'async'
                        and has_loop
                        and thread_name != RUST_SEAT_THREAD_NAME
                    )
                case TaskExecutionKind.SHARED_THREAD:
                    return (
                        body_kind == 'blocking'
                        and not has_loop
                        and thread_name == RUST_SEAT_THREAD_NAME
                    )
                case _ as unreachable:
                    assert_never(unreachable)
        case L37Client.TYPESCRIPT:
            is_main = marker.get('is_main_thread')
            thread_id = marker.get('thread_id')
            if (
                not isinstance(is_main, bool)
                or not isinstance(thread_id, int)
                or isinstance(thread_id, bool)
            ):
                return False
            match mode:
                case TaskExecutionKind.ISOLATED | TaskExecutionKind.SHARED_ASYNC:
                    return is_main and thread_id == 0
                case TaskExecutionKind.SHARED_THREAD:
                    return (not is_main) and thread_id > 0
                case _ as unreachable:
                    assert_never(unreachable)
        case _ as unreachable:
            assert_never(unreachable)


@dataclass(frozen=True, slots=True)
class L37ClientSuiteObservation:
    client: L37Client
    l2: L2Observation
    l3: L3Observation
    l5: L5Observation
    l3_start: L3StartReplyObservation | None = None
    setup_failed: bool = False


@dataclass(frozen=True, slots=True)
class L37Observation:
    suites: tuple[L37ClientSuiteObservation, ...]


def decide_l37_verdict(obs: L37Observation) -> VerdictDecision:
    """Combine Rust and TypeScript L37 sub-decisions under strict rollup precedence. Pure.

    Precedence: ``RED`` > ``SETUP_FAILED`` > ``INCONCLUSIVE`` > ``NOT_EXERCISED`` >
    ``AMBER`` > ``GREEN``. All unique AMBER ``doc_limit_ref`` values are preserved in
    ``all_doc_limit_refs``; an AMBER decision lacking any ``doc_limit_ref`` fails
    closed as ``RED``.
    """
    if not obs.suites:
        return VerdictDecision(verdict=Verdict.NOT_EXERCISED)

    sub_decisions: list[tuple[str, VerdictDecision]] = []
    for suite in obs.suites:
        name = suite.client.value
        if suite.setup_failed:
            sub_decisions.append((f'{name}_setup', VerdictDecision(verdict=Verdict.SETUP_FAILED)))
            continue
        sub_decisions.append((f'{name}_l2', decide_l02_verdict(suite.l2)))
        sub_decisions.append((f'{name}_l3_claim', decide_l03_verdict(suite.l3)))
        if suite.l3_start is not None:
            sub_decisions.append(
                (f'{name}_l3_start', decide_l3_start_reply_verdict(suite.l3_start)),
            )
        sub_decisions.append((f'{name}_l5', decide_l05_verdict(suite.l5)))

    proof_parts = [
        f'{label}={dec.verdict.value}({dec.fault_proof})'
        for label, dec in sub_decisions
        if dec.fault_proof
    ]
    combined_proof = ';'.join(proof_parts) if proof_parts else None

    red_parts = [
        f'{label}=RED({dec.fault_proof})'
        for label, dec in sub_decisions
        if dec.verdict is Verdict.RED and dec.fault_proof
    ]
    if any(dec.verdict is Verdict.RED for _, dec in sub_decisions):
        return VerdictDecision(
            verdict=Verdict.RED,
            fault_proof=';'.join(red_parts) if red_parts else combined_proof,
        )
    if any(dec.verdict is Verdict.SETUP_FAILED for _, dec in sub_decisions):
        return VerdictDecision(verdict=Verdict.SETUP_FAILED)
    if any(dec.verdict is Verdict.INCONCLUSIVE for _, dec in sub_decisions):
        return VerdictDecision(verdict=Verdict.INCONCLUSIVE)
    if any(dec.verdict is Verdict.NOT_EXERCISED for _, dec in sub_decisions):
        return VerdictDecision(verdict=Verdict.NOT_EXERCISED)

    amber_refs = tuple(
        dict.fromkeys(
            dec.doc_limit_ref
            for _, dec in sub_decisions
            if dec.verdict is Verdict.AMBER and dec.doc_limit_ref
        ),
    )
    if any(dec.verdict is Verdict.AMBER for _, dec in sub_decisions):
        if not amber_refs:
            return VerdictDecision(
                verdict=Verdict.RED,
                fault_proof=combined_proof or 'amber_missing_doc_limit_ref',
            )
        return VerdictDecision(
            verdict=Verdict.AMBER,
            fault_proof=combined_proof,
            doc_limit_ref=amber_refs[0],
            all_doc_limit_refs=amber_refs,
        )

    return VerdictDecision(verdict=Verdict.GREEN, fault_proof=combined_proof)


# --------------------------------------------------------------------------- #
# L38: SIGKILL worker parent after workflow phase 1 commits, before phase 2
# --------------------------------------------------------------------------- #


@dataclass(frozen=True, slots=True)
class L38Observation:
    workflow_count: int
    expected_total_tasks: int
    observed_total_tasks: int
    latency_toxic_proven: bool
    pre_kill_between_phases_count: int
    post_kill_between_phases_count: int
    worker_exit_code: int | None
    completed_workflows: int
    output_mismatch_count: int
    failed_task_count: int
    held_step_a_single_attempt: bool
    held_phase2_completed_after_kill_and_grace: bool
    held_dependents_enqueued_after_kill: bool
    reaper_running_after: bool


def decide_l38_verdict(obs: L38Observation) -> VerdictDecision:
    """Decide L38 verdict requiring proven between-phases SIGKILL before RED. Pure."""
    if obs.workflow_count <= 0:
        return VerdictDecision(verdict=Verdict.NOT_EXERCISED)

    # Check fault proof BEFORE RED: missing latency hold, missing post-kill between-phases
    # state, or non-SIGKILL exit -> INCONCLUSIVE.
    fault_proven = (
        obs.latency_toxic_proven
        and obs.pre_kill_between_phases_count >= 1
        and obs.post_kill_between_phases_count >= 1
        and obs.worker_exit_code == SIGKILL_EXIT_CODE
    )
    if not fault_proven:
        return VerdictDecision(verdict=Verdict.INCONCLUSIVE)

    proof = (
        f'latency_toxic=True,pre_kill_held={obs.pre_kill_between_phases_count},'
        f'post_kill_held={obs.post_kill_between_phases_count},'
        f'worker_exit={obs.worker_exit_code}'
    )
    ok = (
        obs.completed_workflows == obs.workflow_count
        and obs.output_mismatch_count == 0
        and obs.observed_total_tasks == obs.expected_total_tasks
        and obs.failed_task_count == 0
        and obs.held_step_a_single_attempt
        and obs.held_phase2_completed_after_kill_and_grace
        and obs.held_dependents_enqueued_after_kill
        and obs.reaper_running_after
    )
    return VerdictDecision(
        verdict=Verdict.GREEN if ok else Verdict.RED,
        fault_proof=proof,
    )


# --------------------------------------------------------------------------- #
# L39: db.refuse longer than workflow_recovery_failure_limit reaper passes
# --------------------------------------------------------------------------- #


@dataclass(frozen=True, slots=True)
class L39Observation:
    workflow_count: int
    expected_total_tasks: int
    observed_total_tasks: int
    failure_limit_passes: int
    check_interval_s: float
    proxies_disabled_initial: bool
    proxies_disabled_before_restore: bool
    zero_backends_proven: bool
    running_workflows_at_outage_start: int
    running_workflows_at_outage_end: int
    elapsed_outage_s: float
    required_min_outage_s: float
    worker_running_at_outage_end: bool
    completed_workflows: int
    output_mismatch_count: int
    failed_task_count: int
    recovery_limit_reached_count: int
    worker_running_after: bool
    worker_restart_exit_codes: tuple[int, ...] = ()
    supervisor_cap_exceeded: bool = False


def decide_l39_verdict(obs: L39Observation) -> VerdictDecision:
    """Decide L39 verdict requiring proven >failure_limit db.refuse outage before RED. Pure."""
    if obs.workflow_count <= 0:
        return VerdictDecision(verdict=Verdict.NOT_EXERCISED)

    # Check fault proof BEFORE RED: outage must actually disable worker proxies, drop all
    # worker backends, span strictly > workflow_recovery_failure_limit reaper check intervals,
    # and keep workflows in RUNNING state at outage start.
    fault_proven = (
        obs.proxies_disabled_initial
        and obs.proxies_disabled_before_restore
        and obs.zero_backends_proven
        and obs.running_workflows_at_outage_start == obs.workflow_count
        and obs.elapsed_outage_s >= obs.required_min_outage_s
    )
    if not fault_proven:
        return VerdictDecision(verdict=Verdict.INCONCLUSIVE)

    estimated_intervals = (
        round(obs.elapsed_outage_s / obs.check_interval_s, 1)
        if obs.check_interval_s > 0.0
        else 0.0
    )
    proof_parts = [
        'db_refuse_proxies_disabled=True',
        'zero_worker_backends=True',
        f'outage_s={obs.elapsed_outage_s:.2f}',
        f'estimated_reaper_intervals={estimated_intervals}',
        f'limit={obs.failure_limit_passes}',
    ]
    if 79 in obs.worker_restart_exit_codes:
        proof_parts.append('fail_closed_exit_79=L39B_claim_before_regain')
    if obs.supervisor_cap_exceeded:
        proof_parts.append('supervisor_cap_exceeded=True')
    proof = ','.join(proof_parts)

    ok = (
        obs.worker_running_at_outage_end
        and obs.running_workflows_at_outage_end == obs.workflow_count
        and obs.completed_workflows == obs.workflow_count
        and obs.output_mismatch_count == 0
        and obs.observed_total_tasks == obs.expected_total_tasks
        and obs.failed_task_count == 0
        and obs.recovery_limit_reached_count == 0
        and obs.worker_running_after
        and obs.worker_restart_exit_codes == ()
        and not obs.supervisor_cap_exceeded
    )
    return VerdictDecision(
        verdict=Verdict.GREEN if ok else Verdict.RED,
        fault_proof=proof,
    )


# --------------------------------------------------------------------------- #
# L39B: No task claimed before liveness lock is regained after outage > RB
# --------------------------------------------------------------------------- #


@dataclass(frozen=True, slots=True)
class L39BObservation:
    task_count: int
    regain_bound_s: float
    notify_poll_interval_s: float
    proxies_disabled_initial: bool
    proxies_disabled_before_probe: bool
    zero_backends_initial: bool
    zero_backends_before_probe: bool
    elapsed_outage_s: float
    required_min_outage_s: float
    worker_running_at_outage_end: bool
    worker_pg_enabled_during_probe: bool
    session_proxy_disabled_during_probe: bool
    zero_session_backends_during_probe: bool
    worker_pg_reconnected_during_probe: bool
    probe_elapsed_s: float
    required_min_probe_s: float
    pre_outage_claim_pass_observed: bool
    claim_loop_live_during_probe: bool
    readyz_lock_not_held_during_probe: bool
    probe_claim_passes_delta: int
    tasks_claimed_before_regain: int
    worker_running_at_probe_end: bool
    worker_probe_exit_code: int | None
    liveness_regained_after_restore: bool
    post_restore_readyz_ok: bool
    post_restore_claim_pass_observed: bool
    completed_tasks: int
    failed_task_count: int
    worker_crashed_attempts: int
    max_attempts: int
    worker_running_after: bool


def decide_l39b_verdict(obs: L39BObservation) -> VerdictDecision:
    """Decide L39B verdict requiring proven post-RB pre-regain probe before RED. Pure."""
    if obs.task_count <= 0:
        return VerdictDecision(verdict=Verdict.NOT_EXERCISED)

    # Check fault proof BEFORE RED: outage must drop both proxies past regain_bound on a live
    # idle worker, then open worker-pg while keeping worker-session-pg down (0 session backends),
    # reconnect worker-pg, and prove the claim loop stayed active across >= 2 poll intervals
    # (via /livez, /readyz LockNotHeld, and pre-outage metrics) unless the worker already claimed
    # or exited early.
    worker_reached_main_db = (
        obs.worker_pg_reconnected_during_probe or obs.tasks_claimed_before_regain >= 1
    )
    probe_duration_ok = (
        not obs.worker_running_at_probe_end
        or obs.probe_elapsed_s >= obs.required_min_probe_s
    )
    claim_loop_proven = (
        not obs.worker_running_at_probe_end
        or obs.tasks_claimed_before_regain >= 1
        or (
            obs.pre_outage_claim_pass_observed
            and obs.claim_loop_live_during_probe
            and obs.readyz_lock_not_held_during_probe
        )
    )
    fault_proven = (
        obs.proxies_disabled_initial
        and obs.proxies_disabled_before_probe
        and obs.zero_backends_initial
        and obs.zero_backends_before_probe
        and obs.elapsed_outage_s >= obs.required_min_outage_s
        and obs.worker_running_at_outage_end
        and obs.worker_pg_enabled_during_probe
        and obs.session_proxy_disabled_during_probe
        and obs.zero_session_backends_during_probe
        and worker_reached_main_db
        and probe_duration_ok
        and claim_loop_proven
    )
    if not fault_proven:
        return VerdictDecision(verdict=Verdict.INCONCLUSIVE)

    proof = (
        f'outage_s={obs.elapsed_outage_s:.2f}>rb={obs.regain_bound_s:.1f},'
        f'session_down_during_probe=True,worker_pg_up=True,'
        f'poll_s={obs.notify_poll_interval_s:g},'
        f'probe_s={obs.probe_elapsed_s:.2f},'
        f'claim_loop_live={obs.claim_loop_live_during_probe},'
        f'readyz_lock_not_held={obs.readyz_lock_not_held_during_probe},'
        f'probe_claim_passes_delta={obs.probe_claim_passes_delta},'
        f'claimed_before_regain={obs.tasks_claimed_before_regain},'
        f'worker_up_at_probe_end={obs.worker_running_at_probe_end}'
    )
    ok = (
        obs.tasks_claimed_before_regain == 0
        and obs.probe_claim_passes_delta == 0
        and obs.worker_running_at_probe_end
        and obs.liveness_regained_after_restore
        and obs.post_restore_readyz_ok
        and obs.post_restore_claim_pass_observed
        and obs.completed_tasks == obs.task_count
        and obs.failed_task_count == 0
        and obs.worker_crashed_attempts == 0
        and obs.max_attempts == 1
        and obs.worker_running_after
    )
    return VerdictDecision(
        verdict=Verdict.GREEN if ok else Verdict.RED,
        fault_proof=proof,
    )


# --------------------------------------------------------------------------- #
# L40: PostgreSQL max_connections exhaustion (below W and past W)
# --------------------------------------------------------------------------- #


@dataclass(frozen=True, slots=True)
class L40BelowWObservation:
    """Short max_connections exhaustion (< fail-closed window W) during returning ISOLATED tasks."""

    exhaustion_53300_proven: bool
    worker_backends_zero_during_exhaustion: bool
    returning_during_exhaustion_count: int
    expected_returning_count: int
    hold_duration_s: float
    fail_closed_window_s: float
    producer_send_failed_retryable: bool
    worker_running_throughout: bool
    completed_single_attempt_count: int
    post_release_send_succeeded: bool
    drain_timed_out: bool = False
    setup_failed: bool = False


@dataclass(frozen=True, slots=True)
class L40PastWObservation:
    """Extended max_connections exhaustion (> fail-closed window W) during a ticking ISOLATED task."""

    exhaustion_53300_proven: bool
    worker_backends_zero_during_exhaustion: bool
    producer_send_failed_retryable: bool
    child_state_during_fault: ChildProcState
    child_gone_wall_s: float | None
    attempt2_start_wall_s: float | None
    stop_before_start_min_margin_s: float
    attempt1_finished_normally: bool
    child_stopped_after_fault_s: float | None
    child_kill_upper_bound_s: float
    worker_exited_during_fault: bool
    worker_exit_code: int | None
    recovered: bool
    recovered_status: str | None
    recovered_attempts: tuple[int, ...]
    fenced_commits: tuple[int, ...]
    post_release_send_succeeded: bool
    setup_failed: bool = False


@dataclass(frozen=True, slots=True)
class L40Observation:
    """Combined L40 observation across below-W and past-W connection exhaustion."""

    below_w: L40BelowWObservation | None
    past_w: L40PastWObservation | None


def decide_l40_verdict(obs: L40Observation) -> VerdictDecision:
    """Decide L40 verdict across below-W ride-through and past-W fail-closed exhaustion. Pure."""
    if obs.below_w is None and obs.past_w is None:
        return VerdictDecision(verdict=Verdict.SETUP_FAILED)
    if obs.below_w is None or obs.past_w is None:
        return VerdictDecision(verdict=Verdict.SETUP_FAILED)

    b = obs.below_w
    p = obs.past_w
    if b.setup_failed or p.setup_failed:
        return VerdictDecision(verdict=Verdict.SETUP_FAILED)

    # Fault proofs checked BEFORE RED.
    below_w_proven = (
        b.exhaustion_53300_proven
        and b.worker_backends_zero_during_exhaustion
        and b.expected_returning_count > 0
        and b.returning_during_exhaustion_count >= b.expected_returning_count
        and 0.0 < b.hold_duration_s < b.fail_closed_window_s
    )
    child_sample_inconclusive = (
        not p.worker_exited_during_fault
        and p.child_state_during_fault in (ChildProcState.NOT_SAMPLED, ChildProcState.PROBE_FAILED)
    )
    past_w_proven = (
        p.exhaustion_53300_proven
        and p.worker_backends_zero_during_exhaustion
        and not child_sample_inconclusive
    )
    if not (below_w_proven and past_w_proven):
        return VerdictDecision(verdict=Verdict.INCONCLUSIVE)

    stop_before_start_gap_s = (
        round(p.attempt2_start_wall_s - p.child_gone_wall_s, 3)
        if (p.child_gone_wall_s is not None and p.attempt2_start_wall_s is not None)
        else None
    )
    proof = (
        f'below_w:sqlstate53300=True,worker_backends=0,'
        f'returning={b.returning_during_exhaustion_count}/{b.expected_returning_count},'
        f'hold={b.hold_duration_s}s<{b.fail_closed_window_s}s;'
        f'past_w:sqlstate53300=True,worker_backends=0,'
        f'child_state={p.child_state_during_fault.value},'
        f'child_stop=+{p.child_stopped_after_fault_s}s,'
        f'stop_to_a2_start={stop_before_start_gap_s}s,exit={p.worker_exit_code}'
    )

    below_w_ok = (
        not b.drain_timed_out
        and b.producer_send_failed_retryable
        and b.worker_running_throughout
        and b.completed_single_attempt_count == b.expected_returning_count
        and b.post_release_send_succeeded
    )
    child_gone_proven = p.worker_exited_during_fault or p.child_state_during_fault in (
        ChildProcState.GONE,
        ChildProcState.STOPPED_OR_ZOMBIE,
    )
    child_killed_in_bounds = (
        child_gone_proven
        and not p.attempt1_finished_normally
        and p.child_stopped_after_fault_s is not None
        and 0.0 <= p.child_stopped_after_fault_s <= p.child_kill_upper_bound_s
    )
    stop_before_start_ok = (
        stop_before_start_gap_s is not None
        and stop_before_start_gap_s >= p.stop_before_start_min_margin_s
    )
    past_w_ok = (
        p.producer_send_failed_retryable
        and child_killed_in_bounds
        and stop_before_start_ok
        and p.worker_exited_during_fault
        and p.worker_exit_code in FAIL_CLOSED_EXIT_CODES
        and p.recovered
        and p.recovered_status == 'COMPLETED'
        and p.recovered_attempts == (1, 2)
        and p.fenced_commits == (2,)
        and p.post_release_send_succeeded
    )
    return VerdictDecision(
        verdict=Verdict.GREEN if (below_w_ok and past_w_ok) else Verdict.RED,
        fault_proof=proof,
    )


# --------------------------------------------------------------------------- #
# L45: Worker container CPU quota starvation with CPU-bound ISOLATED children
# --------------------------------------------------------------------------- #


@dataclass(frozen=True, slots=True)
class BeatLatenessStats:
    """Runner heartbeat interval and lateness summary across one or more tasks."""

    task_count: int
    total_beats: int
    min_beats_per_task: int
    gap_count: int
    median_gap_s: float | None
    p95_gap_s: float | None
    max_gap_s: float | None
    p95_lateness_s: float | None
    max_lateness_s: float | None


def compute_beat_lateness_stats(
    timestamps_by_task: Mapping[str, Sequence[float]],
    *,
    expected_interval_s: float,
) -> BeatLatenessStats:
    """Compute consecutive inter-beat gap and lateness stats from ordered epoch lists. Pure."""
    if not timestamps_by_task:
        return BeatLatenessStats(
            task_count=0,
            total_beats=0,
            min_beats_per_task=0,
            gap_count=0,
            median_gap_s=None,
            p95_gap_s=None,
            max_gap_s=None,
            p95_lateness_s=None,
            max_lateness_s=None,
        )

    counts: list[int] = []
    gaps: list[float] = []
    for raw_ts in timestamps_by_task.values():
        ordered = sorted(float(t) for t in raw_ts)
        counts.append(len(ordered))
        for prev, curr in zip(ordered, ordered[1:], strict=False):
            gaps.append(max(0.0, curr - prev))

    if not gaps:
        return BeatLatenessStats(
            task_count=len(counts),
            total_beats=sum(counts),
            min_beats_per_task=min(counts),
            gap_count=0,
            median_gap_s=None,
            p95_gap_s=None,
            max_gap_s=None,
            p95_lateness_s=None,
            max_lateness_s=None,
        )

    gaps.sort()
    n = len(gaps)
    median_idx = (n - 1) // 2
    p95_idx = min(n - 1, math.ceil(0.95 * n) - 1)
    median_gap = round(gaps[median_idx], 3)
    p95_gap = round(gaps[p95_idx], 3)
    max_gap = round(gaps[-1], 3)
    p95_late = round(max(0.0, p95_gap - expected_interval_s), 3)
    max_late = round(max(0.0, max_gap - expected_interval_s), 3)
    return BeatLatenessStats(
        task_count=len(counts),
        total_beats=sum(counts),
        min_beats_per_task=min(counts),
        gap_count=n,
        median_gap_s=median_gap,
        p95_gap_s=p95_gap,
        max_gap_s=max_gap,
        p95_lateness_s=p95_late,
        max_lateness_s=max_late,
    )


@dataclass(frozen=True, slots=True)
class L45Observation:
    """Worker CPU-quota starvation observation with concurrent CPU-bound ISOLATED children."""

    quota_applied_proven: bool
    cgroup_throttled_proven: bool
    children_cpu_time_proven: bool
    nr_throttled_delta: int
    throttled_usec_delta: int
    expected_tasks: int
    completed_tasks: int
    max_attempts: int
    worker_crashed_attempts: int
    worker_running_after: bool
    reaper_running_after: bool
    followup_succeeded: bool
    min_beats_per_task: int
    max_gap_s: float | None
    max_lateness_s: float | None
    fail_closed_window_s: float


def decide_l45_verdict(obs: L45Observation) -> VerdictDecision:
    """Decide L45 verdict under proven container CPU throttling and CPU-bound children. Pure."""
    if obs.expected_tasks <= 0:
        return VerdictDecision(verdict=Verdict.NOT_EXERCISED)

    if not (
        obs.quota_applied_proven
        and obs.cgroup_throttled_proven
        and obs.children_cpu_time_proven
    ):
        return VerdictDecision(verdict=Verdict.INCONCLUSIVE)

    proof = (
        f'quota_applied=True,nr_throttled_delta={obs.nr_throttled_delta},'
        f'throttled_usec_delta={obs.throttled_usec_delta},'
        f'min_beats={obs.min_beats_per_task},'
        f'max_gap_s={obs.max_gap_s},max_lateness_s={obs.max_lateness_s}'
    )

    ok = (
        obs.completed_tasks == obs.expected_tasks
        and obs.max_attempts == 1
        and obs.worker_crashed_attempts == 0
        and obs.worker_running_after
        and obs.reaper_running_after
        and obs.followup_succeeded
        and obs.min_beats_per_task >= 2
        and obs.max_gap_s is not None
        and obs.max_gap_s < obs.fail_closed_window_s
    )
    return VerdictDecision(
        verdict=Verdict.GREEN if ok else Verdict.RED,
        fault_proof=proof,
    )
