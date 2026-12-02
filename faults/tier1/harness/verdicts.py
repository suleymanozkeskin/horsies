"""Pure verdict decision functions for every Tier 1 fault row.

Each row constructs a typed observation dataclass from external observables and
calls its pure ``decide_lXX_verdict`` function so every verdict branch is
directly unit-testable without Docker or PostgreSQL.
"""

from __future__ import annotations

import math
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from enum import Enum
from typing import Final, assert_never

from faults.tier1.app.config import ProfileTiming
from faults.tier1.harness.db import PostgresProbeResult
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

L2_DOC_LIMIT_REF: Final = (
    'website/src/content/docs/workers/heartbeats-recovery.md#what-a-process-death-loses'
)
L4_FAIL_CLOSED_DOC_REF: Final = (
    'website/src/content/docs/workers/worker-architecture.md#what-it-handles'
)
L5_DOC_LIMIT_REF: Final = (
    'website/src/content/docs/workers/heartbeats-recovery.md#the-claim-lease-of-a-child'
)

FAIL_CLOSED_EXIT_CODES: Final[frozenset[int]] = frozenset({1, 77, 79})
L17_ALLOWED_EXIT_CODES: Final[frozenset[int]] = frozenset({1, 77})
LIVENESS_LOCK_LOST_EXIT_CODE: Final = 79
CLAIM_LEASE_ENDED_EXIT_CODE: Final = 83
SIGKILL_EXIT_CODE: Final = 137


class Attempt1EndRecord(str, Enum):
    """Closed classification of how attempt 1 of a killed task was ended."""

    CRASH_BY_RECOVERY = 'crash_by_recovery'
    CRASH_BY_WORKER = 'crash_by_worker'
    OTHER = 'other'
    MISSING = 'missing'


@dataclass(frozen=True, slots=True)
class Attempt1RecordFields:
    """Public monitoring fields of attempt 1. `None` marks a field the read model does not carry."""

    outcome: str | None
    error_code: str | None
    phases_kind: str | None
    recorded_by_kind: str | None


ATTEMPT1_CRASH_OUTCOME: Final = 'FAILED'
ATTEMPT1_CRASH_ERROR_CODE: Final = 'WORKER_CRASHED'
ATTEMPT1_CAPTURED_PHASES_KIND: Final = 'captured'
ATTEMPT1_CRASH_RECORD_BY_WRITER: Final[Mapping[str, Attempt1EndRecord]] = {
    'recovery': Attempt1EndRecord.CRASH_BY_RECOVERY,
    'worker': Attempt1EndRecord.CRASH_BY_WORKER,
}


def attempt1_record_fields(attempt: object | None) -> Attempt1RecordFields | None:
    """Read the public monitoring fields of an attempt row. `None` in, `None` out."""
    if attempt is None:
        return None
    phases = getattr(attempt, 'phases', None)
    return Attempt1RecordFields(
        outcome=getattr(attempt, 'outcome', None),
        error_code=getattr(attempt, 'error_code', None),
        phases_kind=getattr(phases, 'kind', None),
        recorded_by_kind=getattr(getattr(phases, 'recorded_by', None), 'kind', None),
    )


def classify_attempt1_end_record(fields: Attempt1RecordFields | None) -> Attempt1EndRecord:
    """Classify the attempt-1 row. Pure. `None` means no attempt-1 row exists."""
    if fields is None:
        return Attempt1EndRecord.MISSING
    is_captured_crash = (
        fields.outcome == ATTEMPT1_CRASH_OUTCOME
        and fields.error_code == ATTEMPT1_CRASH_ERROR_CODE
        and fields.phases_kind == ATTEMPT1_CAPTURED_PHASES_KIND
    )
    if not is_captured_crash:
        return Attempt1EndRecord.OTHER
    if fields.recorded_by_kind is None:
        return Attempt1EndRecord.OTHER
    return ATTEMPT1_CRASH_RECORD_BY_WRITER.get(fields.recorded_by_kind, Attempt1EndRecord.OTHER)


L40_ACCEPTED_ATTEMPT1_RECORDS: Final[frozenset[Attempt1EndRecord]] = frozenset(
    {Attempt1EndRecord.CRASH_BY_RECOVERY, Attempt1EndRecord.CRASH_BY_WORKER}
)
L44_ACCEPTED_ATTEMPT1_RECORDS: Final[frozenset[Attempt1EndRecord]] = frozenset(
    {Attempt1EndRecord.CRASH_BY_RECOVERY}
)


@dataclass(frozen=True, slots=True)
class VerdictDecision:
    verdict: Verdict
    fault_proof: str | None = None
    doc_limit_ref: str | None = None
    all_doc_limit_refs: tuple[str, ...] = ()
    reason: str | None = None


class L7VerdictReason(str, Enum):
    """Closed reason explaining every L7 verdict decision."""

    NO_SUBCASES = 'no_subcases'
    FAULT_NOT_PROVEN = 'fault_not_proven'
    CHILD_PROBE_FAILED = 'child_probe_failed'
    CHILD_NOT_SAMPLED = 'child_not_sampled'
    UNEXPECTED_WORKER_EXIT_CODE = 'unexpected_worker_exit_code'
    PROFILE_DOES_NOT_ISOLATE_EXIT_79 = 'profile_does_not_isolate_exit_79'
    PRODUCT_DEFECT = 'product_defect'
    ALL_SUBCASES_PASSED = 'all_subcases_passed'


class L16VerdictReason(str, Enum):
    """Closed reason explaining every L16 verdict decision."""

    NO_LISTEN_BACKEND = 'no_listen_backend'
    STATS_PROBE_ERROR = 'stats_probe_error'
    FAULT_NOT_PROVEN = 'fault_not_proven'
    TRACK_FUNCTIONS_DISABLED = 'track_functions_disabled'
    CONTROL_PRECONDITION_FAILED = 'control_precondition_failed'
    CONTROL_COUNTER_NOT_QUIET = 'control_counter_not_quiet'
    COUNTER_NOT_QUIET_BEFORE_CANCEL = 'counter_not_quiet_before_cancel'
    PRODUCT_DEFECT = 'product_defect'
    ALL_SUBCASES_PASSED = 'all_subcases_passed'


# --------------------------------------------------------------------------- #
# L1: DB outage during task finalize
# --------------------------------------------------------------------------- #


class L1VerdictReason(str, Enum):
    """Closed reason of every L1 sub-case and row verdict (``metrics.verdict_reason``)."""

    NO_SUBCASES = 'no_subcases'
    SETUP_FAILED = 'setup_failed'
    OUTAGE_NOT_PROVEN = 'outage_not_proven'
    MODE_NOT_PROVEN = 'mode_not_proven'
    TASK_WINDOW_NOT_PROVEN = 'task_window_not_proven'
    HELD_END_NOT_OBSERVED = 'held_end_not_observed'
    OUTAGE_LENGTH_OUT_OF_BOUNDS = 'outage_length_out_of_bounds'
    OUTAGE_EXCEEDS_PROFILE_TOLERANCE = 'outage_exceeds_profile_tolerance'
    WORKER_KILLED_EXTERNALLY = 'worker_killed_externally'
    OUTAGE_REACHES_PROFILE_FAIL_CLOSED_WINDOW = 'outage_reaches_profile_fail_closed_window'
    PRODUCT_DEFECT = 'product_defect'
    SUBCASE_PASSED = 'subcase_passed'
    ALL_SUBCASES_PASSED = 'all_subcases_passed'


# The INCONCLUSIVE reasons of a sub-case whose outage the profile cannot hold.
# A row INCONCLUSIVE names an operational reason of a sibling sub-case before these.
L1_PROFILE_LIMIT_REASONS: Final[frozenset[L1VerdictReason]] = frozenset(
    {
        L1VerdictReason.OUTAGE_EXCEEDS_PROFILE_TOLERANCE,
        L1VerdictReason.OUTAGE_REACHES_PROFILE_FAIL_CLOSED_WINDOW,
    },
)


@dataclass(frozen=True, slots=True)
class L1SubcaseDecision:
    """The verdict, its reason, and the proof fragment of one L1 sub-case."""

    verdict: Verdict
    reason: L1VerdictReason
    proof: str | None


@dataclass(frozen=True, slots=True)
class L1FaultWindowProven:
    """Every observable that places the fault in the sub-case window was proven."""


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
    terminal_epoch_proven: bool
    started_before_fault_proven: bool
    completed_during_outage: bool
    terminal_during_outage: bool
    completed_count: int
    status: str
    error_code: str | None
    attempts_total: int | None = None
    single_attempt_tasks_count: int | None = None
    verified_results_count: int | None = None
    result_mismatches_count: int = 0
    never_terminal_count: int = 0
    metrics_scraped: bool = True
    held_ends_max_during_outage: int = 1
    outage_overflow_tolerance_s: float = 5.0
    declared_tolerance_margin_s: float = 1.0
    max_db_flush_after_restore_s: float | None = 0.0
    db_flush_upper_bound_s: float = 20.0
    worker_running_after: bool = True
    worker_exit_code: int = 0
    worker_restart_count: int = 0
    pre_outage_backends_connected: bool = True
    refuse_backends_dropped_to_zero: bool = True
    refuse_backends_zero_before_restore: bool = True
    blackhole_backends_present_before_restore: bool = True
    pause_probe_initial: PostgresProbeResult = PostgresProbeResult.NO_ANSWER_WITHIN_TIMEOUT
    pause_probe_before_unpause: PostgresProbeResult = PostgresProbeResult.NO_ANSWER_WITHIN_TIMEOUT
    setup_failed: bool = False


@dataclass(frozen=True, slots=True)
class L1Observation:
    is_default_bounds: bool
    fail_closed_window_s: float
    cases: tuple[L1SubcaseObservation, ...]
    outage_tolerance_s: float | None = None
    cleanup_failed: bool = False


def _l1_subcase_proof_label(case: L1SubcaseObservation) -> str:
    match case.fault_mode:
        case L1FaultMode.REFUSE:
            mechanism = 'toxiproxy_refuse/pg_backends=0_start_and_end'
        case L1FaultMode.BLACKHOLE:
            mechanism = 'toxiproxy_blackhole/pg_backends_present'
        case L1FaultMode.PAUSE:
            mechanism = (
                f'postgres_paused=True/'
                f'probes={case.pause_probe_initial.value}+{case.pause_probe_before_unpause.value}'
            )
        case _ as unreachable:
            assert_never(unreachable)
    attempts = case.batch_size if case.attempts_total is None else case.attempts_total
    single_att = (
        case.batch_size
        if case.single_attempt_tasks_count is None
        else case.single_attempt_tasks_count
    )
    verified = (
        case.batch_size
        if case.verified_results_count is None
        else case.verified_results_count
    )
    return (
        f'{case.case_id}({mechanism}/{case.execution_mode.value}x{case.batch_size},'
        f'held_ends_max={case.held_ends_max_during_outage},'
        f'completed={case.completed_count}/{case.batch_size},'
        f'verified_results={verified}/{case.batch_size},'
        f'single_attempt={single_att}/{case.batch_size},'
        f'attempts={attempts},never_terminal={case.never_terminal_count},'
        f'worker_alive={case.worker_running_after},restarts={case.worker_restart_count})'
    )


def _l01_worker_failed_closed_past_tolerance(
    case: L1SubcaseObservation,
    *,
    outage_tolerance_s: float | None,
) -> bool:
    """The sub-case outage is longer than the profile's declared tolerance (with the
    verdict margin), and the worker ended with a fail-closed exit. A worker that
    exits closes its own backends, so their absence before restore is explained. Pure."""
    return (
        outage_tolerance_s is not None
        and (case.outage_s + case.declared_tolerance_margin_s) > outage_tolerance_s
        and not case.worker_running_after
        and case.worker_exit_code in FAIL_CLOSED_EXIT_CODES
    )


def _l01_fault_window(
    case: L1SubcaseObservation,
    *,
    outage_tolerance_s: float | None,
) -> L1FaultWindowProven | L1VerdictReason:
    """The first unproven observable of the sub-case window, in the order the row checks them. Pure.

    A blackhole keeps the worker backends open; when the sub-case outlasts the profile's
    declared tolerance and the worker failed closed, the backends are gone because the
    worker exited, and the sub-case goes on to OUTAGE_EXCEEDS_PROFILE_TOLERANCE.
    """
    outage_proven = (
        case.outage_proven_initial
        and case.outage_proven_after_returning
        and case.outage_proven_before_restore
    )
    match case.fault_mode:
        case L1FaultMode.REFUSE:
            mechanism_proven = (
                case.pre_outage_backends_connected
                and case.refuse_backends_dropped_to_zero
                and case.refuse_backends_zero_before_restore
            )
        case L1FaultMode.BLACKHOLE:
            mechanism_proven = case.pre_outage_backends_connected and (
                case.blackhole_backends_present_before_restore
                or _l01_worker_failed_closed_past_tolerance(case, outage_tolerance_s=outage_tolerance_s)
            )
        case L1FaultMode.PAUSE:
            mechanism_proven = (
                case.pause_probe_initial is PostgresProbeResult.NO_ANSWER_WITHIN_TIMEOUT
                and case.pause_probe_before_unpause is PostgresProbeResult.NO_ANSWER_WITHIN_TIMEOUT
            )
        case _ as unreachable:
            assert_never(unreachable)
    if not outage_proven or not mechanism_proven:
        return L1VerdictReason.OUTAGE_NOT_PROVEN
    if not case.mode_proven or not case.marker_ids_match_sent:
        return L1VerdictReason.MODE_NOT_PROVEN
    if not case.started_before_fault_proven or not case.terminal_epoch_proven:
        return L1VerdictReason.TASK_WINDOW_NOT_PROVEN
    if not case.metrics_scraped or case.held_ends_max_during_outage < 1:
        return L1VerdictReason.HELD_END_NOT_OBSERVED
    effective = case.effective_outage_after_last_return_s
    if (
        effective is None
        or effective < (case.outage_s - case.outage_tolerance_s)
        or effective > (case.outage_s + case.outage_overflow_tolerance_s)
    ):
        return L1VerdictReason.OUTAGE_LENGTH_OUT_OF_BOUNDS
    if (
        outage_tolerance_s is not None
        and (effective + case.declared_tolerance_margin_s) > outage_tolerance_s
    ):
        return L1VerdictReason.OUTAGE_EXCEEDS_PROFILE_TOLERANCE
    if case.batch_size > 1 and case.returning_spread_ms > case.max_returning_spread_ms:
        return L1VerdictReason.TASK_WINDOW_NOT_PROVEN
    # Any task whose PostgreSQL completed_at preceded restore missed the outage window.
    # A task reaching FAILED during the outage is not a missed window and is evaluated below.
    if case.completed_during_outage:
        return L1VerdictReason.TASK_WINDOW_NOT_PROVEN
    # External SIGKILL (137, e.g. OOM or harness kill) is not a product fail-closed/crash.
    if not case.worker_running_after and case.worker_exit_code == SIGKILL_EXIT_CODE:
        return L1VerdictReason.WORKER_KILLED_EXTERNALLY
    return L1FaultWindowProven()


def _l01_subcase_succeeded(case: L1SubcaseObservation) -> bool:
    """Every task completed once with its expected result, flushed in bound, worker alive. Pure."""
    attempts_ok = (
        (case.attempts_total is None or case.attempts_total == case.batch_size)
        and (
            case.single_attempt_tasks_count is None
            or case.single_attempt_tasks_count == case.batch_size
        )
    )
    results_ok = (
        (
            case.verified_results_count is None
            or case.verified_results_count == case.batch_size
        )
        and case.result_mismatches_count == 0
    )
    flush_ok = (
        case.max_db_flush_after_restore_s is not None
        and case.max_db_flush_after_restore_s <= case.db_flush_upper_bound_s
    )
    worker_ok = case.worker_running_after and case.worker_restart_count == 0
    return (
        case.never_terminal_count == 0
        and case.status == 'COMPLETED'
        and case.completed_count == case.batch_size
        and attempts_ok
        and results_ok
        and flush_ok
        and worker_ok
    )


def _evaluate_l01_subcase(
    case: L1SubcaseObservation,
    *,
    is_default_bounds: bool,
    fail_closed_window_s: float,
    outage_tolerance_s: float | None,
) -> L1SubcaseDecision:
    """Evaluate one L1 sub-case independently: SETUP_FAILED, INCONCLUSIVE before RED, then GREEN/RED."""
    if case.setup_failed:
        return L1SubcaseDecision(Verdict.SETUP_FAILED, L1VerdictReason.SETUP_FAILED, None)
    match _l01_fault_window(case, outage_tolerance_s=outage_tolerance_s):
        case L1VerdictReason() as unproven:
            return L1SubcaseDecision(Verdict.INCONCLUSIVE, unproven, None)
        case L1FaultWindowProven():
            pass

    frag = _l1_subcase_proof_label(case)
    if _l01_subcase_succeeded(case):
        return L1SubcaseDecision(Verdict.GREEN, L1VerdictReason.SUBCASE_PASSED, frag)

    effective_window = (
        min(fail_closed_window_s, outage_tolerance_s)
        if outage_tolerance_s is not None
        else fail_closed_window_s
    )
    if is_default_bounds or case.outage_s < effective_window:
        return L1SubcaseDecision(Verdict.RED, L1VerdictReason.PRODUCT_DEFECT, frag)
    return L1SubcaseDecision(
        Verdict.INCONCLUSIVE,
        L1VerdictReason.OUTAGE_REACHES_PROFILE_FAIL_CLOSED_WINDOW,
        frag,
    )


def _l01_inconclusive_reason(decisions: Sequence[L1SubcaseDecision]) -> L1VerdictReason:
    """The reason of an INCONCLUSIVE row: the first operational reason of an
    INCONCLUSIVE sub-case, else the first profile-limit reason. Pure."""
    reasons = [d.reason for d in decisions if d.verdict is Verdict.INCONCLUSIVE]
    operational = [r for r in reasons if r not in L1_PROFILE_LIMIT_REASONS]
    return (operational or reasons)[0]


def decide_l01_verdict(obs: L1Observation) -> VerdictDecision:
    """Decide L1 verdict across refuse, blackhole, pause, shared-mode, and batch subcases. Pure.

    Evaluates each sub-case independently so a proven RED in one sub-case is never
    hidden by INCONCLUSIVE or SETUP_FAILED in a sibling sub-case. Cleanup errors are
    reported beside the verdict rather than replacing it. An INCONCLUSIVE row names
    an operational sub-case reason before a profile-limit one (``L1_PROFILE_LIMIT_REASONS``).
    """
    if not obs.cases:
        return VerdictDecision(verdict=Verdict.NOT_EXERCISED, reason=L1VerdictReason.NO_SUBCASES.value)

    decisions = [
        _evaluate_l01_subcase(
            case,
            is_default_bounds=obs.is_default_bounds,
            fail_closed_window_s=obs.fail_closed_window_s,
            outage_tolerance_s=obs.outage_tolerance_s,
        )
        for case in obs.cases
    ]
    proof_parts = [d.proof for d in decisions if d.proof is not None]
    proof = 'outage_verified:' + ','.join(proof_parts) if proof_parts else None
    verdicts = [d.verdict for d in decisions]
    if Verdict.RED in verdicts:
        return VerdictDecision(
            verdict=Verdict.RED, fault_proof=proof, reason=L1VerdictReason.PRODUCT_DEFECT.value,
        )
    if Verdict.SETUP_FAILED in verdicts:
        return VerdictDecision(
            verdict=Verdict.SETUP_FAILED, fault_proof=proof, reason=L1VerdictReason.SETUP_FAILED.value,
        )
    if Verdict.INCONCLUSIVE in verdicts:
        return VerdictDecision(
            verdict=Verdict.INCONCLUSIVE,
            fault_proof=proof,
            reason=_l01_inconclusive_reason(decisions).value,
        )
    return VerdictDecision(
        verdict=Verdict.GREEN, fault_proof=proof, reason=L1VerdictReason.ALL_SUBCASES_PASSED.value,
    )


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
    """Observed public state of a lost ``horsies_start_attempt`` reply fault run."""

    total_tasks: int
    completed_tasks: int
    worker_running: bool
    reset_toxic_proven: bool
    dropped_backend_count: int
    metrics_scraped: bool
    unstarted_released_from_running_delta: int
    unstarted_released_from_claimed_delta: int
    multi_claim_completed_count: int
    extra_claims_on_completed_tasks: int
    single_attempt_completed_count: int
    unstarted_crashed_count: int
    double_body_run_count: int
    setup_failed: bool = False


def decide_l3_start_reply_verdict(obs: L3StartReplyObservation) -> VerdictDecision:
    """Decide lost-start-reply verdict (`horsies_start_attempt` reply reset after commit). Pure.

    Proves the fault exercised from public data:
    - ``horsies_finalize_unstarted_released_total{from="running"}`` delta >= 1
      (scraped from ``--metrics-listen`` over the row);
    - at least one completed task with public claim count >= 2, and total extra
      claims across completed tasks >= ``unstarted_released_from_running_delta``;
    - 0 unstarted ``WORKER_CRASHED`` tasks, 0 double body runs, all tasks
      completed on a single attempt (no attempt charged), and worker alive.
    A zero ``from="running"`` delta (with no crashes/double runs) stays ``NOT_EXERCISED``.
    """
    if obs.setup_failed:
        return VerdictDecision(verdict=Verdict.SETUP_FAILED)
    if obs.total_tasks <= 0 or not obs.reset_toxic_proven:
        return VerdictDecision(verdict=Verdict.NOT_EXERCISED)
    if obs.dropped_backend_count < 1:
        return VerdictDecision(verdict=Verdict.INCONCLUSIVE)

    proof = (
        f'reset_peer_verified=True,dropped_backends={obs.dropped_backend_count},'
        f'metrics_scraped={obs.metrics_scraped},'
        f'unstarted_released_running_delta={obs.unstarted_released_from_running_delta},'
        f'unstarted_released_claimed_delta={obs.unstarted_released_from_claimed_delta},'
        f'multi_claim_completed={obs.multi_claim_completed_count},'
        f'extra_claims_on_completed={obs.extra_claims_on_completed_tasks},'
        f'single_attempt_completed={obs.single_attempt_completed_count}/{obs.total_tasks},'
        f'unstarted_crashed={obs.unstarted_crashed_count},'
        f'double_body_runs={obs.double_body_run_count}'
    )
    if obs.unstarted_crashed_count > 0 or obs.double_body_run_count > 0 or not obs.worker_running:
        return VerdictDecision(verdict=Verdict.RED, fault_proof=proof)
    if not obs.metrics_scraped:
        return VerdictDecision(verdict=Verdict.INCONCLUSIVE)
    if obs.unstarted_released_from_running_delta <= 0:
        return VerdictDecision(verdict=Verdict.NOT_EXERCISED)
    ok = (
        obs.completed_tasks == obs.total_tasks
        and obs.single_attempt_completed_count == obs.total_tasks
        and obs.multi_claim_completed_count >= 1
        and obs.extra_claims_on_completed_tasks >= obs.unstarted_released_from_running_delta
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


class L5LeasePhase(str, Enum):
    """Which child claim-lease phase L5 exercises (``UNSPECIFIED`` for legacy callers)."""

    UNSPECIFIED = 'UNSPECIFIED'
    AFTER_BEATS = 'AFTER_BEATS'
    BEFORE_FIRST_BEAT = 'BEFORE_FIRST_BEAT'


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
    runner_beats_before_sigstop: int | None = None
    child_initial_state: ChildProcState = ChildProcState.NOT_SAMPLED
    child_exit_proc_state: ChildProcState = ChildProcState.NOT_SAMPLED
    child_exit_raw_code: str | None = None
    child_exit_code: int | None = None
    child_exit_term_signal: int | None = None
    child_exit_elapsed_s: float | None = None
    child_exit_db_epoch: float | None = None
    attempt2_started_db_epoch: float | None = None
    lease_exit_lower_bound_s: float | None = None
    beat_head_gap_s: float | None = None
    beat_tail_gap_s: float | None = None
    initial_hold_s: float | None = None
    beats_stable_while_stopped: bool | None = None
    attempt1_history_unchanged_after_sigcont: bool | None = None


@dataclass(frozen=True, slots=True)
class L5Observation:
    parent_stopped_proven: bool
    post_sigcont_worker_running: bool
    post_sigcont_worker_exit_code: int | None
    subcases: tuple[L5SubcaseObservation, ...]
    lease_phase: L5LeasePhase = L5LeasePhase.UNSPECIFIED
    min_beats_required: int = 0
    max_beats_allowed: int | None = None
    lease_exit_upper_bound_s: float | None = None
    post_sigcont_worker_restart_count: int = 0
    parent_state_after_sigcont: ChildProcState = ChildProcState.NOT_SAMPLED
    sigcont_cleanup_error: str | None = None
    min_beat_head_gap_s: float = -0.5
    max_beat_head_gap_s: float | None = None
    max_beat_tail_gap_s: float | None = None
    max_initial_hold_s: float | None = None
    stop_before_attempt2_margin_s: float = 0.5


def _l5_subcase_lease_inconclusive(
    sub: L5SubcaseObservation,
    obs: L5Observation,
) -> bool:
    """Return True if any lease-phase harness-proof check is inconclusive for ``sub``. Pure."""
    if sub.child_initial_state is not ChildProcState.RUNNING:
        return True
    if sub.child_exit_proc_state in (ChildProcState.NOT_SAMPLED, ChildProcState.PROBE_FAILED):
        return True
    upper = obs.lease_exit_upper_bound_s
    if (
        upper is None
        or sub.lease_exit_lower_bound_s is None
        or sub.lease_exit_lower_bound_s <= 0.0
        or sub.lease_exit_lower_bound_s >= upper
    ):
        return True
    if sub.beats_stable_while_stopped is not True:
        return True
    if obs.lease_phase is L5LeasePhase.AFTER_BEATS:
        beats = sub.runner_beats_before_sigstop
        if beats is None or beats < obs.min_beats_required:
            return True
        if obs.max_beats_allowed is not None and beats > obs.max_beats_allowed:
            return True
        if (
            sub.beat_head_gap_s is None
            or sub.beat_head_gap_s < obs.min_beat_head_gap_s
            or (obs.max_beat_head_gap_s is not None and sub.beat_head_gap_s > obs.max_beat_head_gap_s)
        ):
            return True
        if (
            sub.beat_tail_gap_s is None
            or sub.beat_tail_gap_s < 0.0
            or (obs.max_beat_tail_gap_s is not None and sub.beat_tail_gap_s > obs.max_beat_tail_gap_s)
        ):
            return True
    elif obs.lease_phase is L5LeasePhase.BEFORE_FIRST_BEAT:
        if sub.runner_beats_before_sigstop != 0:
            return True
        if (
            sub.initial_hold_s is None
            or sub.initial_hold_s < 0.0
            or (obs.max_initial_hold_s is not None and sub.initial_hold_s > obs.max_initial_hold_s)
        ):
            return True

    if sub.child_exit_proc_state is ChildProcState.GONE:
        if sub.child_exit_elapsed_s is None:
            return True
        if (
            sub.child_exit_raw_code in ('Z', 'X', 'x')
            and sub.child_exit_code is None
            and sub.child_exit_term_signal is None
        ):
            return True
    if sub.attempt1_history_unchanged_after_sigcont is None:
        return True
    if sub.retryable and 2 in sub.attempts:
        if not sub.attempt2_entry_seen:
            return True
        if sub.child_exit_proc_state is ChildProcState.GONE and (
            sub.child_exit_db_epoch is None or sub.attempt2_started_db_epoch is None
        ):
            return True
    return False


def _l5_observation_inconclusive(obs: L5Observation, *, enforce_lease: bool) -> bool:
    """Evaluate every INCONCLUSIVE check across ``obs`` and all subcases before any RED. Pure."""
    if not obs.parent_stopped_proven:
        return True
    if any(not s.child_running_while_stopped or not s.mode_proven for s in obs.subcases):
        return True
    if not enforce_lease:
        return any(s.retryable and 2 in s.attempts and not s.attempt2_entry_seen for s in obs.subcases)
    if obs.sigcont_cleanup_error is not None:
        return True
    if obs.parent_state_after_sigcont not in (ChildProcState.RUNNING, ChildProcState.GONE):
        return True
    if obs.lease_exit_upper_bound_s is None or obs.lease_exit_upper_bound_s <= 0.0:
        return True
    if obs.stop_before_attempt2_margin_s < 0.0:
        return True
    return any(_l5_subcase_lease_inconclusive(s, obs) for s in obs.subcases)


def _l5_build_proof(obs: L5Observation, *, enforce_lease: bool) -> str:
    """Build deterministic fault-proof string for L5. Pure."""
    parts: list[str] = ['parent_proc_state_T=True']
    if enforce_lease:
        parts.append(f'phase={obs.lease_phase.value}')
        parts.append(
            f'post_sigcont(running={obs.post_sigcont_worker_running},'
            f'exit={obs.post_sigcont_worker_exit_code},'
            f'restarts={obs.post_sigcont_worker_restart_count},'
            f'parent_after={obs.parent_state_after_sigcont.value})',
        )
    sub_labels: list[str] = []
    for s in obs.subcases:
        base = f'{s.case_id}({s.execution_mode.value}/retry={s.retryable}'
        if enforce_lease:
            gap_str = (
                f'{round(s.attempt2_started_db_epoch - s.child_exit_db_epoch, 3)}s'
                if (s.attempt2_started_db_epoch is not None and s.child_exit_db_epoch is not None)
                else 'n/a'
            )
            base += (
                f'/beats={s.runner_beats_before_sigstop}'
                f'/proc={s.child_exit_proc_state.value}'
                f'/code={s.child_exit_code}'
                f'/sig={s.child_exit_term_signal}'
                f'/exit={s.child_exit_elapsed_s}s'
                f'/bounds=[{s.lease_exit_lower_bound_s},{obs.lease_exit_upper_bound_s}]'
                f'/gap_to_att2={gap_str}'
                f'/att1_unchanged={s.attempt1_history_unchanged_after_sigcont}'
            )
        sub_labels.append(base + ')')
    parts.append('subcases=' + ','.join(sub_labels))
    return ','.join(parts)


def _l5_subcase_check(
    sub: L5SubcaseObservation,
    obs: L5Observation,
    *,
    enforce_lease: bool,
) -> tuple[bool, bool]:
    """Check one subcase for product correctness; returns ``(ok, overlap_or_zombie)``. Pure."""
    if enforce_lease:
        upper = obs.lease_exit_upper_bound_s
        lower = sub.lease_exit_lower_bound_s
        assert upper is not None and lower is not None
        if sub.child_exit_proc_state is not ChildProcState.GONE:
            return False, False
        if sub.child_exit_term_signal is not None:
            return False, False
        if sub.child_exit_code is not None and sub.child_exit_code != CLAIM_LEASE_ENDED_EXIT_CODE:
            return False, False
        if sub.child_exit_elapsed_s is None or not (lower <= sub.child_exit_elapsed_s <= upper):
            return False, False
        if sub.attempt1_history_unchanged_after_sigcont is not True:
            return False, False
        if sub.retryable and 2 in sub.attempts:
            assert sub.child_exit_db_epoch is not None and sub.attempt2_started_db_epoch is not None
            if not (
                sub.child_exit_db_epoch
                < sub.attempt2_started_db_epoch - obs.stop_before_attempt2_margin_s
            ):
                return False, False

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
        host_token_ok = (
            sub.attempt2_entry_seen
            and sub.attempt2_distinct_host
            and sub.attempt2_token_strictly_greater
        )
        if not (horsies_ok and fenced_ok and refusal_ok and host_token_ok):
            return False, False
        overlap = (
            len(sub.unfenced_attempts) > 1
            or sub.attempt1_finished_while_parent_stopped
            or sub.attempt1_resumed_while_parent_stopped
        )
        return True, overlap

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
    no_second_attempt_unfenced = all(attempt == 1 for attempt in sub.unfenced_attempts)
    if not (
        horsies_ok
        and fenced_ok
        and no_second_attempt_unfenced
        and not sub.attempt2_entry_seen
    ):
        return False, False
    overlap = (
        sub.attempt1_finished_while_parent_stopped
        or sub.attempt1_resumed_while_parent_stopped
    )
    return True, overlap


def decide_l05_verdict(obs: L5Observation) -> VerdictDecision:
    """Decide L5 verdict across execution modes, claim-lease phase, and post-SIGCONT exit. Pure.

    All ``INCONCLUSIVE`` harness-proof checks across every subcase execute strictly
    before any ``RED`` decision. Under ``AFTER_BEATS`` / ``BEFORE_FIRST_BEAT``:
    - Closed ``ChildProcState`` distinguishes ``GONE`` from ``PROBE_FAILED`` / ``NOT_SAMPLED``.
    - Child lease exit must fall inside ``[lease_exit_lower_bound_s, lease_exit_upper_bound_s]``,
      carry exit code ``83`` (``CLAIM_LEASE_ENDED_EXIT_CODE``) whenever readable from zombie
      ``/proc/<pid>/stat``, and precede attempt 2's PostgreSQL ``started_at`` by at least
      ``stop_before_attempt2_margin_s`` on PostgreSQL's single clock.
    - Post-``SIGCONT`` worker parent must exit strictly with ``79`` (not running,
      ``restart_count == 0``) and leave attempt-1 history unchanged.

    Under ``UNSPECIFIED`` (legacy callers such as L37), preserves backward-compatible
    ``AMBER``/``GREEN`` classification while still running ``INCONCLUSIVE`` checks first.
    """
    if not obs.subcases:
        return VerdictDecision(verdict=Verdict.NOT_EXERCISED)

    enforce_lease = obs.lease_phase is not L5LeasePhase.UNSPECIFIED
    if _l5_observation_inconclusive(obs, enforce_lease=enforce_lease):
        return VerdictDecision(verdict=Verdict.INCONCLUSIVE)

    proof = _l5_build_proof(obs, enforce_lease=enforce_lease)
    if enforce_lease:
        post_sigcont_exit_ok = (
            not obs.post_sigcont_worker_running
            and obs.post_sigcont_worker_exit_code == LIVENESS_LOCK_LOST_EXIT_CODE
            and obs.post_sigcont_worker_restart_count == 0
        )
    else:
        post_sigcont_exit_ok = obs.post_sigcont_worker_running or (
            obs.post_sigcont_worker_exit_code in FAIL_CLOSED_EXIT_CODES
        )
    if not post_sigcont_exit_ok:
        return VerdictDecision(verdict=Verdict.RED, fault_proof=proof)

    overlap_or_zombie_observed = False
    for sub in obs.subcases:
        ok, overlap = _l5_subcase_check(sub, obs, enforce_lease=enforce_lease)
        if not ok:
            return VerdictDecision(verdict=Verdict.RED, fault_proof=proof)
        if overlap:
            overlap_or_zombie_observed = True

    if overlap_or_zombie_observed:
        if enforce_lease:
            return VerdictDecision(verdict=Verdict.RED, fault_proof=proof)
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
    child_state_during_fault: ChildProcState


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
        return VerdictDecision(
            verdict=Verdict.NOT_EXERCISED,
            reason=L7VerdictReason.NO_SUBCASES.value,
        )

    if any(not sub.fault_proven for sub in obs.subcases):
        return VerdictDecision(
            verdict=Verdict.INCONCLUSIVE,
            reason=L7VerdictReason.FAULT_NOT_PROVEN.value,
        )

    if any(sub.child_state_during_fault is ChildProcState.PROBE_FAILED for sub in obs.subcases):
        return VerdictDecision(
            verdict=Verdict.INCONCLUSIVE,
            reason=L7VerdictReason.CHILD_PROBE_FAILED.value,
        )

    if any(sub.child_state_during_fault is ChildProcState.NOT_SAMPLED for sub in obs.subcases):
        return VerdictDecision(
            verdict=Verdict.INCONCLUSIVE,
            reason=L7VerdictReason.CHILD_NOT_SAMPLED.value,
        )

    # An exit code outside FAIL_CLOSED_EXIT_CODES (e.g. 137 SIGKILL or 143 SIGTERM from Docker/harness)
    # indicates external termination rather than a product fail-closed exit -> INCONCLUSIVE before RED.
    if any(
        sub.worker_exit_code is not None and sub.worker_exit_code not in FAIL_CLOSED_EXIT_CODES
        for sub in obs.subcases
    ):
        return VerdictDecision(
            verdict=Verdict.INCONCLUSIVE,
            reason=L7VerdictReason.UNEXPECTED_WORKER_EXIT_CODE.value,
        )

    proof = ';'.join(_l7_subcase_proof_label(sub) for sub in obs.subcases)
    saw_inconclusive = False

    for sub in obs.subcases:
        # Only ChildProcState.GONE proves the child was killed; STOPPED_OR_ZOMBIE (T/t) is not killed.
        child_killed_in_bounds = (
            sub.child_process_gone_during_fault
            and sub.child_state_during_fault is ChildProcState.GONE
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
                and sub.worker_exit_code == LIVENESS_LOCK_LOST_EXIT_CODE
                and sub.time_to_worker_exit_s is not None
                and sub.time_to_worker_exit_s <= sub.liveness_exit_upper_bound_s
            )
            if not (exit_in_bounds and child_killed_in_bounds and recovered_ok and sub.zero_overlap):
                return VerdictDecision(
                    verdict=Verdict.RED,
                    fault_proof=proof,
                    reason=L7VerdictReason.PRODUCT_DEFECT.value,
                )
        else:
            # Profile does not isolate liveness exit-79 from the runner-heartbeat watchdog (W - I <= RB).
            fast_ok = (
                child_killed_in_bounds
                and recovered_ok
                and sub.zero_overlap
                and sub.worker_exit_code in FAIL_CLOSED_EXIT_CODES
            )
            if not fast_ok:
                return VerdictDecision(
                    verdict=Verdict.RED,
                    fault_proof=proof,
                    reason=L7VerdictReason.PRODUCT_DEFECT.value,
                )
            saw_inconclusive = True

    if saw_inconclusive:
        return VerdictDecision(
            verdict=Verdict.INCONCLUSIVE,
            reason=L7VerdictReason.PROFILE_DOES_NOT_ISOLATE_EXIT_79.value,
        )
    return VerdictDecision(
        verdict=Verdict.GREEN,
        fault_proof=proof,
        reason=L7VerdictReason.ALL_SUBCASES_PASSED.value,
    )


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
    track_functions_enabled_b: bool
    quiet_before_cancel_b: bool
    claim_state_reads_delta_b: int
    control_pre_listen_count_b: int
    control_listener_dropped_b: bool
    control_proxy_disabled_b: bool
    control_session_backends_b: int
    control_track_functions_enabled_b: bool
    control_task_still_running_b: bool
    control_claim_state_reads_delta_b: int
    stats_probe_error_b: str | None


def decide_l16_verdict(obs: L16Observation) -> VerdictDecision:
    """Decide L16 verdict: missing LISTEN precondition -> NOT_EXERCISED; INCONCLUSIVE strictly before RED. Pure."""
    if not obs.found_listen_backend_a:
        return VerdictDecision(
            verdict=Verdict.NOT_EXERCISED,
            reason=L16VerdictReason.NO_LISTEN_BACKEND.value,
        )

    if obs.stats_probe_error_b is not None:
        return VerdictDecision(
            verdict=Verdict.INCONCLUSIVE,
            reason=L16VerdictReason.STATS_PROBE_ERROR.value,
        )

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
        return VerdictDecision(
            verdict=Verdict.INCONCLUSIVE,
            reason=L16VerdictReason.FAULT_NOT_PROVEN.value,
        )

    if not (obs.track_functions_enabled_b and obs.control_track_functions_enabled_b):
        return VerdictDecision(
            verdict=Verdict.INCONCLUSIVE,
            reason=L16VerdictReason.TRACK_FUNCTIONS_DISABLED.value,
        )

    control_precondition_ok = (
        obs.control_pre_listen_count_b > 0
        and obs.control_listener_dropped_b
        and obs.control_proxy_disabled_b
        and obs.control_session_backends_b == 0
        and obs.control_task_still_running_b
    )
    if not control_precondition_ok:
        return VerdictDecision(
            verdict=Verdict.INCONCLUSIVE,
            reason=L16VerdictReason.CONTROL_PRECONDITION_FAILED.value,
        )

    if obs.control_claim_state_reads_delta_b != 0:
        return VerdictDecision(
            verdict=Verdict.INCONCLUSIVE,
            reason=L16VerdictReason.CONTROL_COUNTER_NOT_QUIET.value,
        )

    if not obs.quiet_before_cancel_b:
        return VerdictDecision(
            verdict=Verdict.INCONCLUSIVE,
            reason=L16VerdictReason.COUNTER_NOT_QUIET_BEFORE_CANCEL.value,
        )

    proof = (
        '16a_listen_zero_before_cancel=True,'
        '16b_control_delta=0,'
        '16b_quiet_before_cancel=True,'
        '16b_proxy_disabled=True,'
        '16b_session_backends=0,'
        f'16b_claim_state_reads_delta={obs.claim_state_reads_delta_b}'
    )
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
        and obs.claim_state_reads_delta_b >= 1
    )
    if ok_a and ok_b:
        return VerdictDecision(
            verdict=Verdict.GREEN,
            fault_proof=proof,
            reason=L16VerdictReason.ALL_SUBCASES_PASSED.value,
        )
    return VerdictDecision(
        verdict=Verdict.RED,
        fault_proof=proof,
        reason=L16VerdictReason.PRODUCT_DEFECT.value,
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


class L38VerdictReason(str, Enum):
    """Closed reason naming the gate of every L38 INCONCLUSIVE verdict."""

    LATENCY_TOXIC_NOT_PROVEN = 'latency_toxic_not_proven'
    WORKER_NOT_SIGKILLED = 'worker_not_sigkilled'
    NO_END_HELD_BEFORE_KILL = 'no_end_held_before_kill'
    HELD_END_NOT_PENDING_AFTER_KILL = 'held_end_not_pending_after_kill'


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

    # Check fault proof BEFORE RED: missing latency hold, non-SIGKILL exit, no end held before
    # the kill, or no held end still pending after the kill -> INCONCLUSIVE naming the gate.
    if not obs.latency_toxic_proven:
        return VerdictDecision(
            verdict=Verdict.INCONCLUSIVE,
            reason=L38VerdictReason.LATENCY_TOXIC_NOT_PROVEN.value,
        )
    if obs.worker_exit_code != SIGKILL_EXIT_CODE:
        return VerdictDecision(
            verdict=Verdict.INCONCLUSIVE,
            reason=L38VerdictReason.WORKER_NOT_SIGKILLED.value,
        )
    if obs.pre_kill_between_phases_count < 1:
        return VerdictDecision(
            verdict=Verdict.INCONCLUSIVE,
            reason=L38VerdictReason.NO_END_HELD_BEFORE_KILL.value,
        )
    if obs.post_kill_between_phases_count < 1:
        return VerdictDecision(
            verdict=Verdict.INCONCLUSIVE,
            reason=L38VerdictReason.HELD_END_NOT_PENDING_AFTER_KILL.value,
        )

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


# Margin on top of the claimer heartbeat interval and the connect timeout: the heartbeat can
# be a tick late, and the reconnect needs one round trip after the connect.
L39B_RECONNECT_MARGIN_S: Final = 5.0


class L39BProbeStart(str, Enum):
    """How the connected probe window of L39B began (or why it did not)."""

    STARTED = 'STARTED'
    MAIN_POOL_NOT_SEEN = 'MAIN_POOL_NOT_SEEN'
    WORKER_EXITED = 'WORKER_EXITED'


def l39b_main_pool_wait_s(timing: ProfileTiming) -> float:
    """Wait for the worker's first main-pool backend after ``worker-pg`` is restored. Pure.

    While the claim gate is closed the claim loop opens no connection. The claimer heartbeat
    (``claimer_heartbeat_interval_ms``) is the periodic main-pool user that brings the first
    statement; a reconnect may take one connect timeout. So the wait is
    ``claimer_heartbeat_interval + effective_connect_timeout + L39B_RECONNECT_MARGIN_S``.
    """
    return (
        timing.claimer_heartbeat_interval_ms / 1000.0
        + timing.effective_connect_timeout_s
        + L39B_RECONNECT_MARGIN_S
    )


def l39b_probe_start_summary(
    start: L39BProbeStart,
    *,
    main_pool_wait_s: float,
    worker_exit_code: int | None,
) -> str:
    """Name the probe-start gate for the row summary. Pure."""
    match start:
        case L39BProbeStart.STARTED:
            return 'probe_start=STARTED'
        case L39BProbeStart.MAIN_POOL_NOT_SEEN:
            return (
                f'probe_start=MAIN_POOL_NOT_SEEN (no fault_worker backend within '
                f'{main_pool_wait_s:g}s after worker-pg was restored; probe window not run)'
            )
        case L39BProbeStart.WORKER_EXITED:
            return (
                f'probe_start=WORKER_EXITED (exit={worker_exit_code} before the probe window)'
            )
        case _:
            assert_never(start)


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

L40_HARNESS_KILL_EXIT_CODE: Final = 137


@dataclass(frozen=True, slots=True)
class L40BelowWObservation:
    """Short max_connections exhaustion (< fail-closed window W) during returning ISOLATED tasks."""

    max_connections: int
    reserved_connections: int
    active_connections_start: int
    active_connections_end: int
    exhaustion_53300_proven: bool
    exhaustion_match_source_start: str
    exhaustion_match_source_end: str
    max_worker_backends_during_hold: int
    returning_during_exhaustion_count: int
    expected_returning_count: int
    hold_duration_s: float
    fail_closed_window_s: float
    producer_send_returned_ok_during_exhaustion: bool
    producer_send_failed_retryable: bool
    worker_running_throughout: bool
    completed_single_attempt_count: int
    post_release_send_succeeded: bool
    drain_timed_out: bool = False
    setup_failed: bool = False


@dataclass(frozen=True, slots=True)
class L40PastWObservation:
    """Extended max_connections exhaustion (> fail-closed window W) during a ticking ISOLATED task.

    Clocks:
    - ``child_gone_db_s``, ``release_db_s``, and ``attempt2_start_db_s`` are all
      PostgreSQL server wall-clock epoch seconds (``clock_timestamp()`` /
      ``horsies_task_attempts.started_at``).
    - ``hold_duration_s``, ``child_stopped_after_fault_s``, and
      ``worker_exit_after_fault_s`` are runner host ``time.monotonic()`` deltas
      from fault injection.
    """

    max_connections: int
    reserved_connections: int
    active_connections_start: int
    active_connections_end: int
    exhaustion_53300_proven: bool
    exhaustion_match_source_start: str
    exhaustion_match_source_end: str
    worker_backends_zero_during_exhaustion: bool
    hold_duration_s: float
    fail_closed_window_s: float
    runner_heartbeat_s: float
    liveness_regain_bound_s: float
    early_exit_tolerance_s: float
    producer_send_returned_ok_during_exhaustion: bool
    producer_send_failed_retryable: bool
    child_state_during_fault: ChildProcState
    child_gone_db_s: float | None
    release_db_s: float | None
    attempt2_start_db_s: float | None
    stop_before_start_min_margin_s: float
    attempt1_end_record: Attempt1EndRecord
    child_stopped_after_fault_s: float | None
    child_kill_upper_bound_s: float
    worker_exited_during_fault: bool
    worker_exit_code: int | None
    worker_exit_after_fault_s: float | None
    worker_exit_upper_bound_s: float
    reaper_running_after_fault: bool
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
    cleanup_failed: bool = False


def _evaluate_l40_below_w(b: L40BelowWObservation | None) -> tuple[Verdict, str | None]:
    if b is None or b.setup_failed:
        return Verdict.SETUP_FAILED, None
    capacity_threshold = max(1, b.max_connections - b.reserved_connections)
    server_saturated = (
        b.max_connections > 0
        and b.active_connections_start >= capacity_threshold
        and b.active_connections_end >= capacity_threshold
    )
    proven = (
        server_saturated
        and b.exhaustion_53300_proven
        and b.max_worker_backends_during_hold == 0
        and not b.producer_send_returned_ok_during_exhaustion
        and b.expected_returning_count > 0
        and b.returning_during_exhaustion_count >= b.expected_returning_count
        and 0.0 < b.hold_duration_s < b.fail_closed_window_s
    )
    if not proven:
        return Verdict.INCONCLUSIVE, None

    frag = (
        f'below_w:active={b.active_connections_start}->{b.active_connections_end}/'
        f'({b.max_connections}-{b.reserved_connections}),'
        f'sqlstate53300=True({b.exhaustion_match_source_start}/{b.exhaustion_match_source_end}),'
        f'max_worker_backends={b.max_worker_backends_during_hold},'
        f'returning={b.returning_during_exhaustion_count}/{b.expected_returning_count},'
        f'hold={b.hold_duration_s}s<{b.fail_closed_window_s}s'
    )
    ok = (
        not b.drain_timed_out
        and b.producer_send_failed_retryable
        and b.worker_running_throughout
        and b.completed_single_attempt_count == b.expected_returning_count
        and b.post_release_send_succeeded
    )
    return (Verdict.GREEN if ok else Verdict.RED), frag


def _evaluate_l40_past_w(p: L40PastWObservation | None) -> tuple[Verdict, str | None]:
    if p is None or p.setup_failed:
        return Verdict.SETUP_FAILED, None
    capacity_threshold = max(1, p.max_connections - p.reserved_connections)
    server_saturated = (
        p.max_connections > 0
        and p.active_connections_start >= capacity_threshold
        and p.active_connections_end >= capacity_threshold
    )
    required_hold_if_no_exit_s = max(p.fail_closed_window_s, p.liveness_regain_bound_s)
    hold_not_past_w = (
        not p.worker_exited_during_fault and p.hold_duration_s < required_hold_if_no_exit_s
    )
    child_sample_inconclusive = p.child_state_during_fault in (
        ChildProcState.NOT_SAMPLED,
        ChildProcState.PROBE_FAILED,
    )
    proven = (
        server_saturated
        and p.exhaustion_53300_proven
        and p.worker_backends_zero_during_exhaustion
        and not p.producer_send_returned_ok_during_exhaustion
        and not hold_not_past_w
        and p.worker_exit_code != L40_HARNESS_KILL_EXIT_CODE
        and p.reaper_running_after_fault
        and not child_sample_inconclusive
    )
    if not proven:
        return Verdict.INCONCLUSIVE, None

    stop_before_start_gap_s = (
        round(p.attempt2_start_db_s - p.child_gone_db_s, 3)
        if (p.child_gone_db_s is not None and p.attempt2_start_db_s is not None)
        else None
    )
    gone_before_release_margin_s = (
        round(p.release_db_s - p.child_gone_db_s, 3)
        if (p.child_gone_db_s is not None and p.release_db_s is not None)
        else None
    )
    frag = (
        f'past_w:active={p.active_connections_start}->{p.active_connections_end}/'
        f'({p.max_connections}-{p.reserved_connections}),'
        f'sqlstate53300=True({p.exhaustion_match_source_start}/{p.exhaustion_match_source_end}),'
        f'worker_backends=0,hold={p.hold_duration_s}s,'
        f'child_state={p.child_state_during_fault.value},'
        f'child_stop=+{p.child_stopped_after_fault_s}s,'
        f'attempt1_record={p.attempt1_end_record.value},'
        f'gone_before_release={gone_before_release_margin_s}s,'
        f'stop_to_a2_start={stop_before_start_gap_s}s,'
        f'exit={p.worker_exit_code}@{p.worker_exit_after_fault_s}s'
    )

    early_exit_floor_s = max(
        1.0,
        min(
            max(0.0, p.fail_closed_window_s - p.runner_heartbeat_s),
            p.liveness_regain_bound_s,
        )
        - p.early_exit_tolerance_s,
    )
    child_gone_proven = p.child_state_during_fault in (
        ChildProcState.GONE,
        ChildProcState.STOPPED_OR_ZOMBIE,
    )
    child_killed_in_bounds = (
        child_gone_proven
        and p.attempt1_end_record in L40_ACCEPTED_ATTEMPT1_RECORDS
        and p.child_stopped_after_fault_s is not None
        and early_exit_floor_s <= p.child_stopped_after_fault_s <= p.child_kill_upper_bound_s
    )
    gone_before_release_ok = (
        gone_before_release_margin_s is not None and gone_before_release_margin_s > 0.0
    )
    stop_before_start_ok = (
        stop_before_start_gap_s is not None
        and stop_before_start_gap_s >= p.stop_before_start_min_margin_s
    )
    worker_exit_ok = (
        p.worker_exited_during_fault
        and p.worker_exit_code in FAIL_CLOSED_EXIT_CODES
        and p.worker_exit_after_fault_s is not None
        and early_exit_floor_s <= p.worker_exit_after_fault_s <= p.worker_exit_upper_bound_s
    )
    ok = (
        p.producer_send_failed_retryable
        and child_killed_in_bounds
        and gone_before_release_ok
        and stop_before_start_ok
        and worker_exit_ok
        and p.recovered
        and p.recovered_status == 'COMPLETED'
        and p.recovered_attempts == (1, 2)
        and p.fenced_commits == (2,)
        and p.post_release_send_succeeded
    )
    return (Verdict.GREEN if ok else Verdict.RED), frag


def decide_l40_verdict(obs: L40Observation) -> VerdictDecision:
    """Decide L40 verdict across below-W and past-W connection exhaustion. Pure.

    Evaluates the two clauses independently so a proven RED in either clause is
    never hidden by an INCONCLUSIVE or SETUP_FAILED in its sibling clause.
    """
    below_v, below_frag = _evaluate_l40_below_w(obs.below_w)
    past_v, past_frag = _evaluate_l40_past_w(obs.past_w)
    proof_parts = [part for part in (below_frag, past_frag) if part is not None]
    proof = ';'.join(proof_parts) if proof_parts else None

    if below_v is Verdict.RED or past_v is Verdict.RED:
        return VerdictDecision(verdict=Verdict.RED, fault_proof=proof)
    if obs.cleanup_failed or below_v is Verdict.SETUP_FAILED or past_v is Verdict.SETUP_FAILED:
        return VerdictDecision(verdict=Verdict.SETUP_FAILED, fault_proof=proof)
    if below_v is Verdict.INCONCLUSIVE or past_v is Verdict.INCONCLUSIVE:
        return VerdictDecision(verdict=Verdict.INCONCLUSIVE, fault_proof=proof)
    return VerdictDecision(verdict=Verdict.GREEN, fault_proof=proof)


# --------------------------------------------------------------------------- #
# L44-net-cut & L44-silent-peer: Direct worker network disconnect
# --------------------------------------------------------------------------- #

L44_DOC_LIMIT_REF: Final = (
    'website/src/content/docs/workers/heartbeats-recovery.md#recovery-time-after-a-worker-stops'
)
L44_HARNESS_KILL_EXIT_CODE: Final = 137


@dataclass(frozen=True, slots=True)
class L44SubcaseObservation:
    """One subcase of L44 (PostgreSQL server keepalive OFF or ON under network disconnect).

    Clocks:
    - ``child_gone_db_s`` and ``attempt2_start_db_s`` are both PostgreSQL server
      wall-clock epoch seconds (``clock_timestamp()`` / ``horsies_task_attempts.started_at``).
    - ``time_to_recovery_s`` is PostgreSQL server clock delta
      (``attempt1.finished_at - t_fault_db_s``).
    - ``child_stopped_after_fault_s``, ``time_to_worker_exit_s``, and
      ``server_lock_release_s`` are runner host ``time.monotonic()`` deltas from
      fault injection.
    """

    case_id: str
    server_keepalive_enabled: bool
    network_disconnected_proven: bool
    server_keepalive_config_proven: bool
    client_tcp_config_proven: bool
    advisory_lock_held_before_cut: bool
    liveness_path_reachable: bool
    worker_exited_during_fault: bool
    worker_exit_code: int | None
    time_to_worker_exit_s: float | None
    worker_exit_upper_bound_s: float
    child_state_during_fault: ChildProcState
    child_gone_before_reconnect: bool
    child_gone_db_s: float | None
    attempt2_start_db_s: float | None
    stop_before_start_min_margin_s: float
    attempt1_end_record: Attempt1EndRecord
    child_stopped_after_fault_s: float | None
    child_kill_upper_bound_s: float
    reaper_running_after_fault: bool
    recovered: bool
    recovered_status: str | None
    attempts: tuple[int, ...]
    fenced_commits: tuple[int, ...]
    server_lock_released_before_recovery: bool
    server_lock_release_s: float | None
    server_lock_release_bound_s: float
    time_to_recovery_s: float | None
    doc_recovery_lower_bound_s: float
    doc_recovery_upper_bound_s: float
    recovery_slack_lower_s: float
    recovery_slack_upper_s: float
    setup_failed: bool = False


@dataclass(frozen=True, slots=True)
class L44Observation:
    """Combined L44 observation across server keepalive OFF and ON subcases."""

    subcases: tuple[L44SubcaseObservation, ...]
    expect_keepalive_on_faster_recovery: bool


def _l44_stop_before_start_gap_s(sub: L44SubcaseObservation) -> float | None:
    if sub.child_gone_db_s is None or sub.attempt2_start_db_s is None:
        return None
    return round(sub.attempt2_start_db_s - sub.child_gone_db_s, 3)


def _l44_subcase_proof_label(sub: L44SubcaseObservation) -> str:
    lock_part = (
        f'lock_released@{sub.server_lock_release_s}s'
        if sub.server_lock_released_before_recovery
        else 'lock_held_past_recovery=True'
    )
    stop_gap = _l44_stop_before_start_gap_s(sub)
    return (
        f'{sub.case_id}:disconnected={sub.network_disconnected_proven},'
        f'ka_cfg={sub.server_keepalive_config_proven},'
        f'client_tcp_cfg={sub.client_tcp_config_proven},'
        f'{lock_part},'
        f'child_state={sub.child_state_during_fault.value},'
        f'gone_before_reconnect={sub.child_gone_before_reconnect},'
        f'stop_to_a2_start={stop_gap}s,'
        f'exit={sub.worker_exit_code}@{sub.time_to_worker_exit_s}s,'
        f'child_stop=+{sub.child_stopped_after_fault_s}s,'
        f'recovery={sub.time_to_recovery_s}s'
    )


def decide_l44_net_cut_verdict(obs: L44Observation) -> VerdictDecision:
    """Decide ``L44-net-cut`` (``no-overlapping-attempts/net-cut``). Pure.

    Proves strictly from public observables (real ``/proc/<pid>/status`` samples,
    container exit status, PostgreSQL server timestamps, public ``TaskDetail``,
    and the external fenced store) that the disconnected direct worker kills its
    held child before network reconnect and before attempt 2 starts
    (``attempt2.started_at - child_gone_db_s >= stop_before_start_min_margin_s``),
    exits fail-closed within bound, and commits at most once to the fenced store
    across both server-keepalive OFF and ON subcases.
    """
    if not obs.subcases:
        return VerdictDecision(verdict=Verdict.NOT_EXERCISED)
    if any(sub.setup_failed for sub in obs.subcases):
        return VerdictDecision(verdict=Verdict.SETUP_FAILED)

    off_cases = [sub for sub in obs.subcases if not sub.server_keepalive_enabled]
    on_cases = [sub for sub in obs.subcases if sub.server_keepalive_enabled]
    if len(off_cases) != 1 or len(on_cases) != 1:
        return VerdictDecision(verdict=Verdict.INCONCLUSIVE)

    for sub in obs.subcases:
        if not (
            sub.network_disconnected_proven
            and sub.server_keepalive_config_proven
            and sub.client_tcp_config_proven
            and sub.advisory_lock_held_before_cut
            and sub.reaper_running_after_fault
        ):
            return VerdictDecision(verdict=Verdict.INCONCLUSIVE)
        if sub.worker_exit_code == L44_HARNESS_KILL_EXIT_CODE:
            return VerdictDecision(verdict=Verdict.INCONCLUSIVE)
        if sub.child_state_during_fault in (
            ChildProcState.NOT_SAMPLED,
            ChildProcState.PROBE_FAILED,
        ):
            return VerdictDecision(verdict=Verdict.INCONCLUSIVE)

    proof = ';'.join(_l44_subcase_proof_label(sub) for sub in obs.subcases)

    for sub in obs.subcases:
        child_gone_proven = sub.child_state_during_fault in (
            ChildProcState.GONE,
            ChildProcState.STOPPED_OR_ZOMBIE,
        )
        child_killed_in_bounds = (
            child_gone_proven
            and sub.child_gone_before_reconnect
            and sub.attempt1_end_record in L44_ACCEPTED_ATTEMPT1_RECORDS
            and sub.child_stopped_after_fault_s is not None
            and 0.0 <= sub.child_stopped_after_fault_s <= sub.child_kill_upper_bound_s
        )
        stop_gap_s = _l44_stop_before_start_gap_s(sub)
        stop_before_start_ok = (
            stop_gap_s is not None
            and stop_gap_s >= sub.stop_before_start_min_margin_s
        )
        allowed_codes = {79} if sub.liveness_path_reachable else FAIL_CLOSED_EXIT_CODES
        worker_exit_ok = (
            sub.worker_exited_during_fault
            and sub.worker_exit_code in allowed_codes
            and sub.time_to_worker_exit_s is not None
            and 0.0 <= sub.time_to_worker_exit_s <= sub.worker_exit_upper_bound_s
        )
        recovered_ok = (
            sub.recovered
            and sub.recovered_status == 'COMPLETED'
            and sub.attempts == (1, 2)
            and sub.fenced_commits == (2,)
        )
        if not (child_killed_in_bounds and stop_before_start_ok and worker_exit_ok and recovered_ok):
            return VerdictDecision(verdict=Verdict.RED, fault_proof=proof)

    return VerdictDecision(verdict=Verdict.GREEN, fault_proof=proof)


class L44SilentPeerVerdictReason(str, Enum):
    """Closed reason of every ``L44-silent-peer`` verdict (``metrics.verdict_reason``)."""

    NO_SUBCASES = 'no_subcases'
    SETUP_FAILED = 'setup_failed'
    SUBCASES_NOT_PAIRED = 'subcases_not_paired'
    FAULT_NOT_PROVEN = 'fault_not_proven'
    LOCK_RELEASED_WITHOUT_KEEPALIVE = 'lock_released_without_keepalive'
    LOCK_NOT_RELEASED_WITH_KEEPALIVE = 'lock_not_released_with_keepalive'
    PRODUCT_DEFECT = 'product_defect'
    PROFILE_CANNOT_COMPARE_KEEPALIVE_RECOVERY = 'profile_cannot_compare_keepalive_recovery'
    RECOVERY_IN_DOCUMENTED_SLACK = 'recovery_in_documented_slack'
    ALL_SUBCASES_PASSED = 'all_subcases_passed'


@dataclass(frozen=True, slots=True)
class L44SilentPeerFaultProven:
    """The paired sub-cases and their faults and lock observations were proven."""


def _l44_silent_peer_fault(obs: L44Observation) -> L44SilentPeerFaultProven | L44SilentPeerVerdictReason:
    """The first unproven fact of the paired sub-cases. Pure."""
    off_cases = [sub for sub in obs.subcases if not sub.server_keepalive_enabled]
    on_cases = [sub for sub in obs.subcases if sub.server_keepalive_enabled]
    if len(off_cases) != 1 or len(on_cases) != 1:
        return L44SilentPeerVerdictReason.SUBCASES_NOT_PAIRED
    for sub in obs.subcases:
        if not (
            sub.network_disconnected_proven
            and sub.server_keepalive_config_proven
            and sub.client_tcp_config_proven
            and sub.advisory_lock_held_before_cut
            and sub.reaper_running_after_fault
        ):
            return L44SilentPeerVerdictReason.FAULT_NOT_PROVEN
        if not sub.server_keepalive_enabled and sub.server_lock_released_before_recovery:
            return L44SilentPeerVerdictReason.LOCK_RELEASED_WITHOUT_KEEPALIVE
        if sub.server_keepalive_enabled and (
            not sub.server_lock_released_before_recovery
            or sub.server_lock_release_s is None
            or sub.server_lock_release_s > sub.server_lock_release_bound_s
        ):
            return L44SilentPeerVerdictReason.LOCK_NOT_RELEASED_WITH_KEEPALIVE
    return L44SilentPeerFaultProven()


def decide_l44_silent_peer_verdict(obs: L44Observation) -> VerdictDecision:
    """Decide ``L44-silent-peer`` (``crash-detected/silent-peer``). Pure.

    Evaluates server advisory-lock retention (OFF) vs release (ON), recovery
    time against the exact documented window (``AMBER`` with ``L44_DOC_LIMIT_REF``
    if within the separate operational slack band, ``RED`` outside it), and
    ON < OFF ordering when the profile allows liveness-gone recovery to beat
    ``running_stale_threshold_ms``. When the profile cannot exercise ON < OFF
    ordering (e.g. ``fast`` where ``owner_gone_span_s + server_lock_release_bound_s = 61 s > 50 s``),
    real recovery/window failures still return ``RED`` while otherwise passing
    runs return ``INCONCLUSIVE`` (never claiming ``GREEN`` for an unexercised
    clause).
    """
    if not obs.subcases:
        return VerdictDecision(
            verdict=Verdict.NOT_EXERCISED, reason=L44SilentPeerVerdictReason.NO_SUBCASES.value,
        )
    if any(sub.setup_failed for sub in obs.subcases):
        return VerdictDecision(
            verdict=Verdict.SETUP_FAILED, reason=L44SilentPeerVerdictReason.SETUP_FAILED.value,
        )
    match _l44_silent_peer_fault(obs):
        case L44SilentPeerVerdictReason() as unproven:
            return VerdictDecision(verdict=Verdict.INCONCLUSIVE, reason=unproven.value)
        case L44SilentPeerFaultProven():
            pass

    off_cases = [sub for sub in obs.subcases if not sub.server_keepalive_enabled]
    on_cases = [sub for sub in obs.subcases if sub.server_keepalive_enabled]
    proof = ';'.join(_l44_subcase_proof_label(sub) for sub in obs.subcases)
    used_slack = False

    for sub in obs.subcases:
        if not (
            sub.recovered
            and sub.recovered_status == 'COMPLETED'
            and sub.attempts == (1, 2)
            and sub.attempt1_end_record in L44_ACCEPTED_ATTEMPT1_RECORDS
            and sub.time_to_recovery_s is not None
        ):
            return _l44_silent_peer_red(proof)
        t_rec = sub.time_to_recovery_s
        slack_lo = max(0.0, sub.doc_recovery_lower_bound_s - sub.recovery_slack_lower_s)
        slack_hi = sub.doc_recovery_upper_bound_s + sub.recovery_slack_upper_s
        if not (slack_lo <= t_rec <= slack_hi):
            return _l44_silent_peer_red(proof)
        if not (sub.doc_recovery_lower_bound_s <= t_rec <= sub.doc_recovery_upper_bound_s):
            used_slack = True

    keepalive_off = off_cases[0]
    keepalive_on = on_cases[0]
    if not obs.expect_keepalive_on_faster_recovery:
        # Profile cannot exercise the ON-faster-than-OFF recovery clause because
        # owner_gone_span_s + server_lock_release_bound_s exceeds running_stale_s -> INCONCLUSIVE.
        return VerdictDecision(
            verdict=Verdict.INCONCLUSIVE,
            fault_proof=proof,
            reason=L44SilentPeerVerdictReason.PROFILE_CANNOT_COMPARE_KEEPALIVE_RECOVERY.value,
        )

    assert keepalive_on.time_to_recovery_s is not None
    assert keepalive_off.time_to_recovery_s is not None
    if keepalive_on.time_to_recovery_s >= keepalive_off.time_to_recovery_s:
        return _l44_silent_peer_red(proof)

    if used_slack:
        return VerdictDecision(
            verdict=Verdict.AMBER,
            fault_proof=proof,
            doc_limit_ref=L44_DOC_LIMIT_REF,
            all_doc_limit_refs=(L44_DOC_LIMIT_REF,),
            reason=L44SilentPeerVerdictReason.RECOVERY_IN_DOCUMENTED_SLACK.value,
        )
    return VerdictDecision(
        verdict=Verdict.GREEN,
        fault_proof=proof,
        reason=L44SilentPeerVerdictReason.ALL_SUBCASES_PASSED.value,
    )


def _l44_silent_peer_red(proof: str) -> VerdictDecision:
    return VerdictDecision(
        verdict=Verdict.RED, fault_proof=proof, reason=L44SilentPeerVerdictReason.PRODUCT_DEFECT.value,
    )


# --------------------------------------------------------------------------- #
# L44-socket: Client-side silent dead-socket detection (30 to 40 s)
# --------------------------------------------------------------------------- #


@dataclass(frozen=True, slots=True)
class L44SocketObservation:
    """Client-side dead-socket detection bounds under direct network disconnect."""

    network_disconnected_proven: bool
    server_keepalive_off_proven: bool
    client_tcp_config_proven: bool
    backends_connected_before_cut: bool
    established_sockets_before_cut: int
    active_write_succeeded_after_cut: bool
    active_write_failed: bool
    active_write_retryable: bool | None
    active_write_is_connection_error: bool
    write_socket_gone_on_error: bool
    write_detect_s: float | None
    write_min_s: float
    write_max_s: float
    idle_socket_dropped: bool
    idle_detect_since_last_pkt_s: float | None
    idle_detect_since_cut_s: float | None
    idle_min_s: float
    idle_max_s: float
    setup_failed: bool = False


def decide_l44_socket_verdict(obs: L44SocketObservation) -> VerdictDecision:
    """Decide L44-socket verdict against the stated 30-40 s client detection window. Pure."""
    if obs.setup_failed:
        return VerdictDecision(verdict=Verdict.SETUP_FAILED)
    if not (
        obs.network_disconnected_proven
        and obs.server_keepalive_off_proven
        and obs.client_tcp_config_proven
        and obs.backends_connected_before_cut
        and obs.established_sockets_before_cut >= 2
    ):
        return VerdictDecision(verdict=Verdict.INCONCLUSIVE)

    # A query succeeding after disconnect proves the network cut did not hold -> INCONCLUSIVE.
    if obs.active_write_succeeded_after_cut:
        return VerdictDecision(verdict=Verdict.INCONCLUSIVE)

    # An error/drop below the silent-cut floors means an immediate reset or early
    # pool-checkout timeout occurred rather than a silent socket timeout -> INCONCLUSIVE.
    if obs.write_detect_s is not None and obs.write_detect_s < obs.write_min_s:
        return VerdictDecision(verdict=Verdict.INCONCLUSIVE)
    if (
        obs.idle_detect_since_last_pkt_s is not None
        and obs.idle_detect_since_last_pkt_s < obs.idle_min_s
    ):
        return VerdictDecision(verdict=Verdict.INCONCLUSIVE)

    proof = (
        f'network_disconnected={obs.network_disconnected_proven},'
        f'server_ka_off={obs.server_keepalive_off_proven},'
        f'client_tcp_cfg={obs.client_tcp_config_proven},'
        f'established_sockets={obs.established_sockets_before_cut},'
        f'write_detect_s={obs.write_detect_s},'
        f'write_conn_err={obs.active_write_is_connection_error},'
        f'write_sock_gone={obs.write_socket_gone_on_error},'
        f'idle_detect_last_pkt_s={obs.idle_detect_since_last_pkt_s},'
        f'idle_detect_cut_s={obs.idle_detect_since_cut_s}'
    )

    write_ok = (
        obs.active_write_failed
        and obs.active_write_retryable is True
        and obs.active_write_is_connection_error
        and obs.write_socket_gone_on_error
        and obs.write_detect_s is not None
        and obs.write_min_s <= obs.write_detect_s <= obs.write_max_s
    )
    idle_ok = (
        obs.idle_socket_dropped
        and obs.idle_detect_since_last_pkt_s is not None
        and obs.idle_min_s <= obs.idle_detect_since_last_pkt_s <= obs.idle_max_s
    )
    return VerdictDecision(
        verdict=Verdict.GREEN if (write_ok and idle_ok) else Verdict.RED,
        fault_proof=proof,
    )


# --------------------------------------------------------------------------- #
# L45: Worker container CPU quota starvation with CPU-bound ISOLATED children
# --------------------------------------------------------------------------- #

L45_DOC_LIMIT_REF: Final = (
    'website/src/content/docs/workers/heartbeats-recovery.md#rule-thresholds-hold-the-heartbeats'
)

# The burn outlasts the fail-closed window W by this margin, so a false
# fail-closed (no beat for W while the children burn) can occur during the row.
L45_BURN_PAST_W_MARGIN_S: Final = 5.0
L45_MIN_BURN_WALL_S: Final = 18.0
L45_BURN_HEARTBEAT_MULTIPLIER: Final = 2.0
L45_BURN_HEARTBEAT_EXTRA_S: Final = 10.0


def derive_l45_burn_s(*, runner_heartbeat_s: float, fail_closed_window_s: float) -> float:
    """Burn duration of L45: the longest of the floor, the heartbeat-derived span and ``W + margin``. Pure."""
    return max(
        L45_MIN_BURN_WALL_S,
        L45_BURN_HEARTBEAT_MULTIPLIER * runner_heartbeat_s + L45_BURN_HEARTBEAT_EXTRA_S,
        fail_closed_window_s + L45_BURN_PAST_W_MARGIN_S,
    )


@dataclass(frozen=True, slots=True)
class BeatLatenessStats:
    """Runner heartbeat interval, head/tail coverage, and lateness summary across tasks."""

    task_count: int
    total_beats: int
    min_beats_per_task: int
    gap_count: int
    max_head_gap_s: float | None
    max_tail_gap_s: float | None
    max_inter_beat_gap_s: float | None
    median_gap_s: float | None
    p95_gap_s: float | None
    max_gap_s: float | None
    p95_lateness_s: float | None
    max_lateness_s: float | None


def compute_beat_lateness_stats(
    timestamps_by_task: Mapping[str, Sequence[float]],
    *,
    expected_interval_s: float,
    attempt_windows: Mapping[str, tuple[float, float]] | None = None,
) -> BeatLatenessStats:
    """Compute inter-beat plus optional head/tail gap and lateness stats on DB clock epochs. Pure.

    When ``attempt_windows`` maps ``task_id -> (started_at_db_s, finished_at_db_s)``
    (same PostgreSQL server clock as ``horsies_heartbeats.sent_at = NOW()``), the
    head gap (``first_beat - started_at``) and tail gap (``finished_at - last_beat``)
    are included in ``max_gap_s`` and ``max_lateness_s`` so a silent head or tail
    cannot hide behind narrow interior beats.
    """
    if not timestamps_by_task:
        return BeatLatenessStats(
            task_count=0,
            total_beats=0,
            min_beats_per_task=0,
            gap_count=0,
            max_head_gap_s=None,
            max_tail_gap_s=None,
            max_inter_beat_gap_s=None,
            median_gap_s=None,
            p95_gap_s=None,
            max_gap_s=None,
            p95_lateness_s=None,
            max_lateness_s=None,
        )

    counts: list[int] = []
    inter_gaps: list[float] = []
    head_gaps: list[float] = []
    tail_gaps: list[float] = []
    all_coverage_gaps: list[float] = []

    for tid, raw_ts in timestamps_by_task.items():
        ordered = sorted(float(t) for t in raw_ts)
        counts.append(len(ordered))
        for prev, curr in zip(ordered, ordered[1:], strict=False):
            gap = max(0.0, curr - prev)
            inter_gaps.append(gap)
            all_coverage_gaps.append(gap)
        if attempt_windows is not None and tid in attempt_windows:
            start_s, end_s = attempt_windows[tid]
            if ordered:
                h_gap = max(0.0, ordered[0] - start_s)
                t_gap = max(0.0, end_s - ordered[-1])
            else:
                span = max(0.0, end_s - start_s)
                h_gap = span
                t_gap = span
            head_gaps.append(h_gap)
            tail_gaps.append(t_gap)
            all_coverage_gaps.append(h_gap)
            all_coverage_gaps.append(t_gap)

    max_head = round(max(head_gaps), 3) if head_gaps else None
    max_tail = round(max(tail_gaps), 3) if tail_gaps else None

    if not all_coverage_gaps:
        return BeatLatenessStats(
            task_count=len(counts),
            total_beats=sum(counts),
            min_beats_per_task=min(counts),
            gap_count=0,
            max_head_gap_s=max_head,
            max_tail_gap_s=max_tail,
            max_inter_beat_gap_s=None,
            median_gap_s=None,
            p95_gap_s=None,
            max_gap_s=None,
            p95_lateness_s=None,
            max_lateness_s=None,
        )

    sorted_inter = sorted(inter_gaps) if inter_gaps else sorted(all_coverage_gaps)
    n_inter = len(sorted_inter)
    median_idx = (n_inter - 1) // 2
    p95_idx = min(n_inter - 1, math.ceil(0.95 * n_inter) - 1)
    median_gap = round(sorted_inter[median_idx], 3)
    p95_gap = round(sorted_inter[p95_idx], 3)
    max_gap = round(max(all_coverage_gaps), 3)
    p95_late = round(max(0.0, p95_gap - expected_interval_s), 3)
    max_late = round(max(0.0, max_gap - expected_interval_s), 3)
    return BeatLatenessStats(
        task_count=len(counts),
        total_beats=sum(counts),
        min_beats_per_task=min(counts),
        gap_count=len(inter_gaps),
        max_head_gap_s=max_head,
        max_tail_gap_s=max_tail,
        max_inter_beat_gap_s=round(max(inter_gaps), 3) if inter_gaps else None,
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
    nr_periods_delta: int
    nr_throttled_delta: int
    throttled_usec_delta: int
    burn_window_s: float
    min_throttled_period_ratio: float
    min_throttled_wall_share: float
    children_cpu_ratios: tuple[float, ...]
    min_child_cpu_ratio: float
    max_children_cpu_ratio_sum: float
    expected_tasks: int
    tasks_on_throttled_worker: int
    completed_tasks: int
    max_attempts: int
    worker_crashed_attempts: int
    worker_running_after: bool
    reaper_running_after: bool
    followup_succeeded: bool
    min_beats_per_task: int
    nominal_beats_per_task: int  # recorded cadence reference, not a bound
    max_head_gap_s: float | None
    max_tail_gap_s: float | None  # includes the finalize: the fence gives no beat to a finalizing row
    max_inter_beat_gap_s: float | None
    max_gap_s: float | None  # head, inter-beat and tail gaps together
    max_lateness_s: float | None
    parent_cpu_share_vcpu: float  # quota minus the children's CPU share
    fail_closed_window_s: float
    amber_gap_window_share: float = 0.5
    setup_failed: bool = False
    cleanup_failed: bool = False


def decide_l45_verdict(obs: L45Observation) -> VerdictDecision:
    """Decide L45 verdict under proven container CPU throttling and CPU-bound children. Pure."""
    if obs.expected_tasks <= 0:
        return VerdictDecision(verdict=Verdict.NOT_EXERCISED)
    if obs.setup_failed:
        return VerdictDecision(verdict=Verdict.SETUP_FAILED)

    throttled_period_ratio = (
        obs.nr_throttled_delta / obs.nr_periods_delta
        if obs.nr_periods_delta > 0
        else 0.0
    )
    throttled_wall_share = (
        (obs.throttled_usec_delta / 1_000_000.0) / obs.burn_window_s
        if obs.burn_window_s > 0.0
        else 0.0
    )
    cgroup_throttled_proven = (
        obs.nr_periods_delta > 0
        and obs.burn_window_s > 0.0
        and throttled_period_ratio >= obs.min_throttled_period_ratio
        and throttled_wall_share >= obs.min_throttled_wall_share
    )
    cpu_ratio_sum = round(sum(obs.children_cpu_ratios), 4)
    children_cpu_starved_proven = (
        len(obs.children_cpu_ratios) == obs.expected_tasks
        and all(r >= obs.min_child_cpu_ratio for r in obs.children_cpu_ratios)
        and cpu_ratio_sum <= obs.max_children_cpu_ratio_sum
    )

    if not (
        obs.quota_applied_proven
        and obs.tasks_on_throttled_worker == obs.expected_tasks
        and cgroup_throttled_proven
        and children_cpu_starved_proven
        and obs.reaper_running_after
    ):
        return VerdictDecision(verdict=Verdict.INCONCLUSIVE)

    margin_s = (
        round(obs.fail_closed_window_s - obs.max_gap_s, 3)
        if obs.max_gap_s is not None
        else None
    )
    proof = (
        f'quota_applied=True,'
        f'on_throttled_worker={obs.tasks_on_throttled_worker}/{obs.expected_tasks},'
        f'throttled_periods={obs.nr_throttled_delta}/{obs.nr_periods_delta}'
        f'({throttled_period_ratio:.2f}),'
        f'throttled_wall_share={throttled_wall_share:.2f},'
        f'children_cpu_ratio_sum={cpu_ratio_sum:.3f}<={obs.max_children_cpu_ratio_sum:g},'
        f'min_beats={obs.min_beats_per_task}(nominal={obs.nominal_beats_per_task}),'
        f'parent_cpu_share_vcpu={obs.parent_cpu_share_vcpu:.3f},'
        f'head_gap_s={obs.max_head_gap_s},'
        f'inter_beat_gap_s={obs.max_inter_beat_gap_s},'
        f'tail_gap_incl_finalize_s={obs.max_tail_gap_s},'
        f'max_gap_s={obs.max_gap_s},margin_s={margin_s}'
    )

    ok = (
        obs.completed_tasks == obs.expected_tasks
        and obs.max_attempts == 1
        and obs.worker_crashed_attempts == 0
        and obs.worker_running_after
        and obs.followup_succeeded
        and obs.max_gap_s is not None
        and obs.max_gap_s < obs.fail_closed_window_s
    )
    if not ok:
        return VerdictDecision(verdict=Verdict.RED, fault_proof=proof)
    if obs.cleanup_failed:
        return VerdictDecision(verdict=Verdict.SETUP_FAILED, fault_proof=proof)
    assert obs.max_gap_s is not None
    if obs.max_gap_s >= obs.fail_closed_window_s * obs.amber_gap_window_share:
        return VerdictDecision(
            verdict=Verdict.AMBER,
            fault_proof=proof,
            doc_limit_ref=L45_DOC_LIMIT_REF,
            all_doc_limit_refs=(L45_DOC_LIMIT_REF,),
        )
    return VerdictDecision(verdict=Verdict.GREEN, fault_proof=proof)


# --------------------------------------------------------------------------- #
# L15: Mounted monitoring web UI & fleet collector under db.refuse and db.pause
# --------------------------------------------------------------------------- #


class L15FaultMechanism(str, Enum):
    """Database outage injection mechanism exercised by L15."""

    REFUSE = 'refuse'
    PAUSE = 'pause'


@dataclass(frozen=True, slots=True)
class L15HttpRequestObservation:
    """Observed HTTP result and runner-monotonic latency of one monitoring API request."""

    route: str
    method: str
    status_code: int | None
    elapsed_s: float
    timed_out: bool = False
    transport_error: str | None = None


@dataclass(frozen=True, slots=True)
class L15ColdBootObservation:
    """Cold-started observe-only web mount against an unreachable database (``db.refuse``)."""

    client: str
    proxy_disabled_proven: bool
    ddl_trigger_installed: bool
    ddl_events_count: int
    meta_status_code: int | None
    meta_schema_state: str | None
    meta_actions: str | None
    meta_disabled_reason: str | None
    meta_base_path: str | None
    read_status_code: int | None
    read_elapsed_s: float | None
    read_upper_bound_s: float
    recovered_meta_status_code: int | None
    recovered_meta_schema_state: str | None
    recovered_meta_actions: str | None
    recovered_read_status_code: int | None
    web_running_after: bool
    setup_failed: bool = False
    cleanup_failed: bool = False


@dataclass(frozen=True, slots=True)
class L15FaultSubcaseObservation:
    """Warm observe-only mounted web UI and standalone fleet collector under ``db.refuse`` or ``db.pause``."""

    client: str
    mechanism: L15FaultMechanism
    fault_proven_at_source: bool
    pre_fault_backends_connected: bool
    ddl_trigger_installed: bool
    ddl_events_count: int
    web_requests: tuple[L15HttpRequestObservation, ...]
    request_lower_bound_s: float
    request_upper_bound_s: float
    meta_status_during_fault: int | None
    meta_schema_state_during_fault: str | None
    web_metrics_status: int | None
    web_metrics_elapsed_s: float | None
    web_metrics_lower_bound_s: float
    web_metrics_upper_bound_s: float
    web_metrics_failed_queries_count: int
    expected_fleet_queries: tuple[str, ...]
    collector_running_during_fault: bool
    collector_status_during_fault: int | None
    collector_failed_queries_during_fault: int
    collector_per_query_errors_delta: tuple[tuple[str, int], ...]
    collector_stale_gauge_absent: bool
    web_running_after_fault: bool
    collector_running_after_fault: bool
    post_recovery_read_status: int | None
    post_recovery_meta_schema_state: str | None
    post_recovery_collector_failed_queries: int
    post_recovery_collector_schema_gauge_present: bool
    setup_failed: bool = False
    cleanup_failed: bool = False


def decide_l15_cold_boot_verdict(obs: L15ColdBootObservation) -> VerdictDecision:
    """Decide per-client L15 cold-boot verdict under ``db.refuse``. Pure.

    Checks SETUP_FAILED and INCONCLUSIVE before RED, enforces zero DDL captured by
    the database event trigger, requires ``schema_state="UNKNOWN"`` (never ``ABSENT``),
    bounded HTTP 503 on ``/api/tasks``, and recovery to ``MATCH``/``ENABLED`` plus a
    real ``GET /api/tasks`` 200 without restarting the web process. Cleanup errors
    never hide a proven RED.
    """
    if obs.setup_failed:
        return VerdictDecision(verdict=Verdict.SETUP_FAILED)

    if (
        not obs.proxy_disabled_proven
        or not obs.ddl_trigger_installed
        or obs.meta_status_code is None
        or obs.meta_schema_state == 'MATCH'
        or obs.read_status_code == 200
    ):
        return VerdictDecision(verdict=Verdict.INCONCLUSIVE)

    proof = (
        f'client={obs.client};cold_boot:proxy_disabled=True,ddl_events={obs.ddl_events_count},'
        f'meta={obs.meta_status_code}/{obs.meta_schema_state}/{obs.meta_actions}/'
        f'{obs.meta_disabled_reason},'
        f'read={obs.read_status_code}@{obs.read_elapsed_s}s<={obs.read_upper_bound_s:g}s,'
        f'recovered_meta={obs.recovered_meta_status_code}/{obs.recovered_meta_schema_state}/'
        f'{obs.recovered_meta_actions},'
        f'recovered_read={obs.recovered_read_status_code},'
        f'web_alive={obs.web_running_after}'
    )
    ok = (
        obs.ddl_events_count == 0
        and obs.meta_status_code == 200
        and obs.meta_schema_state == 'UNKNOWN'
        and obs.meta_actions == 'DISABLED'
        and obs.meta_disabled_reason == 'SCHEMA_UNKNOWN'
        and obs.meta_base_path == '/monitoring'
        and obs.read_status_code == 503
        and obs.read_elapsed_s is not None
        and 0.0 <= obs.read_elapsed_s <= obs.read_upper_bound_s
        and obs.recovered_meta_status_code == 200
        and obs.recovered_meta_schema_state == 'MATCH'
        and obs.recovered_meta_actions == 'ENABLED'
        and obs.recovered_read_status_code == 200
        and obs.web_running_after
    )
    if not ok:
        return VerdictDecision(verdict=Verdict.RED, fault_proof=proof)
    return VerdictDecision(verdict=Verdict.GREEN, fault_proof=proof)


def decide_l15_fault_subcase_verdict(obs: L15FaultSubcaseObservation) -> VerdictDecision:
    """Decide per-client L15 warm ``db.refuse`` or ``db.pause`` verdict. Pure.

    Checks SETUP_FAILED and INCONCLUSIVE before RED:
    - source fault proof (proxy disabled + zero backends for refuse; paused + unresponsive
      protocol probe for pause);
    - pre-fault backend presence and active DDL guard trigger;
    - no DB leak (200/409) during the fault;
    - for ``db.pause``, lower-bound latency check so an instant refusal cannot masquerade
      as a frozen server;
    - per-query collector error counter growth (>= 1 on every expected fleet query),
      strict retained ``MATCH`` on warm ``/api/meta``, zero DDL events, bounded latency,
      and clean zero-restart recovery. Cleanup errors never hide a proven RED.
    """
    if obs.setup_failed:
        return VerdictDecision(verdict=Verdict.SETUP_FAILED)

    if (
        not obs.fault_proven_at_source
        or not obs.pre_fault_backends_connected
        or not obs.ddl_trigger_installed
        or not obs.web_requests
        or not obs.expected_fleet_queries
    ):
        return VerdictDecision(verdict=Verdict.INCONCLUSIVE)
    # If any read/action request succeeded (HTTP 200) or returned 409 (DB answered
    # ALREADY_TERMINAL on cancel) during the fault, the DB outage did not hold.
    if any(r.status_code in (200, 409) for r in obs.web_requests):
        return VerdictDecision(verdict=Verdict.INCONCLUSIVE)
    # Under db.pause (lower bound > 0), an HTTP 503 finishing below the derived wait floor
    # cannot be distinguished from an instant TCP refusal -> INCONCLUSIVE before RED.
    if obs.request_lower_bound_s > 0.0 and any(
        r.status_code == 503 and r.elapsed_s < obs.request_lower_bound_s
        for r in obs.web_requests
    ):
        return VerdictDecision(verdict=Verdict.INCONCLUSIVE)
    if (
        obs.web_metrics_lower_bound_s > 0.0
        and obs.web_metrics_status == 200
        and obs.web_metrics_elapsed_s is not None
        and obs.web_metrics_elapsed_s < obs.web_metrics_lower_bound_s
    ):
        return VerdictDecision(verdict=Verdict.INCONCLUSIVE)

    expected_count = len(obs.expected_fleet_queries)
    delta_map = dict(obs.collector_per_query_errors_delta)
    min_query_err_delta = min(
        (delta_map.get(q, 0) for q in obs.expected_fleet_queries),
        default=0,
    )
    total_query_err_delta = sum(delta_map.get(q, 0) for q in obs.expected_fleet_queries)
    statuses = [r.status_code for r in obs.web_requests]
    min_req_s = round(min(r.elapsed_s for r in obs.web_requests), 3)
    max_req_s = round(max(r.elapsed_s for r in obs.web_requests), 3)
    proof = (
        f'client={obs.client};{obs.mechanism.value}:fault_proven=True,'
        f'ddl_events={obs.ddl_events_count},'
        f'statuses={statuses},req_s=[{min_req_s},{max_req_s}]'
        f'in[{obs.request_lower_bound_s:g},{obs.request_upper_bound_s:g}],'
        f'meta={obs.meta_status_during_fault}/{obs.meta_schema_state_during_fault},'
        f'web_metrics={obs.web_metrics_status}@{obs.web_metrics_elapsed_s}s'
        f'in[{obs.web_metrics_lower_bound_s:g},{obs.web_metrics_upper_bound_s:g}]'
        f'(failed={obs.web_metrics_failed_queries_count}/{expected_count}),'
        f'collector_alive={obs.collector_running_during_fault}/{obs.collector_running_after_fault},'
        f'collector_failed={obs.collector_failed_queries_during_fault}/{expected_count},'
        f'collector_per_query_err_min={min_query_err_delta}(sum={total_query_err_delta}),'
        f'recovered_read={obs.post_recovery_read_status},'
        f'recovered_collector_failed={obs.post_recovery_collector_failed_queries}'
    )

    requests_ok = all(
        (not r.timed_out)
        and r.transport_error is None
        and r.status_code == 503
        and obs.request_lower_bound_s <= r.elapsed_s <= obs.request_upper_bound_s
        for r in obs.web_requests
    )
    meta_ok = (
        obs.meta_status_during_fault == 200
        and obs.meta_schema_state_during_fault == 'MATCH'
    )
    web_metrics_ok = (
        obs.web_metrics_status == 200
        and obs.web_metrics_elapsed_s is not None
        and obs.web_metrics_lower_bound_s
        <= obs.web_metrics_elapsed_s
        <= obs.web_metrics_upper_bound_s
        and obs.web_metrics_failed_queries_count == expected_count
    )
    collector_fault_ok = (
        obs.collector_running_during_fault
        and obs.collector_status_during_fault == 200
        and obs.collector_failed_queries_during_fault == expected_count
        and all(delta_map.get(q, 0) >= 1 for q in obs.expected_fleet_queries)
        and obs.collector_stale_gauge_absent
    )
    recovery_ok = (
        obs.web_running_after_fault
        and obs.collector_running_after_fault
        and obs.post_recovery_read_status == 200
        and obs.post_recovery_meta_schema_state == 'MATCH'
        and obs.post_recovery_collector_failed_queries == 0
        and obs.post_recovery_collector_schema_gauge_present
    )
    ok = (
        obs.ddl_events_count == 0
        and requests_ok
        and meta_ok
        and web_metrics_ok
        and collector_fault_ok
        and recovery_ok
    )
    if not ok:
        return VerdictDecision(verdict=Verdict.RED, fault_proof=proof)
    return VerdictDecision(verdict=Verdict.GREEN, fault_proof=proof)


# --------------------------------------------------------------------------- #
# L22: Lock and pause shorter than declared outage tolerance
# --------------------------------------------------------------------------- #


@dataclass(frozen=True, slots=True)
class CancelledBeatWaiter:
    """One runner-heartbeat waiter observed entering and leaving ``pg_locks`` during a lock."""

    pid: int
    query_start_epoch: float
    gone_epoch: float

    @property
    def lifetime_s(self) -> float:
        return round(max(0.0, self.gone_epoch - self.query_start_epoch), 3)


@dataclass(frozen=True, slots=True)
class CancelledBeatStats:
    """Summary of cancelled runner-beat waiters during a table lock."""

    count: int
    lifetimes_s: tuple[float, ...]
    cancel_to_reply_samples_s: tuple[float, ...]
    min_lifetime_s: float | None
    max_lifetime_s: float | None
    min_cancel_to_reply_s: float | None
    max_cancel_to_reply_s: float | None


def analyze_cancelled_beat_waiters(
    waiters: Sequence[CancelledBeatWaiter],
    *,
    beat_interval_s: float,
) -> CancelledBeatStats:
    """Compute statement lifetimes and cancel-to-reply durations from ``pg_locks`` waiter samples. Pure.

    ``cancel_to_reply`` is defined as ``max(0, (gone_epoch - query_start_epoch) - I)``, where
    ``gone_epoch`` is the first ``pg_locks`` poll without the waiter (50 ms poll step); it
    therefore includes up to one poll interval of detection lag and assumes the beat statement
    deadline equals ``I``.
    """
    if not waiters:
        return CancelledBeatStats(
            count=0,
            lifetimes_s=(),
            cancel_to_reply_samples_s=(),
            min_lifetime_s=None,
            max_lifetime_s=None,
            min_cancel_to_reply_s=None,
            max_cancel_to_reply_s=None,
        )
    lifetimes = tuple(w.lifetime_s for w in waiters)
    c2r = tuple(round(max(0.0, lt - beat_interval_s), 3) for lt in lifetimes)
    return CancelledBeatStats(
        count=len(waiters),
        lifetimes_s=lifetimes,
        cancel_to_reply_samples_s=c2r,
        min_lifetime_s=min(lifetimes),
        max_lifetime_s=max(lifetimes),
        min_cancel_to_reply_s=min(c2r),
        max_cancel_to_reply_s=max(c2r),
    )


class L22VerdictReason(str, Enum):
    """Closed reason of every L22 sub-case and row verdict (``metrics.verdict_reason``)."""

    SETUP_FAILED = 'setup_failed'
    POST_FAULT_HARNESS_ERROR = 'post_fault_harness_error'
    FAULT_NOT_PROVEN = 'fault_not_proven'
    FAULT_WINDOW_OUT_OF_BOUNDS = 'fault_window_out_of_bounds'
    WORKER_KILLED_EXTERNALLY = 'worker_killed_externally'
    REAPER_NOT_RUNNING = 'reaper_not_running'
    PRODUCT_DEFECT = 'product_defect'
    PROFILE_CANNOT_SEPARATE_TOLERANCE_FROM_OVERHEAD = 'profile_cannot_separate_tolerance_from_overhead'
    SUBCASE_PASSED = 'subcase_passed'
    ALL_SUBCASES_PASSED = 'all_subcases_passed'


@dataclass(frozen=True, slots=True)
class L22SubcaseDecision:
    """The verdict, its reason, and the proof fragment of one L22 sub-case."""

    verdict: Verdict
    reason: L22VerdictReason
    proof: str | None


@dataclass(frozen=True, slots=True)
class L22FaultWindowProven:
    """The fault of the sub-case was proven inside its window and declared bounds."""


@dataclass(frozen=True, slots=True)
class L22LockSubcaseObservation:
    """Observed facts for L22 ``db.lock`` sub-case (ACCESS EXCLUSIVE < tolerance)."""

    lock_target_s: float
    actual_lock_s: float
    outage_tolerance_s: float
    no_tolerance_regain_bound_s: float
    regain_bound_s: float
    lock_duration_tolerance_s: float
    lock_overflow_max_s: float
    declared_tolerance_margin_s: float
    regain_bound_margin_s: float
    lock_granted_proven: bool
    worker_blocked_on_lock: bool
    mode_proven: bool
    pre_fault_beats_count: int
    min_pre_fault_beats: int
    beats_during_lock_count: int
    post_unlock_beats_count: int
    min_post_unlock_beats: int
    cancelled_beats_count: int
    min_cancelled_beats: int
    min_cancelled_lifetime_s: float | None
    max_cancelled_lifetime_s: float | None
    cancelled_lifetime_lower_bound_s: float
    cancelled_lifetime_upper_bound_s: float
    max_cancel_to_reply_s: float | None
    first_beat_after_unlock_s: float | None
    beat_resume_upper_bound_s: float
    worker_running_throughout: bool
    worker_exit_code: int | None
    worker_restart_count: int
    reaper_running_after: bool
    reaper_restart_count: int
    task_status: str
    task_result_matched: bool
    task_attempts: int
    setup_failed: bool = False


@dataclass(frozen=True, slots=True)
class L22PauseSubcaseObservation:
    """Observed facts for L22 ``db.pause`` sub-case (frozen PostgreSQL < tolerance)."""

    pause_target_s: float
    actual_pause_s: float
    outage_tolerance_s: float
    no_tolerance_regain_bound_s: float
    regain_bound_s: float
    pause_duration_tolerance_s: float
    pause_overflow_max_s: float
    declared_tolerance_margin_s: float
    regain_bound_margin_s: float
    paused_initial: bool
    paused_before_unpause: bool
    probe_initial: PostgresProbeResult
    probe_before_unpause: PostgresProbeResult
    mode_proven: bool
    pre_fault_beats_count: int
    min_pre_fault_beats: int
    beats_during_pause_count: int
    post_unpause_beats_count: int
    min_post_unpause_beats: int
    first_beat_after_unpause_s: float | None
    beat_resume_upper_bound_s: float
    worker_running_throughout: bool
    worker_exit_code: int | None
    worker_restart_count: int
    reaper_running_after: bool
    reaper_restart_count: int
    task_status: str
    task_result_matched: bool
    task_attempts: int
    setup_failed: bool = False


@dataclass(frozen=True, slots=True)
class L22Observation:
    """Combined L22 observation across ``db.lock`` and ``db.pause`` sub-cases."""

    lock_case: L22LockSubcaseObservation | None
    pause_case: L22PauseSubcaseObservation | None
    lock_post_fault_error: str | None = None
    pause_post_fault_error: str | None = None


def _l22_window(
    *,
    fault_proven: bool,
    actual_s: float,
    target_s: float,
    duration_tolerance_s: float,
    overflow_max_s: float,
    declared_tolerance_margin_s: float,
    outage_tolerance_s: float,
    regain_bound_margin_s: float,
    regain_bound_s: float,
    worker_running_throughout: bool,
    worker_exit_code: int | None,
    reaper_running_after: bool,
    reaper_restart_count: int,
) -> L22FaultWindowProven | L22VerdictReason:
    """The first unproven fact of an L22 sub-case window. Pure."""
    if not fault_proven:
        return L22VerdictReason.FAULT_NOT_PROVEN
    if (
        actual_s < (target_s - duration_tolerance_s)
        or actual_s > (target_s + overflow_max_s)
        or (actual_s + declared_tolerance_margin_s) > outage_tolerance_s
        or (actual_s + regain_bound_margin_s) > regain_bound_s
    ):
        return L22VerdictReason.FAULT_WINDOW_OUT_OF_BOUNDS
    if not worker_running_throughout and worker_exit_code == SIGKILL_EXIT_CODE:
        return L22VerdictReason.WORKER_KILLED_EXTERNALLY
    if not reaper_running_after or reaper_restart_count != 0:
        return L22VerdictReason.REAPER_NOT_RUNNING
    return L22FaultWindowProven()


def _l22_after_window(
    *,
    ok: bool,
    actual_s: float,
    no_tolerance_regain_bound_s: float,
    frag: str,
) -> L22SubcaseDecision:
    """RED on a failed claim, INCONCLUSIVE when the fault is not past ``O``, else GREEN. Pure."""
    if not ok:
        return L22SubcaseDecision(Verdict.RED, L22VerdictReason.PRODUCT_DEFECT, frag)
    if actual_s <= no_tolerance_regain_bound_s:
        return L22SubcaseDecision(
            Verdict.INCONCLUSIVE,
            L22VerdictReason.PROFILE_CANNOT_SEPARATE_TOLERANCE_FROM_OVERHEAD,
            None,
        )
    return L22SubcaseDecision(Verdict.GREEN, L22VerdictReason.SUBCASE_PASSED, frag)


def evaluate_l22_lock_subcase(obs: L22LockSubcaseObservation) -> L22SubcaseDecision:
    """Evaluate L22 ``db.lock`` sub-case independently: SETUP_FAILED, INCONCLUSIVE before RED, then RED or separation-gated GREEN. Pure.

    A passing run requires ``O < actual_lock_s < T (< RB)`` to separate tolerance ride-through
    from the no-tolerance regain overhead ``O``; when a profile has ``T <= O`` (such as ``fast``),
    real fail-closed / cancel / resume defects still return ``RED``, while otherwise passing runs
    return ``INCONCLUSIVE`` rather than claiming ``GREEN``.
    """
    if obs.setup_failed:
        return L22SubcaseDecision(Verdict.SETUP_FAILED, L22VerdictReason.SETUP_FAILED, None)

    window = _l22_window(
        fault_proven=(
            obs.lock_granted_proven
            and obs.worker_blocked_on_lock
            and obs.mode_proven
            and obs.pre_fault_beats_count >= obs.min_pre_fault_beats
            and obs.beats_during_lock_count == 0
        ),
        actual_s=obs.actual_lock_s,
        target_s=obs.lock_target_s,
        duration_tolerance_s=obs.lock_duration_tolerance_s,
        overflow_max_s=obs.lock_overflow_max_s,
        declared_tolerance_margin_s=obs.declared_tolerance_margin_s,
        outage_tolerance_s=obs.outage_tolerance_s,
        regain_bound_margin_s=obs.regain_bound_margin_s,
        regain_bound_s=obs.regain_bound_s,
        worker_running_throughout=obs.worker_running_throughout,
        worker_exit_code=obs.worker_exit_code,
        reaper_running_after=obs.reaper_running_after,
        reaper_restart_count=obs.reaper_restart_count,
    )
    match window:
        case L22VerdictReason() as unproven:
            return L22SubcaseDecision(Verdict.INCONCLUSIVE, unproven, None)
        case L22FaultWindowProven():
            pass

    frag = (
        f'db_lock({obs.actual_lock_s}s,O={obs.no_tolerance_regain_bound_s:g}s,'
        f'T={obs.outage_tolerance_s:g}s,RB={obs.regain_bound_s:g}s,'
        f'pre_beats={obs.pre_fault_beats_count},during_beats={obs.beats_during_lock_count},'
        f'cancelled={obs.cancelled_beats_count},'
        f'lifetime=[{obs.min_cancelled_lifetime_s},{obs.max_cancelled_lifetime_s}]s,'
        f'c2r_max={obs.max_cancel_to_reply_s}s,'
        f'resume={obs.first_beat_after_unlock_s}s<={obs.beat_resume_upper_bound_s:g}s,'
        f'post_beats={obs.post_unlock_beats_count},'
        f'worker_alive={obs.worker_running_throughout},restarts={obs.worker_restart_count},'
        f'status={obs.task_status},att={obs.task_attempts})'
    )

    cancels_ok = (
        obs.cancelled_beats_count >= obs.min_cancelled_beats
        and obs.min_cancelled_lifetime_s is not None
        and obs.max_cancelled_lifetime_s is not None
        and obs.min_cancelled_lifetime_s >= obs.cancelled_lifetime_lower_bound_s
        and obs.max_cancelled_lifetime_s <= obs.cancelled_lifetime_upper_bound_s
    )
    resume_ok = (
        obs.post_unlock_beats_count >= obs.min_post_unlock_beats
        and obs.first_beat_after_unlock_s is not None
        and 0.0 <= obs.first_beat_after_unlock_s <= obs.beat_resume_upper_bound_s
    )
    ok = (
        obs.worker_running_throughout
        and obs.worker_restart_count == 0
        and cancels_ok
        and resume_ok
        and obs.task_status == 'COMPLETED'
        and obs.task_result_matched
        and obs.task_attempts == 1
    )
    return _l22_after_window(
        ok=ok,
        actual_s=obs.actual_lock_s,
        no_tolerance_regain_bound_s=obs.no_tolerance_regain_bound_s,
        frag=frag,
    )


def evaluate_l22_pause_subcase(obs: L22PauseSubcaseObservation) -> L22SubcaseDecision:
    """Evaluate L22 ``db.pause`` sub-case independently: SETUP_FAILED, INCONCLUSIVE before RED, then RED or separation-gated GREEN. Pure."""
    if obs.setup_failed:
        return L22SubcaseDecision(Verdict.SETUP_FAILED, L22VerdictReason.SETUP_FAILED, None)

    window = _l22_window(
        fault_proven=(
            obs.paused_initial
            and obs.paused_before_unpause
            and obs.probe_initial is PostgresProbeResult.NO_ANSWER_WITHIN_TIMEOUT
            and obs.probe_before_unpause is PostgresProbeResult.NO_ANSWER_WITHIN_TIMEOUT
            and obs.mode_proven
            and obs.pre_fault_beats_count >= obs.min_pre_fault_beats
            and obs.beats_during_pause_count == 0
        ),
        actual_s=obs.actual_pause_s,
        target_s=obs.pause_target_s,
        duration_tolerance_s=obs.pause_duration_tolerance_s,
        overflow_max_s=obs.pause_overflow_max_s,
        declared_tolerance_margin_s=obs.declared_tolerance_margin_s,
        outage_tolerance_s=obs.outage_tolerance_s,
        regain_bound_margin_s=obs.regain_bound_margin_s,
        regain_bound_s=obs.regain_bound_s,
        worker_running_throughout=obs.worker_running_throughout,
        worker_exit_code=obs.worker_exit_code,
        reaper_running_after=obs.reaper_running_after,
        reaper_restart_count=obs.reaper_restart_count,
    )
    match window:
        case L22VerdictReason() as unproven:
            return L22SubcaseDecision(Verdict.INCONCLUSIVE, unproven, None)
        case L22FaultWindowProven():
            pass

    frag = (
        f'db_pause({obs.actual_pause_s}s,O={obs.no_tolerance_regain_bound_s:g}s,'
        f'T={obs.outage_tolerance_s:g}s,RB={obs.regain_bound_s:g}s,'
        f'probes={obs.probe_initial.value}+{obs.probe_before_unpause.value},'
        f'pre_beats={obs.pre_fault_beats_count},during_beats={obs.beats_during_pause_count},'
        f'resume={obs.first_beat_after_unpause_s}s<={obs.beat_resume_upper_bound_s:g}s,'
        f'post_beats={obs.post_unpause_beats_count},'
        f'worker_alive={obs.worker_running_throughout},restarts={obs.worker_restart_count},'
        f'status={obs.task_status},att={obs.task_attempts})'
    )

    resume_ok = (
        obs.post_unpause_beats_count >= obs.min_post_unpause_beats
        and obs.first_beat_after_unpause_s is not None
        and 0.0 <= obs.first_beat_after_unpause_s <= obs.beat_resume_upper_bound_s
    )
    ok = (
        obs.worker_running_throughout
        and obs.worker_restart_count == 0
        and resume_ok
        and obs.task_status == 'COMPLETED'
        and obs.task_result_matched
        and obs.task_attempts == 1
    )
    return _l22_after_window(
        ok=ok,
        actual_s=obs.actual_pause_s,
        no_tolerance_regain_bound_s=obs.no_tolerance_regain_bound_s,
        frag=frag,
    )


def _l22_missing_subcase(post_fault_error: str | None) -> L22SubcaseDecision:
    """A sub-case with no observation: INCONCLUSIVE after a post-fault harness error, else SETUP_FAILED. Pure."""
    if post_fault_error is not None:
        return L22SubcaseDecision(
            Verdict.INCONCLUSIVE, L22VerdictReason.POST_FAULT_HARNESS_ERROR, None,
        )
    return L22SubcaseDecision(Verdict.SETUP_FAILED, L22VerdictReason.SETUP_FAILED, None)


def decide_l22_verdict(obs: L22Observation) -> VerdictDecision:
    """Decide L22 verdict across ``db.lock`` and ``db.pause`` below tolerance. Pure.

    Evaluates each sub-case independently so a proven RED in one sub-case is never
    hidden by INCONCLUSIVE or SETUP_FAILED in its sibling. Operational harness errors
    after fault injection map to INCONCLUSIVE rather than SETUP_FAILED. An INCONCLUSIVE
    row names an operational sub-case reason before the profile limit.
    """
    if (
        obs.lock_case is None
        and obs.pause_case is None
        and obs.lock_post_fault_error is None
        and obs.pause_post_fault_error is None
    ):
        return VerdictDecision(verdict=Verdict.SETUP_FAILED, reason=L22VerdictReason.SETUP_FAILED.value)

    decisions = [
        (
            _l22_missing_subcase(obs.lock_post_fault_error)
            if obs.lock_case is None
            else evaluate_l22_lock_subcase(obs.lock_case)
        ),
        (
            _l22_missing_subcase(obs.pause_post_fault_error)
            if obs.pause_case is None
            else evaluate_l22_pause_subcase(obs.pause_case)
        ),
    ]
    proof_parts = [d.proof for d in decisions if d.proof is not None]
    proof = 'below_tolerance:' + ';'.join(proof_parts) if proof_parts else None
    verdicts = [d.verdict for d in decisions]
    if Verdict.RED in verdicts:
        return VerdictDecision(
            verdict=Verdict.RED, fault_proof=proof, reason=L22VerdictReason.PRODUCT_DEFECT.value,
        )
    if Verdict.SETUP_FAILED in verdicts:
        return VerdictDecision(
            verdict=Verdict.SETUP_FAILED, fault_proof=proof, reason=L22VerdictReason.SETUP_FAILED.value,
        )
    if Verdict.INCONCLUSIVE in verdicts:
        reasons = [d.reason for d in decisions if d.verdict is Verdict.INCONCLUSIVE]
        operational = [
            r for r in reasons
            if r is not L22VerdictReason.PROFILE_CANNOT_SEPARATE_TOLERANCE_FROM_OVERHEAD
        ]
        return VerdictDecision(
            verdict=Verdict.INCONCLUSIVE,
            fault_proof=proof,
            reason=(operational or reasons)[0].value,
        )
    return VerdictDecision(
        verdict=Verdict.GREEN, fault_proof=proof, reason=L22VerdictReason.ALL_SUBCASES_PASSED.value,
    )


# --------------------------------------------------------------------------- #
# L23: Online migration DDL behind a long reader (55P03, LockWaitExhausted, 1ms floor)
# --------------------------------------------------------------------------- #

PG_LOCK_NOT_AVAILABLE_SQLSTATE: Final = '55P03'


@dataclass(frozen=True, slots=True)
class SchemaInitFailureSummary:
    """Structured classification of a ``DatabaseOperationFailed`` returned by schema init."""

    is_schema_init_failed: bool
    retryable: bool
    sqlstate: str | None


def extract_schema_init_failure(err: object) -> SchemaInitFailureSummary:
    """Extract ``SCHEMA_INIT_FAILED`` code, ``retryable``, and structured ``CoreServerError.sqlstate``. Pure.

    Matches structured ``sqlstate`` from ``err.failure_cause()`` only — never matches
    error message text substrings.
    """
    code = getattr(err, 'code', None)
    code_val = code.value if hasattr(code, 'value') else code
    is_schema_init_failed = str(code_val) == 'SCHEMA_INIT_FAILED'
    retryable = bool(getattr(err, 'retryable', False))
    sqlstate: str | None = None
    failure_cause_fn = getattr(err, 'failure_cause', None)
    cause = failure_cause_fn() if callable(failure_cause_fn) else getattr(err, 'cause', None)
    raw_sqlstate = getattr(cause, 'sqlstate', None)
    if isinstance(raw_sqlstate, str) and raw_sqlstate:
        sqlstate = raw_sqlstate
    return SchemaInitFailureSummary(
        is_schema_init_failed=is_schema_init_failed,
        retryable=retryable,
        sqlstate=sqlstate,
    )


@dataclass(frozen=True, slots=True)
class DdlWaitEpisode:
    """One ``AccessExclusiveLock`` wait episode of an Online migration observed on PostgreSQL's clock."""

    pid: int
    xact_start_epoch: float
    query_start_epoch: float | None
    first_seen_epoch: float
    last_seen_epoch: float
    gone_epoch: float

    @property
    def duration_s(self) -> float:
        """Elapsed wait from ``query_start`` (or ``first_seen``) to first-seen-gone on PG clock."""
        start = self.query_start_epoch if self.query_start_epoch is not None else self.first_seen_epoch
        return round(max(0.0, self.gone_epoch - start), 3)

    @property
    def observed_span_s(self) -> float:
        """Elapsed span from first to last ``pg_locks`` observation on PG clock."""
        return round(max(0.0, self.last_seen_epoch - self.first_seen_epoch), 3)


@dataclass(frozen=True, slots=True)
class L23ExhaustedSubcaseObservation:
    """Observed facts for L23 sub-case 1: persistent reader exhausts 5 runs of Online migration 1014.

    Runner beats and worker fail-closed are not exercised by this fault (migration 1014 locks its
    own table rather than ``horsies_tasks`` / ``horsies_heartbeats``) and are excluded from proven
    verdict assertions.
    """

    expected_lock_wait_s: float
    install_max_attempts: int
    elapsed_lower_bound_s: float
    elapsed_upper_bound_s: float
    elapsed_s: float
    rewound_to_version: int
    expected_rewound_version: int
    reader_lock_granted: bool
    live_worker_tolerances_ms: tuple[int | None, ...]
    expected_live_worker_tolerance_ms: int
    ddl_wait_episodes_observed: int
    ddl_episode_durations_s: tuple[float, ...]
    episode_duration_lower_bound_s: float
    episode_duration_upper_bound_s: float
    queued_keyed_send_blocked_proven: bool
    queued_keyed_send_succeeded: bool
    queued_keyed_send_elapsed_s: float | None
    queued_keyed_send_upper_bound_s: float
    install_returned_err: bool
    install_failure_is_schema_init: bool
    install_failure_retryable: bool
    install_failure_sqlstate: str | None
    migrations_max_version_after: int
    worker_running_throughout: bool
    worker_exit_code: int | None
    reaper_running_after: bool
    reaper_restart_count: int
    setup_failed: bool = False


@dataclass(frozen=True, slots=True)
class L23RetrySubcaseObservation:
    """Observed facts for L23 sub-case 2: reader ends after run 1's 55P03 wait -> retry succeeds."""

    rewound_to_version: int
    expected_rewound_version: int
    reader_lock_granted: bool
    first_wait_episode_completed_before_release: bool
    install_succeeded: bool
    migrations_max_version_after: int
    expected_final_version: int
    setup_failed: bool = False


@dataclass(frozen=True, slots=True)
class L23ZeroToleranceSubcaseObservation:
    """Observed facts for L23 sub-case 3: live worker with ``OutageTolerance.none()`` (T=0) -> 1ms floor."""

    rewound_to_version: int
    expected_rewound_version: int
    reader_lock_granted: bool
    zero_tol_worker_live_and_recorded_zero: bool
    install_returned_err: bool
    install_failure_is_schema_init: bool
    install_failure_retryable: bool
    install_failure_sqlstate: str | None
    elapsed_s: float
    floor_elapsed_lower_bound_s: float
    floor_elapsed_upper_bound_s: float
    migrations_max_version_after: int
    zero_tol_worker_exit_code: int | None
    setup_failed: bool = False


@dataclass(frozen=True, slots=True)
class L23Observation:
    """Combined L23 observation across persistent-reader exhaustion, retry recovery, and T=0 1ms floor."""

    exhausted_case: L23ExhaustedSubcaseObservation | None
    retry_case: L23RetrySubcaseObservation | None
    zero_tol_case: L23ZeroToleranceSubcaseObservation | None
    exhausted_post_fault_error: str | None = None
    retry_post_fault_error: str | None = None
    zero_tol_post_fault_error: str | None = None


def evaluate_l23_exhausted_subcase(
    obs: L23ExhaustedSubcaseObservation,
) -> tuple[Verdict, str | None]:
    """Evaluate L23 persistent-reader exhaustion sub-case independently. Pure."""
    if obs.setup_failed:
        return Verdict.SETUP_FAILED, None

    tolerances_valid = bool(obs.live_worker_tolerances_ms) and all(
        t == obs.expected_live_worker_tolerance_ms for t in obs.live_worker_tolerances_ms
    )
    if (
        obs.rewound_to_version != obs.expected_rewound_version
        or not obs.reader_lock_granted
        or not tolerances_valid
        or obs.ddl_wait_episodes_observed < 1
        or not obs.queued_keyed_send_blocked_proven
        or (not obs.worker_running_throughout and obs.worker_exit_code == SIGKILL_EXIT_CODE)
        or not obs.reaper_running_after
        or obs.reaper_restart_count != 0
    ):
        return Verdict.INCONCLUSIVE, None

    frag = (
        f'exhausted(wait={obs.expected_lock_wait_s:g}s,'
        f'episodes={obs.ddl_wait_episodes_observed}/{obs.install_max_attempts},'
        f'ep_dur={list(obs.ddl_episode_durations_s)}s'
        f'in[{obs.episode_duration_lower_bound_s:g},{obs.episode_duration_upper_bound_s:g}],'
        f'elapsed={obs.elapsed_s}sin[{obs.elapsed_lower_bound_s:g},{obs.elapsed_upper_bound_s:g}],'
        f'sqlstate={obs.install_failure_sqlstate},retryable={obs.install_failure_retryable},'
        f'queued_send_ok={obs.queued_keyed_send_succeeded}@{obs.queued_keyed_send_elapsed_s}s,'
        f'max_ver={obs.migrations_max_version_after})'
    )

    elapsed_ok = obs.elapsed_lower_bound_s <= obs.elapsed_s <= obs.elapsed_upper_bound_s
    episodes_durations_ok = (
        len(obs.ddl_episode_durations_s) == obs.install_max_attempts
        and all(
            obs.episode_duration_lower_bound_s <= dur <= obs.episode_duration_upper_bound_s
            for dur in obs.ddl_episode_durations_s
        )
    )
    send_ok = (
        obs.queued_keyed_send_succeeded
        and obs.queued_keyed_send_elapsed_s is not None
        and obs.queued_keyed_send_elapsed_s <= obs.queued_keyed_send_upper_bound_s
    )
    ok = (
        obs.install_returned_err
        and obs.install_failure_is_schema_init
        and obs.install_failure_retryable
        and obs.install_failure_sqlstate == PG_LOCK_NOT_AVAILABLE_SQLSTATE
        and obs.ddl_wait_episodes_observed == obs.install_max_attempts
        and episodes_durations_ok
        and elapsed_ok
        and obs.migrations_max_version_after == obs.expected_rewound_version
        and send_ok
    )
    return (Verdict.GREEN if ok else Verdict.RED), frag


def evaluate_l23_retry_subcase(obs: L23RetrySubcaseObservation) -> tuple[Verdict, str | None]:
    """Evaluate L23 reader-releases-and-retry-succeeds sub-case independently. Pure."""
    if obs.setup_failed:
        return Verdict.SETUP_FAILED, None

    if (
        obs.rewound_to_version != obs.expected_rewound_version
        or not obs.reader_lock_granted
        or not obs.first_wait_episode_completed_before_release
    ):
        return Verdict.INCONCLUSIVE, None

    frag = (
        f'retry_ok(first_55P03_wait_done={obs.first_wait_episode_completed_before_release},'
        f'installed={obs.install_succeeded},'
        f'max_ver={obs.migrations_max_version_after}/{obs.expected_final_version})'
    )
    ok = (
        obs.install_succeeded
        and obs.migrations_max_version_after == obs.expected_final_version
    )
    return (Verdict.GREEN if ok else Verdict.RED), frag


def evaluate_l23_zero_tolerance_subcase(
    obs: L23ZeroToleranceSubcaseObservation,
) -> tuple[Verdict, str | None]:
    """Evaluate L23 ``T=0`` (``OutageTolerance.none()``) 1ms floor sub-case independently. Pure."""
    if obs.setup_failed:
        return Verdict.SETUP_FAILED, None

    if (
        obs.rewound_to_version != obs.expected_rewound_version
        or not obs.reader_lock_granted
        or not obs.zero_tol_worker_live_and_recorded_zero
    ):
        return Verdict.INCONCLUSIVE, None

    frag = (
        f't0_1ms_floor(sqlstate={obs.install_failure_sqlstate},'
        f'retryable={obs.install_failure_retryable},'
        f'elapsed={obs.elapsed_s}sin[{obs.floor_elapsed_lower_bound_s:g},'
        f'{obs.floor_elapsed_upper_bound_s:g}],'
        f'max_ver={obs.migrations_max_version_after},'
        f'zero_worker_exit={obs.zero_tol_worker_exit_code})'
    )
    ok = (
        obs.install_returned_err
        and obs.install_failure_is_schema_init
        and obs.install_failure_retryable
        and obs.install_failure_sqlstate == PG_LOCK_NOT_AVAILABLE_SQLSTATE
        and obs.floor_elapsed_lower_bound_s <= obs.elapsed_s <= obs.floor_elapsed_upper_bound_s
        and obs.migrations_max_version_after == obs.expected_rewound_version
        and obs.zero_tol_worker_exit_code == 0
    )
    return (Verdict.GREEN if ok else Verdict.RED), frag


def decide_l23_verdict(obs: L23Observation) -> VerdictDecision:
    """Decide L23 verdict across persistent-reader exhaustion, retry recovery, and T=0 1ms floor. Pure."""
    if (
        obs.exhausted_case is None
        and obs.retry_case is None
        and obs.zero_tol_case is None
        and obs.exhausted_post_fault_error is None
        and obs.retry_post_fault_error is None
        and obs.zero_tol_post_fault_error is None
    ):
        return VerdictDecision(verdict=Verdict.SETUP_FAILED)

    verdicts: list[Verdict] = []
    proof_parts: list[str] = []

    for case, post_err, evaluator in (
        (obs.exhausted_case, obs.exhausted_post_fault_error, evaluate_l23_exhausted_subcase),
        (obs.retry_case, obs.retry_post_fault_error, evaluate_l23_retry_subcase),
        (obs.zero_tol_case, obs.zero_tol_post_fault_error, evaluate_l23_zero_tolerance_subcase),
    ):
        if case is None:
            verdicts.append(
                Verdict.INCONCLUSIVE if post_err is not None else Verdict.SETUP_FAILED,
            )
        else:
            v, frag = evaluator(case)  # type: ignore[operator]
            verdicts.append(v)
            if frag is not None:
                proof_parts.append(frag)

    proof = 'ddl_behind_reader:' + ';'.join(proof_parts) if proof_parts else None
    if Verdict.RED in verdicts:
        return VerdictDecision(verdict=Verdict.RED, fault_proof=proof)
    if Verdict.SETUP_FAILED in verdicts:
        return VerdictDecision(verdict=Verdict.SETUP_FAILED, fault_proof=proof)
    if Verdict.INCONCLUSIVE in verdicts:
        return VerdictDecision(verdict=Verdict.INCONCLUSIVE, fault_proof=proof)
    return VerdictDecision(verdict=Verdict.GREEN, fault_proof=proof)


# --------------------------------------------------------------------------- #
# L20 & L21: Graceful drain under SIGTERM in outage, and past-regain-bound
# --------------------------------------------------------------------------- #


class RecoveryEvidenceKind(str, Enum):
    """Closed classification of stale-running recovery evidence from public ``TaskError.data``."""

    OWNER_GONE = 'OWNER_GONE'
    BEAT_AGE = 'BEAT_AGE'
    UNKNOWN = 'UNKNOWN'
    NOT_FAILED = 'NOT_FAILED'


def classify_recovery_evidence(
    error_code: str | None,
    error_data: Mapping[str, object] | None,
) -> RecoveryEvidenceKind:
    """Classify public ``WORKER_CRASHED`` recovery evidence from ``TaskError.data``. Pure.

    ``core/src/worker/recovery/owner_gone.rs`` records ``liveness_lock_free_since``;
    ``core/src/worker/recovery.rs`` (beat-age) records ``stale_threshold_ms``.
    """
    if error_code != 'WORKER_CRASHED':
        return RecoveryEvidenceKind.NOT_FAILED
    if not isinstance(error_data, Mapping):
        return RecoveryEvidenceKind.UNKNOWN
    has_owner_gone = 'liveness_lock_free_since' in error_data
    has_beat_age = 'stale_threshold_ms' in error_data
    if has_owner_gone and not has_beat_age:
        return RecoveryEvidenceKind.OWNER_GONE
    if has_beat_age and not has_owner_gone:
        return RecoveryEvidenceKind.BEAT_AGE
    return RecoveryEvidenceKind.UNKNOWN


_RFC3339_FRAC_RE: Final = re.compile(r'(\.\d{6})\d+(?=[Zz]|[+-]\d{2}:\d{2}$)')
_MIN_VALID_EPOCH_YEAR: Final = 2000


def parse_rfc3339_utc_epoch(raw: object) -> float | None:
    """Parse a timezone-aware RFC3339 / ISO-8601 timestamp string into a UTC POSIX epoch float. Pure.

    Truncates sub-microsecond fractional digits (e.g. Docker nanosecond timestamps) and rejects
    naive timestamps or sentinel zero timestamps (e.g. Docker's ``0001-01-01T00:00:00Z``).
    """
    if not isinstance(raw, str):
        return None
    text = raw.strip()
    if not text:
        return None
    normalized = _RFC3339_FRAC_RE.sub(r'\1', text)
    if normalized.endswith(('Z', 'z')):
        normalized = normalized[:-1] + '+00:00'
    try:
        dt = datetime.fromisoformat(normalized)
    except ValueError:
        return None
    if dt.tzinfo is None or dt.year < _MIN_VALID_EPOCH_YEAR:
        return None
    return dt.timestamp()


def parse_owner_gone_lock_free_epoch(error_data: Mapping[str, object] | None) -> float | None:
    """Parse public ``TaskError.data['liveness_lock_free_since']`` as a UTC epoch float. Pure."""
    if not isinstance(error_data, Mapping):
        return None
    return parse_rfc3339_utc_epoch(error_data.get('liveness_lock_free_since'))


def parse_docker_rfc3339_epoch(raw: str | None) -> float | None:
    """Parse a Docker Engine RFC3339 timestamp (e.g. ``ContainerState.finished_at``) into UTC epoch. Pure."""
    return parse_rfc3339_utc_epoch(raw)


def attempt_recorded_by_kind(phases: object) -> str | None:
    """Extract ``recorded_by.kind`` (``'worker'``, ``'recovery'``, ``'cancel'``) from public ``AttemptPhasesInfo``. Pure."""
    if getattr(phases, 'kind', None) != 'captured':
        return None
    recorded_by = getattr(phases, 'recorded_by', None)
    kind = getattr(recorded_by, 'kind', None)
    return str(kind) if isinstance(kind, str) and kind else None


@dataclass(frozen=True, slots=True)
class L20Observation:
    """Observed external facts for L20 (``task-end-survives-outage/sigterm-in-outage``)."""

    expected_tasks: int
    nominal_outage_s: float
    outage_tolerance_s: float
    refuse_proxies_disabled_initial: bool
    refuse_proxies_disabled_before_restore: bool
    pre_outage_backends_connected: bool
    refuse_backends_dropped_to_zero: bool
    refuse_backends_zero_before_restore: bool
    mode_proven: bool
    marker_ids_match_sent: bool
    started_before_fault_proven: bool
    worker_running_before_sigterm: bool
    metrics_scraped_before_sigterm: bool
    held_ends_before_sigterm: int
    metrics_scraped_at_sigterm: bool
    held_ends_at_sigterm: int
    sigterm_offset_s: float | None
    sigterm_offset_lower_bound_s: float
    sigterm_offset_upper_bound_s: float
    post_sigterm_outage_s: float | None
    post_sigterm_outage_min_s: float
    actual_outage_s: float | None
    outage_duration_tolerance_s: float
    outage_overflow_max_s: float
    declared_tolerance_margin_s: float
    worker_stayed_running_until_restore: bool
    worker_entered_stopping_during_outage: bool
    metrics_scraped_after_sigterm: bool
    held_ends_after_sigterm_max: int
    metrics_scraped_before_restore: bool
    held_ends_before_restore: int
    worker_exited: bool
    worker_exit_code: int | None
    worker_restart_count: int
    stop_duration_s: float | None
    worker_stop_bound_s: float
    exit_after_restore_s: float | None
    reaper_running_after: bool
    reaper_restart_count: int
    terminal_epochs_proven: bool
    completed_during_outage: bool
    completed_before_worker_exit_proven: bool
    never_terminal_count: int
    completed_count: int
    verified_results_count: int
    result_mismatches_count: int
    single_attempt_tasks_count: int
    worker_recorded_tasks_count: int
    setup_failed: bool = False
    post_fault_error: str | None = None


def decide_l20_verdict(obs: L20Observation) -> VerdictDecision:
    """Decide L20 verdict (SIGTERM 1s into a short DB refusal with held ends). Pure.

    Checks SETUP_FAILED, then INCONCLUSIVE (post-fault operational harness error, fault proof,
    timing windows, held-ends precondition at SIGTERM instant, missed window, external SIGKILL 137)
    before RED (early exit before restore, dropped held ends before restore, non-zero exit code,
    exceeding derived worker stop bound, lost/mismatched/retried outcomes, or commit after worker exit).
    """
    if obs.setup_failed:
        return VerdictDecision(verdict=Verdict.SETUP_FAILED)
    if obs.expected_tasks < 1:
        return VerdictDecision(verdict=Verdict.NOT_EXERCISED)
    if obs.post_fault_error is not None:
        return VerdictDecision(verdict=Verdict.INCONCLUSIVE)

    # INCONCLUSIVE checks before RED.
    if (
        not obs.refuse_proxies_disabled_initial
        or not obs.refuse_proxies_disabled_before_restore
        or not obs.pre_outage_backends_connected
        or not obs.refuse_backends_dropped_to_zero
        or not obs.refuse_backends_zero_before_restore
    ):
        return VerdictDecision(verdict=Verdict.INCONCLUSIVE)
    if (
        not obs.mode_proven
        or not obs.marker_ids_match_sent
        or not obs.started_before_fault_proven
        or not obs.worker_running_before_sigterm
    ):
        return VerdictDecision(verdict=Verdict.INCONCLUSIVE)
    if (
        not obs.metrics_scraped_before_sigterm
        or obs.held_ends_before_sigterm < obs.expected_tasks
        or not obs.metrics_scraped_at_sigterm
        or obs.held_ends_at_sigterm < obs.expected_tasks
    ):
        return VerdictDecision(verdict=Verdict.INCONCLUSIVE)
    if (
        obs.sigterm_offset_s is None
        or obs.sigterm_offset_s < obs.sigterm_offset_lower_bound_s
        or obs.sigterm_offset_s > obs.sigterm_offset_upper_bound_s
    ):
        return VerdictDecision(verdict=Verdict.INCONCLUSIVE)
    if (
        obs.post_sigterm_outage_s is None
        or obs.post_sigterm_outage_s < obs.post_sigterm_outage_min_s
    ):
        return VerdictDecision(verdict=Verdict.INCONCLUSIVE)
    if (
        obs.actual_outage_s is None
        or obs.actual_outage_s < (obs.nominal_outage_s - obs.outage_duration_tolerance_s)
        or obs.actual_outage_s > (obs.nominal_outage_s + obs.outage_overflow_max_s)
        or (obs.actual_outage_s + obs.declared_tolerance_margin_s) > obs.outage_tolerance_s
    ):
        return VerdictDecision(verdict=Verdict.INCONCLUSIVE)
    if obs.worker_exited and obs.worker_exit_code == SIGKILL_EXIT_CODE:
        return VerdictDecision(verdict=Verdict.INCONCLUSIVE)
    if not obs.reaper_running_after or obs.reaper_restart_count != 0:
        return VerdictDecision(verdict=Verdict.INCONCLUSIVE)
    if obs.completed_count > 0 and not obs.terminal_epochs_proven:
        return VerdictDecision(verdict=Verdict.INCONCLUSIVE)
    if obs.completed_during_outage:
        return VerdictDecision(verdict=Verdict.INCONCLUSIVE)

    proof = (
        f'db_refuse_sigterm:outage={obs.actual_outage_s}s(sigterm@{obs.sigterm_offset_s}s,'
        f'post_sigterm={obs.post_sigterm_outage_s}s),'
        f'pg_backends=0_start_and_pre_restore,'
        f'held_ends={obs.held_ends_before_sigterm}@{obs.held_ends_at_sigterm}'
        f'->max={obs.held_ends_after_sigterm_max}->pre_restore={obs.held_ends_before_restore}'
        f'/{obs.expected_tasks},'
        f'stopping_probe={obs.worker_entered_stopping_during_outage},'
        f'stayed_until_restore={obs.worker_stayed_running_until_restore},'
        f'exit={obs.worker_exit_code}@stop={obs.stop_duration_s}s<='
        f'{obs.worker_stop_bound_s:g}s(after_restore={obs.exit_after_restore_s}s),'
        f'completed={obs.completed_count}/{obs.expected_tasks},'
        f'verified={obs.verified_results_count}/{obs.expected_tasks},'
        f'single_att={obs.single_attempt_tasks_count}/{obs.expected_tasks},'
        f'worker_rec={obs.worker_recorded_tasks_count}/{obs.expected_tasks},'
        f'before_exit={obs.completed_before_worker_exit_proven},'
        f'restarts={obs.worker_restart_count}'
    )

    ok = (
        obs.worker_stayed_running_until_restore
        and obs.worker_entered_stopping_during_outage
        and obs.metrics_scraped_after_sigterm
        and obs.held_ends_after_sigterm_max >= obs.expected_tasks
        and obs.metrics_scraped_before_restore
        and obs.held_ends_before_restore >= obs.expected_tasks
        and obs.worker_exited
        and obs.worker_exit_code == 0
        and obs.worker_restart_count == 0
        and obs.stop_duration_s is not None
        and obs.stop_duration_s <= obs.worker_stop_bound_s
        and obs.exit_after_restore_s is not None
        and obs.exit_after_restore_s >= 0.0
        and obs.never_terminal_count == 0
        and obs.completed_count == obs.expected_tasks
        and obs.verified_results_count == obs.expected_tasks
        and obs.result_mismatches_count == 0
        and obs.single_attempt_tasks_count == obs.expected_tasks
        and obs.worker_recorded_tasks_count == obs.expected_tasks
        and obs.completed_before_worker_exit_proven
    )
    if not ok:
        return VerdictDecision(verdict=Verdict.RED, fault_proof=proof)
    return VerdictDecision(verdict=Verdict.GREEN, fault_proof=proof)


@dataclass(frozen=True, slots=True)
class L21Observation:
    """Observed external facts for L21 (``task-end-survives-outage/past-regain-bound``)."""

    expected_tasks: int
    regain_bound_s: float
    owner_gone_span_s: float
    exit_lower_bound_s: float
    exit_upper_bound_s: float
    outage_past_rb_min_extra_s: float
    outage_duration_s: float
    refuse_proxies_disabled_initial: bool
    refuse_proxies_disabled_at_exit_or_cutoff: bool
    pre_outage_backends_connected: bool
    refuse_backends_dropped_to_zero: bool
    refuse_backends_zero_while_alive: bool
    mode_proven: bool
    marker_ids_match_sent: bool
    returning_markers_match_sent: bool
    started_before_fault_proven: bool
    metrics_scraped_before_exit: bool
    held_ends_before_exit: int
    ended_bodies_count_before_exit: int
    live_tasks_at_fault: int
    worker_exited_during_fault: bool
    worker_exit_code: int | None
    worker_restart_count: int
    time_to_worker_exit_s: float | None
    pg_worker_exit_epoch: float | None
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
    reaper_running_after: bool
    reaper_restart_count: int
    setup_failed: bool = False
    post_fault_error: str | None = None


def decide_l21_verdict(obs: L21Observation) -> VerdictDecision:
    """Decide L21 verdict (db.refuse > RB with only held ends). Pure.

    Strictly requires BOTH:
    (a) worker exits 79 within ``[exit_lower_bound_s, exit_upper_bound_s]`` while holding only ends
        (zero running child bodies proven via returning markers + ``horsies_task_run_duration_seconds_count``);
    (b) peer recovery happens strictly AFTER worker exit 79, never before, with public
        ``RecoveryEvidenceKind.OWNER_GONE`` and public ordering proof from
        ``TaskError.data['liveness_lock_free_since']`` using the profile's ``owner_gone_span_s``:
        ``liveness_lock_free_since + owner_gone_span_s > pg_worker_exit_epoch`` AND
        ``terminal_epoch >= liveness_lock_free_since + owner_gone_span_s - tolerance``.

    Terminal commits inside the ambiguous ``(pg_last_alive_epoch, pg_worker_exit_epoch]`` poll slice
    or unproven OWNER_GONE ordering bounds return ``INCONCLUSIVE`` rather than false ``RED`` or false ``GREEN``.
    """
    if obs.setup_failed:
        return VerdictDecision(verdict=Verdict.SETUP_FAILED)
    if obs.expected_tasks < 1:
        return VerdictDecision(verdict=Verdict.NOT_EXERCISED)
    if obs.post_fault_error is not None:
        return VerdictDecision(verdict=Verdict.INCONCLUSIVE)

    # INCONCLUSIVE checks before RED.
    if (
        not obs.refuse_proxies_disabled_initial
        or not obs.refuse_proxies_disabled_at_exit_or_cutoff
        or not obs.pre_outage_backends_connected
        or not obs.refuse_backends_dropped_to_zero
        or not obs.refuse_backends_zero_while_alive
    ):
        return VerdictDecision(verdict=Verdict.INCONCLUSIVE)
    if (
        not obs.mode_proven
        or not obs.marker_ids_match_sent
        or not obs.returning_markers_match_sent
        or not obs.started_before_fault_proven
    ):
        return VerdictDecision(verdict=Verdict.INCONCLUSIVE)
    if (
        not obs.metrics_scraped_before_exit
        or obs.held_ends_before_exit != obs.expected_tasks
        or obs.ended_bodies_count_before_exit != obs.expected_tasks
        or obs.live_tasks_at_fault != obs.expected_tasks
    ):
        return VerdictDecision(verdict=Verdict.INCONCLUSIVE)
    if obs.worker_exited_during_fault and obs.worker_exit_code == SIGKILL_EXIT_CODE:
        return VerdictDecision(verdict=Verdict.INCONCLUSIVE)
    if obs.worker_exited_during_fault and (
        obs.time_to_worker_exit_s is None or obs.pg_worker_exit_epoch is None
    ):
        return VerdictDecision(verdict=Verdict.INCONCLUSIVE)
    if (
        not obs.worker_exited_during_fault
        and obs.outage_duration_s < (obs.regain_bound_s + obs.outage_past_rb_min_extra_s)
    ):
        return VerdictDecision(verdict=Verdict.INCONCLUSIVE)
    if not obs.reaper_running_after or obs.reaper_restart_count != 0:
        return VerdictDecision(verdict=Verdict.INCONCLUSIVE)
    if obs.recovered_count > 0 and not obs.terminal_epochs_proven:
        return VerdictDecision(verdict=Verdict.INCONCLUSIVE)

    evidence_summary = ','.join(e.value for e in obs.evidence_kinds) or 'NONE'
    proof = (
        f'db_refuse_past_rb:held_only={obs.held_ends_before_exit}/{obs.live_tasks_at_fault}'
        f'(ended_bodies={obs.ended_bodies_count_before_exit}),'
        f'pg_backends=0_start_and_while_alive,'
        f'exit={obs.worker_exit_code}@{obs.time_to_worker_exit_s}s'
        f'in[{obs.exit_lower_bound_s:g},{obs.exit_upper_bound_s:g}](RB={obs.regain_bound_s:g}s),'
        f'peer_before_exit={obs.peer_recovered_while_worker_alive or obs.recovered_before_exit_count > 0}'
        f'(before={obs.recovered_before_exit_count},ambiguous={obs.recovered_in_ambiguous_exit_slice_count},'
        f'after={obs.recovered_after_exit_count}),'
        f'recovered={obs.recovered_count}/{obs.expected_tasks},'
        f'crashed={obs.worker_crashed_count}/{obs.expected_tasks},'
        f'owner_gone={obs.owner_gone_evidence_count}/{obs.expected_tasks}'
        f'(span={obs.owner_gone_span_s:g}s,parsed={obs.owner_gone_lock_free_epochs_parsed_count},'
        f'ineligible_before_exit={obs.owner_gone_not_eligible_before_exit_count},'
        f'after_span={obs.owner_gone_terminal_after_span_count}),'
        f'beat_age={obs.beat_age_evidence_count}/{obs.expected_tasks},'
        f'evidence=[{evidence_summary}],'
        f'single_att={obs.single_attempt_tasks_count}/{obs.expected_tasks},'
        f'recovery_rec={obs.recovery_recorded_tasks_count}/{obs.expected_tasks},'
        f'restarts={obs.worker_restart_count}'
    )

    exit_timing_ok = (
        obs.time_to_worker_exit_s is not None
        and obs.exit_lower_bound_s <= obs.time_to_worker_exit_s <= obs.exit_upper_bound_s
    )
    proven_product_failure = (
        not obs.worker_exited_during_fault
        or obs.worker_exit_code != LIVENESS_LOCK_LOST_EXIT_CODE
        or obs.worker_restart_count != 0
        or not exit_timing_ok
        or obs.peer_recovered_while_worker_alive
        or obs.recovered_before_exit_count > 0
        or obs.never_recovered_count > 0
        or obs.recovered_count != obs.expected_tasks
        or obs.worker_crashed_count != obs.expected_tasks
        or obs.single_attempt_tasks_count != obs.expected_tasks
        or obs.recovery_recorded_tasks_count != obs.expected_tasks
        or obs.owner_gone_evidence_count != obs.expected_tasks
    )
    if proven_product_failure:
        return VerdictDecision(verdict=Verdict.RED, fault_proof=proof)

    # Ambiguous poll-slice commit or unproven OWNER_GONE ordering under profile span -> INCONCLUSIVE.
    if (
        obs.recovered_in_ambiguous_exit_slice_count > 0
        or obs.recovered_after_exit_count != obs.expected_tasks
        or obs.owner_gone_lock_free_epochs_parsed_count != obs.expected_tasks
        or obs.owner_gone_not_eligible_before_exit_count != obs.expected_tasks
        or obs.owner_gone_terminal_after_span_count != obs.expected_tasks
    ):
        return VerdictDecision(verdict=Verdict.INCONCLUSIVE)

    return VerdictDecision(verdict=Verdict.GREEN, fault_proof=proof)


# --------------------------------------------------------------------------- #
# L6: Child OOM containment (L6-isolated & L6-shared-async)
# --------------------------------------------------------------------------- #

L6_OOM_SIGKILL_EXIT_CODE: Final = 137
L6_BYTES_PER_MIB: Final = 1024 * 1024


class HttpProbeOutcome(str, Enum):
    """Closed classification of an HTTP health/readiness probe against a worker."""

    OK = 'OK'
    NOT_OK_STATUS = 'NOT_OK_STATUS'
    PROBE_FAILED = 'PROBE_FAILED'
    NOT_SAMPLED = 'NOT_SAMPLED'


@dataclass(frozen=True, slots=True)
class HttpProbeResult:
    """Result of one HTTP probe distinguishing non-200 replies from transport/timeout failures."""

    outcome: HttpProbeOutcome
    status_code: int | None = None


@dataclass(frozen=True, slots=True)
class OomKillCounterRead:
    """``memory.events`` ``oom_kill`` growth since the fault, read while the container ran."""

    delta: int


@dataclass(frozen=True, slots=True)
class OomKillCounterNotReadAfterStop:
    """The container stopped before a read could show growth; the cgroup is gone."""


OomKillCounter = OomKillCounterRead | OomKillCounterNotReadAfterStop


def oom_kill_counter_text(counter: OomKillCounter) -> str:
    """Render ``counter`` for summaries and proofs. Pure."""
    match counter:
        case OomKillCounterRead(delta=delta):
            return f'+{delta}'
        case OomKillCounterNotReadAfterStop():
            return 'not_read_after_stop'
        case _:
            assert_never(counter)


def oom_kill_counter_read_at_least_one(counter: OomKillCounter) -> bool:
    """True only when a read showed ``oom_kill`` growth of one or more. Pure."""
    match counter:
        case OomKillCounterRead(delta=delta):
            return delta >= 1
        case OomKillCounterNotReadAfterStop():
            return False
        case _:
            assert_never(counter)


def l06_worker_killed_by_oom(
    *,
    oom_kill: OomKillCounter,
    worker_docker_oom_killed: bool,
    worker_exit_code: int | None,
) -> bool:
    """True when the stopped worker container shows exit 137 and a kernel OOM kill. Pure.

    The kill is shown by a counter read of one or more, or by Docker
    ``State.OOMKilled``. Exit 137 with a stopped container means the parent died.
    """
    if worker_exit_code != L6_OOM_SIGKILL_EXIT_CODE:
        return False
    return oom_kill_counter_read_at_least_one(oom_kill) or worker_docker_oom_killed


def l06_unproven_oom_gate(
    *,
    oom_kill: OomKillCounter,
    worker_docker_oom_killed: bool,
    worker_exit_code: int | None,
) -> str:
    """Name the OOM gate that was not met when the worker container stopped. Pure."""
    return (
        'oom_kill_not_proven: container stopped, '
        f'exit_code={worker_exit_code}, oom_kill={oom_kill_counter_text(oom_kill)}, '
        f'docker_oom_killed={worker_docker_oom_killed}'
    )


@dataclass(frozen=True, slots=True)
class L6IsolatedSubcaseObservation:
    """External observables for ``L6-isolated``: rogue ISOLATED child OOM with healthy siblings."""

    expected_siblings: int
    immediate_crash_bound_s: float
    mode_proven: bool
    marker_ids_match_sent: bool
    distinct_pids_count: int
    parent_pid_shared: bool
    started_before_fault_proven: bool
    worker_running_throughout: bool
    worker_running_after: bool
    worker_parent_proc_state_after: ChildProcState
    worker_container_pid_unchanged: bool
    worker_exit_code: int | None
    worker_restart_count: int
    watchdog_triggered: bool
    oom_kill: OomKillCounter
    worker_docker_oom_killed: bool
    oom_group_kill_delta: int
    metrics_scrape_ok_count: int
    metrics_scrape_failed_count: int
    metrics_final_scrape_ok: bool
    children_replaced_delta: int
    worker_livez_ok_count: int
    worker_livez_non_200_count: int
    worker_livez_probe_failed_count: int
    min_worker_livez_samples: int
    worker_livez_and_readyz_after: HttpProbeOutcome
    rogue_status: str | None
    rogue_error_code: str | None
    rogue_attempts_count: int
    rogue_single_started_at_proven: bool
    rogue_start_markers_count: int
    rogue_recorded_by: str | None
    rogue_time_to_terminal_s: float | None
    rogue_proc_state_after: ChildProcState
    sibling_proc_states_after: tuple[ChildProcState, ...]
    siblings_completed_count: int
    siblings_value_matched_count: int
    siblings_single_attempt_count: int
    siblings_same_pid_count: int
    followup_isolated_succeeded: bool


@dataclass(frozen=True, slots=True)
class L6SharedAsyncSubcaseObservation:
    """External observables for ``L6-shared-async``: rogue SHARED_ASYNC child OOM kills all seats."""

    expected_tasks: int
    immediate_crash_bound_s: float
    mode_proven: bool
    marker_ids_match_sent: bool
    shared_distinct_pids_count: int
    parent_pid_shared: bool
    started_before_fault_proven: bool
    worker_running_throughout: bool
    worker_running_after: bool
    worker_parent_proc_state_after: ChildProcState
    worker_container_pid_unchanged: bool
    worker_exit_code: int | None
    worker_restart_count: int
    watchdog_triggered: bool
    oom_kill: OomKillCounter
    worker_docker_oom_killed: bool
    oom_group_kill_delta: int
    metrics_scrape_ok_count: int
    metrics_scrape_failed_count: int
    metrics_final_scrape_ok: bool
    children_replaced_delta: int
    worker_livez_ok_count: int
    worker_livez_non_200_count: int
    worker_livez_probe_failed_count: int
    min_worker_livez_samples: int
    worker_livez_and_readyz_after: HttpProbeOutcome
    failed_worker_crashed_count: int
    single_attempt_tasks_count: int
    single_started_at_tasks_count: int
    single_start_marker_tasks_count: int
    worker_recorded_tasks_count: int
    max_time_to_terminal_s: float | None
    shared_proc_state_after: ChildProcState
    followup_shared_async_succeeded: bool
    followup_shared_async_new_pid: bool


@dataclass(frozen=True, slots=True)
class L6IsolatedRowObservation:
    """Top-level row observation for ``L6-isolated``."""

    cgroup_safety_proven: bool
    sole_worker_proven: bool
    memory_max_bytes: int | None
    swap_max_bytes: int | None
    oom_group: int | None
    case: L6IsolatedSubcaseObservation | None
    setup_error: str | None = None
    post_fault_error: str | None = None


@dataclass(frozen=True, slots=True)
class L6SharedAsyncRowObservation:
    """Top-level row observation for ``L6-shared-async``."""

    cgroup_safety_proven: bool
    sole_worker_proven: bool
    memory_max_bytes: int | None
    swap_max_bytes: int | None
    oom_group: int | None
    case: L6SharedAsyncSubcaseObservation | None
    setup_error: str | None = None
    post_fault_error: str | None = None


def _l6_cgroup_proof_header(
    *,
    memory_max_bytes: int | None,
    swap_max_bytes: int | None,
    oom_group: int | None,
) -> str:
    mem_mib = memory_max_bytes // L6_BYTES_PER_MIB if memory_max_bytes is not None else None
    return f'child_oom_cgroup(mem={mem_mib}MiB,swap={swap_max_bytes},oom_group={oom_group}):'


def evaluate_l06_isolated_subcase(
    obs: L6IsolatedSubcaseObservation,
) -> tuple[Verdict, str | None]:
    """Evaluate ``L6-isolated`` OOM containment observation. Pure.

    All harness-proof and source-proof ``INCONCLUSIVE`` checks precede ``RED``:
    a container exit with code 137 but neither a counter read of ``oom_kill >= 1``
    nor Docker ``OOMKilled`` is ``INCONCLUSIVE``; a watchdog stop with kernel ``oom_kill >= 1`` read before
    the kill is ``RED`` (crash not detected within bound).
    """
    expected_total = 1 + obs.expected_siblings
    if (
        not obs.mode_proven
        or not obs.marker_ids_match_sent
        or obs.distinct_pids_count != expected_total
        or not obs.parent_pid_shared
        or not obs.started_before_fault_proven
        or obs.oom_group_kill_delta > 0
    ):
        return Verdict.INCONCLUSIVE, None

    sib_alive = sum(1 for st in obs.sibling_proc_states_after if st is ChildProcState.RUNNING)
    proof = (
        f'isolated(oom_kill={oom_kill_counter_text(obs.oom_kill)},docker_oom_killed={obs.worker_docker_oom_killed},oom_group_kill=+{obs.oom_group_kill_delta},'
        f'exit_code={obs.worker_exit_code},'
        f'parent_proc={obs.worker_parent_proc_state_after.value},'
        f'cid_pid_same={obs.worker_container_pid_unchanged},watchdog={obs.watchdog_triggered},'
        f'rogue={obs.rogue_status}/{obs.rogue_error_code}'
        f'[att={obs.rogue_attempts_count},started_at1={obs.rogue_single_started_at_proven},'
        f'harness_starts={obs.rogue_start_markers_count},'
        f'by={obs.rogue_recorded_by},t={obs.rogue_time_to_terminal_s}s,'
        f'proc={obs.rogue_proc_state_after.value}],'
        f'siblings_alive={sib_alive}/{obs.expected_siblings},'
        f'siblings_ok={obs.siblings_completed_count}/{obs.expected_siblings}'
        f'[val={obs.siblings_value_matched_count},att1={obs.siblings_single_attempt_count},'
        f'same_pid={obs.siblings_same_pid_count}],'
        f'replaced=+{obs.children_replaced_delta},'
        f'worker_alive={obs.worker_running_throughout}/{obs.worker_running_after}'
        f'[restarts={obs.worker_restart_count},'
        f'livez_ok={obs.worker_livez_ok_count},livez_non200={obs.worker_livez_non_200_count},'
        f'livez_err={obs.worker_livez_probe_failed_count},'
        f'after={obs.worker_livez_and_readyz_after.value}],'
        f'followup={obs.followup_isolated_succeeded})'
    )

    if not obs.worker_running_throughout:
        if l06_worker_killed_by_oom(
            oom_kill=obs.oom_kill,
            worker_docker_oom_killed=obs.worker_docker_oom_killed,
            worker_exit_code=obs.worker_exit_code,
        ):
            return Verdict.RED, proof
        return Verdict.INCONCLUSIVE, None

    if obs.watchdog_triggered:
        if oom_kill_counter_read_at_least_one(obs.oom_kill):
            return Verdict.RED, proof
        return Verdict.INCONCLUSIVE, None

    if (
        not oom_kill_counter_read_at_least_one(obs.oom_kill)
        or obs.metrics_scrape_ok_count < 1
        or (obs.children_replaced_delta < 1 and not obs.metrics_final_scrape_ok)
        or (
            obs.worker_livez_non_200_count == 0
            and obs.worker_livez_ok_count < obs.min_worker_livez_samples
        )
        or obs.worker_livez_and_readyz_after in (
            HttpProbeOutcome.PROBE_FAILED,
            HttpProbeOutcome.NOT_SAMPLED,
        )
        or obs.worker_parent_proc_state_after in (
            ChildProcState.PROBE_FAILED,
            ChildProcState.NOT_SAMPLED,
        )
        or obs.rogue_proc_state_after in (
            ChildProcState.PROBE_FAILED,
            ChildProcState.NOT_SAMPLED,
        )
        or len(obs.sibling_proc_states_after) != obs.expected_siblings
        or any(
            st in (ChildProcState.PROBE_FAILED, ChildProcState.NOT_SAMPLED)
            for st in obs.sibling_proc_states_after
        )
    ):
        return Verdict.INCONCLUSIVE, None

    timing_ok = (
        obs.rogue_time_to_terminal_s is not None
        and 0.0 <= obs.rogue_time_to_terminal_s <= obs.immediate_crash_bound_s
    )
    proven_failure = (
        not obs.worker_running_after
        or not obs.worker_container_pid_unchanged
        or obs.worker_parent_proc_state_after is not ChildProcState.RUNNING
        or obs.worker_restart_count != 0
        or obs.worker_livez_non_200_count > 0
        or obs.worker_livez_and_readyz_after is not HttpProbeOutcome.OK
        or obs.rogue_status != 'FAILED'
        or obs.rogue_error_code != 'WORKER_CRASHED'
        or obs.rogue_attempts_count != 1
        or not obs.rogue_single_started_at_proven
        or obs.rogue_start_markers_count != 1
        or obs.rogue_recorded_by != 'worker'
        or not timing_ok
        or obs.rogue_proc_state_after is not ChildProcState.GONE
        or obs.children_replaced_delta < 1
        or sib_alive != obs.expected_siblings
        or obs.siblings_completed_count != obs.expected_siblings
        or obs.siblings_value_matched_count != obs.expected_siblings
        or obs.siblings_single_attempt_count != obs.expected_siblings
        or obs.siblings_same_pid_count != obs.expected_siblings
        or not obs.followup_isolated_succeeded
    )
    return (Verdict.RED if proven_failure else Verdict.GREEN), proof


def evaluate_l06_shared_async_subcase(
    obs: L6SharedAsyncSubcaseObservation,
) -> tuple[Verdict, str | None]:
    """Evaluate ``L6-shared-async`` OOM containment observation. Pure.

    All harness-proof and source-proof ``INCONCLUSIVE`` checks precede ``RED``:
    a container exit with code 137 but neither a counter read of ``oom_kill >= 1``
    nor Docker ``OOMKilled`` is ``INCONCLUSIVE``; a watchdog stop with kernel ``oom_kill >= 1`` read before
    the kill is ``RED`` (crash not detected within bound).
    """
    if (
        obs.expected_tasks < 2
        or not obs.mode_proven
        or not obs.marker_ids_match_sent
        or obs.shared_distinct_pids_count != 1
        or not obs.parent_pid_shared
        or not obs.started_before_fault_proven
        or obs.oom_group_kill_delta > 0
    ):
        return Verdict.INCONCLUSIVE, None

    proof = (
        f'shared_async(oom_kill={oom_kill_counter_text(obs.oom_kill)},docker_oom_killed={obs.worker_docker_oom_killed},oom_group_kill=+{obs.oom_group_kill_delta},'
        f'exit_code={obs.worker_exit_code},'
        f'parent_proc={obs.worker_parent_proc_state_after.value},'
        f'cid_pid_same={obs.worker_container_pid_unchanged},watchdog={obs.watchdog_triggered},'
        f'crashed={obs.failed_worker_crashed_count}/{obs.expected_tasks}'
        f'[att1={obs.single_attempt_tasks_count},started_at1={obs.single_started_at_tasks_count},'
        f'harness_starts1={obs.single_start_marker_tasks_count},'
        f'by_worker={obs.worker_recorded_tasks_count},max_t={obs.max_time_to_terminal_s}s,'
        f'proc={obs.shared_proc_state_after.value}],'
        f'replaced=+{obs.children_replaced_delta},'
        f'worker_alive={obs.worker_running_throughout}/{obs.worker_running_after}'
        f'[restarts={obs.worker_restart_count},'
        f'livez_ok={obs.worker_livez_ok_count},livez_non200={obs.worker_livez_non_200_count},'
        f'livez_err={obs.worker_livez_probe_failed_count},'
        f'after={obs.worker_livez_and_readyz_after.value}],'
        f'followup={obs.followup_shared_async_succeeded},new_pid={obs.followup_shared_async_new_pid})'
    )

    if not obs.worker_running_throughout:
        if l06_worker_killed_by_oom(
            oom_kill=obs.oom_kill,
            worker_docker_oom_killed=obs.worker_docker_oom_killed,
            worker_exit_code=obs.worker_exit_code,
        ):
            return Verdict.RED, proof
        return Verdict.INCONCLUSIVE, None

    if obs.watchdog_triggered:
        if oom_kill_counter_read_at_least_one(obs.oom_kill):
            return Verdict.RED, proof
        return Verdict.INCONCLUSIVE, None

    if (
        not oom_kill_counter_read_at_least_one(obs.oom_kill)
        or obs.metrics_scrape_ok_count < 1
        or (obs.children_replaced_delta < 1 and not obs.metrics_final_scrape_ok)
        or (
            obs.worker_livez_non_200_count == 0
            and obs.worker_livez_ok_count < obs.min_worker_livez_samples
        )
        or obs.worker_livez_and_readyz_after in (
            HttpProbeOutcome.PROBE_FAILED,
            HttpProbeOutcome.NOT_SAMPLED,
        )
        or obs.worker_parent_proc_state_after in (
            ChildProcState.PROBE_FAILED,
            ChildProcState.NOT_SAMPLED,
        )
        or obs.shared_proc_state_after in (
            ChildProcState.PROBE_FAILED,
            ChildProcState.NOT_SAMPLED,
        )
    ):
        return Verdict.INCONCLUSIVE, None

    timing_ok = (
        obs.max_time_to_terminal_s is not None
        and 0.0 <= obs.max_time_to_terminal_s <= obs.immediate_crash_bound_s
    )
    proven_failure = (
        not obs.worker_running_after
        or not obs.worker_container_pid_unchanged
        or obs.worker_parent_proc_state_after is not ChildProcState.RUNNING
        or obs.worker_restart_count != 0
        or obs.worker_livez_non_200_count > 0
        or obs.worker_livez_and_readyz_after is not HttpProbeOutcome.OK
        or obs.failed_worker_crashed_count != obs.expected_tasks
        or obs.single_attempt_tasks_count != obs.expected_tasks
        or obs.single_started_at_tasks_count != obs.expected_tasks
        or obs.single_start_marker_tasks_count != obs.expected_tasks
        or obs.worker_recorded_tasks_count != obs.expected_tasks
        or not timing_ok
        or obs.shared_proc_state_after is not ChildProcState.GONE
        or obs.children_replaced_delta < 1
        or not obs.followup_shared_async_succeeded
        or not obs.followup_shared_async_new_pid
    )
    return (Verdict.RED if proven_failure else Verdict.GREEN), proof


def _l06_inconclusive_gate_reason(
    case: L6IsolatedSubcaseObservation | L6SharedAsyncSubcaseObservation,
) -> str | None:
    """Name the unmet OOM gate when the container stopped with exit 137 and no kill is shown. Pure."""
    if case.worker_running_throughout or case.worker_exit_code != L6_OOM_SIGKILL_EXIT_CODE:
        return None
    if l06_worker_killed_by_oom(
        oom_kill=case.oom_kill,
        worker_docker_oom_killed=case.worker_docker_oom_killed,
        worker_exit_code=case.worker_exit_code,
    ):
        return None
    return l06_unproven_oom_gate(
        oom_kill=case.oom_kill,
        worker_docker_oom_killed=case.worker_docker_oom_killed,
        worker_exit_code=case.worker_exit_code,
    )


def decide_l06_isolated_verdict(obs: L6IsolatedRowObservation) -> VerdictDecision:
    """Decide independent row verdict for ``L6-isolated``. Pure."""
    if obs.setup_error is not None:
        return VerdictDecision(verdict=Verdict.SETUP_FAILED)
    if not obs.cgroup_safety_proven or not obs.sole_worker_proven:
        return VerdictDecision(verdict=Verdict.NOT_EXERCISED)
    if obs.case is not None:
        verdict, detail = evaluate_l06_isolated_subcase(obs.case)
        header = _l6_cgroup_proof_header(
            memory_max_bytes=obs.memory_max_bytes,
            swap_max_bytes=obs.swap_max_bytes,
            oom_group=obs.oom_group,
        )
        return VerdictDecision(
            verdict=verdict,
            fault_proof=(header + detail) if detail is not None else None,
            reason=_l06_inconclusive_gate_reason(obs.case) if verdict is Verdict.INCONCLUSIVE else None,
        )
    if obs.post_fault_error is not None:
        return VerdictDecision(verdict=Verdict.INCONCLUSIVE)
    return VerdictDecision(verdict=Verdict.NOT_EXERCISED)


def decide_l06_shared_async_verdict(obs: L6SharedAsyncRowObservation) -> VerdictDecision:
    """Decide independent row verdict for ``L6-shared-async``. Pure."""
    if obs.setup_error is not None:
        return VerdictDecision(verdict=Verdict.SETUP_FAILED)
    if not obs.cgroup_safety_proven or not obs.sole_worker_proven:
        return VerdictDecision(verdict=Verdict.NOT_EXERCISED)
    if obs.case is not None:
        verdict, detail = evaluate_l06_shared_async_subcase(obs.case)
        header = _l6_cgroup_proof_header(
            memory_max_bytes=obs.memory_max_bytes,
            swap_max_bytes=obs.swap_max_bytes,
            oom_group=obs.oom_group,
        )
        return VerdictDecision(
            verdict=verdict,
            fault_proof=(header + detail) if detail is not None else None,
            reason=_l06_inconclusive_gate_reason(obs.case) if verdict is Verdict.INCONCLUSIVE else None,
        )
    if obs.post_fault_error is not None:
        return VerdictDecision(verdict=Verdict.INCONCLUSIVE)
    return VerdictDecision(verdict=Verdict.NOT_EXERCISED)


# --------------------------------------------------------------------------- #
# L1-lock: ACCESS EXCLUSIVE lock on horsies_tasks past EndWriteSpan min(RB, F)
# --------------------------------------------------------------------------- #


@dataclass(frozen=True, slots=True)
class L1LockObservation:
    """External observables for ``L1-lock`` (``task-end-survives-outage/lock``).

    Measures an ``ISOLATED`` task whose finalize write is blocked by
    ``LOCK TABLE horsies_tasks IN ACCESS EXCLUSIVE MODE`` held past the
    worker's derived end-write span ``min(RB, F)`` by a named margin.
    """

    held_span_s: float
    min_lock_held_s: float
    span_duration_lower_bound_s: float
    span_duration_upper_bound_s: float
    held_1_to_0_lower_bound_s: float
    held_1_to_0_upper_bound_s: float
    recovery_upper_bound_s: float
    lock_granted_initial: bool
    lock_still_held_before_unlock: bool
    end_write_blocked_on_lock_seen: bool
    end_write_blocked_after_lock_start: bool
    end_write_blocked_statement: str | None
    mode_proven: bool
    marker_id_matches_sent: bool
    returning_marker_matches_sent: bool
    started_before_lock_proven: bool
    metrics_scrape_ok_count: int
    metrics_scrape_failed_count: int
    held_ends_seen_during_lock: bool
    held_ends_after_span_ended: int
    held_1_to_0_duration_s: float | None
    span_ended_metric_delta: int
    span_ended_event_seen: bool
    span_ended_event_last_send: str | None
    span_ended_event_record_duration_s: float | None
    span_ended_event_during_lock: bool
    lock_held_s: float
    worker_running_throughout: bool
    worker_running_after: bool
    worker_exit_code: int | None
    worker_restart_count: int
    worker_livez_head_attempts: int
    worker_livez_head_ok: int
    worker_livez_head_before_event: int
    worker_livez_head_after_event: int
    min_worker_livez_head_samples: int
    min_worker_livez_before_event: int
    min_worker_livez_after_event: int
    worker_livez_tail_attempts: int
    worker_livez_tail_ok: int
    min_worker_livez_tail_samples: int
    worker_livez_ok_after: bool
    reaper_running_after: bool
    reaper_restart_count: int
    recovered: bool
    recovered_status: str | None
    recovered_error_code: str | None
    attempts_count: int
    recorded_by: str | None
    recovery_after_unlock_s: float | None
    worker_recovery_running_failed_delta: int
    reaper_recovery_running_failed_delta: int
    recovery_metrics_scraped: bool
    followup_task_succeeded: bool
    setup_failed: bool = False
    post_fault_error: str | None = None


def decide_l01_lock_verdict(obs: L1LockObservation) -> VerdictDecision:
    """Decide ``L1-lock`` (``task-end-survives-outage/lock``). Pure.

    Invariant: holding ``ACCESS EXCLUSIVE`` on ``horsies_tasks`` past the worker's
    end-write span ``min(RB, F)`` by a named margin while an ``ISOLATED`` end write
    is blocked emits the public
    ``AttemptRecorded(AttemptRecordEndWriteSpanEnded(last_send='ROW_UNCHANGED'))``
    event inside the lock window, increments ``horsies_finalize_span_ended_total``
    by +1, and drops ``horsies_finalize_held_ends`` from >=1 back to 0 within
    derived bounds; the worker stays alive across head (lock) and tail (recovery
    wait) ``/livez`` probes with zero restarts and serves a follow-up task; after
    unlock, recovery (attributed via ``horsies_recovery_tasks_total{action="running_failed"}``
    across worker and reaper) marks the abandoned attempt ``FAILED (WORKER_CRASHED)``
    with 1 attempt only (no second attempt; child-exit/overlap check not exercised).

    All harness-proof ``INCONCLUSIVE`` checks execute before any ``RED`` check so
    an unproven lock, missing source-block proof, unseen held end, or insufficient
    sampling never produces a false ``RED``.
    """
    if obs.setup_failed:
        return VerdictDecision(verdict=Verdict.SETUP_FAILED)
    if obs.post_fault_error is not None:
        return VerdictDecision(verdict=Verdict.INCONCLUSIVE)

    # External SIGKILL of the worker container -> INCONCLUSIVE (not a product defect).
    if (
        not obs.worker_running_throughout or not obs.worker_running_after
    ) and obs.worker_exit_code == SIGKILL_EXIT_CODE:
        return VerdictDecision(verdict=Verdict.INCONCLUSIVE)

    # All harness-side fault-injection, source-block, scrape, and sampling proofs
    # MUST pass before judging product behavior (INCONCLUSIVE before RED).
    if (
        not obs.lock_granted_initial
        or not obs.lock_still_held_before_unlock
        or not obs.end_write_blocked_on_lock_seen
        or not obs.end_write_blocked_after_lock_start
        or not obs.mode_proven
        or not obs.marker_id_matches_sent
        or not obs.returning_marker_matches_sent
        or not obs.started_before_lock_proven
        or obs.metrics_scrape_ok_count < 1
        or not obs.held_ends_seen_during_lock
        or not obs.reaper_running_after
        or obs.reaper_restart_count != 0
    ):
        return VerdictDecision(verdict=Verdict.INCONCLUSIVE)

    # When the worker remained running through the lock, verify the lock was held
    # past span + named margin and head /livez sampling met its derived minimums.
    if obs.worker_running_throughout:
        if obs.lock_held_s < obs.min_lock_held_s:
            return VerdictDecision(verdict=Verdict.INCONCLUSIVE)
        head_samples_insufficient = (
            obs.worker_livez_head_attempts < obs.min_worker_livez_head_samples
            or obs.worker_livez_head_before_event < obs.min_worker_livez_before_event
            or (
                obs.span_ended_event_seen
                and obs.worker_livez_head_after_event < obs.min_worker_livez_after_event
            )
        )
        if head_samples_insufficient:
            return VerdictDecision(verdict=Verdict.INCONCLUSIVE)

    if obs.worker_running_after and (
        obs.worker_livez_tail_attempts < obs.min_worker_livez_tail_samples
        or (obs.recovered and not obs.recovery_metrics_scraped)
    ):
        return VerdictDecision(verdict=Verdict.INCONCLUSIVE)

    recovery_counter_total = (
        obs.worker_recovery_running_failed_delta + obs.reaper_recovery_running_failed_delta
    )
    recovery_writer = (
        'reaper'
        if obs.reaper_recovery_running_failed_delta == 1
        and obs.worker_recovery_running_failed_delta == 0
        else 'worker'
        if obs.worker_recovery_running_failed_delta == 1
        and obs.reaper_recovery_running_failed_delta == 0
        else f'worker={obs.worker_recovery_running_failed_delta},reaper={obs.reaper_recovery_running_failed_delta}'
    )
    proof = (
        f'db_lock_past_span:held_span={obs.held_span_s:g}s,'
        f'lock_held={obs.lock_held_s}s>={obs.min_lock_held_s:g}s,'
        f'blocked_stmt={obs.end_write_blocked_statement},'
        f'held_1_to_0={obs.held_1_to_0_duration_s}s'
        f'in[{obs.held_1_to_0_lower_bound_s:g},{obs.held_1_to_0_upper_bound_s:g}],'
        f'held_after={obs.held_ends_after_span_ended},'
        f'scrapes={obs.metrics_scrape_ok_count}ok/{obs.metrics_scrape_failed_count}fail,'
        f'span_ended_metric_delta={obs.span_ended_metric_delta},'
        f'event={obs.span_ended_event_seen}'
        f'(last_send={obs.span_ended_event_last_send},'
        f'dur={obs.span_ended_event_record_duration_s}s'
        f'in[{obs.span_duration_lower_bound_s:g},{obs.span_duration_upper_bound_s:g}],'
        f'in_lock={obs.span_ended_event_during_lock}),'
        f'worker_alive={obs.worker_running_throughout}/{obs.worker_running_after}'
        f'(exit={obs.worker_exit_code},restarts={obs.worker_restart_count},'
        f'livez_head={obs.worker_livez_head_ok}/{obs.worker_livez_head_attempts}'
        f'[pre={obs.worker_livez_head_before_event},post={obs.worker_livez_head_after_event}],'
        f'livez_tail={obs.worker_livez_tail_ok}/{obs.worker_livez_tail_attempts},'
        f'after={obs.worker_livez_ok_after}),'
        f'recovered={obs.recovered}'
        f'({obs.recovered_status}/{obs.recovered_error_code},'
        f'att={obs.attempts_count},by={obs.recorded_by},writer={recovery_writer},'
        f'after_unlock={obs.recovery_after_unlock_s}s<={obs.recovery_upper_bound_s:g}s),'
        f'followup={obs.followup_task_succeeded}'
    )

    duration_in_bounds = (
        obs.span_ended_event_record_duration_s is not None
        and obs.span_duration_lower_bound_s
        <= obs.span_ended_event_record_duration_s
        <= obs.span_duration_upper_bound_s
    )
    held_1_to_0_in_bounds = (
        obs.held_1_to_0_duration_s is not None
        and obs.held_1_to_0_lower_bound_s
        <= obs.held_1_to_0_duration_s
        <= obs.held_1_to_0_upper_bound_s
    )
    recovery_timing_ok = (
        obs.recovery_after_unlock_s is not None
        and 0.0 <= obs.recovery_after_unlock_s <= obs.recovery_upper_bound_s
    )
    livez_head_ok = (
        obs.worker_livez_head_attempts > 0
        and obs.worker_livez_head_ok == obs.worker_livez_head_attempts
    )
    livez_tail_ok = (
        obs.worker_livez_tail_attempts > 0
        and obs.worker_livez_tail_ok == obs.worker_livez_tail_attempts
    )
    proven_product_failure = (
        not obs.worker_running_throughout
        or not obs.worker_running_after
        or obs.worker_restart_count != 0
        or not livez_head_ok
        or not livez_tail_ok
        or not obs.worker_livez_ok_after
        or obs.span_ended_metric_delta != 1
        or obs.held_ends_after_span_ended != 0
        or not held_1_to_0_in_bounds
        or not obs.span_ended_event_seen
        or obs.span_ended_event_last_send != 'ROW_UNCHANGED'
        or not duration_in_bounds
        or not obs.span_ended_event_during_lock
        or not obs.recovered
        or obs.recovered_status != 'FAILED'
        or obs.recovered_error_code != 'WORKER_CRASHED'
        or obs.attempts_count != 1
        or obs.recorded_by != 'recovery'
        or not recovery_timing_ok
        or recovery_counter_total != 1
        or not obs.followup_task_succeeded
    )
    if proven_product_failure:
        return VerdictDecision(verdict=Verdict.RED, fault_proof=proof)

    return VerdictDecision(verdict=Verdict.GREEN, fault_proof=proof)


# --------------------------------------------------------------------------- #
# L18: Peer shorter running_stale_threshold recovers tasks; owner lost-claim stop
# --------------------------------------------------------------------------- #

L18_CLOCK_EPSILON_S: Final = 0.001


class L18VerdictReason(str, Enum):
    """Closed reason vocabulary for L18-immediate and L18-grace verdicts."""

    SETUP_FAILED = 'setup_failed'
    POST_FAULT_HARNESS_ERROR = 'post_fault_harness_error'
    TOPOLOGY_OR_MODE_NOT_PROVEN = 'topology_or_mode_not_proven'
    LOCK_PRECONDITION_NOT_MET = 'lock_precondition_not_met'
    LOCK_HELD_PAST_OWNER_DEADLINE = 'lock_held_past_owner_deadline'
    OWNER_FAILED_CLOSED = 'owner_failed_closed'
    PEER_FAILED_CLOSED = 'peer_failed_closed'
    PEER_PASS_NOT_PROVEN = 'peer_pass_not_proven'
    OWNER_PROBE_FAILED = 'owner_probe_failed'
    OWNER_LIVEZ_INSUFFICIENT = 'owner_livez_insufficient'
    CHILD_PROBE_FAILED = 'child_probe_failed'
    ATTEMPT_2_UNCLAIMED_AT_UNLOCK = 'attempt_2_unclaimed_at_unlock'
    ATTEMPT_2_TIMING_UNPROVEN = 'attempt_2_timing_unproven'
    OLD_CHILD_NOT_ALIVE_AT_ATTEMPT_2_START = 'old_child_not_alive_at_attempt_2_start'
    CANCEL_OR_KILL_CLOCK_UNPROVEN = 'cancel_or_kill_clock_unproven'
    OWNER_OVERCLAIMED_ATTEMPT_2 = 'owner_overclaimed_attempt_2'
    OVERLAP_EXCEEDED_BOUND = 'overlap_exceeded_bound'
    PRODUCT_DEFECT = 'product_defect'
    ALL_CHECKS_PASSED = 'all_checks_passed'


@dataclass(frozen=True, slots=True)
class Attempt2NotClaimed:
    """No sample during the lock window showed attempt 2 claimed by any worker."""


@dataclass(frozen=True, slots=True)
class Attempt2ClaimedByOwner:
    """At least one sample during the lock window showed the owner over-claiming attempt 2."""

    at_db_epoch: float
    worker_id: str | None
    worker_hostname: str | None
    status: str


@dataclass(frozen=True, slots=True)
class Attempt2ClaimedByPeer:
    """First sample during the lock window showing attempt 2 claimed/running on the peer."""

    at_db_epoch: float
    worker_id: str | None
    worker_hostname: str | None
    status: str


Attempt2Claim = Attempt2NotClaimed | Attempt2ClaimedByOwner | Attempt2ClaimedByPeer


def reduce_attempt2_claim(
    current: Attempt2Claim,
    sample: Attempt2Claim,
) -> Attempt2Claim:
    """Fold one attempt-2 claim observation into the lock-window summary. Pure.

    ``Attempt2ClaimedByOwner`` is sticky: once the owner is observed claiming attempt 2,
    a later peer reclaim after ``claim_lease_ms`` expires never erases the over-claim.
    ``Attempt2ClaimedByPeer`` preserves the earliest peer claim timestamp.
    """
    if isinstance(current, Attempt2ClaimedByOwner):
        return current
    if isinstance(sample, Attempt2ClaimedByOwner):
        return sample
    if isinstance(current, Attempt2ClaimedByPeer):
        return current
    return sample


@dataclass(frozen=True, slots=True)
class L18ImmediateObservation:
    """External observables for ``L18-immediate`` (``KillAtOnce`` on ``ClaimLost(InHistory)``)."""

    owner_hostname: str
    peer_hostname: str
    owner_and_peer_distinct_hosts: bool
    both_tasks_isolated_proven: bool
    owner_beats_blocked_on_lock: bool
    lock_held_s: float | None
    peer_stale_threshold_s: float
    owner_fail_closed_deadline_from_lock_s: float
    unlock_db_epoch: float | None

    peer_running_throughout: bool
    peer_running_after: bool
    peer_restart_count: int
    peer_recovery_metrics_ok: bool
    peer_recovery_tasks_delta: int

    owner_running_throughout: bool
    owner_running_after: bool
    owner_restart_count: int
    owner_container_pid_unchanged: bool
    owner_exit_code: int | None
    owner_livez_ok_count: int
    owner_livez_non_200_count: int
    owner_livez_probe_failed_count: int
    min_owner_livez_samples: int
    owner_livez_head_ok: bool
    owner_livez_tail_ok: bool
    owner_livez_after: HttpProbeOutcome
    owner_readyz_after: HttpProbeOutcome
    owner_followup_echo_ok: bool

    immediate_recovered_during_lock: bool
    immediate_child_state_after: ChildProcState
    immediate_attempt1_finished: bool
    immediate_kill_after_unlock_s: float | None
    immediate_kill_upper_bound_s: float
    immediate_status: str
    immediate_error_code: str | None
    immediate_attempts: tuple[int, ...]
    immediate_history_unchanged_after_unlock: bool | None
    setup_failed: bool
    post_fault_error: str | None


@dataclass(frozen=True, slots=True)
class L18GraceObservation:
    """External observables for ``L18-grace`` (``KillAfterGrace`` on ``ClaimLost(LiveAtOtherClaim)``)."""

    owner_hostname: str
    peer_hostname: str
    owner_and_peer_distinct_hosts: bool
    both_tasks_isolated_proven: bool
    owner_beats_blocked_on_lock: bool
    lock_held_s: float | None
    peer_stale_threshold_s: float
    owner_fail_closed_deadline_from_lock_s: float
    unlock_db_epoch: float | None

    peer_running_throughout: bool
    peer_running_after: bool
    peer_restart_count: int
    peer_recovery_metrics_ok: bool
    peer_recovery_tasks_delta: int

    owner_running_throughout: bool
    owner_running_after: bool
    owner_restart_count: int
    owner_container_pid_unchanged: bool
    owner_exit_code: int | None
    owner_livez_ok_count: int
    owner_livez_non_200_count: int
    owner_livez_probe_failed_count: int
    min_owner_livez_samples: int
    owner_livez_head_ok: bool
    owner_livez_tail_ok: bool
    owner_livez_after: HttpProbeOutcome
    owner_readyz_after: HttpProbeOutcome
    owner_followup_echo_ok: bool

    grace_recovered_during_lock: bool
    attempt1_stale_db_epoch: float | None
    attempt2_claim: Attempt2Claim
    attempt1_worker_hostname: str | None
    attempt2_worker_hostname: str | None
    attempt2_started_db_epoch: float | None
    grace_old_child_alive_at_attempt2_start: bool
    grace_child_state_after: ChildProcState
    grace_first_gone_db_epoch: float | None
    grace_overlap_upper_bound_s: float
    grace_attempt1_finished: bool
    grace_cancel_seen: bool
    grace_cancel_cause: str | None
    grace_cancel_db_epoch: float | None
    grace_kill_after_unlock_s: float | None
    grace_kill_after_unlock_upper_bound_s: float
    grace_kill_after_cancel_s: float | None
    grace_kill_after_cancel_lower_bound_s: float
    grace_kill_after_cancel_upper_bound_s: float
    grace_final_status: str
    grace_attempts: tuple[int, ...]
    grace_committed_attempts: tuple[int, ...]
    grace_refused_attempts: tuple[int, ...]
    grace_unfenced_attempts: tuple[int, ...]
    setup_failed: bool
    post_fault_error: str | None


def _l18_shared_owner_and_peer_gate(
    obs: L18ImmediateObservation | L18GraceObservation,
) -> VerdictDecision | None:
    """Shared L18 gate checking lock bounds, owner fail-closed RED BEFORE probes, peer pass, and livez. Pure."""
    if obs.setup_failed:
        return VerdictDecision(
            verdict=Verdict.SETUP_FAILED,
            reason=L18VerdictReason.SETUP_FAILED.value,
        )
    if obs.post_fault_error is not None:
        return VerdictDecision(
            verdict=Verdict.INCONCLUSIVE,
            reason=L18VerdictReason.POST_FAULT_HARNESS_ERROR.value,
        )
    if not (obs.owner_and_peer_distinct_hosts and obs.both_tasks_isolated_proven):
        return VerdictDecision(
            verdict=Verdict.INCONCLUSIVE,
            reason=L18VerdictReason.TOPOLOGY_OR_MODE_NOT_PROVEN.value,
        )
    if (
        not obs.owner_beats_blocked_on_lock
        or obs.lock_held_s is None
        or obs.lock_held_s <= obs.peer_stale_threshold_s
    ):
        return VerdictDecision(
            verdict=Verdict.INCONCLUSIVE,
            reason=L18VerdictReason.LOCK_PRECONDITION_NOT_MET.value,
        )
    if obs.lock_held_s >= obs.owner_fail_closed_deadline_from_lock_s:
        return VerdictDecision(
            verdict=Verdict.INCONCLUSIVE,
            reason=L18VerdictReason.LOCK_HELD_PAST_OWNER_DEADLINE.value,
        )

    # Check owner survival BEFORE /livez, /readyz, and child-proc probe gates so a real
    # owner fail-closed exit (e.g. exit 77 -> failed probes) produces RED, never INCONCLUSIVE.
    owner_died = (
        not obs.owner_running_throughout
        or not obs.owner_running_after
        or obs.owner_restart_count > 0
        or not obs.owner_container_pid_unchanged
        or obs.owner_exit_code is not None
    )
    if owner_died:
        proof = (
            f'peer_threshold_lock(held={obs.lock_held_s}s'
            f'in({obs.peer_stale_threshold_s:g},{obs.owner_fail_closed_deadline_from_lock_s:g}),'
            f'owner_beats_blocked=True):'
            f'owner_failed_closed(running={obs.owner_running_throughout}/{obs.owner_running_after},'
            f'exit_code={obs.owner_exit_code},restarts={obs.owner_restart_count},'
            f'pid_same={obs.owner_container_pid_unchanged})'
        )
        return VerdictDecision(
            verdict=Verdict.RED,
            fault_proof=proof,
            reason=L18VerdictReason.OWNER_FAILED_CLOSED.value,
        )

    if (
        not obs.peer_running_throughout
        or not obs.peer_running_after
        or obs.peer_restart_count > 0
    ):
        return VerdictDecision(
            verdict=Verdict.INCONCLUSIVE,
            reason=L18VerdictReason.PEER_FAILED_CLOSED.value,
        )
    if not obs.peer_recovery_metrics_ok or obs.peer_recovery_tasks_delta < 1:
        return VerdictDecision(
            verdict=Verdict.INCONCLUSIVE,
            reason=L18VerdictReason.PEER_PASS_NOT_PROVEN.value,
        )

    if (
        obs.owner_livez_probe_failed_count > 0
        or obs.owner_livez_after in (HttpProbeOutcome.NOT_SAMPLED, HttpProbeOutcome.PROBE_FAILED)
        or obs.owner_readyz_after in (HttpProbeOutcome.NOT_SAMPLED, HttpProbeOutcome.PROBE_FAILED)
    ):
        return VerdictDecision(
            verdict=Verdict.INCONCLUSIVE,
            reason=L18VerdictReason.OWNER_PROBE_FAILED.value,
        )
    if (
        obs.owner_livez_ok_count + obs.owner_livez_non_200_count < obs.min_owner_livez_samples
        or not obs.owner_livez_head_ok
        or not obs.owner_livez_tail_ok
    ):
        return VerdictDecision(
            verdict=Verdict.INCONCLUSIVE,
            reason=L18VerdictReason.OWNER_LIVEZ_INSUFFICIENT.value,
        )
    return None


def decide_l18_immediate_verdict(obs: L18ImmediateObservation) -> VerdictDecision:
    """Decide ``L18-immediate`` (``KillAtOnce`` / ``ClaimLost(InHistory)``) verdict. Pure."""
    gated = _l18_shared_owner_and_peer_gate(obs)
    if gated is not None:
        return gated
    if not obs.immediate_recovered_during_lock or obs.unlock_db_epoch is None:
        return VerdictDecision(
            verdict=Verdict.INCONCLUSIVE,
            reason=L18VerdictReason.LOCK_PRECONDITION_NOT_MET.value,
        )
    if obs.immediate_child_state_after in (ChildProcState.NOT_SAMPLED, ChildProcState.PROBE_FAILED):
        return VerdictDecision(
            verdict=Verdict.INCONCLUSIVE,
            reason=L18VerdictReason.CHILD_PROBE_FAILED.value,
        )
    if obs.immediate_history_unchanged_after_unlock is None:
        return VerdictDecision(
            verdict=Verdict.INCONCLUSIVE,
            reason=L18VerdictReason.CANCEL_OR_KILL_CLOCK_UNPROVEN.value,
        )
    if obs.immediate_child_state_after is ChildProcState.GONE and obs.immediate_kill_after_unlock_s is None:
        return VerdictDecision(
            verdict=Verdict.INCONCLUSIVE,
            reason=L18VerdictReason.CANCEL_OR_KILL_CLOCK_UNPROVEN.value,
        )

    proof = (
        f'peer_threshold_lock(held={obs.lock_held_s}s'
        f'in({obs.peer_stale_threshold_s:g},{obs.owner_fail_closed_deadline_from_lock_s:g}),'
        f'peer_rec_delta={obs.peer_recovery_tasks_delta}):'
        f'owner(alive=True,restarts=0,livez_ok={obs.owner_livez_ok_count},'
        f'head={obs.owner_livez_head_ok},tail={obs.owner_livez_tail_ok},'
        f'after={obs.owner_livez_after.value}/{obs.owner_readyz_after.value},'
        f'followup={obs.owner_followup_echo_ok}),'
        f'immediate(proc={obs.immediate_child_state_after.value},'
        f'kill_after_unlock={obs.immediate_kill_after_unlock_s}s<={obs.immediate_kill_upper_bound_s:g}s,'
        f'status={obs.immediate_status}/{obs.immediate_error_code},'
        f'att={list(obs.immediate_attempts)},'
        f'att1_unchanged={obs.immediate_history_unchanged_after_unlock})'
    )

    owner_ok = (
        obs.owner_livez_non_200_count == 0
        and obs.owner_livez_after is HttpProbeOutcome.OK
        and obs.owner_readyz_after is HttpProbeOutcome.OK
        and obs.owner_followup_echo_ok
    )
    immediate_ok = (
        obs.immediate_child_state_after is ChildProcState.GONE
        and not obs.immediate_attempt1_finished
        and obs.immediate_kill_after_unlock_s is not None
        and 0.0 <= obs.immediate_kill_after_unlock_s <= obs.immediate_kill_upper_bound_s
        and obs.immediate_status == 'FAILED'
        and obs.immediate_error_code == 'WORKER_CRASHED'
        and obs.immediate_attempts == (1,)
        and obs.immediate_history_unchanged_after_unlock is True
    )
    if owner_ok and immediate_ok:
        return VerdictDecision(
            verdict=Verdict.GREEN,
            fault_proof=proof,
            reason=L18VerdictReason.ALL_CHECKS_PASSED.value,
        )
    return VerdictDecision(
        verdict=Verdict.RED,
        fault_proof=proof,
        reason=L18VerdictReason.PRODUCT_DEFECT.value,
    )


def decide_l18_grace_verdict(obs: L18GraceObservation) -> VerdictDecision:
    """Decide ``L18-grace`` (``KillAfterGrace`` / ``ClaimLost(LiveAtOtherClaim)``) verdict. Pure."""
    gated = _l18_shared_owner_and_peer_gate(obs)
    if gated is not None:
        return gated
    if not obs.grace_recovered_during_lock or obs.unlock_db_epoch is None:
        return VerdictDecision(
            verdict=Verdict.INCONCLUSIVE,
            reason=L18VerdictReason.LOCK_PRECONDITION_NOT_MET.value,
        )

    match obs.attempt2_claim:
        case Attempt2ClaimedByOwner(
            at_db_epoch=claimed_at,
            worker_id=wid,
            worker_hostname=whost,
            status=status,
        ):
            proof = (
                f'peer_threshold_lock(held={obs.lock_held_s}s'
                f'in({obs.peer_stale_threshold_s:g},{obs.owner_fail_closed_deadline_from_lock_s:g}),'
                f'peer_rec_delta={obs.peer_recovery_tasks_delta}):'
                f'owner_overclaimed_attempt_2(at={claimed_at:.3f},'
                f'worker_id={wid},worker_hostname={whost},status={status})'
            )
            return VerdictDecision(
                verdict=Verdict.RED,
                fault_proof=proof,
                reason=L18VerdictReason.OWNER_OVERCLAIMED_ATTEMPT_2.value,
            )
        case Attempt2NotClaimed():
            return VerdictDecision(
                verdict=Verdict.INCONCLUSIVE,
                reason=L18VerdictReason.ATTEMPT_2_UNCLAIMED_AT_UNLOCK.value,
            )
        case Attempt2ClaimedByPeer(at_db_epoch=peer_claimed_at):
            if (
                obs.attempt1_stale_db_epoch is None
                or peer_claimed_at < obs.attempt1_stale_db_epoch - L18_CLOCK_EPSILON_S
                or peer_claimed_at > obs.unlock_db_epoch + L18_CLOCK_EPSILON_S
            ):
                return VerdictDecision(
                    verdict=Verdict.INCONCLUSIVE,
                    reason=L18VerdictReason.ATTEMPT_2_TIMING_UNPROVEN.value,
                )
        case _ as unreachable:
            assert_never(unreachable)

    if obs.grace_child_state_after in (ChildProcState.NOT_SAMPLED, ChildProcState.PROBE_FAILED):
        return VerdictDecision(
            verdict=Verdict.INCONCLUSIVE,
            reason=L18VerdictReason.CHILD_PROBE_FAILED.value,
        )
    if not obs.grace_old_child_alive_at_attempt2_start:
        return VerdictDecision(
            verdict=Verdict.INCONCLUSIVE,
            reason=L18VerdictReason.OLD_CHILD_NOT_ALIVE_AT_ATTEMPT_2_START.value,
        )
    if obs.attempt2_started_db_epoch is None:
        return VerdictDecision(
            verdict=Verdict.INCONCLUSIVE,
            reason=L18VerdictReason.CANCEL_OR_KILL_CLOCK_UNPROVEN.value,
        )
    if obs.grace_child_state_after is ChildProcState.GONE and (
        obs.grace_first_gone_db_epoch is None or obs.grace_kill_after_unlock_s is None
    ):
        return VerdictDecision(
            verdict=Verdict.INCONCLUSIVE,
            reason=L18VerdictReason.CANCEL_OR_KILL_CLOCK_UNPROVEN.value,
        )
    if (
        obs.grace_cancel_seen
        and obs.grace_child_state_after is ChildProcState.GONE
        and (obs.grace_cancel_db_epoch is None or obs.grace_kill_after_cancel_s is None)
    ):
        return VerdictDecision(
            verdict=Verdict.INCONCLUSIVE,
            reason=L18VerdictReason.CANCEL_OR_KILL_CLOCK_UNPROVEN.value,
        )

    overlap_s: float | None = (
        round(obs.grace_first_gone_db_epoch - obs.attempt2_started_db_epoch, 3)
        if obs.grace_first_gone_db_epoch is not None
        else None
    )
    distinct_host_from_attempts = (
        obs.attempt1_worker_hostname is not None
        and obs.attempt2_worker_hostname is not None
        and obs.attempt1_worker_hostname == obs.owner_hostname
        and obs.attempt2_worker_hostname == obs.peer_hostname
        and obs.attempt1_worker_hostname != obs.attempt2_worker_hostname
    )
    attempt1_wrote_nothing = (
        1 not in obs.grace_committed_attempts
        and 1 not in obs.grace_refused_attempts
        and 1 not in obs.grace_unfenced_attempts
    )

    proof = (
        f'peer_threshold_lock(held={obs.lock_held_s}s'
        f'in({obs.peer_stale_threshold_s:g},{obs.owner_fail_closed_deadline_from_lock_s:g}),'
        f'peer_rec_delta={obs.peer_recovery_tasks_delta}):'
        f'owner(alive=True,restarts=0,livez_ok={obs.owner_livez_ok_count},'
        f'head={obs.owner_livez_head_ok},tail={obs.owner_livez_tail_ok},'
        f'after={obs.owner_livez_after.value}/{obs.owner_readyz_after.value},'
        f'followup={obs.owner_followup_echo_ok}),'
        f'grace(att1_host={obs.attempt1_worker_hostname},att2_host={obs.attempt2_worker_hostname},'
        f'proc={obs.grace_child_state_after.value},'
        f'overlap={overlap_s}s<={obs.grace_overlap_upper_bound_s:g}s,'
        f'cancel={obs.grace_cancel_seen}/{obs.grace_cancel_cause},'
        f'kill_after_cancel={obs.grace_kill_after_cancel_s}s'
        f'in[{obs.grace_kill_after_cancel_lower_bound_s:g},{obs.grace_kill_after_cancel_upper_bound_s:g}],'
        f'kill_after_unlock={obs.grace_kill_after_unlock_s}s<={obs.grace_kill_after_unlock_upper_bound_s:g}s,'
        f'status={obs.grace_final_status},att={list(obs.grace_attempts)},'
        f'att1_wrote_nothing={attempt1_wrote_nothing})'
    )

    if overlap_s is not None and (
        overlap_s < -L18_CLOCK_EPSILON_S or overlap_s > obs.grace_overlap_upper_bound_s
    ):
        return VerdictDecision(
            verdict=Verdict.RED,
            fault_proof=proof,
            reason=L18VerdictReason.OVERLAP_EXCEEDED_BOUND.value,
        )

    owner_ok = (
        obs.owner_livez_non_200_count == 0
        and obs.owner_livez_after is HttpProbeOutcome.OK
        and obs.owner_readyz_after is HttpProbeOutcome.OK
        and obs.owner_followup_echo_ok
    )
    grace_ok = (
        obs.grace_child_state_after is ChildProcState.GONE
        and not obs.grace_attempt1_finished
        and overlap_s is not None
        and -L18_CLOCK_EPSILON_S <= overlap_s <= obs.grace_overlap_upper_bound_s
        and obs.grace_cancel_seen
        and obs.grace_cancel_cause == 'CLAIM_LOST'
        and obs.grace_kill_after_cancel_s is not None
        and obs.grace_kill_after_cancel_lower_bound_s
        <= obs.grace_kill_after_cancel_s
        <= obs.grace_kill_after_cancel_upper_bound_s
        and obs.grace_kill_after_unlock_s is not None
        and 0.0 <= obs.grace_kill_after_unlock_s <= obs.grace_kill_after_unlock_upper_bound_s
        and distinct_host_from_attempts
        and obs.grace_final_status == 'COMPLETED'
        and obs.grace_attempts == (1, 2)
        and attempt1_wrote_nothing
        and obs.grace_committed_attempts == (2,)
        and obs.grace_unfenced_attempts == (2,)
    )
    if owner_ok and grace_ok:
        return VerdictDecision(
            verdict=Verdict.GREEN,
            fault_proof=proof,
            reason=L18VerdictReason.ALL_CHECKS_PASSED.value,
        )
    return VerdictDecision(
        verdict=Verdict.RED,
        fault_proof=proof,
        reason=L18VerdictReason.PRODUCT_DEFECT.value,
    )


# --------------------------------------------------------------------------- #
# L47 / L48: Transactional send_in and rerun_task_in per-(client, driver, cell) decisions
# --------------------------------------------------------------------------- #


class SendInVerdictReason(str, Enum):
    """Closed reason vocabulary for L47 and L48 transactional caller-DB verdicts."""

    SETUP_FAILED = 'setup_failed'
    POST_FAULT_HARNESS_ERROR = 'post_fault_harness_error'
    PRECONDITION_NOT_MET = 'precondition_not_met'
    OPEN_BACKEND_NOT_PROVEN = 'open_backend_not_proven'
    FAULT_NOT_PROVEN = 'fault_not_proven'
    BACKEND_NOT_GONE = 'backend_not_gone'
    COMMAND_ID_NOT_PARSED = 'command_id_not_parsed'
    PRE_RETRY_COMMIT_NOT_PROVEN = 'pre_retry_commit_not_proven'
    RETRY_OPERATIONAL_ERROR = 'retry_operational_error'
    REPLAY_OPERATIONAL_ERROR = 'replay_operational_error'
    CONTROL_HARNESS_ERROR = 'control_harness_error'
    CONTROL_PRECONDITION_FAILED = 'control_precondition_failed'
    PRODUCT_DEFECT = 'product_defect'
    ALL_CHECKS_PASSED = 'all_checks_passed'


def _send_in_inconclusive(reason: SendInVerdictReason) -> VerdictDecision:
    return VerdictDecision(verdict=Verdict.INCONCLUSIVE, reason=reason.value)


def _send_in_red(proof: str) -> VerdictDecision:
    return VerdictDecision(
        verdict=Verdict.RED,
        fault_proof=proof,
        reason=SendInVerdictReason.PRODUCT_DEFECT.value,
    )


def _send_in_green(proof: str) -> VerdictDecision:
    return VerdictDecision(
        verdict=Verdict.GREEN,
        fault_proof=proof,
        reason=SendInVerdictReason.ALL_CHECKS_PASSED.value,
    )


@dataclass(frozen=True, slots=True)
class L47Observation:
    """Observables for one ``(client, driver)`` in L47 (``send-in/conn-lost-before-commit``).

    ``open_backend_proven``: while the transaction was open, the server showed exactly one backend
    of its application name, ``idle in transaction``, connected from the proxy. ``post_fault_error``
    is an operational error of the main steps; ``replay_operational_error`` one of the replay step.
    """

    driver: str
    send_in_queued: bool
    open_tx_command_not_recorded: bool
    open_tx_order_count: int | None
    open_backend_proven: bool
    upstream_reset_toxic_active: bool
    commit_connection_error: bool
    backend_gone_after_drop: bool
    command_id_parsed: bool
    post_drop_order_count: int | None
    post_drop_command_not_recorded: bool
    post_drop_task_count: int | None
    retry_send_in_queued: bool
    retry_committed: bool
    retry_operational_error: str | None
    retry_order_count: int | None
    retry_command_enqueued: bool
    retry_task_count: int | None
    retry_task_completed: bool
    retry_task_result_exact: bool
    retry_task_attempts: int
    replay_operational_error: str | None
    replay_returned_same_id: bool
    setup_failed: bool
    post_fault_error: str | None


def _l47_gate(obs: L47Observation) -> SendInVerdictReason | None:
    """The first INCONCLUSIVE gate of the main steps of ``obs``, or ``None`` when every gate holds.

    ``post_drop_order_count == 0`` is a gate: with ``COMMIT`` failed on a lost connection and no
    order row while the transaction was open, a committed order row means that ``COMMIT`` reached
    the server, so the reset did not cut before it. horsies does not write the caller's order row.
    """
    if obs.post_fault_error is not None:
        return SendInVerdictReason.POST_FAULT_HARNESS_ERROR
    if not obs.send_in_queued or not obs.open_tx_command_not_recorded or obs.open_tx_order_count != 0:
        return SendInVerdictReason.PRECONDITION_NOT_MET
    if not obs.open_backend_proven:
        return SendInVerdictReason.OPEN_BACKEND_NOT_PROVEN
    if (
        not obs.upstream_reset_toxic_active
        or not obs.commit_connection_error
        or obs.post_drop_order_count != 0
    ):
        return SendInVerdictReason.FAULT_NOT_PROVEN
    if not obs.backend_gone_after_drop:
        return SendInVerdictReason.BACKEND_NOT_GONE
    if not obs.command_id_parsed:
        return SendInVerdictReason.COMMAND_ID_NOT_PARSED
    if obs.retry_operational_error is not None:
        return SendInVerdictReason.RETRY_OPERATIONAL_ERROR
    return None


def decide_l47_verdict(obs: L47Observation) -> VerdictDecision:
    """Decide one ``(client, driver)`` L47 verdict. Pure.

    SETUP_FAILED, then the INCONCLUSIVE gates of the main steps before their RED; the replay's own
    operational error is INCONCLUSIVE only for the replay claim, so it never hides a RED of the
    main steps. The completion, the exact value and the single attempt of the task are sanity
    gates: the fault on the producer connection cannot reach the worker's execution.
    """
    if obs.setup_failed:
        return VerdictDecision(verdict=Verdict.SETUP_FAILED, reason=SendInVerdictReason.SETUP_FAILED.value)
    gate = _l47_gate(obs)
    if gate is not None:
        return _send_in_inconclusive(gate)

    proof = (
        f'{obs.driver}(open_backend=proven,upstream_rst=True,commit_conn_err=True,backend_gone=True,'
        f'drop_orders={obs.post_drop_order_count},'
        f'drop_not_rec={obs.post_drop_command_not_recorded},'
        f'drop_tasks={obs.post_drop_task_count},'
        f'retry_orders={obs.retry_order_count},'
        f'retry_enq={obs.retry_command_enqueued},'
        f'retry_tasks={obs.retry_task_count},'
        f'replay={obs.replay_returned_same_id});'
        f'sanity(done={obs.retry_task_completed},exact={obs.retry_task_result_exact},'
        f'att={obs.retry_task_attempts})'
    )
    main_ok = (
        obs.post_drop_command_not_recorded
        and obs.post_drop_task_count == 0
        and obs.retry_send_in_queued
        and obs.retry_committed
        and obs.retry_order_count == 1
        and obs.retry_command_enqueued
        and obs.retry_task_count == 1
        and obs.retry_task_completed
        and obs.retry_task_result_exact
        and obs.retry_task_attempts == 1
    )
    if not main_ok:
        return _send_in_red(proof)
    if obs.replay_operational_error is not None:
        return _send_in_inconclusive(SendInVerdictReason.REPLAY_OPERATIONAL_ERROR)
    if not obs.replay_returned_same_id:
        return _send_in_red(proof)
    return _send_in_green(proof)


@dataclass(frozen=True, slots=True)
class L48SendInObservation:
    """Observables for one ``(client, driver)`` in L48-send-in (``send-in/lost-commit-reply``) plus its control.

    ``post_fault_error`` is an operational error of the main steps; ``control_error`` one of the
    uncommitted control. ``*open_backend_proven`` as in ``L47Observation``.
    """

    driver: str
    send_in_queued: bool
    open_backend_proven: bool
    downstream_reset_toxic_active: bool
    commit_connection_error: bool
    backend_gone_after_rst: bool
    command_id_parsed: bool
    pre_retry_order_count: int | None
    post_rst_command_enqueued: bool
    retry_send_in_queued: bool
    retry_committed: bool
    retry_operational_error: str | None
    retry_command_replayed_same_id: bool
    final_task_count: int | None
    task_completed: bool
    task_result_exact: bool
    task_attempts: int
    control_send_in_queued: bool
    control_open_backend_proven: bool
    control_upstream_reset_toxic_active: bool
    control_commit_connection_error: bool
    control_backend_gone: bool
    control_command_id_parsed: bool
    control_order_count: int | None
    control_command_not_recorded: bool
    control_task_count: int | None
    setup_failed: bool
    post_fault_error: str | None
    control_error: str | None


def _l48_main_gate(
    *,
    post_fault_error: str | None,
    queued: bool,
    open_backend_proven: bool,
    toxic_active: bool,
    commit_connection_error: bool,
    backend_gone: bool,
    command_id_parsed: bool,
    pre_retry_order_count: int | None,
    retry_operational_error: str | None,
) -> SendInVerdictReason | None:
    """The first INCONCLUSIVE gate of the main steps of an L48 row, or ``None``. Pure."""
    if post_fault_error is not None:
        return SendInVerdictReason.POST_FAULT_HARNESS_ERROR
    if not queued:
        return SendInVerdictReason.PRECONDITION_NOT_MET
    if not open_backend_proven:
        return SendInVerdictReason.OPEN_BACKEND_NOT_PROVEN
    if not toxic_active or not commit_connection_error:
        return SendInVerdictReason.FAULT_NOT_PROVEN
    if not backend_gone:
        return SendInVerdictReason.BACKEND_NOT_GONE
    if not command_id_parsed:
        return SendInVerdictReason.COMMAND_ID_NOT_PARSED
    if pre_retry_order_count != 1:
        return SendInVerdictReason.PRE_RETRY_COMMIT_NOT_PROVEN
    if retry_operational_error is not None:
        return SendInVerdictReason.RETRY_OPERATIONAL_ERROR
    return None


def _l48_control_gate(
    *,
    control_error: str | None,
    held: bool,
    control_order_count: int | None,
) -> SendInVerdictReason | None:
    """The first INCONCLUSIVE gate of an uncommitted control, or ``None``.

    ``held``: every precondition and fault fact of the control holds. ``control_order_count == 0``
    is a gate: a committed control order row means that the control's ``COMMIT`` reached the server,
    so its own fault did not hold. Pure.
    """
    if control_error is not None:
        return SendInVerdictReason.CONTROL_HARNESS_ERROR
    if not held or control_order_count != 0:
        return SendInVerdictReason.CONTROL_PRECONDITION_FAILED
    return None


def decide_l48_send_in_verdict(obs: L48SendInObservation) -> VerdictDecision:
    """Decide one ``(client, driver)`` L48-send-in verdict. Pure.

    SETUP_FAILED; the INCONCLUSIVE gates of the main steps before their RED; then the gates of the
    control before its RED. A control that fails for an operational reason never hides a RED of the
    main steps. The task's completion, exact value and single attempt are sanity gates.
    """
    if obs.setup_failed:
        return VerdictDecision(verdict=Verdict.SETUP_FAILED, reason=SendInVerdictReason.SETUP_FAILED.value)
    main_gate = _l48_main_gate(
        post_fault_error=obs.post_fault_error,
        queued=obs.send_in_queued,
        open_backend_proven=obs.open_backend_proven,
        toxic_active=obs.downstream_reset_toxic_active,
        commit_connection_error=obs.commit_connection_error,
        backend_gone=obs.backend_gone_after_rst,
        command_id_parsed=obs.command_id_parsed,
        pre_retry_order_count=obs.pre_retry_order_count,
        retry_operational_error=obs.retry_operational_error,
    )
    if main_gate is not None:
        return _send_in_inconclusive(main_gate)

    main_proof = (
        f'{obs.driver}(open_backend=proven,downstream_rst=True,commit_conn_err=True,backend_gone=True,'
        f'pre_orders={obs.pre_retry_order_count},'
        f'post_rst_enq={obs.post_rst_command_enqueued},'
        f'retry_replay={obs.retry_command_replayed_same_id},'
        f'tasks={obs.final_task_count});'
        f'sanity(done={obs.task_completed},exact={obs.task_result_exact},att={obs.task_attempts})'
    )
    main_ok = (
        obs.post_rst_command_enqueued
        and obs.retry_send_in_queued
        and obs.retry_committed
        and obs.retry_command_replayed_same_id
        and obs.final_task_count == 1
        and obs.task_completed
        and obs.task_result_exact
        and obs.task_attempts == 1
    )
    if not main_ok:
        return _send_in_red(main_proof)

    control_gate = _l48_control_gate(
        control_error=obs.control_error,
        held=(
            obs.control_send_in_queued
            and obs.control_open_backend_proven
            and obs.control_upstream_reset_toxic_active
            and obs.control_commit_connection_error
            and obs.control_backend_gone
            and obs.control_command_id_parsed
        ),
        control_order_count=obs.control_order_count,
    )
    if control_gate is not None:
        return _send_in_inconclusive(control_gate)
    proof = (
        f'{main_proof};uncommitted_ctrl(orders={obs.control_order_count},'
        f'not_rec={obs.control_command_not_recorded},tasks={obs.control_task_count})'
    )
    if not (obs.control_command_not_recorded and obs.control_task_count == 0):
        return _send_in_red(proof)
    return _send_in_green(proof)


@dataclass(frozen=True, slots=True)
class L48RerunInObservation:
    """Observables for one ``(client, driver)`` in L48-rerun-in (``rerun-in-caller-tx/lost-commit-reply``).

    Error and proof fields as in ``L48SendInObservation``.
    """

    driver: str
    source_failed_with_seed_error: bool
    rerun_in_queued: bool
    open_backend_proven: bool
    downstream_reset_toxic_active: bool
    commit_connection_error: bool
    backend_gone_after_rst: bool
    command_id_parsed: bool
    pre_retry_order_count: int | None
    post_rst_rerun_enqueued: bool
    retry_rerun_in_queued: bool
    retry_committed: bool
    retry_operational_error: str | None
    retry_command_replayed_same_id: bool
    final_task_count_delta: int | None
    rerun_task_completed: bool
    rerun_task_result_exact: bool
    rerun_task_attempts: int
    control_source_failed_with_seed_error: bool
    control_rerun_in_queued: bool
    control_open_backend_proven: bool
    control_upstream_reset_toxic_active: bool
    control_commit_connection_error: bool
    control_backend_gone: bool
    control_command_id_parsed: bool
    control_order_count: int | None
    control_command_not_recorded: bool
    control_unexpected_task_count: int | None
    setup_failed: bool
    post_fault_error: str | None
    control_error: str | None


def decide_l48_rerun_in_verdict(obs: L48RerunInObservation) -> VerdictDecision:
    """Decide one ``(client, driver)`` L48-rerun-in verdict by the rules of
    ``decide_l48_send_in_verdict``. The seeded source failing with its seed code is a precondition
    of the main steps and of the control. Pure."""
    if obs.setup_failed:
        return VerdictDecision(verdict=Verdict.SETUP_FAILED, reason=SendInVerdictReason.SETUP_FAILED.value)
    main_gate = _l48_main_gate(
        post_fault_error=obs.post_fault_error,
        queued=obs.source_failed_with_seed_error and obs.rerun_in_queued,
        open_backend_proven=obs.open_backend_proven,
        toxic_active=obs.downstream_reset_toxic_active,
        commit_connection_error=obs.commit_connection_error,
        backend_gone=obs.backend_gone_after_rst,
        command_id_parsed=obs.command_id_parsed,
        pre_retry_order_count=obs.pre_retry_order_count,
        retry_operational_error=obs.retry_operational_error,
    )
    if main_gate is not None:
        return _send_in_inconclusive(main_gate)

    main_proof = (
        f'{obs.driver}(open_backend=proven,downstream_rst=True,commit_conn_err=True,backend_gone=True,'
        f'pre_orders={obs.pre_retry_order_count},'
        f'post_rst_enq={obs.post_rst_rerun_enqueued},'
        f'retry_replay={obs.retry_command_replayed_same_id},'
        f'task_delta={obs.final_task_count_delta});'
        f'sanity(done={obs.rerun_task_completed},exact={obs.rerun_task_result_exact},'
        f'att={obs.rerun_task_attempts})'
    )
    main_ok = (
        obs.post_rst_rerun_enqueued
        and obs.retry_rerun_in_queued
        and obs.retry_committed
        and obs.retry_command_replayed_same_id
        and obs.final_task_count_delta == 2
        and obs.rerun_task_completed
        and obs.rerun_task_result_exact
        and obs.rerun_task_attempts == 1
    )
    if not main_ok:
        return _send_in_red(main_proof)

    control_gate = _l48_control_gate(
        control_error=obs.control_error,
        held=(
            obs.control_source_failed_with_seed_error
            and obs.control_rerun_in_queued
            and obs.control_open_backend_proven
            and obs.control_upstream_reset_toxic_active
            and obs.control_commit_connection_error
            and obs.control_backend_gone
            and obs.control_command_id_parsed
        ),
        control_order_count=obs.control_order_count,
    )
    if control_gate is not None:
        return _send_in_inconclusive(control_gate)
    proof = (
        f'{main_proof};uncommitted_ctrl(orders={obs.control_order_count},'
        f'not_rec={obs.control_command_not_recorded},'
        f'unexpected_tasks={obs.control_unexpected_task_count})'
    )
    if not (obs.control_command_not_recorded and obs.control_unexpected_task_count == 0):
        return _send_in_red(proof)
    return _send_in_green(proof)
