"""Verdicts of two failover forms: signals that were accepted before a failover, and two primaries at once.

Each decision is pure. A fault that the observations do not prove gives INCONCLUSIVE, never GREEN.
"""

from __future__ import annotations

from dataclasses import dataclass

from faults.tier1.harness.verdicts import Verdict
from faults.tier2.harness.verdicts import Tier2VerdictDecision, Tier2VerdictReason


@dataclass(frozen=True, slots=True)
class SignalsWaitedForTheStandby:
    """The times that prove that each signal answer waited for a standby whose replication is late by `latency_s`."""

    latency_s: float
    """The proven delay of the replication: a standby that no commit waits for lacks the last `latency_s` of commits."""
    least_wait_s: float
    """The least time that a call must take, when its commit waits for the standby."""
    shortest_call_s: float
    first_answer_to_kill_s: float
    """From the first answer to the return of the kill of the primary: not shorter than the real time of any call."""

    def proven(self) -> bool:
        """Without a wait for the standby, the promoted standby would lack every one of these signals. Pure."""
        return self.shortest_call_s >= self.least_wait_s > 0.0 and 0.0 <= self.first_answer_to_kill_s < self.latency_s


@dataclass(frozen=True, slots=True)
class SignalFailoverObservation:
    """Signals to waiting durable runs, then a kill of the primary and the promotion of its standby."""

    synchronous: bool
    """True: the standby is synchronous. False: the control, with asynchronous replication that is cut before the signals."""
    replication_as_wanted: bool
    runs: int
    runs_waiting_before: int
    signals_accepted: int
    replication_cut: bool
    waits: SignalsWaitedForTheStandby | None
    """The synchronous row: the times of its calls. None: the control, or the row did not come so far."""
    primary_killed: bool
    promoted: bool
    runs_completed_with_their_signal: int
    runs_still_waiting: int
    signals_consumed_more_than_once: int
    setup_failed: bool
    post_fault_error: str | None


def decide_signal_failover_verdict(obs: SignalFailoverObservation) -> Tier2VerdictDecision:
    """With a synchronous standby each accepted signal is taken once after the failover. The control must lose them all."""
    if obs.setup_failed:
        return Tier2VerdictDecision(Verdict.SETUP_FAILED, Tier2VerdictReason.SETUP_FAILED.value)
    if obs.post_fault_error is not None:
        return Tier2VerdictDecision(Verdict.INCONCLUSIVE, Tier2VerdictReason.POST_FAULT_HARNESS_ERROR.value)
    proof = (
        f'synchronous={obs.synchronous}, replication_as_wanted={obs.replication_as_wanted}, '
        f'waiting_before={obs.runs_waiting_before}/{obs.runs}, accepted={obs.signals_accepted}/{obs.runs}, '
        f'replication_cut={obs.replication_cut}, waits={obs.waits}, primary_killed={obs.primary_killed}, promoted={obs.promoted}, '
        f'completed={obs.runs_completed_with_their_signal}/{obs.runs}, still_waiting={obs.runs_still_waiting}/{obs.runs}, '
        f'consumed_more_than_once={obs.signals_consumed_more_than_once}'
    )
    fault_proven = (
        obs.runs > 0
        and obs.replication_as_wanted
        and obs.runs_waiting_before == obs.runs
        and obs.signals_accepted == obs.runs
        and obs.primary_killed
        and obs.promoted
        and obs.replication_cut is not obs.synchronous
    )
    if not fault_proven:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE, Tier2VerdictReason.STANDBY_PROMOTION_NOT_PROVEN.value, fault_proof=proof
        )
    if obs.synchronous and (obs.waits is None or not obs.waits.proven()):
        return Tier2VerdictDecision(Verdict.INCONCLUSIVE, Tier2VerdictReason.SYNC_BURST_NOT_PROVEN.value, fault_proof=proof)
    if obs.synchronous:
        held = obs.runs_completed_with_their_signal == obs.runs and obs.signals_consumed_more_than_once == 0
    else:
        held = obs.runs_still_waiting == obs.runs
    if held:
        return Tier2VerdictDecision(Verdict.GREEN, Tier2VerdictReason.ALL_CHECKS_PASSED.value, fault_proof=proof)
    return Tier2VerdictDecision(Verdict.RED, Tier2VerdictReason.PRODUCT_DEFECT.value, fault_proof=proof)


@dataclass(frozen=True, slots=True)
class TwoPrimariesObservation:
    """The standby is promoted while the old primary lives and still serves a worker."""

    tasks: int
    bodies_running_before: int
    replication_cut: bool
    promoted: bool
    old_primary_took_a_local_write: bool
    """A write with `synchronous_commit = local` committed on the old primary after the promotion."""
    old_primary_is_primary_at_the_end: bool
    bodies_returned: int
    ends_acknowledged_by_the_old_worker: int
    worker_exit_code: int | None
    worker_exit_s: float | None
    worker_exit_upper_bound_s: float
    self_stop_exit_code: int
    ends_on_new_primary: int
    ends_by_recovery: int
    end_rows_on_new_primary: int
    setup_failed: bool
    post_fault_error: str | None


def decide_two_primaries_verdict(obs: TwoPrimariesObservation) -> Tier2VerdictDecision:
    """No end is acknowledged on the old primary, its worker stops itself, and each run ends once on the new primary."""
    if obs.setup_failed:
        return Tier2VerdictDecision(Verdict.SETUP_FAILED, Tier2VerdictReason.SETUP_FAILED.value)
    if obs.post_fault_error is not None:
        return Tier2VerdictDecision(Verdict.INCONCLUSIVE, Tier2VerdictReason.POST_FAULT_HARNESS_ERROR.value)
    proof = (
        f'running_before={obs.bodies_running_before}/{obs.tasks}, replication_cut={obs.replication_cut}, promoted={obs.promoted}, '
        f'old_primary(local_write={obs.old_primary_took_a_local_write}, primary_at_the_end={obs.old_primary_is_primary_at_the_end}), '
        f'returned={obs.bodies_returned}/{obs.tasks}, acknowledged_on_old={obs.ends_acknowledged_by_the_old_worker}, '
        f'worker_exit={obs.worker_exit_code}@{obs.worker_exit_s}s(bound={obs.worker_exit_upper_bound_s:g}s), '
        f'ended_on_new={obs.ends_on_new_primary}/{obs.tasks}, by_recovery={obs.ends_by_recovery}/{obs.tasks}, '
        f'end_rows_on_new={obs.end_rows_on_new_primary}'
    )
    fault_proven = (
        obs.tasks > 0
        and obs.bodies_running_before == obs.tasks
        and obs.replication_cut
        and obs.promoted
        and obs.old_primary_took_a_local_write
        and obs.old_primary_is_primary_at_the_end
        and obs.bodies_returned == obs.tasks
    )
    if not fault_proven:
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE, Tier2VerdictReason.STANDBY_PROMOTION_NOT_PROVEN.value, fault_proof=proof
        )
    held = (
        obs.ends_acknowledged_by_the_old_worker == 0
        and obs.worker_exit_code == obs.self_stop_exit_code
        and obs.worker_exit_s is not None
        and obs.worker_exit_s <= obs.worker_exit_upper_bound_s
        and obs.ends_on_new_primary == obs.tasks
        and obs.ends_by_recovery == obs.tasks
        and obs.end_rows_on_new_primary == obs.tasks
    )
    if held:
        return Tier2VerdictDecision(Verdict.GREEN, Tier2VerdictReason.ALL_CHECKS_PASSED.value, fault_proof=proof)
    return Tier2VerdictDecision(Verdict.RED, Tier2VerdictReason.PRODUCT_DEFECT.value, fault_proof=proof)
