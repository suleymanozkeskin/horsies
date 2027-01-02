"""The verdicts of the signal failover and of the two primaries: right, broken, and with a fault that is not proven."""

from __future__ import annotations

from dataclasses import replace

import pytest

from faults.tier1.harness.verdicts import Verdict
from faults.tier2.harness.failover_forms import (
    SignalFailoverObservation,
    SignalsWaitedForTheStandby,
    TwoPrimariesObservation,
    decide_signal_failover_verdict,
    decide_two_primaries_verdict,
)

WAITS = SignalsWaitedForTheStandby(latency_s=2.5, least_wait_s=2.0, shortest_call_s=2.6, first_answer_to_kill_s=0.3)
SYNC = SignalFailoverObservation(
    synchronous=True, replication_as_wanted=True, runs=6, runs_waiting_before=6, signals_accepted=6, replication_cut=False,
    waits=WAITS, primary_killed=True, promoted=True, runs_completed_with_their_signal=6, runs_still_waiting=0,
    signals_consumed_more_than_once=0, setup_failed=False, post_fault_error=None,
)
CONTROL = replace(SYNC, synchronous=False, replication_cut=True, waits=None, runs_completed_with_their_signal=0, runs_still_waiting=6)
TWO = TwoPrimariesObservation(
    tasks=2, bodies_running_before=2, replication_cut=True, promoted=True, old_primary_took_a_local_write=True,
    old_primary_is_primary_at_the_end=True, bodies_returned=2, ends_acknowledged_by_the_old_worker=0, worker_exit_code=5,
    worker_exit_s=130.0, worker_exit_upper_bound_s=152.75, self_stop_exit_code=5, ends_on_new_primary=2, ends_by_recovery=2,
    end_rows_on_new_primary=2, setup_failed=False, post_fault_error=None,
)


@pytest.mark.parametrize(
    ('obs', 'verdict'),
    [
        (SYNC, Verdict.GREEN),
        (CONTROL, Verdict.GREEN),
        (replace(SYNC, runs_completed_with_their_signal=5, runs_still_waiting=1), Verdict.RED),
        (replace(SYNC, signals_consumed_more_than_once=1), Verdict.RED),
        (replace(CONTROL, runs_still_waiting=5, runs_completed_with_their_signal=1), Verdict.RED),
        (replace(SYNC, signals_accepted=5), Verdict.INCONCLUSIVE),
        (replace(SYNC, runs_waiting_before=5), Verdict.INCONCLUSIVE),
        (replace(SYNC, promoted=False), Verdict.INCONCLUSIVE),
        # Nothing proves that the answers waited for the standby: the signals can have reached it by luck.
        (replace(SYNC, waits=None), Verdict.INCONCLUSIVE),
        (replace(SYNC, waits=replace(WAITS, shortest_call_s=0.02)), Verdict.INCONCLUSIVE),
        # The first call answered so long before the kill that its commit can be on a standby that nobody waited for.
        (replace(SYNC, waits=replace(WAITS, first_answer_to_kill_s=2.5)), Verdict.INCONCLUSIVE),
        (replace(CONTROL, replication_cut=False), Verdict.INCONCLUSIVE),
        (replace(SYNC, post_fault_error='x'), Verdict.INCONCLUSIVE),
        (replace(SYNC, setup_failed=True), Verdict.SETUP_FAILED),
    ],
)
def test_the_signal_failover_verdict(obs: SignalFailoverObservation, verdict: Verdict) -> None:
    assert decide_signal_failover_verdict(obs).verdict is verdict


@pytest.mark.parametrize(
    ('obs', 'verdict'),
    [
        (TWO, Verdict.GREEN),
        (replace(TWO, ends_acknowledged_by_the_old_worker=1), Verdict.RED),
        (replace(TWO, worker_exit_code=None, worker_exit_s=None), Verdict.RED),
        (replace(TWO, worker_exit_s=153.0), Verdict.RED),
        (replace(TWO, ends_on_new_primary=1), Verdict.RED),
        (replace(TWO, end_rows_on_new_primary=3), Verdict.RED),
        (replace(TWO, old_primary_took_a_local_write=False), Verdict.INCONCLUSIVE),
        (replace(TWO, old_primary_is_primary_at_the_end=False), Verdict.INCONCLUSIVE),
        (replace(TWO, bodies_returned=1), Verdict.INCONCLUSIVE),
        (replace(TWO, setup_failed=True), Verdict.SETUP_FAILED),
    ],
)
def test_the_two_primaries_verdict(obs: TwoPrimariesObservation, verdict: Verdict) -> None:
    assert decide_two_primaries_verdict(obs).verdict is verdict
