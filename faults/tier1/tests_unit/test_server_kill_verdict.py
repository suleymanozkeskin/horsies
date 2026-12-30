"""The verdict of the killed server: right, broken, and with a kill that is not proven."""

from __future__ import annotations

from dataclasses import replace

import pytest

from faults.tier1.harness.server_kill import ServerKillObservation, decide_server_kill_verdict
from faults.tier1.harness.verdicts import Verdict

RIGHT = ServerKillObservation(
    tasks=2, end_statements_waiting_before=1, end_rows_before=0, server_exit_code=137, server_started_again=True,
    completed_exact=2, single_attempts=2, end_rows_after=2, worker_running=True, post_fault_error=None,
)


@pytest.mark.parametrize(
    ('obs', 'verdict'),
    [
        (RIGHT, Verdict.GREEN),
        (replace(RIGHT, completed_exact=1), Verdict.RED),
        (replace(RIGHT, single_attempts=1), Verdict.RED),
        (replace(RIGHT, end_rows_after=3), Verdict.RED),
        (replace(RIGHT, worker_running=False), Verdict.RED),
        (replace(RIGHT, end_statements_waiting_before=0), Verdict.INCONCLUSIVE),
        (replace(RIGHT, end_rows_before=1), Verdict.INCONCLUSIVE),
        (replace(RIGHT, server_exit_code=0), Verdict.INCONCLUSIVE),
        (replace(RIGHT, server_started_again=False), Verdict.INCONCLUSIVE),
        (replace(RIGHT, post_fault_error='x'), Verdict.INCONCLUSIVE),
    ],
)
def test_the_server_kill_verdict(obs: ServerKillObservation, verdict: Verdict) -> None:
    assert decide_server_kill_verdict(obs).verdict is verdict
