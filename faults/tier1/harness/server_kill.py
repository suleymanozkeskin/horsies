"""The verdict of a PostgreSQL server that is killed while it is inside the end write of an attempt. Pure."""

from __future__ import annotations

from dataclasses import dataclass

from faults.tier1.harness.verdicts import Verdict, VerdictDecision

SIGKILL_EXIT_CODE = 137
"""The exit code of a container whose first process ended by SIGKILL (128 + 9)."""


@dataclass(frozen=True, slots=True)
class ServerKillObservation:
    tasks: int
    end_statements_waiting_before: int
    """The end statements that stood inside the server, behind a held row, when it was killed."""
    end_rows_before: int
    server_exit_code: int | None
    server_started_again: bool
    completed_exact: int
    single_attempts: int
    end_rows_after: int
    worker_running: bool
    post_fault_error: str | None


def decide_server_kill_verdict(obs: ServerKillObservation) -> VerdictDecision:
    """The end was not committed at the kill, and the worker stores each result once on the server that recovered."""
    if obs.post_fault_error is not None:
        return VerdictDecision(Verdict.INCONCLUSIVE, reason='post_fault_harness_error')
    proof = (
        f'end_statements_inside={obs.end_statements_waiting_before}, end_rows_before={obs.end_rows_before}, '
        f'server_exit={obs.server_exit_code}, started_again={obs.server_started_again}, '
        f'completed={obs.completed_exact}/{obs.tasks}, single_attempt={obs.single_attempts}/{obs.tasks}, '
        f'end_rows_after={obs.end_rows_after}/{obs.tasks}, worker_running={obs.worker_running}'
    )
    fault_proven = (
        obs.tasks > 0
        and obs.end_statements_waiting_before >= 1
        and obs.end_rows_before == 0
        and obs.server_exit_code == SIGKILL_EXIT_CODE
        and obs.server_started_again
    )
    if not fault_proven:
        return VerdictDecision(Verdict.INCONCLUSIVE, fault_proof=proof, reason='kill_inside_the_end_write_not_proven')
    held = (
        obs.completed_exact == obs.tasks
        and obs.single_attempts == obs.tasks
        and obs.end_rows_after == obs.tasks
        and obs.worker_running
    )
    verdict, reason = (Verdict.GREEN, 'all_checks_passed') if held else (Verdict.RED, 'product_defect')
    return VerdictDecision(verdict, fault_proof=proof, reason=reason)
