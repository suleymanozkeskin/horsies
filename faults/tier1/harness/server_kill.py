"""The verdict of a PostgreSQL server that is killed while it is inside the end write of an attempt. Pure."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from typing import Any, final

from faults.tier1.harness.verdicts import TimedOutTask, Verdict, VerdictDecision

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
    timed_out_tasks: tuple[TimedOutTask, ...] = ()


@final
@dataclass(frozen=True, slots=True)
class ServerKillTaskOutcomes:
    """Post-recovery task results collected for L52, including any tasks that timed out waiting to end."""

    completed_exact: int
    single_attempts: int
    ends: tuple[str, ...]
    timed_out_tasks: tuple[TimedOutTask, ...]


async def collect_server_kill_task_outcomes(
    refs_and_ids: Sequence[tuple[object, str]],
    *,
    wait_detail: Callable[[object], Awaitable[Any]],
    read_end: Callable[[object], Awaitable[object]],
    read_last_state: Callable[[object], Awaitable[str]],
    expected_end: Callable[[int], object],
) -> ServerKillTaskOutcomes:
    """Wait for each task to end; catch ``TimeoutError`` per task so an open task scores RED, not INCONCLUSIVE."""
    completed = 0
    single_attempts = 0
    ends: list[str] = []
    timed_out: list[TimedOutTask] = []
    for index, (ref, task_id) in enumerate(refs_and_ids):
        try:
            detail = await wait_detail(ref)
        except TimeoutError:
            last_state = await read_last_state(ref)
            timed_out.append(TimedOutTask(task_id=task_id, last_state=last_state))
            ends.append(f'TIMED_OUT(task_id={task_id}, status={last_state})')
            continue
        end = await read_end(ref)
        ends.append(repr(end))
        completed += int(end == expected_end(index))
        single_attempts += int(len(detail.attempts) == 1)
    return ServerKillTaskOutcomes(
        completed_exact=completed,
        single_attempts=single_attempts,
        ends=tuple(ends),
        timed_out_tasks=tuple(timed_out),
    )


def decide_server_kill_verdict(obs: ServerKillObservation) -> VerdictDecision:
    """The end was not committed at the kill, and the worker stores each result once on the server that recovered."""
    if obs.post_fault_error is not None:
        return VerdictDecision(Verdict.INCONCLUSIVE, reason='post_fault_harness_error')
    timed_out_suffix = ''
    if obs.timed_out_tasks:
        formatted = ', '.join(f'{item.task_id}:{item.last_state}' for item in obs.timed_out_tasks)
        timed_out_suffix = f', timed_out=[{formatted}]'
    proof = (
        f'end_statements_inside={obs.end_statements_waiting_before}, end_rows_before={obs.end_rows_before}, '
        f'server_exit={obs.server_exit_code}, started_again={obs.server_started_again}, '
        f'completed={obs.completed_exact}/{obs.tasks}, single_attempt={obs.single_attempts}/{obs.tasks}, '
        f'end_rows_after={obs.end_rows_after}/{obs.tasks}, worker_running={obs.worker_running}{timed_out_suffix}'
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
        and not obs.timed_out_tasks
    )
    verdict, reason = (Verdict.GREEN, 'all_checks_passed') if held else (Verdict.RED, 'product_defect')
    return VerdictDecision(verdict, fault_proof=proof, reason=reason)
