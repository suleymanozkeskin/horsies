# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Shared reads and bounds of the fault scenarios of group i (FLT-01, FLT-02, FLT-03, FLT-05, FLT-06, FLT-08, FLT-09).

These helpers add to `harness.py`, `invariants.py` and `helpers_a.py` without changing them.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any, Final

import horsies
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios.helpers_a import STEP_BOUND
from tests.e2e.scenarios.programs.common import BEAT_INTERVAL, DEATH_SPAN

DEATH_WATCH_BOUND: Final = DEATH_SPAN + 3 * BEAT_INTERVAL
"""From the SIGKILL of a worker to the end of its attempts: the death span (self_stop_after + liveness_margin, counted
from the last beat) and a few beat intervals (the death watch of the surviving worker runs at the beat interval)."""

RECOVERED_WORK_BOUND: Final = DEATH_WATCH_BOUND + STEP_BOUND
"""From a worker kill to the end of a run whose lost work the recovery ended: the death watch bound, and the time that
the work after the recovery (a node, a step, a wake-up) needs on a loaded machine."""


def is_lost_with_worker(outcome: object) -> bool:
    """The outcome is `NotCompleted(SystemFailure(ATTEMPT_LOST_WITH_WORKER))`."""
    return (
        isinstance(outcome, horsies.NotCompleted) and isinstance(outcome.reason, horsies.SystemFailure)
        and outcome.reason.code is horsies.BuiltInCode.ATTEMPT_LOST_WITH_WORKER
    )


async def node_read(app: horsies.AsyncHorsies, run: Any, node_id: str, definition: Any) -> Any:
    """The read of one node of a graph run (its outcome and its facts)."""
    found = await app.step(run, node_id, definition)
    assert isinstance(found, horsies.Found), f'node {node_id} of {run.id}: {found}'
    return found.value


def attempt_interval(attempt: Any) -> tuple[datetime, datetime]:
    """The time from which an ended attempt ran to its end (it must have begun)."""
    assert isinstance(attempt, horsies.AttemptEnded), attempt
    assert attempt.began_at is not None, f'attempt {attempt.number} never began'
    return attempt.began_at, attempt.end.ended_at


async def check_lost_once(app: horsies.AsyncHorsies, run: Any, *, worker: horsies.WorkerId, subject: str) -> None:
    """crash_traceable: the task run has exactly one attempt; it ended `ATTEMPT_LOST_WITH_WORKER`, ended by recovery, on
    the killed worker."""
    facts = await inv.attempts(app, run)
    assert len(facts) == 1, f'{subject}: {len(facts)} attempts, expected 1: {facts}'
    attempt = facts[0]
    assert isinstance(attempt, horsies.AttemptEnded), f'{subject}: {attempt}'
    end = attempt.end
    assert isinstance(end, horsies.AttemptEndedByHorsies), f'{subject}: {attempt}'
    assert end.code is horsies.BuiltInCode.ATTEMPT_LOST_WITH_WORKER, f'{subject}: {attempt}'
    assert end.ended_by is horsies.EndedBy.RECOVERY, f'{subject}: {attempt}'
    assert attempt.worker == worker, f'{subject}: lost on {attempt.worker}, the killed worker is {worker}'


async def check_queue(app: horsies.AsyncHorsies, run: Any, queue_name: str, *, subject: str) -> None:
    """The task run waited on the queue `queue_name`."""
    state = await app.state(run)
    assert isinstance(state, horsies.Found), f'{subject}: {state}'
    assert state.value.queue == horsies.OnQueue(name=queue_name), f'{subject}: queue {state.value.queue}'


def timedelta_text(value: timedelta) -> str:
    return f'{value.total_seconds():.1f} s'
