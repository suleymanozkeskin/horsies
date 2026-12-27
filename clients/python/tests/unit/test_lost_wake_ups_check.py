"""The lost wake-ups invariant accepts losses across the whole set of killed workers and refuses any other worker."""

from __future__ import annotations

import uuid
from datetime import datetime, timezone

import pytest

import perennial
from tests.e2e.scenarios import invariants as inv


def _wake_up_loss(run_id: perennial.WorkflowRunId, worker: perennial.WorkerId, generation: int) -> tuple[datetime, perennial.WakeUpEndedEvent]:
    began = datetime(2026, 12, 22, 8, 0, generation, tzinfo=timezone.utc)
    ended = datetime(2026, 12, 22, 8, 0, generation + 1, tzinfo=timezone.utc)
    return (
        ended,
        perennial.WakeUpEndedEvent(
            run_id=run_id,
            worker=worker,
            generation=generation,
            began_at=began,
            ended_at=ended,
            steps_recorded=0,
            ended_how=perennial.WakeUpEndCode.WORKER_LOST,
            exit_kind=None,
            exit_value=None,
        ),
    )


def test_lost_wake_ups_accepts_losses_on_any_killed_worker_and_refuses_others() -> None:
    run_id = perennial.WorkflowRunId(uuid.UUID(int=1))
    worker_a = perennial.WorkerId(1)
    worker_b = perennial.WorkerId(2)
    worker_c = perennial.WorkerId(3)
    events: inv.HistoryEvents = [
        _wake_up_loss(run_id, worker_a, 1),
        _wake_up_loss(run_id, worker_b, 2),
    ]

    assert inv.check_lost_wake_ups_in_records(run_id, events, frozenset((worker_a, worker_b))) == 2
    assert inv.check_lost_wake_ups_in_records(run_id, events, frozenset((worker_a, worker_b)), require_loss=False) == 2

    with pytest.raises(AssertionError, match='the killed worker is'):
        inv.check_lost_wake_ups_in_records(run_id, events, frozenset((worker_b,)))

    with_other: inv.HistoryEvents = [*events, _wake_up_loss(run_id, worker_c, 3)]
    with pytest.raises(AssertionError, match='the killed workers are'):
        inv.check_lost_wake_ups_in_records(run_id, with_other, frozenset((worker_a, worker_b)))

    with pytest.raises(AssertionError, match='no lost attempt or wake-up'):
        inv.check_lost_wake_ups_in_records(run_id, [], frozenset((worker_a, worker_b)), require_loss=True)
