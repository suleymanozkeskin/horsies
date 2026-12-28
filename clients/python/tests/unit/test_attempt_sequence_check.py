"""The order check of attempts: the end code of a lost attempt decides whether its worker may run the next attempt."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Final

import pytest

import perennial
from tests.e2e.scenarios import invariants as inv

WORKER_A: Final = perennial.WorkerId(1)
WORKER_B: Final = perennial.WorkerId(2)
WORKER_GONE_CODES: Final = (
    perennial.BuiltInCode.ATTEMPT_LOST_WITH_WORKER,
    perennial.BuiltInCode.ATTEMPT_LOST_AT_WORKER_SHUTDOWN,
    perennial.BuiltInCode.ATTEMPT_LOST_SEAT_LEASE_EXPIRED,
)
WORKER_LIVED_ON_CODES: Final = tuple(code for code in perennial.BuiltInCode if code in inv.WORKER_LIVED_ON_CODES)
"""In the order of the enum, so that each run names its cases alike."""


def _at(second: int) -> datetime:
    return datetime(2026, 12, 22, 8, 0, second, tzinfo=timezone.utc)


def _attempt(
    number: int, worker: perennial.WorkerId, end: perennial.AttemptCompleted | perennial.AttemptEndedByEngine
) -> perennial.AttemptEnded:
    """Attempt `number`, claimed and begun ten seconds after the one before it; `end` holds its end time."""
    claimed = _at(10 * number)
    return perennial.AttemptEnded(
        number=number, worker=worker, claimed_at=claimed, began_at=claimed, claims=1, end=end, ended_how=None, exit_kind=None,
        exit_value=None,
    )


def _lost_then_completed(code: perennial.BuiltInCode, *, next_worker: perennial.WorkerId) -> inv.AttemptTuple:
    """An attempt on worker A that recovery ended with `code`, and the next one on `next_worker`."""
    lost = perennial.AttemptEndedByEngine(code=code, ended_by=perennial.EndedBy.RECOVERY, ended_at=_at(15))
    return (_attempt(1, WORKER_A, lost), _attempt(2, next_worker, perennial.AttemptCompleted(ended_at=_at(25))))


@pytest.mark.parametrize('code', WORKER_GONE_CODES)
def test_the_attempt_after_one_that_was_lost_with_its_worker_must_run_on_another_worker(code: perennial.BuiltInCode) -> None:
    inv.check_attempt_sequence(_lost_then_completed(code, next_worker=WORKER_B), subject='planted')
    with pytest.raises(AssertionError, match='the worker of the lost attempt 1 was not gone'):
        inv.check_attempt_sequence(_lost_then_completed(code, next_worker=WORKER_A), subject='planted')


@pytest.mark.parametrize('code', WORKER_LIVED_ON_CODES)
def test_a_worker_that_lived_on_may_run_the_next_attempt(code: perennial.BuiltInCode) -> None:
    inv.check_attempt_sequence(_lost_then_completed(code, next_worker=WORKER_A), subject='planted')
    inv.check_attempt_sequence(_lost_then_completed(code, next_worker=WORKER_B), subject='planted')


def test_every_loss_code_says_whether_the_worker_is_gone() -> None:
    assert inv.LOSS_ATTEMPT_CODES - inv.WORKER_LIVED_ON_CODES == frozenset(WORKER_GONE_CODES)
