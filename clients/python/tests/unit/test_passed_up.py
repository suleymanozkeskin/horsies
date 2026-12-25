"""`outcome.passed_up()`: the outcome of a step or a child as a durable body returns it, one test per member."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import datetime, timezone
from typing import Final

import pytest

import horsies
from horsies._outcome_support import (
    BodyEndClean,
    FailedOutcomeReturned,
    LookedAtLedger,
    UnhandledFailedOutcome,
    begin_ledger,
    end_ledger,
    judge_body_end,
    track_failed_outcome,
)


class _OutOfStock(horsies.Error, code='PU_OUT_OF_STOCK'):
    sku: str


_NOT_COMPLETED: Final[horsies.BuiltInFailure] = horsies.BuiltInFailure(
    code=horsies.BuiltInCode.TASK_TIMEOUT,
    ended_at=datetime(2026, 1, 1, tzinfo=timezone.utc),
    subject=horsies.ReasonSubject(call=horsies.CallName.STEP, target=None),
    detail='planned',
)

type _Step = horsies.Completed[int] | _OutOfStock | horsies.NotCompleted


@pytest.fixture
def ledger() -> Iterator[LookedAtLedger]:
    made, token = begin_ledger()
    yield made
    end_ledger(token)


def _body(step: _Step) -> horsies.WorkflowResult[int, _OutOfStock]:
    """The form that the pages teach: one arm for the value and one for every failure."""
    match step.passed_up():
        case horsies.Completed(value):
            return horsies.Ok(value + 1)
        case failure:
            return failure


def test_a_completed_step_stays_completed() -> None:
    completed = horsies.Completed(1)
    assert completed.passed_up() is completed
    assert _body(completed) == horsies.Ok(2)


def test_a_declared_error_becomes_an_err_of_the_same_error(ledger: LookedAtLedger) -> None:
    error = track_failed_outcome(_OutOfStock(sku='a'), 'STEP')
    returned = _body(error)
    assert isinstance(returned, horsies.Err)
    assert returned.error is error
    assert isinstance(judge_body_end(returned, ledger), BodyEndClean)


def test_a_step_that_did_not_complete_stays_as_it_is(ledger: LookedAtLedger) -> None:
    failure = track_failed_outcome(horsies.NotCompleted(_NOT_COMPLETED), 'STEP')
    returned = _body(failure)
    assert returned is failure
    assert judge_body_end(returned, ledger) == FailedOutcomeReturned(
        call='STEP', outcome_type='NotCompleted', reason_code='TASK_TIMEOUT'
    )


@pytest.mark.parametrize('failure', [_OutOfStock(sku='a'), horsies.NotCompleted(_NOT_COMPLETED)])
def test_a_failure_that_the_body_drops_after_passed_up_is_unhandled(
    ledger: LookedAtLedger, failure: _OutOfStock | horsies.NotCompleted
) -> None:
    _ = track_failed_outcome(failure, 'STEP').passed_up()
    assert isinstance(judge_body_end(horsies.Ok(1), ledger), UnhandledFailedOutcome)
