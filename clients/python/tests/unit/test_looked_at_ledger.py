"""An `isinstance` check and a class pattern mark a failed outcome as looked at, also when its type is exactly the class tested."""

from __future__ import annotations

import pytest

import horsies
from horsies._outcome_support import (
    begin_ledger,
    end_ledger,
    is_instance_of_class_without_marking,
    judge_body_end,
    track_failed_outcome,
    UnhandledFailedOutcome,
    BodyEndClean,
)


def _tracked_not_completed() -> tuple[object, object]:
    ledger, token = begin_ledger()
    outcome = horsies.NotCompleted(horsies.NotCompleted)  # type: ignore[arg-type]
    _ = track_failed_outcome(outcome, 'WAIT')
    return (ledger, token), outcome


def test_isinstance_of_the_exact_class_marks_the_outcome_as_looked_at() -> None:
    (ledger, token), outcome = _tracked_not_completed()  # type: ignore[misc]
    try:
        assert isinstance(judge_body_end(None, ledger), UnhandledFailedOutcome)
        assert isinstance(outcome, horsies.NotCompleted)
        assert isinstance(judge_body_end(None, ledger), BodyEndClean)
    finally:
        end_ledger(token)


def test_a_class_pattern_marks_the_outcome_as_looked_at() -> None:
    (ledger, token), outcome = _tracked_not_completed()  # type: ignore[misc]
    try:
        match outcome:
            case horsies.NotCompleted():
                pass
            case _:
                pytest.fail('the class pattern did not match')
        assert isinstance(judge_body_end(None, ledger), BodyEndClean)
    finally:
        end_ledger(token)


def test_a_check_for_another_class_does_not_mark_the_outcome() -> None:
    (ledger, token), outcome = _tracked_not_completed()  # type: ignore[misc]
    try:
        assert not isinstance(outcome, horsies.NotSent)
        assert isinstance(judge_body_end(None, ledger), UnhandledFailedOutcome)
    finally:
        end_ledger(token)


def test_the_check_without_marking_leaves_the_outcome_open() -> None:
    (ledger, token), outcome = _tracked_not_completed()  # type: ignore[misc]
    try:
        assert is_instance_of_class_without_marking(outcome, horsies.NotCompleted)
        assert isinstance(judge_body_end(None, ledger), UnhandledFailedOutcome)
    finally:
        end_ledger(token)


def test_the_outcome_keeps_its_public_class_name_and_equality() -> None:
    first = horsies.NotCompleted(horsies.NotCompleted)  # type: ignore[arg-type]
    second = horsies.NotCompleted(horsies.NotCompleted)  # type: ignore[arg-type]
    assert type(first).__name__ == 'NotCompleted'
    assert first == second
