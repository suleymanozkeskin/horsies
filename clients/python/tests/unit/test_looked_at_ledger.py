"""An `isinstance` check and a class pattern mark a failed outcome as looked at, also when its type is exactly the class tested."""

from __future__ import annotations

import copy
import pickle
from contextvars import Token
from datetime import datetime, timezone

import pytest

import horsies
from horsies._outcome_support import (
    begin_ledger,
    end_ledger,
    is_instance_of_class_without_marking,
    judge_body_end,
    track_failed_outcome,
    track_if_failed,
    UnhandledFailedOutcome,
    BodyEndClean,
    FailedOutcomeReturned,
    LookedAtLedger,
)


def _tracked_not_completed() -> tuple[tuple[LookedAtLedger, Token[LookedAtLedger | None]], horsies.NotCompleted]:
    ledger, token = begin_ledger()
    # SAFETY: the reason is the class `NotCompleted` itself on purpose: the test needs an outcome of that class, not a real run end reason
    outcome = horsies.NotCompleted(horsies.NotCompleted)  # type: ignore[arg-type]
    _ = track_failed_outcome(outcome, 'WAIT')
    return (ledger, token), outcome


def test_isinstance_of_the_exact_class_marks_the_outcome_as_looked_at() -> None:
    (ledger, token), outcome = _tracked_not_completed()
    try:
        assert isinstance(judge_body_end(None, ledger), UnhandledFailedOutcome)
        assert isinstance(outcome, horsies.NotCompleted)
        assert isinstance(judge_body_end(None, ledger), BodyEndClean)
    finally:
        end_ledger(token)


def test_a_class_pattern_marks_the_outcome_as_looked_at() -> None:
    (ledger, token), outcome = _tracked_not_completed()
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
    (ledger, token), outcome = _tracked_not_completed()
    try:
        assert not isinstance(outcome, horsies.NotSent)
        assert isinstance(judge_body_end(None, ledger), UnhandledFailedOutcome)
    finally:
        end_ledger(token)


def test_the_check_without_marking_leaves_the_outcome_open() -> None:
    (ledger, token), outcome = _tracked_not_completed()
    try:
        assert is_instance_of_class_without_marking(outcome, horsies.NotCompleted)
        assert isinstance(judge_body_end(None, ledger), UnhandledFailedOutcome)
    finally:
        end_ledger(token)


def test_the_outcome_keeps_its_public_class_name_and_equality() -> None:
    # SAFETY: the reason is the class `NotCompleted` itself on purpose: the test needs an outcome of that class, not a real run end reason
    first = horsies.NotCompleted(horsies.NotCompleted)  # type: ignore[arg-type]
    # SAFETY: the reason is the class `NotCompleted` itself on purpose: the test needs an outcome of that class, not a real run end reason
    second = horsies.NotCompleted(horsies.NotCompleted)  # type: ignore[arg-type]
    assert type(first).__name__ == 'NotCompleted'
    assert first == second


class _Declined(horsies.Error, code='LEDGER_DECLINED'):
    reason: str


def _tracked_declared_error() -> tuple[tuple[LookedAtLedger, Token[LookedAtLedger | None]], _Declined]:
    ledger, token = begin_ledger()
    error = _Declined(reason='no funds')
    _ = track_if_failed(error, 'RUN_STEP')
    return (ledger, token), error


def test_a_declared_error_that_nobody_looked_at_ends_the_body_as_unhandled() -> None:
    (ledger, token), _error = _tracked_declared_error()
    try:
        assert judge_body_end(None, ledger) == UnhandledFailedOutcome(call='RUN_STEP', outcome_type='_Declined')
    finally:
        end_ledger(token)


def test_isinstance_of_the_declared_error_class_marks_it_as_looked_at() -> None:
    (ledger, token), error = _tracked_declared_error()
    try:
        assert isinstance(error, _Declined)
        assert isinstance(judge_body_end(None, ledger), BodyEndClean)
    finally:
        end_ledger(token)


def test_a_class_pattern_of_the_declared_error_marks_it_as_looked_at() -> None:
    (ledger, token), error = _tracked_declared_error()
    try:
        match error:
            case _Declined(reason=text):
                assert text == 'no funds'
            case _:
                pytest.fail('the class pattern did not match')
        assert isinstance(judge_body_end(None, ledger), BodyEndClean)
    finally:
        end_ledger(token)


def test_a_declared_error_that_the_body_returns_in_an_err_counts_as_looked_at() -> None:
    (ledger, token), error = _tracked_declared_error()
    try:
        assert isinstance(judge_body_end(horsies.Err(error), ledger), BodyEndClean)
        assert isinstance(judge_body_end(horsies.Err(_Declined(reason='another')), ledger), UnhandledFailedOutcome)
    finally:
        end_ledger(token)


@pytest.mark.parametrize('answer', [horsies.First, horsies.Second, horsies.Eighth])
def test_ignore_of_a_numbered_answer_discards_the_failed_outcome_in_it(
    answer: type[horsies.First[_Declined]] | type[horsies.Second[_Declined]] | type[horsies.Eighth[_Declined]],
) -> None:
    ledger, token = begin_ledger()
    try:
        came_first = track_if_failed(answer(_Declined(reason='no funds')), 'WAIT')
        assert isinstance(judge_body_end(None, ledger), UnhandledFailedOutcome)
        horsies.ignore(came_first)
        assert isinstance(judge_body_end(None, ledger), BodyEndClean)
    finally:
        end_ledger(token)


def test_a_declared_error_keeps_its_class_name_code_and_equality() -> None:
    first = _Declined(reason='x')
    assert type(first).__name__ == '_Declined'
    assert first == _Declined(reason='x')
    # kein-slop: ignore[no-literal-getattr] -- `__horsies_error_code__` is set by the error decorator and is not declared on the class type
    assert getattr(first, '__horsies_error_code__') == 'LEDGER_DECLINED'


# --- The hidden subclass is the public class to every reader: equality, repr, codec, copy, pickle ---


def _public_class_instance(cls: type[object], **fields: object) -> object:
    """An instance of exactly the public class, made without the metaclass call (how a user-made one can exist)."""
    made = object.__new__(cls)
    for name, value in fields.items():
        object.__setattr__(made, name, value)
    return made


def _cancelled() -> horsies.Cancelled:
    return horsies.Cancelled(
        code=horsies.CancelCause.CANCELLED_BY_OPERATOR,
        ended_at=datetime(2026, 1, 1, tzinfo=timezone.utc),
        subject=horsies.ReasonSubject(call=horsies.CallName.CANCEL_RUN, target=None),
        detail='stopped',
    )


def test_an_outcome_of_horsies_equals_an_outcome_of_the_public_class_in_both_directions() -> None:
    made = horsies.NotCompleted(_cancelled())
    user_made = _public_class_instance(horsies.NotCompleted, reason=made.reason)
    assert type(user_made) is horsies.NotCompleted
    assert type(made) is not horsies.NotCompleted
    assert made == user_made
    assert user_made == made
    assert hash(made) == hash(user_made)
    assert made != _public_class_instance(horsies.NotCompleted, reason='another')
    # SAFETY: the reason is the class `NotCompleted` on purpose: the test compares a `NotSent` with a `NotCompleted` of the same reason
    assert made != horsies.NotSent(horsies.NotCompleted)  # type: ignore[arg-type]


def test_a_declared_error_of_horsies_equals_one_of_the_public_class_in_both_directions() -> None:
    made = _Declined(reason='no funds')
    user_made = _public_class_instance(_Declined, reason='no funds')
    assert type(user_made) is _Declined
    assert made == user_made
    assert user_made == made
    assert hash(made) == hash(user_made)
    assert made != _public_class_instance(_Declined, reason='other')


def test_the_repr_names_the_public_class() -> None:
    assert repr(_Declined(reason='x')) == "_Declined(reason='x')"
    assert repr(horsies.NotCompleted(_cancelled())).startswith('NotCompleted(reason=Cancelled(')


def test_the_codec_encodes_a_made_value_as_it_encodes_a_public_class_one() -> None:
    from horsies.core.codec import encode_value

    reason = _cancelled()
    made = horsies.NotCompleted(reason)
    user_made = _public_class_instance(horsies.NotCompleted, reason=reason)
    assert encode_value(made) == encode_value(user_made)
    # SAFETY: the reason 5 is not a run end reason on purpose: the test pins that both forms refuse it identically
    bad_made = horsies.NotCompleted(5)  # type: ignore[arg-type] -- intentional non-reason to verify both forms refuse it identically
    bad_user_made = _public_class_instance(horsies.NotCompleted, reason=5)
    assert encode_value(bad_made) == encode_value(bad_user_made)
    declared = _Declined(reason='no funds')
    assert encode_value(declared) == encode_value(_public_class_instance(_Declined, reason='no funds'))


def test_a_comparison_is_not_a_look() -> None:
    (ledger, token), outcome = _tracked_not_completed()
    try:
        assert outcome == outcome
        assert isinstance(judge_body_end(None, ledger), UnhandledFailedOutcome)
    finally:
        end_ledger(token)


@pytest.mark.parametrize('how', ['copy', 'deepcopy', 'pickle'])
def test_copy_and_pickle_give_an_equal_value_that_the_ledger_still_sees(how: str) -> None:
    original = horsies.NotCompleted(_cancelled())
    match how:
        case 'copy':
            again = copy.copy(original)
        case 'deepcopy':
            again = copy.deepcopy(original)
        case 'pickle':
            again = pickle.loads(pickle.dumps(original))
        case _:
            raise AssertionError(how)
    assert again == original
    assert type(again) is type(original)
    ledger, token = begin_ledger()
    try:
        _ = track_failed_outcome(again, 'WAIT')
        assert isinstance(judge_body_end(None, ledger), UnhandledFailedOutcome)
        assert isinstance(again, horsies.NotCompleted)
        assert isinstance(judge_body_end(None, ledger), BodyEndClean)
    finally:
        end_ledger(token)


def test_a_look_at_any_time_before_the_body_ends_counts_also_after_the_outcome_was_stored() -> None:
    ledger, token = begin_ledger()
    try:
        stored: list[object] = []
        for call in ('WAIT_ONE', 'WAIT_TWO'):
            # SAFETY: the reason is the class `NotCompleted` itself on purpose: the test needs an outcome of that class, not a real run end reason
            stored.append(track_failed_outcome(horsies.NotCompleted(horsies.NotCompleted), call))  # type: ignore[arg-type]
        assert isinstance(judge_body_end(None, ledger), UnhandledFailedOutcome)
        for outcome in stored:  # the looks come later, when the list is matched
            match outcome:
                case horsies.NotCompleted():
                    pass
                case _:
                    pytest.fail('the class pattern did not match')
        assert isinstance(judge_body_end(None, ledger), BodyEndClean)
    finally:
        end_ledger(token)


def test_the_first_outcome_that_nobody_looked_at_is_named_with_its_call_and_class() -> None:
    ledger, token = begin_ledger()
    try:
        # SAFETY: the reason is the class `NotCompleted` itself on purpose: the test needs an outcome of that class, not a real run end reason
        first = horsies.NotCompleted(horsies.NotCompleted)  # type: ignore[arg-type]
        _ = track_failed_outcome(first, 'WAIT')
        # SAFETY: the reason is the class `NotCompleted` itself on purpose: the test needs an outcome of that class, not a real run end reason
        _ = track_failed_outcome(horsies.NotCompleted(horsies.NotCompleted), 'RUN_STEP')  # type: ignore[arg-type]
        assert judge_body_end(None, ledger) == UnhandledFailedOutcome(call='WAIT', outcome_type='NotCompleted')
    finally:
        end_ledger(token)


def test_a_returned_failed_outcome_ends_as_returned_with_its_call_class_and_reason_code() -> None:
    from horsies import CallName, ReasonSubject, RunNotFound

    ledger, token = begin_ledger()
    try:
        reason = RunNotFound(subject=ReasonSubject(call=CallName.WAIT, target=None), detail='no such run')
        returned = horsies.NotRead(reason)
        _ = track_failed_outcome(returned, 'WAIT')
        assert judge_body_end(returned, ledger) == FailedOutcomeReturned(
            call='WAIT', outcome_type='NotRead', reason_code='RUN_NOT_FOUND'
        )
    finally:
        end_ledger(token)


def test_the_end_of_a_task_body_names_the_core_end_kinds() -> None:
    # SAFETY: the test pins the private `_encode_task_end`; no public name reaches the end kinds of a task body
    from horsies.core.compile import _encode_task_end  # pyright: ignore[reportPrivateUsage]

    ledger, token = begin_ledger()
    try:
        # SAFETY: the reason is the class `NotCompleted` itself on purpose: the test needs an outcome of that class, not a real run end reason
        _ = track_failed_outcome(horsies.NotCompleted(horsies.NotCompleted), 'WAIT')  # type: ignore[arg-type]
        assert _encode_task_end(None, ledger, object) == {
            'kind': 'UNHANDLED_FAILED_OUTCOME',
            'call': 'WAIT',
            'outcome': 'NotCompleted',
        }
    finally:
        end_ledger(token)
