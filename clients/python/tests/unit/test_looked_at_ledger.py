"""An `isinstance` check and a class pattern mark a failed outcome as looked at, also when its type is exactly the class tested."""

from __future__ import annotations

import copy
import dataclasses
import pickle
from collections.abc import Callable
from contextvars import Token
from datetime import datetime, timezone
from typing import Final, LiteralString, cast

import pytest

import perennial

import perennial.sets
from perennial._outcome_support import (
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
    UnhandledMaybeOutcome,
)


_REASON: Final[perennial.BuiltInFailure] = perennial.BuiltInFailure(
    code=perennial.BuiltInCode.TASK_TIMEOUT,
    ended_at=datetime(2026, 1, 1, tzinfo=timezone.utc),
    subject=perennial.ReasonSubject(call=perennial.CallName.WAIT, target=None),
    detail='planned',
)


def _tracked_not_completed() -> tuple[tuple[LookedAtLedger, Token[LookedAtLedger | None]], perennial.NotCompleted]:
    ledger, token = begin_ledger()
    # SAFETY: the reason is the class `NotCompleted` itself on purpose: the test needs an outcome of that class, not a real run end reason
    outcome = perennial.NotCompleted(perennial.NotCompleted)  # type: ignore[arg-type]
    _ = track_failed_outcome(outcome, 'WAIT')
    return (ledger, token), outcome


def test_isinstance_of_the_exact_class_marks_the_outcome_as_looked_at() -> None:
    (ledger, token), outcome = _tracked_not_completed()
    try:
        assert isinstance(judge_body_end(None, ledger), UnhandledFailedOutcome)
        assert isinstance(outcome, perennial.NotCompleted)
        assert isinstance(judge_body_end(None, ledger), BodyEndClean)
    finally:
        end_ledger(token)


def test_a_class_pattern_marks_the_outcome_as_looked_at() -> None:
    (ledger, token), outcome = _tracked_not_completed()
    try:
        match outcome:
            case perennial.NotCompleted():
                pass
            case _:
                pytest.fail('the class pattern did not match')
        assert isinstance(judge_body_end(None, ledger), BodyEndClean)
    finally:
        end_ledger(token)


def test_a_check_for_another_class_does_not_mark_the_outcome() -> None:
    (ledger, token), outcome = _tracked_not_completed()
    try:
        assert not isinstance(outcome, perennial.NotSent)
        assert isinstance(judge_body_end(None, ledger), UnhandledFailedOutcome)
    finally:
        end_ledger(token)


def test_the_check_without_marking_leaves_the_outcome_open() -> None:
    (ledger, token), outcome = _tracked_not_completed()
    try:
        assert is_instance_of_class_without_marking(outcome, perennial.NotCompleted)
        assert isinstance(judge_body_end(None, ledger), UnhandledFailedOutcome)
    finally:
        end_ledger(token)


def _end_of_a_step() -> perennial.Completed[int] | perennial.NotCompleted:
    return track_failed_outcome(perennial.NotCompleted(_REASON), 'WAIT')


def test_a_read_of_the_reason_marks_the_outcome_as_looked_at() -> None:
    """A body asks for the good case first and then uses the reason of the rest: it has handled the failure."""
    ledger, token = begin_ledger()
    try:
        end = _end_of_a_step()
        if isinstance(end, perennial.Completed):
            pytest.fail('the step did not complete')
        assert isinstance(judge_body_end(None, ledger), UnhandledFailedOutcome)
        assert end.reason is _REASON
        assert isinstance(judge_body_end(None, ledger), BodyEndClean)
    finally:
        end_ledger(token)


def test_a_read_of_the_run_of_a_maybe_outcome_marks_it_as_looked_at() -> None:
    ledger, token = begin_ledger()
    try:
        # SAFETY: the reason is no lost reply on purpose: only the read of `run` counts here.
        maybe = track_failed_outcome(perennial.MaybeSent(cast('perennial.sets.MaybeReason', _REASON), 'the run'), 'SEND')
        assert isinstance(judge_body_end(None, ledger), UnhandledMaybeOutcome)
        assert maybe.run == 'the run'
        assert isinstance(judge_body_end(None, ledger), BodyEndClean)
    finally:
        end_ledger(token)


def test_the_code_of_a_declared_error_is_on_its_instance_and_a_read_marks_it_as_looked_at() -> None:
    (ledger, token), error = _tracked_declared_error()
    try:
        assert isinstance(judge_body_end(None, ledger), UnhandledFailedOutcome | FailedOutcomeReturned)
        assert (error.code, type(error).code, copy.copy(error).code) == ('LEDGER_DECLINED',) * 3
        assert isinstance(judge_body_end(None, ledger), BodyEndClean)
        with pytest.raises(dataclasses.FrozenInstanceError):
            error.code = 'ANOTHER'  # type: ignore[misc]  # SAFETY: the test writes a read-only fact
    finally:
        end_ledger(token)


def test_a_read_of_the_data_of_a_declared_error_marks_it_as_looked_at() -> None:
    (ledger, token), error = _tracked_declared_error()
    try:
        assert error.reason == 'no funds'
        assert isinstance(judge_body_end(None, ledger), BodyEndClean)
    finally:
        end_ledger(token)


def _line_of_a_log(outcome: perennial.NotCompleted) -> str:
    return f'the step ended: {outcome}'


def _equals(outcome: perennial.NotCompleted) -> bool:
    return outcome == perennial.NotCompleted(_REASON)


def _equals_on_the_right(outcome: perennial.NotCompleted) -> bool:
    return perennial.NotCompleted(_REASON) == outcome


@pytest.mark.parametrize(
    'use',
    [
        pytest.param(repr, id='repr'),
        pytest.param(str, id='str'),
        pytest.param(_line_of_a_log, id='log_line'),
        pytest.param(_equals, id='equality'),
        pytest.param(_equals_on_the_right, id='equality_on_the_right'),
        pytest.param(hash, id='hash'),
        pytest.param(pickle.dumps, id='pickle'),
        pytest.param(copy.copy, id='copy'),
    ],
)
def test_a_text_a_comparison_and_a_copy_are_no_look(use: Callable[[perennial.NotCompleted], object]) -> None:
    ledger, token = begin_ledger()
    try:
        outcome = track_failed_outcome(perennial.NotCompleted(_REASON), 'WAIT')
        _ = use(outcome)
        assert isinstance(judge_body_end(None, ledger), UnhandledFailedOutcome)
    finally:
        end_ledger(token)


class _Described(perennial.Error, code='LEDGER_DESCRIBED'):
    amount: int
    note: str = 'none'

    def __repr__(self) -> str:
        return f'<{self.amount}>'

    def __str__(self) -> str:
        return f'{self.amount} ({self.note})'

    def is_large(self) -> bool:
        return self.amount > 100


def test_the_own_text_of_a_declared_error_is_no_look_and_its_own_method_is_one() -> None:
    ledger, token = begin_ledger()
    try:
        error = track_failed_outcome(_Described(amount=7), 'RUN_STEP')
        assert (repr(error), str(error)) == ('<7>', '7 (none)')
        assert isinstance(judge_body_end(None, ledger), UnhandledFailedOutcome)
        assert not error.is_large()
        assert isinstance(judge_body_end(None, ledger), BodyEndClean)
    finally:
        end_ledger(token)


def test_a_failed_outcome_stays_frozen_and_keeps_its_text() -> None:
    outcome, error = perennial.NotCompleted(_REASON), _Described(amount=7)
    assert repr(outcome) == f'NotCompleted(reason={_REASON!r})'
    assert dataclasses.asdict(error) == {'amount': 7, 'note': 'none'}
    assert dataclasses.replace(error, note='late').note == 'late'
    for frozen, name in ((outcome, 'reason'), (error, 'amount')):
        with pytest.raises(dataclasses.FrozenInstanceError):
            frozen.__setattr__(name, None)


def test_the_outcome_keeps_its_public_class_name_and_equality() -> None:
    # SAFETY: the reason is the class `NotCompleted` itself on purpose: the test needs an outcome of that class, not a real run end reason
    first = perennial.NotCompleted(perennial.NotCompleted)  # type: ignore[arg-type]
    # SAFETY: the reason is the class `NotCompleted` itself on purpose: the test needs an outcome of that class, not a real run end reason
    second = perennial.NotCompleted(perennial.NotCompleted)  # type: ignore[arg-type]
    assert type(first).__name__ == 'NotCompleted'
    assert first == second


class _Declined(perennial.Error, code='LEDGER_DECLINED'):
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
        assert isinstance(judge_body_end(perennial.Err(error), ledger), BodyEndClean)
        assert isinstance(judge_body_end(perennial.Err(_Declined(reason='another')), ledger), UnhandledFailedOutcome)
    finally:
        end_ledger(token)


@pytest.mark.parametrize('answer', [perennial.First('payment', _Declined(reason='no funds')), perennial.FirstOfList(0, _Declined(reason='no funds'))])
def test_ignore_of_the_answer_of_a_first_member_discards_the_failed_outcome_in_it(answer: perennial.First[LiteralString, _Declined] | perennial.FirstOfList[_Declined]) -> None:
    ledger, token = begin_ledger()
    try:
        came_first = track_if_failed(answer, 'WAIT')
        assert isinstance(judge_body_end(None, ledger), UnhandledFailedOutcome)
        perennial.ignore(came_first)
        assert isinstance(judge_body_end(None, ledger), BodyEndClean)
    finally:
        end_ledger(token)


def test_a_declared_error_keeps_its_class_name_code_and_equality() -> None:
    first = _Declined(reason='x')
    assert type(first).__name__ == '_Declined'
    assert first == _Declined(reason='x')
    # kein-slop: ignore[no-literal-getattr] -- `__perennial_error_code__` is set by the error decorator and is not declared on the class type
    assert getattr(first, '__perennial_error_code__') == 'LEDGER_DECLINED'


# --- The hidden subclass is the public class to every reader: equality, repr, codec, copy, pickle ---


def _public_class_instance(cls: type[object], **fields: object) -> object:
    """An instance of exactly the public class, made without the metaclass call (how a user-made one can exist)."""
    made = object.__new__(cls)
    for name, value in fields.items():
        object.__setattr__(made, name, value)
    return made


def _cancelled() -> perennial.Cancelled:
    return perennial.Cancelled(
        code=perennial.CancelCause.CANCELLED_BY_OPERATOR,
        ended_at=datetime(2026, 1, 1, tzinfo=timezone.utc),
        subject=perennial.ReasonSubject(call=perennial.CallName.CANCEL_RUN, target=None),
        detail='stopped',
    )


def test_an_outcome_of_perennial_equals_an_outcome_of_the_public_class_in_both_directions() -> None:
    made = perennial.NotCompleted(_cancelled())
    user_made = _public_class_instance(perennial.NotCompleted, reason=made.reason)
    assert type(user_made) is perennial.NotCompleted
    assert type(made) is not perennial.NotCompleted
    assert made == user_made
    assert user_made == made
    assert hash(made) == hash(user_made)
    assert made != _public_class_instance(perennial.NotCompleted, reason='another')
    # SAFETY: the reason is the class `NotCompleted` on purpose: the test compares a `NotSent` with a `NotCompleted` of the same reason
    assert made != perennial.NotSent(perennial.NotCompleted)  # type: ignore[arg-type]


def test_a_declared_error_of_perennial_equals_one_of_the_public_class_in_both_directions() -> None:
    made = _Declined(reason='no funds')
    user_made = _public_class_instance(_Declined, reason='no funds')
    assert type(user_made) is _Declined
    assert made == user_made
    assert user_made == made
    assert hash(made) == hash(user_made)
    assert made != _public_class_instance(_Declined, reason='other')


def test_the_repr_names_the_public_class() -> None:
    assert repr(_Declined(reason='x')) == "_Declined(reason='x')"
    assert repr(perennial.NotCompleted(_cancelled())).startswith('NotCompleted(reason=Cancelled(')


def test_the_codec_encodes_a_made_value_as_it_encodes_a_public_class_one() -> None:
    from perennial.core.codec import encode_value

    reason = _cancelled()
    made = perennial.NotCompleted(reason)
    user_made = _public_class_instance(perennial.NotCompleted, reason=reason)
    assert encode_value(made) == encode_value(user_made)
    # SAFETY: the reason 5 is not a run end reason on purpose: the test pins that both forms refuse it identically
    bad_made = perennial.NotCompleted(5)  # type: ignore[arg-type] -- intentional non-reason to verify both forms refuse it identically
    bad_user_made = _public_class_instance(perennial.NotCompleted, reason=5)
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
    original = perennial.NotCompleted(_cancelled())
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
        assert isinstance(again, perennial.NotCompleted)
        assert isinstance(judge_body_end(None, ledger), BodyEndClean)
    finally:
        end_ledger(token)


def test_a_look_at_any_time_before_the_body_ends_counts_also_after_the_outcome_was_stored() -> None:
    ledger, token = begin_ledger()
    try:
        stored: list[object] = []
        for call in ('WAIT_ONE', 'WAIT_TWO'):
            # SAFETY: the reason is the class `NotCompleted` itself on purpose: the test needs an outcome of that class, not a real run end reason
            stored.append(track_failed_outcome(perennial.NotCompleted(perennial.NotCompleted), call))  # type: ignore[arg-type]
        assert isinstance(judge_body_end(None, ledger), UnhandledFailedOutcome)
        for outcome in stored:  # the looks come later, when the list is matched
            match outcome:
                case perennial.NotCompleted():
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
        first = perennial.NotCompleted(perennial.NotCompleted)  # type: ignore[arg-type]
        _ = track_failed_outcome(first, 'WAIT')
        # SAFETY: the reason is the class `NotCompleted` itself on purpose: the test needs an outcome of that class, not a real run end reason
        _ = track_failed_outcome(perennial.NotCompleted(perennial.NotCompleted), 'RUN_STEP')  # type: ignore[arg-type]
        assert judge_body_end(None, ledger) == UnhandledFailedOutcome(call='WAIT', outcome_type='NotCompleted')
    finally:
        end_ledger(token)


def test_a_returned_failed_outcome_ends_as_returned_with_its_call_class_and_reason_code() -> None:
    from perennial import CallName, ReasonSubject, RunNotFound

    ledger, token = begin_ledger()
    try:
        reason = RunNotFound(subject=ReasonSubject(call=CallName.WAIT, target=None), detail='no such run')
        returned = perennial.NotRead(reason)
        _ = track_failed_outcome(returned, 'WAIT')
        assert judge_body_end(returned, ledger) == FailedOutcomeReturned(
            call='WAIT', outcome_type='NotRead', reason_code='RUN_NOT_FOUND'
        )
    finally:
        end_ledger(token)


def test_the_end_of_a_task_body_names_the_core_end_kinds() -> None:
    # SAFETY: the test pins the private `_task_end_in_pieces`; no public name reaches the end kinds of a task body
    from perennial.core.codec import WalkWork
    from perennial.core.compile import _task_end_in_pieces  # pyright: ignore[reportPrivateUsage]  # SAFETY: the comment above says why
    from perennial.core.pieces import at_once

    ledger, token = begin_ledger()
    try:
        # SAFETY: the reason is the class `NotCompleted` itself on purpose: the test needs an outcome of that class, not a real run end reason
        _ = track_failed_outcome(perennial.NotCompleted(perennial.NotCompleted), 'WAIT')  # type: ignore[arg-type]
        assert at_once(_task_end_in_pieces(None, ledger, object, WalkWork(limit=None)), None) == {
            'kind': 'UNHANDLED_FAILED_OUTCOME',
            'call': 'WAIT',
            'outcome': 'NotCompleted',
        }
    finally:
        end_ledger(token)
