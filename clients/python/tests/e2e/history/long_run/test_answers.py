"""The record of each answer of a long-run call (`callers.answer_of`): one case for each answer variant, and the defect of
a signal answer with no target run."""

from __future__ import annotations

import typing
import uuid
from typing import Final

import pytest

import perennial
from perennial import CallName, ReasonSubject, RetryCondition
from tests.e2e.history.form import (
    AcceptedAnswer,
    AnswerDetail,
    CallAccepted,
    CallRefused,
    CallUnknown,
    RefusedAnswer,
    UnknownAnswer,
)
from tests.e2e.history.long_run.callers import CallOutcome, answer_of

TASK_ID: Final = perennial.TaskRunId(uuid.UUID(int=1))
FLOW_ID: Final = perennial.WorkflowRunId(uuid.UUID(int=2))
TASK: Final = perennial.TaskRunRef.of_id(TASK_ID)
FLOW: Final = perennial.DurableRunRef.of_id(FLOW_ID)
SUBJECT: Final = ReasonSubject(call=CallName.SEND, target=None)
REFUSAL: Final = perennial.RunNotFound(subject=SUBJECT, detail='no run')
LOST: Final = perennial.LostReply(retry=RetryCondition.ONLY_AS_REPEAT, why=perennial.ReplyLost(), subject=SUBJECT, detail='lost')
LOST_KEYED: Final = perennial.LostReply(retry=RetryCondition.SAME_CALL_AGAIN, why=perennial.ReplyLost(), subject=SUBJECT, detail='lost')
SENT_SIGNAL: Final = perennial.SignalSent(FLOW_ID, perennial.SignalDelivery.DELIVERED, None)
TARGET: Final = FLOW_ID.to_text()


def _strip_time(detail: AnswerDetail) -> tuple[object, ...]:
    """The fields of an answer record but its time."""
    match detail:
        case CallAccepted(op_id=op_id, answer=answer, run_id=run_id):
            return ('accepted', op_id, answer, run_id)
        case CallRefused(op_id=op_id, answer=answer, reason_code=code):
            return ('refused', op_id, answer, code)
        case CallUnknown(op_id=op_id, answer=answer, reason_code=code, run_id=run_id):
            return ('unknown', op_id, answer, code, run_id)
        case _:
            raise AssertionError(f'not a call answer: {detail!r}')


CASES: Final[tuple[tuple[str, CallOutcome, str | None, tuple[object, ...]], ...]] = (
    ('Sent', perennial.Sent(TASK), None, ('accepted', 7, AcceptedAnswer.SENT, TASK_ID.to_text())),
    ('AlreadySent', perennial.AlreadySent(TASK), None, ('accepted', 7, AcceptedAnswer.ALREADY_SENT, TASK_ID.to_text())),
    ('Started', perennial.Started(FLOW), None, ('accepted', 7, AcceptedAnswer.STARTED, TARGET)),
    ('AlreadyStarted', perennial.AlreadyStarted(FLOW), None, ('accepted', 7, AcceptedAnswer.ALREADY_STARTED, TARGET)),
    ('Signaled', perennial.Signaled(SENT_SIGNAL), TARGET, ('accepted', 7, AcceptedAnswer.SIGNALED, TARGET)),
    ('KeyConflict', perennial.KeyConflict(TASK), None, ('refused', 7, RefusedAnswer.KEY_CONFLICT, 'KEY_CONFLICT')),
    ('NotSent', perennial.NotSent(REFUSAL), None, ('refused', 7, RefusedAnswer.NOT_SENT, 'RUN_NOT_FOUND')),
    ('NotStarted', perennial.NotStarted(REFUSAL), None, ('refused', 7, RefusedAnswer.NOT_STARTED, 'RUN_NOT_FOUND')),
    ('NotSignaled', perennial.NotSignaled(REFUSAL), TARGET, ('refused', 7, RefusedAnswer.NOT_SIGNALED, 'RUN_NOT_FOUND')),
    ('MaybeSent', perennial.MaybeSent(LOST, TASK), None, ('unknown', 7, UnknownAnswer.MAYBE_SENT, 'LOST_REPLY', TASK_ID.to_text())),
    (
        'MaybeKeyedSent', perennial.MaybeKeyedSent(LOST_KEYED, TASK), None,
        ('unknown', 7, UnknownAnswer.MAYBE_KEYED_SENT, 'LOST_REPLY', TASK_ID.to_text()),
    ),
    ('MaybeStarted', perennial.MaybeStarted(LOST, FLOW), None, ('unknown', 7, UnknownAnswer.MAYBE_STARTED, 'LOST_REPLY', TARGET)),
    (
        'MaybeKeyedStarted', perennial.MaybeKeyedStarted(LOST_KEYED, FLOW), None,
        ('unknown', 7, UnknownAnswer.MAYBE_KEYED_STARTED, 'LOST_REPLY', TARGET),
    ),
    ('MaybeSignaled', perennial.MaybeSignaled(LOST), TARGET, ('unknown', 7, UnknownAnswer.MAYBE_SIGNALED, 'LOST_REPLY', TARGET)),
)


@pytest.mark.parametrize(('name', 'outcome', 'target', 'expected'), CASES, ids=[case[0] for case in CASES])
def test_each_answer_variant_is_the_record_of_its_kind(
    name: str, outcome: CallOutcome, target: str | None, expected: tuple[object, ...],
) -> None:
    assert _strip_time(answer_of(7, outcome, target)) == expected, name


def test_the_cases_name_every_answer_variant_of_the_union() -> None:
    members = {(typing.get_origin(member) or member).__name__ for member in typing.get_args(CallOutcome.__value__)}
    assert {type(outcome).__name__ for _, outcome, _, _ in CASES} == members
    assert {case[0] for case in CASES} == members


def test_a_signal_answer_with_no_target_run_is_a_defect_of_the_driver() -> None:
    with pytest.raises(AssertionError, match='no target run'):
        answer_of(7, perennial.Signaled(SENT_SIGNAL), None)
