"""The answers of the core to the calls of a durable body that a test runtime cannot make happen: a command that finds
its own row again, and the refusals of a signal that comes with a start."""

from __future__ import annotations

import json
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any, Final, LiteralString, cast

import pytest

import perennial

import perennial.sets
import perennial._core as _core
from perennial._catalog import wire_context as wc
from perennial.core.durable import DurableContextEngine, checked_named_members

ENDS_AT = datetime(2026, 12, 15, 12, 0, 0, 1, tzinfo=timezone.utc)
RUN = uuid.UUID('01930000-0000-7000-8000-0000000000aa')


@perennial.signal('answers_ping', buffer_limit=8)
@dataclass(frozen=True)
class Ping(perennial.Signal[str]):
    value: str


@perennial.durable_function(
    'answers_receiver',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=5)),
    signals=(Ping,),
)
async def receiver(ctx: perennial.AsyncWorkflowContext, value: int) -> perennial.WorkflowResult[int]:
    _ = ctx
    return perennial.Ok(value)


def _engine() -> DurableContextEngine:
    """An engine with no core context: the decoders under test read only their arguments."""
    return object.__new__(DurableContextEngine)


@pytest.mark.parametrize(
    ('answer', 'expected'),
    [
        (
            wc.CtxRequestEndAnsAnsweredAnswerRecorded(window_ends_at=ENDS_AT),
            perennial.EndRequestRecorded(window_ends_at=ENDS_AT),
        ),
        (
            wc.CtxRequestEndAnsAnsweredAnswerAlreadyApplied(window_ends_at=ENDS_AT),
            perennial.EndRequestRecorded(window_ends_at=ENDS_AT),
        ),
        (
            wc.CtxRequestEndAnsAnsweredAnswerAlreadyRequested(window_ends_at=ENDS_AT),
            perennial.EarlierEndRequestKept(window_ends_at=ENDS_AT),
        ),
    ],
    ids=['recorded', 'the_same_command_again', 'an_earlier_request'],
)
def test_an_end_request_that_finds_its_own_row_again_is_the_recorded_request(
    answer: wc.CtxRequestEndAnsAnsweredAnswer, expected: perennial.sets.RecordedRequestEndOutcome
) -> None:
    assert _engine().decode_request_end_answer(wc.CtxRequestEndAnsAnswered(answer=answer)) == expected


@pytest.mark.parametrize(
    'answer',
    [
        wc.CtxCommandWorkflowRunAnsAnsweredAnswerApplied(applied_at=ENDS_AT),
        wc.CtxCommandWorkflowRunAnsAnsweredAnswerAlreadyApplied(applied_at=ENDS_AT),
        wc.CtxCommandWorkflowRunAnsAnsweredAnswerAlreadyInTargetState(state='ACTIVE'),
        wc.CtxCommandWorkflowRunAnsAnsweredAnswerVersionMoveRecorded(version=3, applied_at=ENDS_AT),
    ],
    ids=['applied', 'already_applied', 'already_in_target_state', 'version_move_recorded'],
)
def test_each_answer_of_a_version_move_names_the_version_of_the_call(
    answer: wc.CtxCommandWorkflowRunAnsAnsweredAnswer,
) -> None:
    decoded = _engine().decode_move_to_version_answer(wc.CtxCommandWorkflowRunAnsAnswered(answer=answer), 3)
    assert decoded == perennial.VersionMoveRecorded(version=3)


def _refused(refusal: wc.CtxSignalOrStartAnsRefusedRefusalSignalRefusal) -> wc.CtxSignalOrStartAnsRefused:
    return wc.CtxSignalOrStartAnsRefused(refusal=wc.CtxSignalOrStartAnsRefusedRefusalSignal(refusal=refusal))


@pytest.mark.parametrize(
    ('refusal', 'code'),
    [
        (
            wc.CtxSignalOrStartAnsRefusedRefusalSignalRefusalNotDeclared(),
            perennial.InvalidCallCode.SIGNAL_NOT_DECLARED,
        ),
        (
            wc.CtxSignalOrStartAnsRefusedRefusalSignalRefusalPayloadOverLimit(stored_bytes=9, limit_bytes=4),
            perennial.InvalidCallCode.VALUE_TOO_LARGE,
        ),
    ],
    ids=['not_declared', 'payload_over_limit'],
)
def test_a_signal_that_the_open_run_of_a_key_refuses_keeps_the_code_of_its_cause(
    refusal: wc.CtxSignalOrStartAnsRefusedRefusalSignalRefusal, code: perennial.InvalidCallCode
) -> None:
    decoded = _engine().decode_signal_or_start_answer(_refused(refusal), receiver, Ping(value='a'))
    match decoded:
        case perennial.NotSignaledOrStarted(
            reason=perennial.InvalidCall(code=perennial.InvalidCallCode() as read, field=str() as field)
        ):
            assert (read, field) == (code, 'payload'), decoded
        case _:
            pytest.fail(f'the refusal is no invalid call: {decoded!r}')


@pytest.mark.parametrize(
    'refusal',
    [
        wc.CtxSignalOrStartAnsRefusedRefusalSignalRefusalRunEnding(),
        wc.CtxSignalOrStartAnsRefusedRefusalSignalRefusalRunEnded(end='COMPLETED', ended_at=ENDS_AT),
        wc.CtxSignalOrStartAnsRefusedRefusalSignalRefusalRunOfAnotherDefinition(found='another'),
    ],
    ids=['run_ending', 'run_ended', 'run_of_another_definition'],
)
def test_a_signal_refusal_that_an_open_run_of_a_key_cannot_give_is_a_defect(
    refusal: wc.CtxSignalOrStartAnsRefusedRefusalSignalRefusal,
) -> None:
    with pytest.raises(perennial.PerennialDefect, match='the open run of the key refused the signal'):
        _engine().decode_signal_or_start_answer(_refused(refusal), receiver, Ping(value='a'))


# --- the stored form of a value that a wait reads


class _RefusingCodec:
    def encode(self, data: bytes, context: perennial.CodecContext) -> bytes:
        return data

    def decode(self, data: bytes, context: perennial.CodecContext) -> bytes | None:
        raise ValueError('the key is not here')


@pytest.mark.parametrize(
    ('stored', 'cause'),
    [
        (b'\x07[1]', "a stored value has the codec header b'\\\\x07'"),
        (b'', "a stored value has the codec header b''"),
        (b'\x01[1]', 'the value codec raised ValueError'),
    ],
    ids=['unknown_header', 'no_bytes', 'codec_raises'],
)
def test_a_stored_value_that_no_codec_reads_ends_the_wake_up_as_an_unreadable_record(stored: bytes, cause: str) -> None:
    by_caller = {'kind': 'SENT_BY_CALLER'}
    engine = DurableContextEngine(
        # SAFETY: the constructor reads only the two origins of the core context.
        cast('_core.CoreDurableContext', SimpleNamespace(origin=by_caller, root_origin=by_caller)),
        'answers_receiver',
        value_codec=_RefusingCodec(),
    )
    ended = wc.CtxWaitFirstAnsChanged(
        member=0,
        answer=wc.CtxWaitFirstAnsChangedAnswerObserved(
            fact=wc.CtxWaitFirstAnsChangedAnswerObservedFactWorkflowEnded(
                state='COMPLETED', ended_at=ENDS_AT, stored_result=stored, codec_root=RUN
            )
        ),
    )
    member = perennial.ChangeOf.end(receiver.ref(perennial.WorkflowRunId(RUN)))
    with pytest.raises(BaseException, match=rf'WAIT_ANSWER \(OUTPUT\): {cause}') as unreadable:
        engine.decode_wait_answer(ended, member)
    assert not isinstance(unreadable.value, Exception), 'a handler of the body must not catch it'


def _core_that_yields_at_new_segment() -> _core.CoreDurableContext:
    """A core context that breaks its contract: it answers `new_segment` with the end of a body that yields."""
    by_caller = {'kind': 'SENT_BY_CALLER'}
    meta = json.dumps({'answer': {'kind': 'yield'}}).encode()

    def new_segment(_meta: bytes, _values: bytes) -> tuple[bool, bytes, bytes]:
        return True, meta, b''

    # SAFETY: `new_segment` of the engine reads only the two origins and this call.
    return cast(
        '_core.CoreDurableContext', SimpleNamespace(origin=by_caller, root_origin=by_caller, new_segment=new_segment)
    )


@pytest.mark.parametrize(
    'fact',
    [
        wc.CtxWaitFirstAnsChangedAnswerObservedFactWorkflowEnded(
            state='COMPLETED', ended_at=ENDS_AT, stored_result=None, codec_root=RUN
        ),
        wc.CtxWaitFirstAnsChangedAnswerObservedFactTaskEnded(
            outcome='COMPLETED', ended_at=ENDS_AT, stored_result=None,
            codec_root=wc.CtxWaitFirstAnsChangedAnswerObservedFactTaskEndedCodecRootTaskRun(id=RUN),
        ),
    ],
    ids=['a_workflow_run', 'a_task_run'],
)
def test_a_completed_run_with_no_stored_value_is_a_defect_and_not_a_null_value(
    fact: wc.CtxWaitFirstAnsChangedAnswerObservedFact,
) -> None:
    ended = wc.CtxWaitFirstAnsChanged(member=0, answer=wc.CtxWaitFirstAnsChangedAnswerObserved(fact=fact))
    member = perennial.ChangeOf.end(receiver.ref(perennial.WorkflowRunId(RUN)))
    with pytest.raises(perennial.PerennialDefect, match='the ended fact of a completed run carries no value'):
        _engine_with(_RefusingCodec()).decode_wait_first_answer(ended, [perennial.Named('ended', member)])


def test_an_answer_of_new_segment_that_is_no_new_segment_is_a_defect() -> None:
    engine = DurableContextEngine(_core_that_yields_at_new_segment(), 'answers_receiver')
    with pytest.raises(perennial.PerennialDefect, match='the core answered with CtxNewSegmentAnsYield'):
        engine.new_segment(receiver, 1)


@perennial.task('answers_step', execution=perennial.Execution.SHARED, timeout=timedelta(seconds=10))
async def step(attempt: perennial.AsyncAttempt, value: int) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(value)


# --- the change tokens


def test_the_state_token_of_a_run_reads_back_as_its_run_and_its_state_change() -> None:
    text = _core.format_state_change_token(RUN, 4)
    assert perennial.ChangeToken.parse(text) == perennial.Ok(perennial.ChangeToken(text))
    assert _core.read_change_token(text) == (RUN, 'STATE', 4)


def test_the_published_value_token_of_a_run_reads_back_as_its_run_and_its_publish() -> None:
    text = _core.format_published_change_token(RUN, 12, 5)
    assert perennial.ChangeToken.parse(text) == perennial.Ok(perennial.ChangeToken(text))
    assert _core.read_change_token(text) == (RUN, 'PUBLISHED', 5)


@pytest.mark.parametrize('text', ['5', '', 'no token'])
def test_a_text_that_is_no_change_token_is_refused(text: str) -> None:
    with pytest.raises(ValueError):
        _core.read_change_token(text)


# --- the codec role and the codec root of a value of another run

PRICE: Final = perennial.PublishedValue('price', int)
CHAIN_ROOT: Final = uuid.UUID('019f0000-0000-7000-8000-00000000ac12')
TREE_ROOT: Final = uuid.UUID('019f0000-0000-7000-8000-00000000ac13')
STORED: Final = b'\x01sealed'


class _CodecThatKeepsContexts:
    """Reads each value as `7` and keeps the context that it got."""

    def __init__(self) -> None:
        self.contexts: list[perennial.CodecContext] = []

    def encode(self, data: bytes, context: perennial.CodecContext) -> bytes:
        _ = context
        return data

    def decode(self, data: bytes, context: perennial.CodecContext) -> bytes | None:
        _ = data
        self.contexts.append(context)
        return b'7'


def _engine_with(codec: perennial.ValueCodec) -> DurableContextEngine:
    by_caller = {'kind': 'SENT_BY_CALLER'}
    # SAFETY: the constructor reads only the two origins of the core context.
    core = cast('_core.CoreDurableContext', SimpleNamespace(origin=by_caller, root_origin=by_caller))
    return DurableContextEngine(core, 'answers_receiver', value_codec=codec)


def _observed(fact: wc.CtxWaitFirstAnsChangedAnswerObservedFact) -> wc.CtxWaitFirstAnsChanged:
    return wc.CtxWaitFirstAnsChanged(member=0, answer=wc.CtxWaitFirstAnsChangedAnswerObserved(fact=fact))


@pytest.mark.parametrize(
    ('fact', 'member', 'expected'),
    [
        (
            wc.CtxWaitFirstAnsChangedAnswerObservedFactWorkflowPublished(
                step_seq=1, publish_count=1, value_name_id=1, stored_value=STORED, codec_role='SIGNAL_PAYLOAD',
                codec_root=TREE_ROOT,
            ),
            perennial.ChangeOf.published(receiver.ref(perennial.WorkflowRunId(RUN)), PRICE),
            perennial.CodecContext(role=perennial.CodecRole.SIGNAL_PAYLOAD, root=perennial.WorkflowRunId(TREE_ROOT)),
        ),
        (
            wc.CtxWaitFirstAnsChangedAnswerObservedFactTaskPublished(
                publish_count=1, value_name_id=1, stored_value=STORED,
                codec_root=wc.CtxWaitFirstAnsChangedAnswerObservedFactTaskPublishedCodecRootWorkflowRun(id=TREE_ROOT),
            ),
            perennial.ChangeOf.published(step.ref(perennial.TaskRunId(RUN)), PRICE),
            perennial.CodecContext(role=perennial.CodecRole.PUBLISHED_VALUE, root=perennial.WorkflowRunId(TREE_ROOT)),
        ),
        (
            wc.CtxWaitFirstAnsChangedAnswerObservedFactTaskEnded(
                outcome='COMPLETED', ended_at=ENDS_AT, stored_result=STORED,
                codec_root=wc.CtxWaitFirstAnsChangedAnswerObservedFactTaskEndedCodecRootTaskRun(id=CHAIN_ROOT),
            ),
            perennial.ChangeOf.end(step.ref(perennial.TaskRunId(RUN))),
            perennial.CodecContext(role=perennial.CodecRole.OUTPUT, root=perennial.TaskRunId(CHAIN_ROOT)),
        ),
    ],
    ids=['a_published_signal_payload', 'a_published_value_of_a_step', 'the_end_of_a_rerun'],
)
def test_a_wait_gives_the_codec_the_role_and_the_root_that_the_core_names(
    fact: wc.CtxWaitFirstAnsChangedAnswerObservedFact, member: perennial.WaitMember[object], expected: perennial.CodecContext
) -> None:
    codec = _CodecThatKeepsContexts()
    _ = _engine_with(codec).decode_wait_answer(_observed(fact), member)
    assert codec.contexts == [expected]


def test_a_recorded_read_gives_the_codec_the_role_and_the_root_that_the_core_names() -> None:
    codec = _CodecThatKeepsContexts()
    engine = _engine_with(codec)
    of_flow = wc.CtxReadOtherRunAnsWorkflowPublished(
        step_seq=1, stored_value=STORED, codec_role='OUTPUT', codec_root=TREE_ROOT
    )
    of_task = wc.CtxReadOtherRunAnsTaskPublished(
        publish_count=1, stored_value=STORED, codec_root=wc.CtxReadOtherRunAnsTaskPublishedCodecRootTaskRun(id=CHAIN_ROOT)
    )
    assert engine.decode_read_published_answer(of_flow, PRICE, receiver.ref(perennial.WorkflowRunId(RUN))) == perennial.Published(7)
    assert engine.decode_read_published_answer(of_task, PRICE, step.ref(perennial.TaskRunId(RUN))) == perennial.Published(7)
    assert codec.contexts == [
        perennial.CodecContext(role=perennial.CodecRole.OUTPUT, root=perennial.WorkflowRunId(TREE_ROOT)),
        perennial.CodecContext(role=perennial.CodecRole.PUBLISHED_VALUE, root=perennial.TaskRunId(CHAIN_ROOT)),
    ]


# --- the names and the positions of the members of `wait_first` and `wait_first_list`


class _Go(perennial.Signal):
    n: int


def _named(*names: str) -> list[perennial.Named[Any, Any]]:
    """Members with `names`, as a caller without a type checker writes them."""
    # SAFETY: `Named` takes a literal name; the test gives it a text of any form, and the call must refuse it at run time.
    return [perennial.Named(cast('Any', name), _Go.arrival()) for name in names]


@pytest.mark.parametrize(
    ('names', 'cause'),
    [
        (('a',), 'the call has 1 members, and it takes 2 to 8'),
        (tuple('abcdefghi'), 'the call has 9 members, and it takes 2 to 8'),
        (('a', ''), 'the name of member 2 is empty'),
        (('a', 'b c'), "the name 'b c' of member 2 is no identifier"),
        (('_', 'b'), "the name '_' of member 1 is no identifier"),
        (('a', 'b', 'a'), "two members have the name 'a'"),
    ],
    ids=['one_member', 'nine_members', 'an_empty_name', 'no_identifier', 'an_underscore_alone', 'a_repeated_name'],
)
def test_wait_first_refuses_members_that_an_answer_cannot_name(names: tuple[str, ...], cause: str) -> None:
    with pytest.raises(perennial.PerennialDefect, match=cause):
        _ = checked_named_members(_named(*names))


def test_wait_first_refuses_a_member_with_no_name() -> None:
    with pytest.raises(perennial.PerennialDefect, match=r'member 2 is a SignalArrival: wrap it in Named\(name, member\)'):
        _ = checked_named_members([perennial.Named('a', _Go.arrival()), _Go.arrival()])


def test_a_member_that_the_wait_does_not_have_is_a_defect_of_the_core_in_both_forms() -> None:
    engine = _engine_with(_CodecThatKeepsContexts())
    requested = wc.CtxWaitFirstAnsEndRequested(
        member=2, requested=wc.CtxWaitFirstAnsEndRequestedRequested(requested_at=ENDS_AT, window_ends_at=ENDS_AT, reason='stop', command_id=RUN)
    )
    with pytest.raises(perennial.PerennialDefect, match='the core answered the wait member 2, and the wait has 2 members'):
        _ = engine.decode_wait_first_answer(requested, checked_named_members(_named('a', 'b')))
    with pytest.raises(perennial.PerennialDefect, match='the core answered the wait member 2, and the wait has 1 members'):
        _ = engine.decode_wait_first_list_answer(requested, [_Go.arrival()])


def test_wait_first_answers_the_name_and_wait_first_list_the_index_of_the_member_that_came_first() -> None:
    engine = _engine_with(_CodecThatKeepsContexts())
    requested = wc.CtxWaitFirstAnsEndRequested(
        member=1, requested=wc.CtxWaitFirstAnsEndRequestedRequested(requested_at=ENDS_AT, window_ends_at=ENDS_AT, reason='stop', command_id=RUN)
    )
    members = checked_named_members(_named('go', 'end'))
    # SAFETY: the core answered a member that ended the wait, so the answer is a `First`; the next line tests its class.
    first = cast('perennial.First[LiteralString, object]', engine.decode_wait_first_answer(requested, members))
    assert (type(first), first.member, type(first.answer)) == (perennial.First, 'end', perennial.EndRequested)
    # SAFETY: as above for the list form: the answer is a `FirstOfList`, and the last line tests its class.
    listed = cast(
        'perennial.FirstOfList[object]',
        engine.decode_wait_first_list_answer(requested, [_Go.arrival(), perennial.EndRequest.arrival()]),
    )
    assert (type(listed), listed.index, type(listed.answer)) == (perennial.FirstOfList, 1, perennial.EndRequested)
